//! W3C context and bounded OTLP export. Context is attached only while polling a future.
use opentelemetry::{
    global,
    propagation::TextMapPropagator,
    trace::{
        FutureExt, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
        TraceState, Tracer,
    },
    Context, KeyValue,
};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{
    propagation::TraceContextPropagator,
    trace::{Sampler, SdkTracerProvider},
    Resource,
};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Attribute values are bounded so request bodies or user paths cannot inflate spans.
pub const MAX_ATTRIBUTE_BYTES: usize = 1024;
/// External AgentOS correlation headers accepted at ADX entry points.
pub const PARENT_REQUEST_ID_HEADER: &str = "x-agentos-parent-request-id";
pub const SESSION_ID_HEADER: &str = "x-agentos-session-id";
pub const MAX_CORRELATION_BYTES: usize = 256;

fn floor_char_boundary(value: &str, mut index: usize) -> usize {
    index = index.min(value.len());
    while index > 0 && !value.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_char_boundary(value: &str, mut index: usize) -> usize {
    index = index.min(value.len());
    while index < value.len() && !value.is_char_boundary(index) {
        index += 1;
    }
    index
}

/// Keep the head and tail of oversized values, on UTF-8 boundaries.
fn bounded_attribute(value: String) -> String {
    if value.len() <= MAX_ATTRIBUTE_BYTES {
        return value;
    }
    let head_end = floor_char_boundary(&value, MAX_ATTRIBUTE_BYTES / 2);
    let tail_start = ceil_char_boundary(&value, value.len() - (MAX_ATTRIBUTE_BYTES / 2));
    format!("{}...{}", &value[..head_end], &value[tail_start..])
}

/// Pick the application correlation id that seeds a trace when no W3C
/// traceparent is present. X-Trace-Id wins over X-Request-Id.
pub fn correlation_id<'a>(
    trace_id: Option<&'a str>,
    request_id: Option<&'a str>,
) -> Option<&'a str> {
    [trace_id, request_id]
        .into_iter()
        .flatten()
        .find(|value| !value.trim().is_empty())
}

/// Decode an optional `traceparent` header while preserving presence.
///
/// `None` means the header was absent. A present value that is not valid UTF-8
/// maps to an empty string so callers report it as an invalid parent instead
/// of a missing header.
pub fn traceparent_header(value: Option<&http::HeaderValue>) -> Option<&str> {
    value.map(|value| value.to_str().unwrap_or(""))
}

fn bounded_correlation(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    if value.is_empty()
        || value.len() > MAX_CORRELATION_BYTES
        || !value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    {
        return None;
    }
    Some(value.to_owned())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct RequestCorrelation {
    parent_request_id: Option<String>,
    session_id: Option<String>,
}

impl RequestCorrelation {
    fn from_headers(headers: &http::HeaderMap) -> Self {
        let value = |name: &str| {
            bounded_correlation(headers.get(name).and_then(|value| value.to_str().ok()))
        };
        Self {
            parent_request_id: value(PARENT_REQUEST_ID_HEADER),
            session_id: value(SESSION_ID_HEADER),
        }
    }

    fn from_metadata(metadata: &tonic::metadata::MetadataMap) -> Self {
        let value = |name: &str| {
            bounded_correlation(metadata.get(name).and_then(|value| value.to_str().ok()))
        };
        Self {
            parent_request_id: value(PARENT_REQUEST_ID_HEADER),
            session_id: value(SESSION_ID_HEADER),
        }
    }

    fn from_values(parent_request_id: Option<&str>, session_id: Option<&str>) -> Self {
        Self {
            parent_request_id: bounded_correlation(parent_request_id),
            session_id: bounded_correlation(session_id),
        }
    }

    fn is_empty(&self) -> bool {
        self.parent_request_id.is_none() && self.session_id.is_none()
    }

    fn attributes(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.parent_request_id
            .as_deref()
            .map(|value| (crate::semconv::PARENT_REQUEST_ID, value))
            .into_iter()
            .chain(
                self.session_id
                    .as_deref()
                    .map(|value| (crate::semconv::GEN_AI_CONVERSATION_ID, value)),
            )
    }

    fn headers(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.parent_request_id
            .as_deref()
            .map(|value| (PARENT_REQUEST_ID_HEADER, value))
            .into_iter()
            .chain(
                self.session_id
                    .as_deref()
                    .map(|value| (SESSION_ID_HEADER, value)),
            )
    }

    fn apply(&self, context: &Context) {
        let span = context.span();
        for (key, value) in self.attributes() {
            span.set_attribute(KeyValue::new(key, bounded_attribute(value.to_owned())));
        }
    }
}

fn current_correlation() -> Option<RequestCorrelation> {
    Context::current().get::<RequestCorrelation>().cloned()
}

/// OTel Rust 0.31 rejects version 00 traceparents whose flags carry bits
/// beyond the W3C sampled bit (for example OTel Python's 0x03). Validate the
/// W3C version 00 shape (four fields, 32/16/2 lowercase hex lengths) before
/// normalizing flags to bit 0. Malformed version 00 headers are dropped so the
/// lenient propagator cannot accept them; future versions are left unchanged.
fn normalize_traceparent(value: &str) -> Option<String> {
    let mut fields = value.split('-');
    let version = fields.next()?;
    if version != "00" {
        return Some(value.to_owned());
    }
    let (Some(trace_id), Some(span_id), Some(flags), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return None;
    };
    if !lowercase_hex(trace_id, 32) || !lowercase_hex(span_id, 16) || !lowercase_hex(flags, 2) {
        return None;
    }
    let flags = u8::from_str_radix(flags, 16).ok()?;
    Some(format!("00-{trace_id}-{span_id}-{:02x}", flags & 0x01))
}

fn lowercase_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn extract_context(parent: Option<&str>, state: Option<&str>) -> Context {
    let mut headers = HashMap::new();
    // Only W3C trace fields; never copy baggage, credentials, URLs or request bodies.
    if let Some(value) = parent
        .filter(|value| value.len() <= 512)
        .and_then(normalize_traceparent)
    {
        headers.insert("traceparent".into(), value);
    }
    if let Some(value) = state.filter(|value| value.len() <= 512) {
        headers.insert("tracestate".into(), value.into());
    }
    TraceContextPropagator::new().extract_with_context(&Context::new(), &headers)
}

/// Extracted parent context, but only when the W3C headers produced a valid
/// remote span. Malformed, empty or oversized traceparent values are ignored
/// so entry points can fall back to the application correlation id instead of
/// silently starting an unrelated root trace.
fn valid_extracted_context(parent: Option<&str>, state: Option<&str>) -> Option<Context> {
    let context = extract_context(parent, state);
    context.span().span_context().is_valid().then_some(context)
}

fn full_hex_trace_id(value: &str) -> Option<TraceId> {
    if value.len() != 32 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    TraceId::from_hex(value)
        .ok()
        .filter(|trace_id| *trace_id != TraceId::INVALID)
}

fn derived_trace_id_value(correlation: &str) -> TraceId {
    if let Some(trace_id) = full_hex_trace_id(correlation) {
        return trace_id;
    }
    let digest = Sha256::digest(correlation.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    TraceId::from_bytes(bytes)
}

/// Deterministic 32-hex trace id for a caller-supplied correlation id.
///
/// Complete 32-digit non-zero hex ids are reused. Other values are derived
/// with SHA-256 so short ids cannot map to low numeric trace ids and skew
/// trace-id ratio sampling.
pub fn derived_trace_id(correlation: &str) -> String {
    derived_trace_id_value(correlation).to_string()
}

static SUPPRESSED_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn fresh_unsampled_context() -> Context {
    let sequence = SUPPRESSED_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let seed = format!("{}-{nanos}-{sequence}", std::process::id());
    let digest = Sha256::digest(seed.as_bytes());
    let mut trace_bytes = [0u8; 16];
    trace_bytes.copy_from_slice(&digest[..16]);
    if trace_bytes.iter().all(|byte| *byte == 0) {
        trace_bytes[15] = 1;
    }
    let mut span_bytes = [0u8; 8];
    span_bytes.copy_from_slice(&digest[16..24]);
    if span_bytes.iter().all(|byte| *byte == 0) {
        span_bytes[7] = 1;
    }
    Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes(trace_bytes),
        SpanId::from_bytes(span_bytes),
        TraceFlags::default(),
        true,
        TraceState::default(),
    ))
}

fn unsampled_context(parent: &Context) -> Context {
    if !parent.has_active_span() {
        return fresh_unsampled_context();
    }
    let parent_span = parent.span();
    let span_context = parent_span.span_context();
    if !span_context.is_valid() {
        return fresh_unsampled_context();
    }
    Context::new().with_remote_span_context(SpanContext::new(
        span_context.trace_id(),
        span_context.span_id(),
        TraceFlags::default(),
        true,
        span_context.trace_state().clone(),
    ))
}

pub struct Trace {
    context: Context,
}
impl Trace {
    fn start(name: &'static str, parent: Context, kind: SpanKind) -> Self {
        let correlation = parent.get::<RequestCorrelation>();
        let span = global::tracer("adx")
            .span_builder(name)
            .with_kind(kind)
            .start_with_context(&global::tracer("adx"), &parent);
        let context = parent.with_span(span);
        if let Some(correlation) = correlation {
            correlation.apply(&context);
        }
        Self { context }
    }
    fn start_root_with_trace_id(name: &'static str, trace_id: TraceId, kind: SpanKind) -> Self {
        let tracer = global::tracer("adx");
        let span = tracer
            .span_builder(name)
            .with_kind(kind)
            .with_trace_id(trace_id)
            .start_with_context(&tracer, &Context::new());
        Self {
            context: Context::new().with_span(span),
        }
    }
    pub fn remote(name: &'static str, parent: Option<&str>, state: Option<&str>) -> Self {
        Self::start(name, extract_context(parent, state), SpanKind::Server)
    }
    /// Root server span with a deterministic trace id derived from an
    /// application correlation id.
    pub fn remote_derived(name: &'static str, correlation: &str) -> Self {
        Self::remote_derived_with_source(name, correlation, "correlation")
    }
    fn remote_derived_with_source(
        name: &'static str,
        correlation: &str,
        source: &'static str,
    ) -> Self {
        let trace = Self::start_root_with_trace_id(
            name,
            derived_trace_id_value(correlation),
            SpanKind::Server,
        );
        trace.attribute("adx.parent.source", source.to_owned());
        trace.attribute("adx.correlation_id", correlation.to_owned());
        trace
    }
    /// Name HTTP spans by their bounded route template, never a concrete URL.
    pub fn http(
        method: &str,
        route: &'static str,
        parent: Option<&str>,
        state: Option<&str>,
    ) -> Self {
        Self::remote("http.request", parent, state).finish_http(method, route)
    }
    /// HTTP entry span that uses a real root with a deterministic trace id when
    /// only an application correlation id is available. A valid W3C traceparent
    /// wins; an absent or invalid one falls back to the correlation id. Callers
    /// pass `Some` whenever the header exists so empty or undecodable values are
    /// reported as invalid rather than missing.
    pub fn http_with_correlation(
        method: &str,
        route: &'static str,
        parent: Option<&str>,
        state: Option<&str>,
        correlation: Option<&str>,
    ) -> Self {
        let correlation = correlation.filter(|value| !value.trim().is_empty());
        let parent_source = if parent.is_some() {
            "invalid_traceparent"
        } else {
            "missing_traceparent"
        };
        let trace = match (valid_extracted_context(parent, state), correlation) {
            (Some(context), _) => {
                let trace = Self::start("http.request", context, SpanKind::Server);
                trace.attribute("adx.parent.source", "traceparent".to_owned());
                trace
            }
            (None, Some(correlation)) => {
                Self::remote_derived_with_source("http.request", correlation, parent_source)
            }
            (None, None) => {
                let trace = Self::remote("http.request", None, state);
                trace.attribute("adx.parent.source", parent_source.to_owned());
                trace
            }
        };
        trace.finish_http(method, route)
    }
    fn finish_http(self, method: &str, route: &'static str) -> Self {
        let method = match method {
            "GET" | "POST" | "PUT" | "DELETE" | "PATCH" | "HEAD" | "OPTIONS" | "CONNECT" => method,
            _ => "OTHER",
        };
        self.context.span().update_name(format!("{method} {route}"));
        self.attribute(crate::semconv::HTTP_REQUEST_METHOD, method.to_owned());
        self.attribute(crate::semconv::HTTP_ROUTE, route.to_owned());
        self
    }
    /// Record AgentOS external request/session correlation headers on this
    /// span and retain them in the trace context for downstream hops.
    pub fn with_request_correlation_headers(self, headers: &http::HeaderMap) -> Self {
        self.with_request_correlation(RequestCorrelation::from_headers(headers))
    }
    /// Record correlation values parsed from a raw HTTP header block.
    pub fn with_request_correlation_values(
        self,
        parent_request_id: Option<&str>,
        session_id: Option<&str>,
    ) -> Self {
        self.with_request_correlation(RequestCorrelation::from_values(
            parent_request_id,
            session_id,
        ))
    }
    fn with_metadata_correlation(self, metadata: &tonic::metadata::MetadataMap) -> Self {
        self.with_request_correlation(RequestCorrelation::from_metadata(metadata))
    }
    fn with_request_correlation(mut self, correlation: RequestCorrelation) -> Self {
        if !correlation.is_empty() {
            correlation.apply(&self.context);
            self.context = self.context.with_value(correlation);
        }
        self
    }
    pub fn rpc<T>(name: &'static str, request: &tonic::Request<T>) -> Self {
        Self::remote(
            name,
            request
                .metadata()
                .get("traceparent")
                .and_then(|v| v.to_str().ok()),
            request
                .metadata()
                .get("tracestate")
                .and_then(|v| v.to_str().ok()),
        )
        .with_metadata_correlation(request.metadata())
    }
    pub fn child(name: &'static str) -> Self {
        Self::start(name, Context::current(), SpanKind::Internal)
    }
    /// Root-style span for a telemetry-silent flow. Descendants inherit the
    /// unsampled parent context and stay non-recording without becoming roots.
    pub fn suppressed_child(name: &'static str) -> Self {
        let context = unsampled_context(&Context::current());
        Self::start(name, context, SpanKind::Internal)
    }
    /// Client-side span that continues the current trace.
    pub fn client(name: &'static str) -> Self {
        Self::start(name, Context::current(), SpanKind::Client)
    }
    pub fn attribute(&self, key: &'static str, value: String) {
        self.context
            .span()
            .set_attribute(KeyValue::new(key, bounded_attribute(value)));
    }
    pub fn integer_attribute(&self, key: &'static str, value: i64) {
        self.context.span().set_attribute(KeyValue::new(key, value));
    }
    /// Record a numeric measurement without converting it to text.
    pub fn double_attribute(&self, key: &'static str, value: f64) {
        self.context.span().set_attribute(KeyValue::new(key, value));
    }
    pub fn boolean_attribute(&self, key: &'static str, value: bool) {
        self.context.span().set_attribute(KeyValue::new(key, value));
    }
    pub fn add_event(&self, name: &'static str, attributes: Vec<(&'static str, String)>) {
        let attributes = attributes
            .into_iter()
            .map(|(key, value)| KeyValue::new(key, bounded_attribute(value)))
            .collect();
        self.context.span().add_event(name, attributes);
    }
    /// Mark this span as failed without adding an exception event.
    pub fn error_with(&self, message: impl Into<String>) {
        self.context
            .span()
            .set_status(Status::error(bounded_attribute(message.into())));
    }
    /// Mark the span as failed and record a bounded `exception` event.
    pub fn record_error(&self, kind: &'static str, message: impl Into<String>) {
        let message = bounded_attribute(message.into());
        let span = self.context.span();
        span.set_status(Status::error(message.clone()));
        span.add_event(
            "exception",
            vec![
                KeyValue::new("exception.type", kind.to_owned()),
                KeyValue::new("exception.message", message),
            ],
        );
    }
    /// True when the sampler records and exports this span.
    pub fn is_recording(&self) -> bool {
        self.context.span().is_recording()
    }
    pub fn trace_id(&self) -> Option<String> {
        let span_context = self.context.span().span_context().clone();
        span_context
            .is_valid()
            .then(|| span_context.trace_id().to_string())
    }
    pub fn span_id(&self) -> Option<String> {
        let span_context = self.context.span().span_context().clone();
        span_context
            .is_valid()
            .then(|| span_context.span_id().to_string())
    }
    /// Explicit end for callers that own a span beyond a single scope.
    /// OTel `end` is idempotent, so the later `Drop` is harmless.
    pub fn end(self) {
        self.context.span().end();
    }
    pub async fn run_result<T, E, F: Future<Output = Result<T, E>>>(
        self,
        future: F,
    ) -> Result<T, E> {
        self.run(async {
            let result = future.await;
            if result.is_err() {
                error();
            }
            result
        })
        .await
    }
    /// Runs a fallible future under this span without ending it, so callers can
    /// still write terminal attributes (and a guard can still run) before the
    /// span is dropped.
    pub async fn scope_result<T, E, F: Future<Output = Result<T, E>>>(
        &self,
        future: F,
    ) -> Result<T, E> {
        let result = future.with_context(self.context.clone()).await;
        if result.is_err() {
            self.context
                .span()
                .set_status(Status::error("operation failed"));
        }
        result
    }
    /// An attribute that is written exactly once: `finish` records the actual
    /// value, while `Drop` records the fallback if the operation is cancelled
    /// or panics before finishing.
    pub fn attribute_guard(&self, key: &'static str, fallback: &'static str) -> AttributeGuard {
        AttributeGuard {
            context: self.context.clone(),
            key,
            fallback,
            done: false,
        }
    }
    pub fn scope<T>(&self, f: impl FnOnce() -> T) -> T {
        let _guard = self.context.clone().attach();
        f()
    }
    /// Runs an arbitrary future under this span without ending it.
    pub async fn scope_future<F: Future>(&self, future: F) -> F::Output {
        future.with_context(self.context.clone()).await
    }
    pub async fn run<F: Future>(self, future: F) -> F::Output {
        future.with_context(self.context.clone()).await
    }
}

/// Single-write attribute guard used for terminal outcome attributes. OTel
/// `set_attribute` appends instead of replacing on the current SDK, so writing
/// a seed value and later overwriting it produces duplicate keys.
pub struct AttributeGuard {
    context: Context,
    key: &'static str,
    fallback: &'static str,
    done: bool,
}
impl AttributeGuard {
    /// Writes the actual value and disarms the fallback. Call at most once.
    pub fn finish(&mut self, value: &str) {
        if self.done {
            return;
        }
        self.done = true;
        self.context
            .span()
            .set_attribute(KeyValue::new(self.key, bounded_attribute(value.to_owned())));
    }
}
impl Drop for AttributeGuard {
    fn drop(&mut self) {
        if !self.done {
            self.done = true;
            self.context.span().set_attribute(KeyValue::new(
                self.key,
                bounded_attribute(self.fallback.to_owned()),
            ));
        }
    }
}
impl Drop for Trace {
    fn drop(&mut self) {
        self.context.span().end();
    }
}
/// Capture the current context now and attach it only while polling the future.
/// Detached work can retain its parent without keeping the parent's span open.
pub fn with_current_context<F: Future>(future: F) -> impl Future<Output = F::Output> {
    future.with_context(Context::current())
}
/// Capture the current context for work that leaves the async task, such as a
/// blocking thread pool. Attach it with [`attach_context`] inside that work so
/// logs and child spans keep the request trace.
pub fn current_context() -> Context {
    Context::current()
}
/// Run synchronous work with a previously captured context attached. This is
/// the blocking counterpart of [`with_current_context`].
pub fn attach_context<T>(context: &Context, f: impl FnOnce() -> T) -> T {
    let _guard = context.clone().attach();
    f()
}
/// Trace id of the span currently attached to this task, if any.
pub fn trace_id() -> Option<String> {
    let context = Context::current();
    let span_context = context.span().span_context().clone();
    span_context
        .is_valid()
        .then(|| span_context.trace_id().to_string())
}
/// Trace and span ids for log correlation. Non-recording spans keep valid ids,
/// so request logs remain correlatable when export is disabled.
pub fn log_context() -> (String, String) {
    let context = Context::current();
    let span_context = context.span().span_context().clone();
    if span_context.is_valid() {
        (
            span_context.trace_id().to_string(),
            span_context.span_id().to_string(),
        )
    } else {
        (String::new(), String::new())
    }
}
pub fn traceparent() -> Option<String> {
    let mut headers = HashMap::new();
    TraceContextPropagator::new().inject_context(&Context::current(), &mut headers);
    headers.remove("traceparent")
}
pub fn inject<T>(value: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(value);
    inject_metadata(request.metadata_mut());
    request
}
pub fn inject_metadata(metadata: &mut tonic::metadata::MetadataMap) {
    let mut headers = HashMap::new();
    TraceContextPropagator::new().inject_context(&Context::current(), &mut headers);
    for key in ["traceparent", "tracestate"] {
        if let Some(value) = headers.get(key).and_then(|v| v.parse().ok()) {
            metadata.insert(key, value);
        }
    }
    if let Some(correlation) = current_correlation() {
        for (key, value) in correlation.headers() {
            if let Ok(value) = value.parse() {
                metadata.insert(key, value);
            }
        }
    }
}
/// W3C propagation fields and external correlation headers for protocols that
/// carry key/value metadata (WebSocket handshakes, JSON tunnel headers). Empty
/// when no span is active.
pub fn propagation_headers() -> Vec<(String, String)> {
    let mut values = HashMap::new();
    TraceContextPropagator::new().inject_context(&Context::current(), &mut values);
    if let Some(correlation) = current_correlation() {
        for (key, value) in correlation.headers() {
            values.insert(key.to_owned(), value.to_owned());
        }
    }
    values.into_iter().collect()
}
pub fn inject_headers(headers: &mut http::HeaderMap) {
    let mut values = HashMap::new();
    TraceContextPropagator::new().inject_context(&Context::current(), &mut values);
    for key in ["traceparent", "tracestate"] {
        if let Some(value) = values.get(key).and_then(|v| v.parse().ok()) {
            headers.insert(key, value);
        }
    }
    if let Some(correlation) = current_correlation() {
        for (key, value) in correlation.headers() {
            if let Ok(value) = http::HeaderValue::from_str(value) {
                headers.insert(key, value);
            }
        }
    }
}
pub fn attribute(key: &'static str, value: String) {
    Context::current()
        .span()
        .set_attribute(KeyValue::new(key, bounded_attribute(value)));
}

/// Record an Environment identity on the current span. The bare `instance_id`
/// name mirrors the core-flow-tracing contract; `instance.id` is kept as the
/// ingress/relay compatibility alias and `environment.id` as the component
/// alias. An empty target writes none of them.
pub fn environment_identity(instance_id: &str) {
    let instance_id = instance_id.trim();
    if instance_id.is_empty() {
        return;
    }
    attribute(crate::semconv::INSTANCE_ID, instance_id.to_owned());
    attribute("instance.id", instance_id.to_owned());
    attribute(crate::semconv::ENVIRONMENT_ID, instance_id.to_owned());
}

pub fn error() {
    error_with("operation failed");
}

/// Mark the current span as failed with a bounded description.
pub fn error_with(message: impl Into<String>) {
    Context::current()
        .span()
        .set_status(Status::error(bounded_attribute(message.into())));
}

/// Mark the current span as failed and record a bounded `exception` event.
pub fn record_error(kind: &'static str, message: impl Into<String>) {
    let message = bounded_attribute(message.into());
    let context = Context::current();
    let span = context.span();
    span.set_status(Status::error(message.clone()));
    span.add_event(
        "exception",
        vec![
            KeyValue::new("exception.type", kind.to_owned()),
            KeyValue::new("exception.message", message),
        ],
    );
}

/// End the span currently attached to this task. Used when a span covers only
/// an establishment phase and the remaining work runs outside it.
pub fn end_current() {
    Context::current().span().end();
}

pub struct TraceGuard(SdkTracerProvider);
impl Drop for TraceGuard {
    fn drop(&mut self) {
        if self
            .0
            .shutdown_with_timeout(Duration::from_secs(3))
            .is_err()
        {
            tracing::warn!("trace shutdown incomplete");
        }
    }
}
fn optional_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn resolved_service_name(service: &str) -> String {
    optional_env("ADX_SERVICE_NAME").unwrap_or_else(|| service.to_owned())
}

fn default_instance_id(service: &str, host: &str, pid: u32, start: &str) -> String {
    format!("{service}-{host}-{pid}-{start}")
}

fn instance_id_from(
    service: &str,
    host: &str,
    override_id: Option<String>,
    start_time: Option<String>,
    pid: u32,
    now_epoch_ns: u128,
) -> String {
    override_id.unwrap_or_else(|| {
        let start = start_time.unwrap_or_else(|| now_epoch_ns.to_string());
        default_instance_id(service, host, pid, &start)
    })
}

fn instance_id_from_lookup(
    service: &str,
    host: &str,
    lookup: impl Fn(&str) -> Option<String>,
    pid: u32,
    now_epoch_ns: u128,
) -> String {
    instance_id_from(
        service,
        host,
        lookup("ADX_SERVICE_INSTANCE_ID"),
        lookup("ADX_SERVICE_START_TIME"),
        pid,
        now_epoch_ns,
    )
}

fn resolved_instance_id(service: &str, host: &str) -> String {
    let now_epoch_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    instance_id_from_lookup(
        service,
        host,
        optional_env,
        std::process::id(),
        now_epoch_ns,
    )
}

#[derive(Debug, Default)]
struct ResourceIdentity {
    service_version: String,
    deployment_environment: Option<String>,
    host_name: Option<String>,
    k8s_node_name: Option<String>,
    container_id: Option<String>,
    container_name: Option<String>,
    node_id: Option<String>,
    environment: Option<String>,
    pid: u32,
}

impl ResourceIdentity {
    fn from_env() -> Self {
        Self::from_lookup(optional_env)
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let node_id = lookup("ADX_NODE_ID");
        Self {
            service_version: lookup("ADX_SERVICE_VERSION")
                .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned()),
            deployment_environment: lookup("ADX_DEPLOYMENT_ENVIRONMENT")
                .or_else(|| lookup("ADX_ENV")),
            host_name: lookup("ADX_HOST_NAME")
                .or_else(|| lookup("HOSTNAME"))
                .or_else(|| node_id.clone()),
            k8s_node_name: lookup("K8S_NODE_NAME").or_else(|| lookup("KUBERNETES_NODE_NAME")),
            container_id: lookup("ADX_CONTAINER_ID").or_else(|| lookup("CONTAINER_ID")),
            container_name: lookup("ADX_CONTAINER_NAME").or_else(|| lookup("CONTAINER_NAME")),
            node_id,
            environment: lookup("ADX_ENV"),
            pid: std::process::id(),
        }
    }
}

const SERVICE_NAMESPACE: &str = "agentos-adx";

fn resource_attributes(
    service: &str,
    instance: &str,
    identity: &ResourceIdentity,
) -> Vec<KeyValue> {
    let mut attributes = vec![
        KeyValue::new("service.name", service.to_owned()),
        KeyValue::new("service.instance.id", instance.to_owned()),
        KeyValue::new("service.namespace", SERVICE_NAMESPACE),
        KeyValue::new("service.version", identity.service_version.clone()),
        KeyValue::new("process.pid", i64::from(identity.pid)),
    ];
    if let Some(node) = identity.node_id.as_deref() {
        attributes.push(KeyValue::new("node.id", node.to_owned()));
    }
    if let Some(environment) = identity.environment.as_deref() {
        attributes.push(KeyValue::new("adx_env", environment.to_owned()));
    }
    if let Some(environment) = identity.deployment_environment.as_deref() {
        attributes.push(KeyValue::new(
            "deployment.environment.name",
            environment.to_owned(),
        ));
    }
    if let Some(host) = identity.host_name.as_deref() {
        attributes.push(KeyValue::new("host.name", host.to_owned()));
    }
    if let Some(node) = identity.k8s_node_name.as_deref() {
        attributes.push(KeyValue::new("k8s.node.name", node.to_owned()));
    }
    if let Some(container) = identity.container_id.as_deref() {
        attributes.push(KeyValue::new("container.id", container.to_owned()));
    }
    if let Some(container) = identity.container_name.as_deref() {
        attributes.push(KeyValue::new("container.name", container.to_owned()));
    }
    attributes
}

fn build_resource(service: &str, instance: &str, identity: &ResourceIdentity) -> Resource {
    Resource::builder()
        .with_attributes(resource_attributes(service, instance, identity))
        .build()
}

pub fn init(service: &str) -> Result<TraceGuard, Box<dyn std::error::Error + Send + Sync>> {
    let enabled = match std::env::var("ADX_TRACE_ENABLED")
        .as_deref()
        .unwrap_or("false")
    {
        "true" => true,
        "false" => false,
        _ => return Err("ADX_TRACE_ENABLED must be true or false".into()),
    };
    let ratio: f64 = std::env::var("ADX_TRACE_SAMPLE_RATIO")
        .unwrap_or_else(|_| "1".into())
        .parse()?;
    if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
        return Err("ADX_TRACE_SAMPLE_RATIO must be in [0,1]".into());
    }
    let sampler = if enabled {
        Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(ratio)))
    } else {
        Sampler::AlwaysOff
    };
    let identity = ResourceIdentity::from_env();
    let service_name = resolved_service_name(service);
    let host = identity.host_name.as_deref().unwrap_or("adx");
    let instance_id = resolved_instance_id(service, host);
    let resource = build_resource(&service_name, &instance_id, &identity);
    let mut builder = SdkTracerProvider::builder()
        .with_sampler(sampler)
        .with_resource(resource);
    if enabled {
        // The standard SDK batch processor bounds its queue (OTEL_BSP_MAX_QUEUE_SIZE).
        // Exporter runs on its worker thread, not on the Instance lifecycle task.
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_timeout(Duration::from_secs(2))
            .build()?;
        builder = builder.with_batch_exporter(CountedExporter(exporter));
    }
    let provider = builder.build();
    global::set_tracer_provider(provider.clone());
    Ok(TraceGuard(provider))
}

static EXPORTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EXPORT_FAILED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[derive(Debug)]
struct CountedExporter(opentelemetry_otlp::SpanExporter);
impl opentelemetry_sdk::trace::SpanExporter for CountedExporter {
    async fn export(
        &self,
        spans: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        let count = spans.len() as u64;
        let result = self.0.export(spans).await;
        if result.is_ok() {
            EXPORTED.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
        } else {
            EXPORT_FAILED.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }
    fn set_resource(&mut self, resource: &Resource) {
        self.0.set_resource(resource);
    }
    fn shutdown_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }
}
pub fn metrics() -> String {
    format!("# TYPE adx_trace_exported_spans_total counter\nadx_trace_exported_spans_total {}\n# TYPE adx_trace_export_failed_spans_total counter\nadx_trace_export_failed_spans_total {}\n",EXPORTED.load(std::sync::atomic::Ordering::Relaxed),EXPORT_FAILED.load(std::sync::atomic::Ordering::Relaxed))
}

/// Bounded HTTP route names shared by the public API and runtime forwarding.
/// Unknown paths and user-selected ports/files are never copied into span names.
pub fn http_route(path: &str) -> &'static str {
    let path = path.split('?').next().unwrap_or(path);
    match path {
        "/healthz" => return "/healthz",
        "/metrics" => return "/metrics",
        "/invoke" => return "/invoke",
        "/commands/watch" => return "/commands/watch",
        "/pty" => return "/pty",
        "/upload" => return "/upload",
        "/upload/status" => return "/upload/status",
        "/upload/commit" => return "/upload/commit",
        "/download" => return "/download",
        "/control/v1/checkpoint" => return "/control/v1/checkpoint",
        "/control/v1/status" => return "/control/v1/status",
        "/api/environment/create" => return "/api/environment/create",
        "/api/environment/v1/environments" => return "/api/environment/v1/environments",
        "/api/environment/v1/snapshots" => return "/api/environment/v1/snapshots",
        "/api/instances" => return "/api/instances",
        "/api/admin/v1/keys" => return "/api/admin/v1/keys",
        "/api/agent" => return "/api/agent",
        "/global-scheduler/resources" => return "/global-scheduler/resources",
        "/global-scheduler/scheduling_queue" => return "/global-scheduler/scheduling_queue",
        "/global-scheduler/node/localschedulingstatus" => {
            return "/global-scheduler/node/localschedulingstatus"
        }
        _ => (),
    }
    if path
        .strip_prefix("/api/environment/v1/snapshots/")
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return "/api/environment/v1/snapshots/{id}";
    }
    if path
        .strip_prefix("/api/admin/v1/keys/")
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
    {
        return "/api/admin/v1/keys/{id}";
    }
    if let Some(rest) = path.strip_prefix("/api/environment/v1/environments/") {
        let (id, action) = rest.split_once('/').unwrap_or((rest, ""));
        if id.is_empty() {
            return "/unmatched";
        }
        return match action {
            "" => "/api/environment/v1/environments/{id}",
            "pause" => "/api/environment/v1/environments/{id}/pause",
            "resume" => "/api/environment/v1/environments/{id}/resume",
            "reload" => "/api/environment/v1/environments/{id}/reload",
            "network" => "/api/environment/v1/environments/{id}/network",
            "snapshots" => "/api/environment/v1/environments/{id}/snapshots",
            _ => "/unmatched",
        };
    }
    if let Some(rest) = path.strip_prefix("/api/environment/") {
        let (id, action) = rest.split_once('/').unwrap_or((rest, ""));
        if id.is_empty() {
            return "/unmatched";
        }
        return match action {
            "" => "/api/environment/{id}",
            "exec/invoke" => "/api/environment/{id}/exec/invoke",
            "exec/commands/watch" => "/api/environment/{id}/exec/commands/watch",
            "exec/pty" => "/api/environment/{id}/exec/pty",
            "exec/upload" => "/api/environment/{id}/exec/upload",
            "exec/upload/status" => "/api/environment/{id}/exec/upload/status",
            "exec/upload/commit" => "/api/environment/{id}/exec/upload/commit",
            "exec/download" => "/api/environment/{id}/exec/download",
            _ => "/unmatched",
        };
    }
    if let Some(rest) = path.strip_prefix("/api/agent/") {
        let (_, action) = rest.split_once('/').unwrap_or((rest, ""));
        return match action {
            "" => "/api/agent/{id}",
            "invoke" => "/api/agent/{id}/invoke",
            "files/upload" => "/api/agent/{id}/files/upload",
            "files/download" => "/api/agent/{id}/files/download",
            "files/list" => "/api/agent/{id}/files/list",
            "files/mkdir" => "/api/agent/{id}/files/mkdir",
            _ => "/unmatched",
        };
    }
    "/unmatched"
}

#[cfg(test)]
mod tests {
    use super::{
        bounded_correlation, build_resource, default_instance_id, instance_id_from,
        instance_id_from_lookup, normalize_traceparent, resource_attributes, RequestCorrelation,
        ResourceIdentity, MAX_CORRELATION_BYTES, PARENT_REQUEST_ID_HEADER, SESSION_ID_HEADER,
    };

    fn env_map<'a>(entries: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |key| {
            entries
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_owned())
        }
    }

    fn assert_child_ran_one_test(output: std::process::Output) {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && (stdout.contains("1 passed") || stderr.contains("1 passed")),
            "isolated test did not run and pass: status={} stdout={stdout} stderr={stderr}",
            output.status
        );
    }

    #[test]
    fn traceparent_flags_are_normalized_to_the_sampled_bit() {
        let trace = "11111111111111111111111111111111";
        let span = "2222222222222222";
        for flags in ["00", "01"] {
            let value = format!("00-{trace}-{span}-{flags}");
            assert_eq!(normalize_traceparent(&value), Some(value));
        }
        for flags in ["03", "05", "07", "09", "ff"] {
            let value = format!("00-{trace}-{span}-{flags}");
            assert_eq!(
                normalize_traceparent(&value),
                Some(format!("00-{trace}-{span}-01"))
            );
        }
        for flags in ["02", "06", "fe"] {
            let value = format!("00-{trace}-{span}-{flags}");
            assert_eq!(
                normalize_traceparent(&value),
                Some(format!("00-{trace}-{span}-00"))
            );
        }
        for malformed in [
            format!("00-{trace}-{span}"),
            format!("00-{trace}-{span}-1"),
            format!("00-{trace}-{span}-001"),
            format!("00-{trace}-{span}-0z"),
            format!("00-{trace}-{span}-01-extra"),
            "00-1-2-03".to_owned(),
            format!("00-{}-{span}-01", "0".repeat(31)),
            format!("00-{}-{span}-01", "1".repeat(33)),
            format!("00-{trace}-{}-01", "2".repeat(15)),
            format!("00-{trace}-{}-01", "2".repeat(17)),
            format!("00-{}-{span}-01", "A".repeat(32)),
            format!("00-{trace}-{}-01", "B".repeat(16)),
            format!("00-{trace}-{span}-0A"),
        ] {
            assert_eq!(
                normalize_traceparent(&malformed),
                None,
                "{malformed} must be rejected"
            );
        }
        assert_eq!(
            normalize_traceparent("not-a-traceparent"),
            Some("not-a-traceparent".to_owned())
        );
        for version in ["0", "01", "02", "ff"] {
            let value = format!("{version}-{trace}-{span}-03");
            assert_eq!(normalize_traceparent(&value), Some(value));
        }
    }

    #[test]
    fn resource_attributes_carry_semantic_identity_and_legacy_aliases() {
        let identity = ResourceIdentity {
            service_version: "1.2.3".into(),
            deployment_environment: Some("staging".into()),
            host_name: Some("host-1".into()),
            k8s_node_name: Some("k8s-node-1".into()),
            container_id: Some("container-1".into()),
            container_name: Some("container-name-1".into()),
            node_id: Some("node-1".into()),
            environment: Some("prod".into()),
            pid: 42,
        };
        let attributes = resource_attributes("ingress", "ingress-42-1700000000", &identity);
        let value = |key: &str| {
            attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == key)
                .map(|attribute| attribute.value.to_string())
        };
        assert_eq!(value("service.name").as_deref(), Some("ingress"));
        assert_eq!(
            value("service.instance.id").as_deref(),
            Some("ingress-42-1700000000")
        );
        assert_eq!(value("service.namespace").as_deref(), Some("agentos-adx"));
        assert_eq!(value("service.version").as_deref(), Some("1.2.3"));
        assert_eq!(value("process.pid").as_deref(), Some("42"));
        assert_eq!(value("node.id").as_deref(), Some("node-1"));
        assert_eq!(value("adx_env").as_deref(), Some("prod"));
        assert_eq!(
            value("deployment.environment.name").as_deref(),
            Some("staging")
        );
        assert_eq!(value("host.name").as_deref(), Some("host-1"));
        assert_eq!(value("k8s.node.name").as_deref(), Some("k8s-node-1"));
        assert_eq!(value("container.id").as_deref(), Some("container-1"));
        assert_eq!(value("container.name").as_deref(), Some("container-name-1"));

        let minimal = resource_attributes(
            "adxlet",
            "adxlet-7-1700000000",
            &ResourceIdentity {
                service_version: "1.2.3".into(),
                pid: 7,
                ..ResourceIdentity::default()
            },
        );
        assert_eq!(minimal.len(), 5);
        assert!(!minimal.iter().any(|attribute| matches!(
            attribute.key.as_str(),
            "node.id"
                | "adx_env"
                | "deployment.environment.name"
                | "host.name"
                | "k8s.node.name"
                | "container.id"
                | "container.name"
        )));
    }

    #[test]
    fn resource_identity_reads_documented_environment_variables() {
        let identity = ResourceIdentity::from_lookup(env_map(&[]));
        assert_eq!(identity.service_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(identity.deployment_environment, None);
        assert_eq!(identity.host_name, None);
        assert_eq!(identity.k8s_node_name, None);
        assert_eq!(identity.container_id, None);
        assert_eq!(identity.container_name, None);
        assert_eq!(identity.node_id, None);
        assert_eq!(identity.environment, None);

        let identity = ResourceIdentity::from_lookup(env_map(&[
            ("ADX_ENV", "staging"),
            ("ADX_NODE_ID", "node-1"),
        ]));
        assert_eq!(identity.deployment_environment.as_deref(), Some("staging"));
        assert_eq!(identity.host_name.as_deref(), Some("node-1"));
        assert_eq!(identity.environment.as_deref(), Some("staging"));
        assert_eq!(identity.node_id.as_deref(), Some("node-1"));

        let identity = ResourceIdentity::from_lookup(env_map(&[
            ("ADX_SERVICE_VERSION", "1.2.3"),
            ("ADX_DEPLOYMENT_ENVIRONMENT", "workbench:verify"),
            ("ADX_ENV", "verify-legacy"),
            ("ADX_HOST_NAME", "host-override"),
            ("HOSTNAME", "host-env"),
            ("ADX_NODE_ID", "node-1"),
            ("K8S_NODE_NAME", "k8s-primary"),
            ("KUBERNETES_NODE_NAME", "k8s-fallback"),
            ("ADX_CONTAINER_ID", "container-primary"),
            ("CONTAINER_ID", "container-fallback"),
            ("ADX_CONTAINER_NAME", "container-name-primary"),
            ("CONTAINER_NAME", "container-name-fallback"),
        ]));
        assert_eq!(identity.service_version, "1.2.3");
        assert_eq!(
            identity.deployment_environment.as_deref(),
            Some("workbench:verify")
        );
        assert_eq!(identity.host_name.as_deref(), Some("host-override"));
        assert_eq!(identity.environment.as_deref(), Some("verify-legacy"));
        assert_eq!(identity.k8s_node_name.as_deref(), Some("k8s-primary"));
        assert_eq!(identity.container_id.as_deref(), Some("container-primary"));
        assert_eq!(
            identity.container_name.as_deref(),
            Some("container-name-primary")
        );

        let identity = ResourceIdentity::from_lookup(env_map(&[
            ("HOSTNAME", "host-env"),
            ("KUBERNETES_NODE_NAME", "k8s-fallback"),
            ("CONTAINER_ID", "container-fallback"),
            ("CONTAINER_NAME", "container-name-fallback"),
        ]));
        assert_eq!(identity.host_name.as_deref(), Some("host-env"));
        assert_eq!(identity.k8s_node_name.as_deref(), Some("k8s-fallback"));
        assert_eq!(identity.container_id.as_deref(), Some("container-fallback"));
        assert_eq!(
            identity.container_name.as_deref(),
            Some("container-name-fallback")
        );
    }

    #[test]
    fn resource_uses_sdk_detectors_for_telemetry_identity() {
        const ISOLATED: &str = "ADX_RESOURCE_DETECTOR_CHILD";
        if std::env::var_os(ISOLATED).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "trace::tests::resource_uses_sdk_detectors_for_telemetry_identity",
                    "--exact",
                    "--nocapture",
                ])
                .env(ISOLATED, "1")
                .env(
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "service.name=env-name,service.namespace=env-ns,custom.key=env-custom",
                )
                .env_remove("OTEL_SERVICE_NAME")
                .output()
                .unwrap();
            assert_child_ran_one_test(output);
            return;
        }
        let identity = ResourceIdentity {
            service_version: "1.2.3".into(),
            pid: 42,
            ..ResourceIdentity::default()
        };
        let resource = build_resource("ingress", "ingress-42-1700000000", &identity);
        let value = |key: &'static str| {
            resource
                .get(&opentelemetry::Key::new(key))
                .map(|value| value.to_string())
        };
        assert_eq!(value("service.name").as_deref(), Some("ingress"));
        assert_eq!(value("service.namespace").as_deref(), Some("agentos-adx"));
        assert_eq!(value("custom.key").as_deref(), Some("env-custom"));
        assert_eq!(
            value("telemetry.sdk.name").as_deref(),
            Some("opentelemetry")
        );
        assert_eq!(value("telemetry.sdk.language").as_deref(), Some("rust"));
        assert!(value("telemetry.sdk.version").is_some_and(|version| !version.is_empty()));
    }

    #[test]
    fn instance_id_resolution_honors_override_start_time_and_clock() {
        const NOW_NS: u128 = 1_700_000_000_000_000_000;
        assert_eq!(
            instance_id_from("adxlet", "node-1", None, None, 42, NOW_NS),
            "adxlet-node-1-42-1700000000000000000"
        );
        assert_eq!(
            instance_id_from("adxlet", "node-1", None, Some("1234".into()), 42, NOW_NS),
            "adxlet-node-1-42-1234"
        );
        assert_eq!(
            instance_id_from(
                "adxlet",
                "node-1",
                Some("explicit".into()),
                Some("1234".into()),
                42,
                NOW_NS
            ),
            "explicit"
        );
        assert_eq!(
            default_instance_id("adxlet", "node-1", 42, "1700000000"),
            "adxlet-node-1-42-1700000000"
        );
    }

    #[test]
    fn host_deployment_instance_id_uses_node_host_without_hostname_env() {
        let lookup = env_map(&[("ADX_NODE_ID", "node-10-0-0-2")]);
        let identity = ResourceIdentity::from_lookup(&lookup);
        assert_eq!(identity.host_name.as_deref(), Some("node-10-0-0-2"));
        assert_eq!(identity.node_id.as_deref(), Some("node-10-0-0-2"));
        let host = identity.host_name.as_deref().unwrap();
        assert_eq!(
            instance_id_from_lookup(
                "adx-coordinator",
                host,
                &lookup,
                1234,
                1_700_000_000_000_000_000
            ),
            "adx-coordinator-node-10-0-0-2-1234-1700000000000000000"
        );
    }

    #[test]
    fn request_correlation_validates_bounded_headers_and_metadata() {
        let mut headers = http::HeaderMap::new();
        assert!(RequestCorrelation::from_headers(&headers).is_empty());
        headers.insert(PARENT_REQUEST_ID_HEADER, " gw-parent-1 ".parse().unwrap());
        headers.insert(SESSION_ID_HEADER, "session-1".parse().unwrap());
        let correlation = RequestCorrelation::from_headers(&headers);
        assert_eq!(
            correlation.parent_request_id.as_deref(),
            Some("gw-parent-1")
        );
        assert_eq!(correlation.session_id.as_deref(), Some("session-1"));
        assert_eq!(
            correlation.attributes().collect::<Vec<_>>(),
            vec![
                (crate::semconv::PARENT_REQUEST_ID, "gw-parent-1"),
                (crate::semconv::GEN_AI_CONVERSATION_ID, "session-1"),
            ]
        );
        assert_eq!(
            correlation.headers().collect::<Vec<_>>(),
            vec![
                (PARENT_REQUEST_ID_HEADER, "gw-parent-1"),
                (SESSION_ID_HEADER, "session-1"),
            ]
        );

        let long = "a".repeat(MAX_CORRELATION_BYTES + 1);
        let exact = "a".repeat(MAX_CORRELATION_BYTES);
        assert_eq!(bounded_correlation(Some(&long)), None);
        assert_eq!(bounded_correlation(Some(&exact)), Some(exact.clone()));
        for invalid in [
            "",
            "   ",
            "bad value",
            "bad\tvalue",
            "非ASCII",
            "line\nbreak",
        ] {
            assert_eq!(bounded_correlation(Some(invalid)), None, "{invalid:?}");
        }

        let mut headers = http::HeaderMap::new();
        headers.insert(PARENT_REQUEST_ID_HEADER, long.parse().unwrap());
        headers.insert(SESSION_ID_HEADER, "bad value".parse().unwrap());
        assert!(RequestCorrelation::from_headers(&headers).is_empty());

        let mut metadata = tonic::metadata::MetadataMap::new();
        assert!(RequestCorrelation::from_metadata(&metadata).is_empty());
        metadata.insert(PARENT_REQUEST_ID_HEADER, "gw-parent-2".parse().unwrap());
        metadata.insert(SESSION_ID_HEADER, "session-2".parse().unwrap());
        let correlation = RequestCorrelation::from_metadata(&metadata);
        assert_eq!(
            correlation.parent_request_id.as_deref(),
            Some("gw-parent-2")
        );
        assert_eq!(correlation.session_id.as_deref(), Some("session-2"));
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert(PARENT_REQUEST_ID_HEADER, long.parse().unwrap());
        metadata.insert(SESSION_ID_HEADER, "bad value".parse().unwrap());
        assert!(RequestCorrelation::from_metadata(&metadata).is_empty());

        let correlation = RequestCorrelation::from_values(Some(" gw-2 "), Some(""));
        assert_eq!(correlation.parent_request_id.as_deref(), Some("gw-2"));
        assert_eq!(correlation.session_id, None);
    }
}
