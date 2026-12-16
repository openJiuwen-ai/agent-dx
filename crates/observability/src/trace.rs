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
    sync::{atomic::AtomicBool, Arc},
    time::Duration,
};

/// Attribute values are bounded so request bodies or user paths cannot inflate spans.
pub const MAX_ATTRIBUTE_BYTES: usize = 1024;
/// Internal metadata key used to carry the poll telemetry classification across RPCs.
pub const TELEMETRY_KIND_METADATA: &str = "adx-telemetry-kind";
pub const POLL_TELEMETRY_KIND: &str = "poll";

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

/// OTel Rust 0.31 rejects version 00 traceparents whose flags carry bits
/// beyond the W3C sampled bit (for example OTel Python's 0x03). Normalize
/// flags to bit 0 before extraction; malformed headers are left unchanged so
/// the propagator still rejects them.
fn normalize_traceparent(value: &str) -> String {
    let mut fields = value.split('-');
    let (Some(version), Some(trace_id), Some(span_id), Some(flags), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return value.to_owned();
    };
    if flags.len() != 2 || !flags.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return value.to_owned();
    }
    let Ok(flags) = u8::from_str_radix(flags, 16) else {
        return value.to_owned();
    };
    let sampled = flags & 0x01;
    if sampled == flags {
        return value.to_owned();
    }
    format!("{version}-{trace_id}-{span_id}-{sampled:02x}")
}

fn extract_context(parent: Option<&str>, state: Option<&str>) -> Context {
    let mut headers = HashMap::new();
    // Only W3C trace fields; never copy baggage, credentials, URLs or request bodies.
    if let Some(value) = parent.filter(|value| value.len() <= 512) {
        headers.insert("traceparent".into(), normalize_traceparent(value));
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

fn derived_ids(correlation: &str) -> (TraceId, SpanId) {
    let digest = Sha256::digest(correlation.as_bytes());
    let trace_id = TraceId::from_hex(correlation)
        .ok()
        .filter(|trace_id| *trace_id != TraceId::INVALID)
        .unwrap_or_else(|| {
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&digest[..16]);
            TraceId::from_bytes(bytes)
        });
    let mut span_bytes = [0u8; 8];
    span_bytes.copy_from_slice(&digest[16..24]);
    (trace_id, SpanId::from_bytes(span_bytes))
}

fn derived_context(correlation: &str) -> Context {
    let (trace_id, span_id) = derived_ids(correlation);
    // Mark the synthetic parent sampled so ParentBased sampling records the
    // request. A disabled provider still drops it through AlwaysOff.
    Context::new().with_remote_span_context(SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    ))
}

/// Deterministic 32-hex trace id for a caller-supplied correlation id.
pub fn derived_trace_id(correlation: &str) -> String {
    derived_ids(correlation).0.to_string()
}

#[derive(Clone)]
struct PollContext {
    environment_id: Option<String>,
    failed: Arc<AtomicBool>,
}

fn mark_poll_failed(context: &Context) {
    if let Some(poll) = context.get::<PollContext>() {
        poll.failed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

pub struct Trace {
    context: Context,
    poll_annotated: bool,
    poll_finished: bool,
}
impl Trace {
    fn start(name: &'static str, parent: Context, kind: SpanKind) -> Self {
        let inherited_poll = parent.get::<PollContext>().cloned();
        let span = global::tracer("adx")
            .span_builder(name)
            .with_kind(kind)
            .start_with_context(&global::tracer("adx"), &parent);
        let mut context = parent.with_span(span);
        if let Some(poll) = &inherited_poll {
            context = context.with_value(poll.clone());
        }
        let mut trace = Self {
            context,
            poll_annotated: false,
            poll_finished: false,
        };
        if let Some(poll) = inherited_poll {
            trace.write_poll_attributes(poll.environment_id.as_deref());
        }
        trace
    }

    fn write_poll_attributes(&mut self, environment_id: Option<&str>) {
        if self.poll_annotated {
            return;
        }
        self.poll_annotated = true;
        self.attribute("telemetry.kind", "poll".to_owned());
        self.boolean_attribute("telemetry.poll", true);
        self.integer_attribute("poll.attempt", 1);
        if let Some(environment_id) = environment_id.filter(|value| !value.trim().is_empty()) {
            self.attribute("environment.id", environment_id.to_owned());
        }
    }

    fn finish_poll(&mut self) {
        if self.poll_finished {
            return;
        }
        self.poll_finished = true;
        if let Some(poll) = self.context.get::<PollContext>() {
            if poll.failed.load(std::sync::atomic::Ordering::Relaxed) {
                self.boolean_attribute("telemetry.poll.failed", true);
            }
        }
    }
    pub fn remote(name: &'static str, parent: Option<&str>, state: Option<&str>) -> Self {
        Self::start(name, extract_context(parent, state), SpanKind::Server)
    }
    /// Root server span whose trace id is derived from an application
    /// correlation id. Used when the caller only sends X-Trace-Id/X-Request-Id.
    pub fn remote_derived(name: &'static str, correlation: &str) -> Self {
        Self::start(name, derived_context(correlation), SpanKind::Server)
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
    /// HTTP entry span that falls back to a deterministic trace id when only an
    /// application correlation id is available. A valid W3C traceparent wins;
    /// an absent or invalid one falls back to the correlation id.
    pub fn http_with_correlation(
        method: &str,
        route: &'static str,
        parent: Option<&str>,
        state: Option<&str>,
        correlation: Option<&str>,
    ) -> Self {
        let parent = parent.filter(|value| !value.trim().is_empty());
        let correlation = correlation.filter(|value| !value.trim().is_empty());
        let trace = match (valid_extracted_context(parent, state), correlation) {
            (Some(context), _) => Self::start("http.request", context, SpanKind::Server),
            (None, Some(correlation)) => Self::remote_derived("http.request", correlation),
            (None, None) => Self::remote("http.request", None, state),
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
    }
    pub fn child(name: &'static str) -> Self {
        Self::start(name, Context::current(), SpanKind::Internal)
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
    /// Mark a status-poll span so the exporter can drop routine successful
    /// polls while keeping failures and lifecycle spans. Child spans inherit
    /// the classification and any descendant failure through the trace context.
    pub fn mark_poll(&mut self, environment_id: Option<&str>) {
        if self.context.get::<PollContext>().is_some() {
            return;
        }
        let poll = PollContext {
            environment_id: environment_id.map(str::to_owned),
            failed: Arc::new(AtomicBool::new(false)),
        };
        self.context = self.context.clone().with_value(poll);
        self.write_poll_attributes(environment_id);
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
        mark_poll_failed(&self.context);
        self.context
            .span()
            .set_status(Status::error(bounded_attribute(message.into())));
    }
    /// Mark the span as failed and record a bounded `exception` event.
    pub fn record_error(&self, kind: &'static str, message: impl Into<String>) {
        mark_poll_failed(&self.context);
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
    pub fn end(mut self) {
        self.finish_poll();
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
            mark_poll_failed(&self.context);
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
        self.finish_poll();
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
}
/// W3C propagation fields for protocols that carry key/value metadata
/// (WebSocket handshakes, JSON tunnel headers). Empty when no span is active.
pub fn propagation_headers() -> Vec<(String, String)> {
    let mut values = HashMap::new();
    TraceContextPropagator::new().inject_context(&Context::current(), &mut values);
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
}
pub fn attribute(key: &'static str, value: String) {
    Context::current()
        .span()
        .set_attribute(KeyValue::new(key, bounded_attribute(value)));
}

pub fn error() {
    error_with("operation failed");
}

/// Mark the current span as failed with a bounded description.
pub fn error_with(message: impl Into<String>) {
    let context = Context::current();
    mark_poll_failed(&context);
    context
        .span()
        .set_status(Status::error(bounded_attribute(message.into())));
}

/// Mark the current span as failed and record a bounded `exception` event.
pub fn record_error(kind: &'static str, message: impl Into<String>) {
    let message = bounded_attribute(message.into());
    let context = Context::current();
    mark_poll_failed(&context);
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

fn resolved_instance_id() -> String {
    optional_env("ADX_SERVICE_INSTANCE_ID").unwrap_or_else(|| {
        let host = optional_env("HOSTNAME").unwrap_or_else(|| "adx".to_owned());
        format!("{host}-{}", std::process::id())
    })
}

fn validate_trace_endpoint(value: &str) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty()
        || value.len() > 512
        || value
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err("invalid OTLP traces endpoint".into());
    }
    let uri: http::Uri = value
        .parse()
        .map_err(|_| "invalid OTLP traces endpoint".to_owned())?;
    if !matches!(uri.scheme_str(), Some("http") | Some("https")) {
        return Err("OTLP traces endpoint must use http:// or https://".into());
    }
    let Some(authority) = uri.authority() else {
        return Err("OTLP traces endpoint requires a host".into());
    };
    if authority.host().is_empty() || authority.as_str().contains('@') {
        return Err("invalid OTLP traces endpoint authority".into());
    }
    let text = authority.as_str();
    let port = if let Some(rest) = text.strip_prefix('[') {
        let Some((_, after)) = rest.split_once(']') else {
            return Err("invalid OTLP traces endpoint authority".into());
        };
        match after.strip_prefix(':') {
            Some(port) => Some(port),
            None if after.is_empty() => None,
            None => return Err("invalid OTLP traces endpoint authority".into()),
        }
    } else if text.matches(':').count() > 1 {
        return Err("invalid OTLP traces endpoint authority".into());
    } else {
        text.rsplit_once(':').map(|(_, port)| port)
    };
    if let Some(port) = port {
        let port: u16 = port
            .parse()
            .map_err(|_| "invalid OTLP traces endpoint port".to_owned())?;
        if port == 0 {
            return Err("invalid OTLP traces endpoint port".into());
        }
    }
    Ok(value.to_owned())
}

fn resolve_trace_endpoint(
    per_signal: Option<&str>,
    general: Option<&str>,
) -> Result<String, String> {
    if let Some(value) = per_signal.map(str::trim).filter(|value| !value.is_empty()) {
        return validate_trace_endpoint(value);
    }
    if let Some(value) = general.map(str::trim).filter(|value| !value.is_empty()) {
        let validated = validate_trace_endpoint(value)?;
        let uri: http::Uri = validated
            .parse()
            .map_err(|_| "invalid OTLP traces endpoint".to_owned())?;
        let scheme = uri
            .scheme_str()
            .ok_or_else(|| "OTLP traces endpoint requires a scheme".to_owned())?;
        let authority = uri
            .authority()
            .ok_or_else(|| "OTLP traces endpoint requires a host".to_owned())?;
        let path = match uri.path() {
            "" | "/" => "/v1/traces".to_owned(),
            path => format!("{}/v1/traces", path.trim_end_matches('/')),
        };
        let query = uri
            .query()
            .map(|query| format!("?{query}"))
            .unwrap_or_default();
        return validate_trace_endpoint(&format!("{scheme}://{authority}{path}{query}"));
    }
    Err("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT is required when ADX_TRACE_ENABLED=true".into())
}

fn resource_attributes(
    service: &str,
    instance: &str,
    node: Option<&str>,
    environment: Option<&str>,
) -> Vec<(&'static str, String)> {
    let mut attributes = vec![
        ("service.name", service.to_owned()),
        ("service.instance.id", instance.to_owned()),
    ];
    if let Some(node) = node {
        attributes.push(("node.id", node.to_owned()));
    }
    if let Some(environment) = environment {
        attributes.push(("adx_env", environment.to_owned()));
    }
    attributes
}

/// Validated trace configuration and exporter, before any global side effects.
pub(crate) struct PreparedTrace {
    sampler: Sampler,
    resource: Resource,
    exporter: Option<CountedExporter>,
    endpoint: Option<String>,
}

impl PreparedTrace {
    /// Install the tracer provider globally and emit the startup endpoint log.
    /// This step cannot fail and must run after the logging subscriber exists.
    pub fn activate(self) -> TraceGuard {
        let mut builder = SdkTracerProvider::builder()
            .with_sampler(self.sampler)
            .with_resource(self.resource);
        if let Some(exporter) = self.exporter {
            builder = builder.with_batch_exporter(exporter);
        }
        let provider = builder.build();
        global::set_tracer_provider(provider.clone());
        if let Some(endpoint) = self.endpoint {
            tracing::info!(
                endpoint = %endpoint.split('?').next().unwrap_or(&endpoint),
                "OTLP trace export enabled"
            );
        }
        TraceGuard(provider)
    }
}

/// Validate environment configuration and build the OTLP exporter without
/// installing a global provider or logging through an uninitialized subscriber.
pub(crate) fn prepare(
    service: &str,
) -> Result<PreparedTrace, Box<dyn std::error::Error + Send + Sync>> {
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
    let service_name = resolved_service_name(service);
    let instance_id = resolved_instance_id();
    let node_id = optional_env("ADX_NODE_ID");
    let environment = optional_env("ADX_ENV");
    let resource = Resource::builder_empty()
        .with_attributes(
            resource_attributes(
                &service_name,
                &instance_id,
                node_id.as_deref(),
                environment.as_deref(),
            )
            .into_iter()
            .map(|(key, value)| KeyValue::new(key, value)),
        )
        .build();
    let mut endpoint = None;
    let exporter = if enabled {
        let resolved = resolve_trace_endpoint(
            std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
                .ok()
                .as_deref(),
            std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok().as_deref(),
        )?;
        // The standard SDK batch processor bounds its queue (OTEL_BSP_MAX_QUEUE_SIZE).
        // Exporter runs on its worker thread, not on the Instance lifecycle task.
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_endpoint(resolved.clone())
            .with_timeout(Duration::from_secs(2))
            .build()?;
        endpoint = Some(resolved);
        Some(CountedExporter(exporter))
    } else {
        None
    };
    Ok(PreparedTrace {
        sampler,
        resource,
        exporter,
        endpoint,
    })
}

pub fn init(service: &str) -> Result<TraceGuard, Box<dyn std::error::Error + Send + Sync>> {
    Ok(prepare(service)?.activate())
}

static EXPORTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EXPORT_FAILED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn should_filter_poll(
    telemetry_kind: Option<&str>,
    poll: bool,
    failed: bool,
) -> Option<&'static str> {
    (telemetry_kind == Some("poll") && poll && !failed).then_some("poll")
}

fn filtered_kind(span: &opentelemetry_sdk::trace::SpanData) -> Option<&'static str> {
    fn string_attribute<'a>(
        attributes: &'a [KeyValue],
        key: &str,
    ) -> Option<std::borrow::Cow<'a, str>> {
        attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == key)
            .map(|attribute| attribute.value.as_str())
    }
    let poll = span.attributes.iter().any(|attribute| {
        attribute.key.as_str() == "telemetry.poll"
            && matches!(attribute.value, opentelemetry::Value::Bool(true))
    });
    let failed = matches!(span.status, Status::Error { .. })
        || span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "telemetry.poll.failed"
                && matches!(attribute.value, opentelemetry::Value::Bool(true))
        });
    should_filter_poll(
        string_attribute(&span.attributes, "telemetry.kind").as_deref(),
        poll,
        failed,
    )
}

fn retain_exportable_spans(
    spans: Vec<opentelemetry_sdk::trace::SpanData>,
) -> Vec<opentelemetry_sdk::trace::SpanData> {
    use std::collections::{HashMap, HashSet};
    if spans.is_empty() {
        return spans;
    }
    let parents: HashMap<SpanId, SpanId> = spans
        .iter()
        .map(|span| (span.span_context.span_id(), span.parent_span_id))
        .collect();
    // Keep errors and every ancestor needed to avoid orphaned error spans.
    let mut protected = HashSet::new();
    for span in &spans {
        if matches!(span.status, Status::Error { .. }) {
            let mut id = span.span_context.span_id();
            while protected.insert(id) {
                match parents.get(&id).copied() {
                    Some(parent) if parent != SpanId::INVALID && parent != id => id = parent,
                    _ => break,
                }
            }
        }
    }
    let mut dropped = HashSet::new();
    for span in &spans {
        let id = span.span_context.span_id();
        if filtered_kind(span).is_some() && !protected.contains(&id) {
            dropped.insert(id);
        }
    }
    // Drop unmarked descendants of filtered poll spans as one subtree.
    loop {
        let before = dropped.len();
        for span in &spans {
            let id = span.span_context.span_id();
            if dropped.contains(&span.parent_span_id) && !protected.contains(&id) {
                dropped.insert(id);
            }
        }
        if dropped.len() == before {
            break;
        }
    }
    spans
        .into_iter()
        .filter(|span| !dropped.contains(&span.span_context.span_id()))
        .collect()
}

#[derive(Debug)]
struct CountedExporter(opentelemetry_otlp::SpanExporter);
impl opentelemetry_sdk::trace::SpanExporter for CountedExporter {
    async fn export(
        &self,
        spans: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        let kept = retain_exportable_spans(spans);
        if kept.is_empty() {
            return Ok(());
        }
        let count = kept.len() as u64;
        let result = self.0.export(kept).await;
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
        normalize_traceparent, resolve_trace_endpoint, resource_attributes,
        retain_exportable_spans, should_filter_poll, KeyValue, SpanContext, SpanId, SpanKind,
        Status, TraceFlags, TraceId, TraceState,
    };

    #[test]
    fn traceparent_flags_keep_only_the_sampled_bit() {
        let trace = "11111111111111111111111111111111";
        let span = "2222222222222222";
        for (flags, expected) in [
            ("00", "00"),
            ("01", "01"),
            ("02", "00"),
            ("03", "01"),
            ("05", "01"),
            ("07", "01"),
            ("09", "01"),
            ("fe", "00"),
        ] {
            let value = format!("00-{trace}-{span}-{flags}");
            assert_eq!(
                normalize_traceparent(&value),
                format!("00-{trace}-{span}-{expected}")
            );
        }
        for unchanged in [
            format!("00-{trace}-{span}"),
            format!("00-{trace}-{span}-1"),
            format!("00-{trace}-{span}-0z"),
            format!("00-{trace}-{span}-01-extra"),
            "garbage".into(),
        ] {
            assert_eq!(normalize_traceparent(&unchanged), unchanged);
        }
    }

    #[test]
    fn only_routine_successful_poll_spans_are_filtered() {
        assert_eq!(should_filter_poll(Some("poll"), true, false), Some("poll"));
        assert_eq!(should_filter_poll(Some("poll"), true, true), None);
        assert_eq!(should_filter_poll(Some("lifecycle"), true, false), None);
        assert_eq!(should_filter_poll(Some("poll"), false, false), None);
        assert_eq!(should_filter_poll(None, true, false), None);
    }

    fn test_span(
        id: u8,
        parent: u8,
        poll: bool,
        error: bool,
    ) -> opentelemetry_sdk::trace::SpanData {
        let attributes = if poll {
            vec![
                KeyValue::new("telemetry.kind", "poll"),
                KeyValue::new("telemetry.poll", true),
            ]
        } else {
            Vec::new()
        };
        opentelemetry_sdk::trace::SpanData {
            span_context: SpanContext::new(
                TraceId::from_bytes([1; 16]),
                SpanId::from_bytes([id; 8]),
                TraceFlags::SAMPLED,
                false,
                TraceState::default(),
            ),
            parent_span_id: if parent == 0 {
                SpanId::INVALID
            } else {
                SpanId::from_bytes([parent; 8])
            },
            parent_span_is_remote: false,
            span_kind: SpanKind::Internal,
            name: format!("span-{id}").into(),
            start_time: std::time::SystemTime::UNIX_EPOCH,
            end_time: std::time::SystemTime::UNIX_EPOCH,
            attributes,
            dropped_attributes_count: 0,
            events: Default::default(),
            links: Default::default(),
            status: if error {
                Status::error("boom")
            } else {
                Status::Ok
            },
            instrumentation_scope: Default::default(),
        }
    }

    #[test]
    fn poll_filter_drops_unmarked_descendants_without_orphans() {
        let kept = retain_exportable_spans(vec![
            test_span(1, 0, true, false),  // poll entry
            test_span(2, 1, false, false), // unmarked child (e.g. channel)
            test_span(3, 2, false, false), // unmarked grandchild
        ]);
        assert!(kept.is_empty());

        let kept = retain_exportable_spans(vec![
            test_span(1, 0, true, false),
            test_span(2, 1, false, true), // error child must survive with parent
        ]);
        let ids: Vec<_> = kept
            .iter()
            .map(|span| span.span_context.span_id().to_string())
            .collect();
        assert_eq!(ids.len(), 2);
    }

    #[test]
    fn poll_filter_handles_cross_batch_children_and_failed_entries() {
        assert!(retain_exportable_spans(vec![test_span(2, 1, true, false)]).is_empty());
        assert_eq!(
            retain_exportable_spans(vec![test_span(2, 1, true, true)]).len(),
            1
        );
        let mut parent = test_span(1, 0, true, false);
        parent
            .attributes
            .push(KeyValue::new("telemetry.poll.failed", true));
        assert_eq!(retain_exportable_spans(vec![parent]).len(), 1);
    }

    #[test]
    fn trace_endpoint_requires_an_explicit_http_endpoint() {
        assert_eq!(
            resolve_trace_endpoint(Some("http://collector:4318/v1/traces"), None).unwrap(),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            resolve_trace_endpoint(None, Some("http://collector:4318/")).unwrap(),
            "http://collector:4318/v1/traces"
        );
        for (general, expected) in [
            (
                "http://collector:4318/collector?region=dev",
                "http://collector:4318/collector/v1/traces?region=dev",
            ),
            (
                "http://collector:4318?region=dev",
                "http://collector:4318/v1/traces?region=dev",
            ),
            (
                "http://collector:4318/?region=dev",
                "http://collector:4318/v1/traces?region=dev",
            ),
        ] {
            assert_eq!(
                resolve_trace_endpoint(None, Some(general)).unwrap(),
                expected
            );
        }
        assert_eq!(
            resolve_trace_endpoint(Some("http://[::1]:4318/v1/traces"), None).unwrap(),
            "http://[::1]:4318/v1/traces"
        );
        assert_eq!(
            resolve_trace_endpoint(Some("http://[::1]/v1/traces"), None).unwrap(),
            "http://[::1]/v1/traces"
        );
        assert!(resolve_trace_endpoint(None, None).is_err());
        for invalid in [
            "",
            "collector:4318",
            "http://",
            "http://user:pass@collector:4318/v1/traces",
            "http://collector:0/v1/traces",
            "http://127.0.0.1:abc/v1/traces",
            "http://127.0.0.1:65536/v1/traces",
            "http://127.0.0.1:99999/v1/traces",
            "http://127.0.0.1:/v1/traces",
            "https://collector:4318/v1/traces extra",
        ] {
            assert!(
                resolve_trace_endpoint(Some(invalid), None).is_err(),
                "accepted invalid endpoint {invalid:?}"
            );
        }
    }

    #[test]
    fn resource_attributes_carry_service_instance_node_and_environment() {
        let attributes = resource_attributes("ingress", "node-1-42", Some("node-1"), Some("prod"));
        assert!(attributes
            .iter()
            .any(|(key, value)| *key == "service.name" && value == "ingress"));
        assert!(attributes
            .iter()
            .any(|(key, value)| *key == "service.instance.id" && value == "node-1-42"));
        assert!(attributes
            .iter()
            .any(|(key, value)| *key == "node.id" && value == "node-1"));
        assert!(attributes
            .iter()
            .any(|(key, value)| *key == "adx_env" && value == "prod"));

        let minimal = resource_attributes("adxlet", "host-7", None, None);
        assert_eq!(minimal.len(), 2);
    }
}
