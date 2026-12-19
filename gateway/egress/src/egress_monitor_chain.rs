//! Runtime traffic monitor chain (Egress requirement, module M13).
//!
//! The chain is the per-connection enforcement slice the forward plane
//! consults: every event (start, request chunk, request end, response
//! head, response chunk, deadline tick) goes to every bound monitor, the
//! connection continues only when all of them answer [`Verdict::Continue`],
//! and the first [`Verdict::Terminate`] wins. Monitors judge only — they
//! never rewrite traffic, rate-shape or buffer whole bodies.
//!
//! Chain assembly resolves each policy binding's monitor name through the
//! node registry ([`MonitorRegistry`]): compile-time built-ins construct
//! their in-process session here, deployment-registered remote monitors
//! construct the gRPC adapter session. Any unresolved name or unparsable
//! configuration fails the assembly, so the caller refuses the connection
//! before it reaches the upstream (fail closed: no unchecked traffic is
//! forwarded).
//!
//! The byte counts monitors see are the original bytes forwarded to the
//! peer (compressed responses count compressed), while token estimation is
//! explicitly approximate: characters divided by a configurable
//! chars-per-token factor, per the design's estimation-first contract.
//! `token_budget_unparsable` fires on text that cannot be decoded at all
//! (invalid UTF-8); structural JSON validation is not part of the
//! estimate. Chunk events carry the arrival time so time-driven judges
//! (rate refill) advance with the data instead of only on timer ticks.

use adx_core::access_control::MonitorBinding;
use adx_core::{Error, Result};

use async_trait::async_trait;

use crate::egress_monitor::{MonitorEntry, MonitorRegistry};
use crate::egress_monitor_grpc::RemoteMonitorSession;

/// Reason codes are 1..64 bytes, start with a lowercase letter and carry
/// only lowercase letters, digits and underscores (module M13). Verdicts
/// with malformed codes are treated as monitor errors by the caller.
pub fn reason_code_is_valid(code: &str) -> bool {
    let mut bytes = code.bytes();
    match bytes.next() {
        Some(first) if first.is_ascii_lowercase() => {}
        _ => return false,
    }
    code.bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        && (1..=64).contains(&code.len())
}

/// Why a monitored connection ended (module M13 EndEvent causes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndCause {
    Completed,
    ClientClosed,
    UpstreamClosed,
    Terminated,
    Error,
}

impl EndCause {
    /// Wire name matching the monitor contract.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::ClientClosed => "client_closed",
            Self::UpstreamClosed => "upstream_closed",
            Self::Terminated => "terminated",
            Self::Error => "error",
        }
    }
}

/// The per-connection verdict of one monitor (module M13 MonitorVerdict).
/// The first Terminate on the chain wins; every Terminate names the
/// monitor that raised it and carries a contract-shaped reason code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Continue,
    Terminate {
        monitor: String,
        reason_code: String,
        detail: String,
    },
}

impl Verdict {
    /// Whether this verdict stops the connection.
    pub fn terminates(&self) -> bool {
        matches!(self, Self::Terminate { .. })
    }

    fn terminate(monitor: &str, reason_code: &str, detail: &str) -> Self {
        Self::Terminate {
            monitor: monitor.into(),
            reason_code: reason_code.into(),
            detail: detail.into(),
        }
    }
}

/// The connection summary every monitor session starts with (module M13
/// StartEvent, minus the per-binding config that only the named monitor
/// consumes). `request_head` is the sandbox's original head — the injected
/// credential never reaches monitors.
#[derive(Clone, Debug)]
pub struct StartSummary {
    pub environment_id: String,
    pub operation_id: String,
    /// `id@version` of the authorizing policy.
    pub policy: String,
    /// Every matched rule that contributed to the authorization.
    pub rule_ids: Vec<String>,
    pub method: String,
    pub host: String,
    pub port: u16,
    pub path: String,
    pub request_head: Vec<u8>,
    pub started_at_unix_ms: u64,
}

/// One in-process monitor session: the per-connection state of one bound
/// built-in monitor. Events arrive in wire order, each carrying the
/// arrival time; [`MonitorSession::poll`] covers time-driven conditions
/// between events. Implementations are pure CPU checks — no IO, no clocks
/// (time arrives as arguments).
#[async_trait]
pub trait MonitorSession: Send {
    /// The connection opened; the request head is the sandbox's original.
    async fn start(&mut self, summary: &StartSummary) -> Verdict;
    /// One request body chunk (raw bytes as read from the sandbox).
    async fn request_chunk(&mut self, chunk: &[u8], now_unix_ms: u64) -> Verdict;
    /// The request framing completed; the response direction follows.
    async fn request_complete(&mut self) -> Verdict;
    /// The upstream response head (original bytes).
    async fn response_head(&mut self, head: &[u8], now_unix_ms: u64) -> Verdict;
    /// One response body chunk (payload after framing removal).
    async fn response_chunk(&mut self, chunk: &[u8], now_unix_ms: u64) -> Verdict;
    /// Time advanced to `now_unix_ms` without new data; deadline-class
    /// conditions are judged here so silent connections still terminate.
    async fn poll(&mut self, now_unix_ms: u64) -> Verdict;
    /// The connection ended; sessions release state, verdicts are final.
    async fn end(&mut self, cause: EndCause);
    /// Whether this monitor needs uncompressed bodies, in which case the
    /// forward loop asks the upstream for identity encoding.
    fn requires_plain_body(&self) -> bool {
        false
    }
    /// Earliest wall-clock deadline this session may terminate on, when
    /// the forward loop should set its read timer.
    fn deadline_unix_ms(&self) -> Option<u64> {
        None
    }
}

/// One chain member: the monitor name (for verdict attribution and audit)
/// plus its session.
struct ChainMember {
    name: String,
    session: Box<dyn MonitorSession>,
}

/// The ordered monitor chain of one connection (module M13 MonitorChain).
/// Events evaluate every member in chain order; the first Terminate wins.
/// A member that errors is treated as a Terminate by the caller — built-in
/// sessions cannot error (their configuration was validated at assembly).
pub struct MonitorChain {
    members: Vec<ChainMember>,
}

impl std::fmt::Debug for MonitorChain {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Sessions are opaque; the monitor names identify the chain.
        formatter
            .debug_struct("MonitorChain")
            .field(
                "monitors",
                &self
                    .members
                    .iter()
                    .map(|m| m.name.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl MonitorChain {
    /// Assemble the chain for one authorization's monitor bindings
    /// (module M13, assembly slice). Every binding resolves through the
    /// node registry; an unresolved name or unparsable built-in
    /// configuration fails the whole chain so the caller can refuse the
    /// connection before touching the upstream.
    pub fn assemble(bindings: &[MonitorBinding], registry: &MonitorRegistry) -> Result<Self> {
        let mut members = Vec::with_capacity(bindings.len());
        for binding in bindings {
            let session: Box<dyn MonitorSession> = match registry.get(&binding.name) {
                Some(MonitorEntry::Builtin) => match binding.name.as_str() {
                    "byte_budget" => Box::new(ByteBudget::from_config(&binding.config)?),
                    "byte_rate" => Box::new(ByteRate::from_config(&binding.config)?),
                    "duration" => Box::new(DurationMonitor::from_config(&binding.config)?),
                    "token_budget" => Box::new(TokenBudget::from_config(&binding.config)?),
                    other => {
                        return Err(Error::Invalid(format!(
                            "built-in monitor {other} is registered but unimplemented"
                        )))
                    }
                },
                Some(MonitorEntry::Remote {
                    endpoint,
                    timeout_ms,
                    plain_body,
                }) => Box::new(RemoteMonitorSession::new(
                    &binding.name,
                    endpoint.clone(),
                    *timeout_ms,
                    *plain_body,
                    binding.config.to_string(),
                )?),
                None => {
                    return Err(Error::Invalid(format!(
                        "monitor is not registered on this node: {}",
                        binding.name
                    )))
                }
            };
            members.push(ChainMember {
                name: binding.name.clone(),
                session,
            });
        }
        Ok(Self { members })
    }

    /// Whether any member needs uncompressed bodies: the forward loop
    /// replaces or appends `Accept-Encoding: identity` on the request head.
    pub fn needs_plain_body(&self) -> bool {
        self.members
            .iter()
            .any(|member| member.session.requires_plain_body())
    }

    /// Earliest deadline among the members, for the forward loop's read
    /// timer.
    pub fn deadline_unix_ms(&self) -> Option<u64> {
        self.members
            .iter()
            .filter_map(|member| member.session.deadline_unix_ms())
            .min()
    }

    /// The connection opened. The first Terminate wins.
    pub async fn start(&mut self, summary: &StartSummary) -> Verdict {
        for member in &mut self.members {
            let verdict = member.session.start(summary).await;
            if verdict.terminates() {
                return verdict;
            }
        }
        Verdict::Continue
    }

    /// One request chunk passed every member.
    pub async fn request_chunk(&mut self, chunk: &[u8], now_unix_ms: u64) -> Verdict {
        for member in &mut self.members {
            let verdict = member.session.request_chunk(chunk, now_unix_ms).await;
            if verdict.terminates() {
                return verdict;
            }
        }
        Verdict::Continue
    }

    /// The request framing completed.
    pub async fn request_complete(&mut self) -> Verdict {
        for member in &mut self.members {
            let verdict = member.session.request_complete().await;
            if verdict.terminates() {
                return verdict;
            }
        }
        Verdict::Continue
    }

    /// The response head arrived.
    pub async fn response_head(&mut self, head: &[u8], now_unix_ms: u64) -> Verdict {
        for member in &mut self.members {
            let verdict = member.session.response_head(head, now_unix_ms).await;
            if verdict.terminates() {
                return verdict;
            }
        }
        Verdict::Continue
    }

    /// One response chunk passed every member.
    pub async fn response_chunk(&mut self, chunk: &[u8], now_unix_ms: u64) -> Verdict {
        for member in &mut self.members {
            let verdict = member.session.response_chunk(chunk, now_unix_ms).await;
            if verdict.terminates() {
                return verdict;
            }
        }
        Verdict::Continue
    }

    /// Time advanced without data; deadline-class members judge here.
    pub async fn poll(&mut self, now_unix_ms: u64) -> Verdict {
        for member in &mut self.members {
            let verdict = member.session.poll(now_unix_ms).await;
            if verdict.terminates() {
                return verdict;
            }
        }
        Verdict::Continue
    }

    /// The connection ended. Sessions release state; no verdict follows.
    pub async fn end(&mut self, cause: EndCause) {
        for member in &mut self.members {
            member.session.end(cause).await;
        }
    }
}

// ===== Built-in monitors (module M13, core C) =====

/// Config parsing shared by every built-in: the binding's JSON object
/// deserialized into the monitor's own configuration shape; a malformed
/// shape is an assembly failure.
fn parse_config<T: serde::de::DeserializeOwned>(
    name: &str,
    config: &serde_json::Value,
) -> Result<T> {
    serde_json::from_value(config.clone())
        .map_err(|error| Error::Invalid(format!("monitor {name} config is invalid: {error}")))
}

/// Cumulative byte budget per direction (module M13 `byte_budget`).
/// Counts the original bytes forwarded to the peer — head plus body;
/// compressed responses count compressed.
struct ByteBudget {
    max_request_bytes: Option<u64>,
    max_response_bytes: Option<u64>,
    request_bytes: u64,
    response_bytes: u64,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ByteBudgetConfig {
    max_request_bytes: Option<u64>,
    max_response_bytes: Option<u64>,
}

impl ByteBudget {
    fn from_config(config: &serde_json::Value) -> Result<Self> {
        let parsed: ByteBudgetConfig = parse_config("byte_budget", config)?;
        Ok(Self {
            max_request_bytes: parsed.max_request_bytes,
            max_response_bytes: parsed.max_response_bytes,
            request_bytes: 0,
            response_bytes: 0,
        })
    }

    fn note_request(&mut self, len: u64) -> Verdict {
        self.request_bytes = self.request_bytes.saturating_add(len);
        match self.max_request_bytes {
            Some(limit) if self.request_bytes > limit => Verdict::terminate(
                "byte_budget",
                "request_bytes_exceeded",
                &format!("request bytes {} exceed {}", self.request_bytes, limit),
            ),
            _ => Verdict::Continue,
        }
    }

    fn note_response(&mut self, len: u64) -> Verdict {
        self.response_bytes = self.response_bytes.saturating_add(len);
        match self.max_response_bytes {
            Some(limit) if self.response_bytes > limit => Verdict::terminate(
                "byte_budget",
                "response_bytes_exceeded",
                &format!("response bytes {} exceed {}", self.response_bytes, limit),
            ),
            _ => Verdict::Continue,
        }
    }
}

#[async_trait]
impl MonitorSession for ByteBudget {
    async fn start(&mut self, summary: &StartSummary) -> Verdict {
        self.note_request(summary.request_head.len() as u64)
    }

    async fn request_chunk(&mut self, chunk: &[u8], _now_unix_ms: u64) -> Verdict {
        self.note_request(chunk.len() as u64)
    }

    async fn request_complete(&mut self) -> Verdict {
        Verdict::Continue
    }

    async fn response_head(&mut self, head: &[u8], _now_unix_ms: u64) -> Verdict {
        self.note_response(head.len() as u64)
    }

    async fn response_chunk(&mut self, chunk: &[u8], _now_unix_ms: u64) -> Verdict {
        self.note_response(chunk.len() as u64)
    }

    async fn poll(&mut self, _now_unix_ms: u64) -> Verdict {
        Verdict::Continue
    }

    async fn end(&mut self, _cause: EndCause) {}
}

/// Token-bucket rate judge per direction (module M13 `byte_rate`). The
/// bucket holds at most `burst` bytes and refills at
/// `max_bytes_per_sec`; an arrival with fewer tokens than its size
/// terminates the connection. Judgment only — no shaping.
struct ByteRate {
    max_bytes_per_sec: u64,
    burst: u64,
    counts_request: bool,
    counts_response: bool,
    tokens: u64,
    last_refill_unix_ms: u64,
    initialized: bool,
}

#[derive(serde::Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum RateDirection {
    Request,
    Response,
    Both,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ByteRateConfig {
    max_bytes_per_sec: u64,
    burst: u64,
    #[serde(default = "default_rate_direction")]
    direction: RateDirection,
}

fn default_rate_direction() -> RateDirection {
    RateDirection::Response
}

impl ByteRate {
    fn from_config(config: &serde_json::Value) -> Result<Self> {
        let parsed: ByteRateConfig = parse_config("byte_rate", config)?;
        if parsed.max_bytes_per_sec == 0 {
            return Err(Error::Invalid(
                "monitor byte_rate config is invalid: max_bytes_per_sec must be 1 or greater"
                    .into(),
            ));
        }
        if parsed.burst == 0 {
            return Err(Error::Invalid(
                "monitor byte_rate config is invalid: burst must be 1 or greater".into(),
            ));
        }
        Ok(Self {
            max_bytes_per_sec: parsed.max_bytes_per_sec,
            burst: parsed.burst,
            counts_request: matches!(
                parsed.direction,
                RateDirection::Request | RateDirection::Both
            ),
            counts_response: matches!(
                parsed.direction,
                RateDirection::Response | RateDirection::Both
            ),
            tokens: parsed.burst,
            last_refill_unix_ms: 0,
            initialized: false,
        })
    }

    /// Refill by the time elapsed since the last refill, capped at burst.
    fn refill(&mut self, now_unix_ms: u64) {
        if !self.initialized {
            self.last_refill_unix_ms = now_unix_ms;
            self.initialized = true;
            return;
        }
        let elapsed = now_unix_ms.saturating_sub(self.last_refill_unix_ms);
        let refill = elapsed.saturating_mul(self.max_bytes_per_sec) / 1000;
        self.tokens = self.tokens.saturating_add(refill).min(self.burst);
        self.last_refill_unix_ms = now_unix_ms;
    }

    /// One arrival of `len` bytes on the counted side: refill first, then
    /// require the tokens.
    fn arrive(&mut self, len: u64, now_unix_ms: u64, counted: bool, side: &str) -> Verdict {
        if !counted {
            return Verdict::Continue;
        }
        self.refill(now_unix_ms);
        if self.tokens < len {
            return Verdict::terminate(
                "byte_rate",
                "byte_rate_exceeded",
                &format!(
                    "{side} of {len} bytes exceeds the {}-byte token budget",
                    self.tokens
                ),
            );
        }
        self.tokens -= len;
        Verdict::Continue
    }
}

#[async_trait]
impl MonitorSession for ByteRate {
    async fn start(&mut self, summary: &StartSummary) -> Verdict {
        let len = summary.request_head.len() as u64;
        let counted = self.counts_request;
        self.arrive(len, summary.started_at_unix_ms, counted, "request head")
    }

    async fn request_chunk(&mut self, chunk: &[u8], now_unix_ms: u64) -> Verdict {
        let len = chunk.len() as u64;
        let counted = self.counts_request;
        self.arrive(len, now_unix_ms, counted, "request chunk")
    }

    async fn request_complete(&mut self) -> Verdict {
        Verdict::Continue
    }

    async fn response_head(&mut self, head: &[u8], now_unix_ms: u64) -> Verdict {
        let len = head.len() as u64;
        let counted = self.counts_response;
        self.arrive(len, now_unix_ms, counted, "response head")
    }

    async fn response_chunk(&mut self, chunk: &[u8], now_unix_ms: u64) -> Verdict {
        let len = chunk.len() as u64;
        let counted = self.counts_response;
        self.arrive(len, now_unix_ms, counted, "response chunk")
    }

    async fn poll(&mut self, now_unix_ms: u64) -> Verdict {
        // Refill only: rate judgments fire on arrivals, never on silence.
        self.refill(now_unix_ms);
        Verdict::Continue
    }

    async fn end(&mut self, _cause: EndCause) {}
}

/// Wall-clock duration ceiling from session start (module M13 `duration`).
/// Judged by the deadline, not by data arrival — silent connections
/// terminate at the deadline too.
struct DurationMonitor {
    max_millis: u64,
    deadline_unix_ms: u64,
    initialized: bool,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DurationConfig {
    max_millis: u64,
}

impl DurationMonitor {
    fn from_config(config: &serde_json::Value) -> Result<Self> {
        let parsed: DurationConfig = parse_config("duration", config)?;
        if parsed.max_millis == 0 {
            return Err(Error::Invalid(
                "monitor duration config is invalid: max_millis must be 1 or greater".into(),
            ));
        }
        Ok(Self {
            max_millis: parsed.max_millis,
            deadline_unix_ms: 0,
            initialized: false,
        })
    }

    fn check(&self, now_unix_ms: u64) -> Verdict {
        if self.initialized && now_unix_ms >= self.deadline_unix_ms {
            return Verdict::terminate(
                "duration",
                "duration_exceeded",
                &format!("connection outlived its {} ms budget", self.max_millis),
            );
        }
        Verdict::Continue
    }
}

#[async_trait]
impl MonitorSession for DurationMonitor {
    async fn start(&mut self, summary: &StartSummary) -> Verdict {
        self.deadline_unix_ms = summary.started_at_unix_ms.saturating_add(self.max_millis);
        self.initialized = true;
        self.check(summary.started_at_unix_ms)
    }

    async fn request_chunk(&mut self, _chunk: &[u8], now_unix_ms: u64) -> Verdict {
        self.check(now_unix_ms)
    }

    async fn request_complete(&mut self) -> Verdict {
        Verdict::Continue
    }

    async fn response_head(&mut self, _head: &[u8], now_unix_ms: u64) -> Verdict {
        self.check(now_unix_ms)
    }

    async fn response_chunk(&mut self, _chunk: &[u8], now_unix_ms: u64) -> Verdict {
        self.check(now_unix_ms)
    }

    async fn poll(&mut self, now_unix_ms: u64) -> Verdict {
        self.check(now_unix_ms)
    }

    async fn end(&mut self, _cause: EndCause) {}

    fn deadline_unix_ms(&self) -> Option<u64> {
        self.initialized.then_some(self.deadline_unix_ms)
    }
}

/// Token budget estimated from text volume (module M13 `token_budget`).
/// Estimation is approximate by design: characters divided by
/// `chars_per_token`, request and response combined. Requests estimate as
/// JSON text; responses as SSE `data` payloads (when the response head
/// says `text/event-stream`) or plain text otherwise. Requires
/// uncompressed bodies, so the forward loop asks for identity encoding.
struct TokenBudget {
    max_tokens: u64,
    chars_per_token: f64,
    unparsable_terminates: bool,
    request_chars: u64,
    response_chars: u64,
    /// SSE mode: only `data:` payload characters count.
    sse_response: bool,
    /// Partial line carried between response chunks.
    line_carry: Vec<u8>,
    /// Split multi-byte sequence carried between request chunks.
    utf8_carry: Vec<u8>,
}

#[derive(serde::Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum UnparsablePolicy {
    Terminate,
    Skip,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenBudgetConfig {
    max_tokens: u64,
    #[serde(default = "default_chars_per_token")]
    chars_per_token: f64,
    #[serde(default = "default_unparsable")]
    on_unparsable: UnparsablePolicy,
}

fn default_chars_per_token() -> f64 {
    2.0
}

fn default_unparsable() -> UnparsablePolicy {
    UnparsablePolicy::Terminate
}

impl TokenBudget {
    fn from_config(config: &serde_json::Value) -> Result<Self> {
        let parsed: TokenBudgetConfig = parse_config("token_budget", config)?;
        if parsed.max_tokens == 0 {
            return Err(Error::Invalid(
                "monitor token_budget config is invalid: max_tokens must be 1 or greater".into(),
            ));
        }
        if !parsed.chars_per_token.is_finite() || parsed.chars_per_token <= 0.0 {
            return Err(Error::Invalid(
                "monitor token_budget config is invalid: chars_per_token must be positive".into(),
            ));
        }
        Ok(Self {
            max_tokens: parsed.max_tokens,
            chars_per_token: parsed.chars_per_token,
            unparsable_terminates: matches!(parsed.on_unparsable, UnparsablePolicy::Terminate),
            request_chars: 0,
            response_chars: 0,
            sse_response: false,
            line_carry: Vec::new(),
            utf8_carry: Vec::new(),
        })
    }

    fn unparsable(&self) -> Verdict {
        if self.unparsable_terminates {
            Verdict::terminate(
                "token_budget",
                "token_budget_unparsable",
                "body text could not be decoded",
            )
        } else {
            Verdict::Continue
        }
    }

    /// Request-stage overrun: the request's own estimate crossed the
    /// budget before the request finished.
    fn request_overrun(&self) -> Verdict {
        let estimate = self.request_chars as f64 / self.chars_per_token;
        if estimate > self.max_tokens as f64 {
            Verdict::terminate(
                "token_budget",
                "request_tokens_exceeded",
                &format!(
                    "request estimate {estimate:.1} tokens exceeds {}",
                    self.max_tokens
                ),
            )
        } else {
            Verdict::Continue
        }
    }

    /// Response-stage overrun: request and response combined.
    fn response_overrun(&self) -> Verdict {
        let estimate = (self.request_chars + self.response_chars) as f64 / self.chars_per_token;
        if estimate > self.max_tokens as f64 {
            Verdict::terminate(
                "token_budget",
                "tokens_exceeded",
                &format!(
                    "combined estimate {estimate:.1} tokens exceeds {}",
                    self.max_tokens
                ),
            )
        } else {
            Verdict::Continue
        }
    }

    /// Decode text across chunk boundaries: a trailing partial multi-byte
    /// sequence carries to the next chunk. Returns the decoded prefix of
    /// each side and whether the text is undecodable.
    fn feed_text(carry: &mut Vec<u8>, chunk: &[u8]) -> std::result::Result<String, ()> {
        let mut joined = Vec::with_capacity(carry.len() + chunk.len());
        joined.extend_from_slice(carry);
        joined.extend_from_slice(chunk);
        match std::str::from_utf8(&joined) {
            Ok(text) => {
                carry.clear();
                Ok(text.to_owned())
            }
            Err(error) => match error.error_len() {
                Some(_) => Err(()),
                None => {
                    // A split multi-byte sequence trails the chunk.
                    let valid_up_to = error.valid_up_to();
                    let prefix = std::str::from_utf8(&joined[..valid_up_to]).unwrap_or_default();
                    *carry = joined[valid_up_to..].to_vec();
                    Ok(prefix.to_owned())
                }
            },
        }
    }

    /// Feed one request chunk: validate UTF-8 across chunk boundaries,
    /// count characters of the valid prefix.
    fn feed_request(&mut self, chunk: &[u8]) -> Verdict {
        match Self::feed_text(&mut self.utf8_carry, chunk) {
            Ok(text) => {
                self.request_chars = self
                    .request_chars
                    .saturating_add(text.chars().count() as u64);
                self.request_overrun()
            }
            Err(()) => self.unparsable(),
        }
    }

    /// Feed one response chunk in plain-text mode.
    fn feed_response_plain(&mut self, chunk: &[u8]) -> Verdict {
        match Self::feed_text(&mut self.utf8_carry, chunk) {
            Ok(text) => {
                self.response_chars = self
                    .response_chars
                    .saturating_add(text.chars().count() as u64);
                self.response_overrun()
            }
            Err(()) => self.unparsable(),
        }
    }

    /// Feed one response chunk in SSE mode: complete lines split on LF;
    /// `data:` payload characters count. A line terminated by LF holds
    /// only complete multi-byte sequences (LF never appears inside one),
    /// so per-line decoding is exact.
    fn feed_response_sse(&mut self, chunk: &[u8]) -> Verdict {
        let mut joined = Vec::with_capacity(self.line_carry.len() + chunk.len());
        joined.extend_from_slice(&self.line_carry);
        joined.extend_from_slice(chunk);
        self.line_carry.clear();
        let mut consumed = 0usize;
        while let Some(offset) = joined[consumed..].iter().position(|byte| *byte == b'\n') {
            let line = &joined[consumed..consumed + offset];
            consumed += offset + 1;
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.is_empty() {
                continue;
            }
            let Ok(text) = std::str::from_utf8(line) else {
                return self.unparsable();
            };
            // Only data payloads count toward the estimate.
            if let Some(payload) = text.strip_prefix("data:") {
                let payload = payload.strip_prefix(' ').unwrap_or(payload);
                self.response_chars = self
                    .response_chars
                    .saturating_add(payload.chars().count() as u64);
            }
        }
        self.line_carry = joined[consumed..].to_vec();
        self.response_overrun()
    }

    /// Response head decides the response's estimation mode.
    fn note_response_head(&mut self, head: &[u8]) {
        let head = String::from_utf8_lossy(head).to_ascii_lowercase();
        for line in head.lines() {
            if let Some(value) = line.strip_prefix("content-type:") {
                if value.trim().starts_with("text/event-stream") {
                    self.sse_response = true;
                }
            }
        }
    }
}

#[async_trait]
impl MonitorSession for TokenBudget {
    async fn start(&mut self, _summary: &StartSummary) -> Verdict {
        Verdict::Continue
    }

    async fn request_chunk(&mut self, chunk: &[u8], _now_unix_ms: u64) -> Verdict {
        self.feed_request(chunk)
    }

    async fn request_complete(&mut self) -> Verdict {
        Verdict::Continue
    }

    async fn response_head(&mut self, head: &[u8], _now_unix_ms: u64) -> Verdict {
        self.note_response_head(head);
        Verdict::Continue
    }

    async fn response_chunk(&mut self, chunk: &[u8], _now_unix_ms: u64) -> Verdict {
        if self.sse_response {
            self.feed_response_sse(chunk)
        } else {
            self.feed_response_plain(chunk)
        }
    }

    async fn poll(&mut self, _now_unix_ms: u64) -> Verdict {
        Verdict::Continue
    }

    async fn end(&mut self, _cause: EndCause) {}

    fn requires_plain_body(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding(name: &str, config: &str) -> MonitorBinding {
        MonitorBinding {
            name: name.into(),
            config: serde_json::from_str(config).expect("test config"),
        }
    }

    fn summary() -> StartSummary {
        StartSummary {
            environment_id: "env-1".into(),
            operation_id: "op-1".into(),
            policy: "code-pr@1".into(),
            rule_ids: vec!["create-pr".into()],
            method: "POST".into(),
            host: "code.example.com".into(),
            port: 443,
            path: "/pulls".into(),
            request_head: b"POST /pulls HTTP/1.1\r\nHost: code.example.com\r\n\r\n".to_vec(),
            started_at_unix_ms: 1_000,
        }
    }

    fn registry() -> MonitorRegistry {
        MonitorRegistry::from_config(&[]).expect("registry")
    }

    fn terminated(verdict: &Verdict, monitor: &str, reason_code: &str) -> bool {
        matches!(
            verdict,
            Verdict::Terminate { monitor: name, reason_code: code, .. }
                if name == monitor && code == reason_code
        )
    }

    #[test]
    fn reason_codes_follow_the_contract_shape() {
        for code in [
            "request_bytes_exceeded",
            "duration_exceeded",
            "m",
            &"m".repeat(64),
            "code2_with_underscore",
        ] {
            assert!(reason_code_is_valid(code), "{code}");
        }
        for code in [
            "",
            "Upper",
            "2starts_with_digit",
            "with space",
            "hyphen-code",
            &"m".repeat(65),
            "中文",
        ] {
            assert!(!reason_code_is_valid(code), "{code}");
        }
    }

    #[test]
    fn end_causes_use_the_wire_names() {
        assert_eq!(EndCause::Completed.as_str(), "completed");
        assert_eq!(EndCause::ClientClosed.as_str(), "client_closed");
        assert_eq!(EndCause::UpstreamClosed.as_str(), "upstream_closed");
        assert_eq!(EndCause::Terminated.as_str(), "terminated");
        assert_eq!(EndCause::Error.as_str(), "error");
    }

    #[tokio::test]
    async fn byte_budget_terminates_large_response() {
        let bindings = [binding("byte_budget", r#"{"max_response_bytes": 64}"#)];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        assert_eq!(chain.request_chunk(b"body", 1_000).await, Verdict::Continue);
        let head = b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n";
        assert!(!chain.response_head(head, 1_010).await.terminates());
        // Head (38 bytes) plus body: crossing 64 terminates.
        let verdict = chain.response_chunk(&[b'x'; 32], 1_020).await;
        assert!(terminated(
            &verdict,
            "byte_budget",
            "response_bytes_exceeded"
        ));
        chain.end(EndCause::Terminated).await;
    }

    #[tokio::test]
    async fn byte_budget_terminates_oversized_request() {
        let bindings = [binding("byte_budget", r#"{"max_request_bytes": 8}"#)];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        // The request head alone (47 bytes) exceeds the 8-byte budget, so
        // the connection terminates at start with nothing forwarded.
        let verdict = chain.start(&summary()).await;
        assert!(terminated(
            &verdict,
            "byte_budget",
            "request_bytes_exceeded"
        ));
    }

    #[tokio::test]
    async fn byte_rate_terminates_on_burst_overflow() {
        // Default direction is response: the 19-byte response head fits
        // the 20-token burst, and the body chunk then finds too few
        // tokens (1 left, 10 refilled in 10 ms — 11 < 32) and terminates.
        let bindings = [binding(
            "byte_rate",
            r#"{"max_bytes_per_sec": 1000, "burst": 20}"#,
        )];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        assert_eq!(
            chain.response_head(b"HTTP/1.1 200 OK\r\n\r\n", 1_010).await,
            Verdict::Continue
        );
        let verdict = chain.response_chunk(&[b'x'; 32], 1_020).await;
        assert!(terminated(&verdict, "byte_rate", "byte_rate_exceeded"));
    }

    #[tokio::test]
    async fn byte_rate_refills_and_lets_slow_traffic_through() {
        let bindings = [binding(
            "byte_rate",
            r#"{"max_bytes_per_sec": 1000, "burst": 1024, "direction": "response"}"#,
        )];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        // 512 bytes, then 512 more after a full second refilled the
        // budget: both fit.
        assert_eq!(
            chain.response_chunk(&[b'x'; 512], 1_100).await,
            Verdict::Continue
        );
        assert_eq!(chain.poll(2_100).await, Verdict::Continue);
        assert_eq!(
            chain.response_chunk(&[b'x'; 512], 2_200).await,
            Verdict::Continue
        );
        chain.end(EndCause::Completed).await;
    }

    #[tokio::test]
    async fn byte_rate_counts_the_request_side_when_configured() {
        let bindings = [binding(
            "byte_rate",
            r#"{"max_bytes_per_sec": 1, "burst": 8, "direction": "request"}"#,
        )];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        // The request head alone (47 bytes) exceeds the request-side burst.
        let verdict = chain.start(&summary()).await;
        assert!(terminated(&verdict, "byte_rate", "byte_rate_exceeded"));
    }

    #[tokio::test]
    async fn duration_terminates_idle_connection() {
        let bindings = [binding("duration", r#"{"max_millis": 500}"#)];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        assert_eq!(chain.deadline_unix_ms(), Some(1_500));
        // No data arrives; the deadline tick judges.
        assert_eq!(chain.poll(1_499).await, Verdict::Continue);
        let verdict = chain.poll(1_500).await;
        assert!(terminated(&verdict, "duration", "duration_exceeded"));
        chain.end(EndCause::Terminated).await;
    }

    #[tokio::test]
    async fn token_budget_terminates_oversized_request() {
        let bindings = [binding("token_budget", r#"{"max_tokens": 4}"#)];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert!(chain.needs_plain_body());
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        // 16 characters / 2.0 = 8 tokens > 4: terminates on the first
        // chunk, before anything is forwarded.
        let verdict = chain.request_chunk(br#"{"text":"aaaaaaaa"}"#, 1_000).await;
        assert!(terminated(
            &verdict,
            "token_budget",
            "request_tokens_exceeded"
        ));
    }

    #[tokio::test]
    async fn token_budget_terminates_streaming_response() {
        let bindings = [binding(
            "token_budget",
            r#"{"max_tokens": 8, "chars_per_token": 4.0}"#,
        )];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        assert_eq!(chain.request_chunk(b"{}", 1_000).await, Verdict::Continue);
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n";
        assert_eq!(chain.response_head(head, 1_010).await, Verdict::Continue);
        // SSE data payloads count; frames split across chunks carry over.
        assert_eq!(
            chain.response_chunk(b"data: 12345678\n\n", 1_020).await,
            Verdict::Continue
        );
        let verdict = chain
            .response_chunk(b"data: 1234567890123456789012345\n\n", 1_030)
            .await;
        // 8 + 25 = 33 chars / 4.0 = 8.25 > 8 tokens.
        assert!(terminated(&verdict, "token_budget", "tokens_exceeded"));
    }

    #[tokio::test]
    async fn token_budget_skips_unparsable_when_configured() {
        let bindings = [binding(
            "token_budget",
            r#"{"max_tokens": 100, "on_unparsable": "skip"}"#,
        )];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        // Invalid UTF-8 with the skip policy continues.
        assert_eq!(
            chain.request_chunk(&[0xff, 0xfe], 1_000).await,
            Verdict::Continue
        );

        // Default policy terminates.
        let bindings = [binding("token_budget", r#"{"max_tokens": 100}"#)];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        let verdict = chain.request_chunk(&[0xff, 0xfe], 1_000).await;
        assert!(terminated(
            &verdict,
            "token_budget",
            "token_budget_unparsable"
        ));
    }

    #[tokio::test]
    async fn token_budget_counts_multibyte_chars_once_across_chunk_splits() {
        let bindings = [binding(
            "token_budget",
            r#"{"max_tokens": 2, "chars_per_token": 1.0}"#,
        )];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        // Three-byte CJK characters split across three chunks: each decoded
        // exactly once, and a split sequence carries without counting.
        assert_eq!(
            chain.request_chunk(&[0xe4, 0xb8], 1_000).await,
            Verdict::Continue
        );
        assert_eq!(
            chain.request_chunk(&[0xad, 0xe4, 0xb8], 1_010).await,
            Verdict::Continue
        );
        let verdict = chain.request_chunk(&[0xad, 0xe4, 0xb8, 0xad], 1_020).await;
        // 3 chars / 1.0 = 3 tokens > 2.
        assert!(terminated(
            &verdict,
            "token_budget",
            "request_tokens_exceeded"
        ));
    }

    #[tokio::test]
    async fn chain_first_terminate_wins_and_all_continue_forwards() {
        let bindings = [
            binding("byte_budget", r#"{"max_response_bytes": 4096}"#),
            binding("duration", r#"{"max_millis": 5000}"#),
        ];
        let mut chain = MonitorChain::assemble(&bindings, &registry()).unwrap();
        assert_eq!(chain.start(&summary()).await, Verdict::Continue);
        // start() fixed the duration member's deadline: 1_000 + 5_000.
        assert_eq!(chain.deadline_unix_ms(), Some(6_000));
        assert_eq!(chain.request_chunk(b"body", 1_000).await, Verdict::Continue);
        assert_eq!(chain.request_complete().await, Verdict::Continue);
        assert_eq!(
            chain.response_head(b"HTTP/1.1 200 OK\r\n\r\n", 1_010).await,
            Verdict::Continue
        );
        assert_eq!(
            chain.response_chunk(b"payload", 1_020).await,
            Verdict::Continue
        );
        chain.end(EndCause::Completed).await;
    }

    #[test]
    fn assembly_fails_on_unregistered_names_and_malformed_configs() {
        let registry = registry();
        // Unregistered name.
        let bindings = [binding("ghost-monitor", r#"{}"#)];
        let error = MonitorChain::assemble(&bindings, &registry).unwrap_err();
        assert!(error.to_string().contains("ghost-monitor"), "{error}");

        // Malformed built-in configuration.
        let bindings = [binding("duration", r#"{"max_millis": 0}"#)];
        assert!(MonitorChain::assemble(&bindings, &registry).is_err());
        let bindings = [binding(
            "byte_rate",
            r#"{"max_bytes_per_sec": 0, "burst": 8}"#,
        )];
        assert!(MonitorChain::assemble(&bindings, &registry).is_err());
        let bindings = [binding("token_budget", r#"{"max_tokens": 0}"#)];
        assert!(MonitorChain::assemble(&bindings, &registry).is_err());
        let bindings = [binding("byte_budget", r#"{"unexpected": true}"#)];
        assert!(MonitorChain::assemble(&bindings, &registry).is_err());
        let bindings = [binding("token_budget", r#"{"chars_per_token": 0}"#)];
        assert!(MonitorChain::assemble(&bindings, &registry).is_err());
    }
}
