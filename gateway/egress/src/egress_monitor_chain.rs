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
//! node registry ([`MonitorRegistry`]) and constructs the session through
//! the entry's registered implementation kind
//! session for the registered endpoint. Any unresolved name fails the
//! assembly, so the caller refuses the connection before it reaches the
//! upstream (fail closed: no unchecked traffic is forwarded).

use adx_core::access_control::MonitorBinding;
use adx_core::Result;

use async_trait::async_trait;

use crate::egress_monitor::MonitorRegistry;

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

    #[cfg(test)]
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

/// One monitor session: the per-connection state of one bound monitor.
/// Events arrive in wire order, each carrying the arrival time;
/// [`MonitorSession::poll`] covers time-driven conditions between events.
/// Implementations judge only; the remote adapter maps transport failures
/// to a Terminate verdict.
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
/// A member's terminal verdict is attributed by name; the remote adapter
/// maps transport and contract failures to a Terminate verdict.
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
    /// node registry; an unresolved name fails the whole chain so the
    /// caller can refuse the connection before touching the upstream.
    pub fn assemble(bindings: &[MonitorBinding], registry: &MonitorRegistry) -> Result<Self> {
        let mut members = Vec::with_capacity(bindings.len());
        for binding in bindings {
            let session = registry.session(&binding.name, &binding.config.to_string())?;
            members.push(ChainMember {
                name: binding.name.clone(),
                session,
            });
        }
        Ok(Self { members })
    }

    #[cfg(test)]
    #[allow(dead_code)] // Wired into the request path by the integration change.
    pub(crate) fn from_sessions(sessions: Vec<(&str, Box<dyn MonitorSession>)>) -> Self {
        Self {
            members: sessions
                .into_iter()
                .map(|(name, session)| ChainMember {
                    name: name.to_string(),
                    session,
                })
                .collect(),
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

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

    #[test]
    fn unresolved_monitor_names_fail_the_assembly() {
        let registry = MonitorRegistry::from_config(&[]).expect("registry");
        let bindings = [binding("missing", r#"{"max_request_bytes": 64}"#)];
        assert!(MonitorChain::assemble(&bindings, &registry).is_err());
    }

    #[test]
    fn empty_bindings_assemble_an_empty_chain() {
        let registry = MonitorRegistry::from_config(&[]).expect("registry");
        let chain = MonitorChain::assemble(&[], &registry).unwrap();
        assert!(!chain.needs_plain_body());
        assert_eq!(chain.deadline_unix_ms(), None);
        assert_eq!(format!("{chain:?}"), "MonitorChain { monitors: [] }");
    }

    struct ScriptedSession {
        verdict_on_start: Option<Verdict>,
        events: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl MonitorSession for ScriptedSession {
        async fn start(&mut self, _summary: &StartSummary) -> Verdict {
            self.events.lock().unwrap().push("start");
            self.verdict_on_start.clone().unwrap_or(Verdict::Continue)
        }

        async fn request_chunk(&mut self, _chunk: &[u8], _now_unix_ms: u64) -> Verdict {
            Verdict::Continue
        }

        async fn request_complete(&mut self) -> Verdict {
            Verdict::Continue
        }

        async fn response_head(&mut self, _head: &[u8], _now_unix_ms: u64) -> Verdict {
            Verdict::Continue
        }

        async fn response_chunk(&mut self, _chunk: &[u8], _now_unix_ms: u64) -> Verdict {
            Verdict::Continue
        }

        async fn poll(&mut self, _now_unix_ms: u64) -> Verdict {
            Verdict::Continue
        }

        async fn end(&mut self, _cause: EndCause) {
            self.events.lock().unwrap().push("end");
        }
    }

    #[tokio::test]
    async fn first_terminate_wins_and_end_reaches_every_member() {
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut chain = MonitorChain {
            members: vec![
                ChainMember {
                    name: "allow".into(),
                    session: Box::new(ScriptedSession {
                        verdict_on_start: None,
                        events: events.clone(),
                    }),
                },
                ChainMember {
                    name: "stop".into(),
                    session: Box::new(ScriptedSession {
                        verdict_on_start: Some(Verdict::terminate(
                            "stop",
                            "duration_exceeded",
                            "limit",
                        )),
                        events: events.clone(),
                    }),
                },
                ChainMember {
                    name: "later".into(),
                    session: Box::new(ScriptedSession {
                        verdict_on_start: None,
                        events: events.clone(),
                    }),
                },
            ],
        };
        let verdict = chain.start(&summary()).await;
        assert!(terminated(&verdict, "stop", "duration_exceeded"));
        chain.end(EndCause::Terminated).await;
        assert_eq!(
            *events.lock().unwrap(),
            vec!["start", "start", "end", "end", "end"]
        );
    }
}
