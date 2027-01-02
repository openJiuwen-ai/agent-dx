//! Remote audit journal gRPC sink (Egress requirement, module M5).
//!
//! The external-process half of the audit extension point (module M14): a
//! deployment-owned collector process serves the `EgressAudit.Export`
//! unary contract on a node-local endpoint, registered per node in the
//! `audit_sinks` of the node's Egress data-plane configuration as kind
//! "grpc". [`RemoteJournal`] is the data-plane-side [`AuditSink`]: every
//! decision and outcome record crosses
//! to the collector as it is produced, and an acknowledged `ExportReceipt`
//! is the append. An unacknowledged export — a connect failure, a
//! transport error, a wait past `timeout_ms`, a collector error — fails
//! the append, which fails the operation closed: exactly the contract of
//! the built-in file journal, carried across the process boundary.
//!
//! The synchronous [`AuditSink::append`] contract forbids running
//! the host's async runtime inside the sink, so the journal owns one
//! dedicated OS thread with its own single-threaded runtime that performs
//! the exports. Appends hand records to that thread over a channel and
//! block for the acknowledgment; the data plane's workers never block on
//! each other's exports.
//!
//! Construction probes the collector (mirroring `FileJournal::open`
//! refusing an unwritable path): a managed node does not start service
//! with an unreachable audit collector. After a failed export the worker
//! marks the channel for rebuild and reconnects while handling the next
//! append, within that append's timeout budget; an export that times out
//! still fails its append even if the collector lands the record
//! afterwards — the acknowledgment is the contract, not the write.
//!
//! Endpoints are node-local and mirror the monitor adapter's shapes: a
//! Unix-domain socket path (optionally `unix://`-prefixed) or a
//! `host:port` authority (optionally `http://`-prefixed), never
//! authenticated in this revision.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use adx_protocol::egress_audit::egress_audit_client::EgressAuditClient;
use adx_protocol::egress_audit::{
    EgressAuditOutcome, EgressAuditRecord, EgressAuditTermination, EgressAuditTraffic,
    ExportReceipt,
};
use adx_transport::endpoint::NodeEndpoint;

use crate::egress_audit::{AuditRecord, AuditSink, Receipt};
use crate::egress_outcome::{OperationState, Outcome};

/// Lower bound for one export's acknowledgment wait, in milliseconds.
pub const MIN_EXPORT_TIMEOUT_MS: u64 = 10;
/// Upper bound for one export's acknowledgment wait, in milliseconds.
pub const MAX_EXPORT_TIMEOUT_MS: u64 = 30_000;

/// How long the startup probe waits for the collector's TCP/UDS connect.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// One queued export: the wire record and the channel the worker answers
/// on. Dropping the reply sender (caller timed out first) just abandons
/// the answer.
struct ExportRequest {
    wire: EgressAuditRecord,
    reply: std::sync::mpsc::Sender<io::Result<Receipt>>,
}

/// The gRPC audit sink: one dedicated export thread, one collector.
pub struct RemoteJournal {
    requests: std::sync::mpsc::Sender<ExportRequest>,
    timeout: Duration,
}

impl std::fmt::Debug for RemoteJournal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The channel state is opaque; the deadline describes the journal.
        formatter
            .debug_struct("RemoteJournal")
            .field("timeout_ms", &self.timeout.as_millis())
            .finish()
    }
}

impl RemoteJournal {
    /// Validate the endpoint, spawn the export thread, and probe the
    /// collector. The probe is the assembly-time refusal: a managed node
    /// does not start service with an unreachable audit collector. No
    /// hosting runtime is involved — the thread runs its own.
    pub fn open(endpoint: &str, timeout_ms: u64) -> io::Result<Self> {
        let endpoint = NodeEndpoint::parse(endpoint).map_err(|_| {
            io::Error::other(
                "grpc audit sink endpoint must be a Unix socket path or a host:port authority",
            )
        })?;
        let (requests, inbox) = std::sync::mpsc::channel::<ExportRequest>();
        let (ready, probe) = std::sync::mpsc::channel::<io::Result<()>>();
        std::thread::Builder::new()
            .name("egress-audit-export".into())
            .spawn(move || export_thread(endpoint, timeout_ms, inbox, ready))
            .map_err(|error| io::Error::other(format!("audit export thread: {error}")))?;
        probe
            .recv_timeout(CONNECT_TIMEOUT + Duration::from_secs(1))
            .map_err(|_| io::Error::other("audit collector startup probe timed out"))??;
        Ok(Self {
            requests,
            timeout: Duration::from_millis(timeout_ms),
        })
    }
}

impl AuditSink for RemoteJournal {
    fn append(&self, record: AuditRecord) -> io::Result<Receipt> {
        let (reply, inbox) = std::sync::mpsc::channel::<io::Result<Receipt>>();
        self.requests
            .send(ExportRequest {
                wire: record_to_wire(&record),
                reply,
            })
            .map_err(|_| io::Error::other("audit export worker is gone"))?;
        // The worker bounds the export at `timeout`; the extra second lets
        // the worker's error message win the race instead of this wait.
        inbox
            .recv_timeout(self.timeout + Duration::from_secs(1))
            .map_err(|_| io::Error::other("audit export timed out"))
            // Flatten: the worker's own error is the append's error.
            .and_then(std::convert::identity)
    }
}

/// The export thread: one single-threaded runtime, one collector channel,
/// one export at a time. Appends serialize here exactly as they serialize
/// on the file journal's mutex.
fn export_thread(
    endpoint: NodeEndpoint,
    timeout_ms: u64,
    inbox: std::sync::mpsc::Receiver<ExportRequest>,
    ready: std::sync::mpsc::Sender<io::Result<()>>,
) {
    let timeout = Duration::from_millis(timeout_ms);
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = ready.send(Err(io::Error::other(format!(
                "audit export runtime: {error}"
            ))));
            return;
        }
    };
    let channel = match runtime.block_on(endpoint.connect(CONNECT_TIMEOUT)) {
        Ok(channel) => channel,
        Err(message) => {
            let _ = ready.send(Err(io::Error::other(format!(
                "audit collector connect failed: {message}"
            ))));
            return;
        }
    };
    // The collector answered the probe; service exports from here.
    let _ = ready.send(Ok(()));
    let mut client = EgressAuditClient::new(channel);
    let mut need_reconnect = false;
    while let Ok(request) = inbox.recv() {
        let ExportRequest { wire, reply } = request;
        let outcome = runtime.block_on(async {
            let result = tokio::time::timeout(timeout, async {
                if need_reconnect {
                    let channel = endpoint.connect(timeout).await.map_err(|message| {
                        io::Error::other(format!("audit collector reconnect failed: {message}"))
                    })?;
                    client = EgressAuditClient::new(channel);
                }
                let response =
                    client
                        .export(tonic::Request::new(wire))
                        .await
                        .map_err(|status| {
                            io::Error::other(format!("audit export failed: {}", status.message()))
                        })?;
                let ExportReceipt { event_id } = response.into_inner();
                Ok(Receipt { event_id })
            })
            .await;
            match result {
                Err(_) => Err(io::Error::other("audit export timed out")),
                Ok(outcome) => outcome,
            }
        });
        need_reconnect = outcome.is_err();
        // The caller may have given up first (its own wait is bounded);
        // a dropped reply just abandons the answer.
        if reply.send(outcome).is_err() {
            continue;
        }
    }
}

/// Convert one journal record to its wire form. Identity and
/// classification fields only — never credential material, only the
/// version a provider actually resolved.
pub fn record_to_wire(record: &AuditRecord) -> EgressAuditRecord {
    EgressAuditRecord {
        event_id: record.event_id.clone(),
        environment_id: record.environment_id.clone(),
        operation_id: record.operation_id.clone(),
        timestamp_unix_ms: record.timestamp_unix_ms,
        access_revision: record.access_revision,
        policy: record.policy.clone(),
        rule_id: record.rule_id.clone(),
        decision: record.decision.clone(),
        outcome: record.outcome.as_ref().map(|outcome| EgressAuditOutcome {
            state: outcome.state.as_str().into(),
            detail: outcome.detail.clone(),
        }),
        credential_binding: record.credential_binding.clone(),
        credential_version: record.credential_version.clone(),
        termination: record
            .termination
            .as_ref()
            .map(|termination| EgressAuditTermination {
                monitor: termination.monitor.clone(),
                reason_code: termination.reason_code.clone(),
            }),
        traffic: record.traffic.as_ref().map(|traffic| EgressAuditTraffic {
            request_bytes: traffic.request_bytes,
            response_bytes: traffic.response_bytes,
            duration_ms: traffic.duration_ms,
        }),
    }
}

/// Convert one wire record back to the journal form. `None` on an unknown
/// outcome state — the collector side refuses to land a record it cannot
/// reconstruct, rather than silently defaulting.
pub fn record_from_wire(wire: &EgressAuditRecord) -> Option<AuditRecord> {
    let outcome = match &wire.outcome {
        Some(outcome) => Some(Outcome::new(
            OperationState::parse(&outcome.state)?,
            outcome.detail.clone(),
        )),
        None => None,
    };
    let termination =
        wire.termination
            .as_ref()
            .map(|termination| crate::egress_audit::Termination {
                monitor: termination.monitor.clone(),
                reason_code: termination.reason_code.clone(),
            });
    let traffic = wire
        .traffic
        .as_ref()
        .map(|traffic| crate::egress_audit::Traffic {
            request_bytes: traffic.request_bytes,
            response_bytes: traffic.response_bytes,
            duration_ms: traffic.duration_ms,
        });
    Some(AuditRecord {
        event_id: wire.event_id.clone(),
        environment_id: wire.environment_id.clone(),
        operation_id: wire.operation_id.clone(),
        timestamp_unix_ms: wire.timestamp_unix_ms,
        access_revision: wire.access_revision,
        policy: wire.policy.clone(),
        rule_id: wire.rule_id.clone(),
        decision: wire.decision.clone(),
        outcome,
        credential_binding: wire.credential_binding.clone(),
        credential_version: wire.credential_version.clone(),
        termination,
        traffic,
    })
}

/// Sink-table constructor for the "grpc" kind (node.json
/// `egress.audit_sinks[]`): validate the endpoint shape and the timeout
/// bounds, then probe the collector on the export thread.
pub(crate) fn grpc_journal_sink(
    config: &crate::egress_audit::AuditSinkConfig,
) -> io::Result<Arc<dyn AuditSink>> {
    let endpoint = config
        .settings
        .get("endpoint")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| io::Error::other("grpc audit sink requires an endpoint"))?;
    let timeout_ms = match config.settings.get("timeout_ms") {
        Some(value) => value.as_u64().ok_or_else(|| {
            io::Error::other("grpc audit sink timeout_ms must be a non-negative integer")
        })?,
        None => 2_000,
    };
    if !(MIN_EXPORT_TIMEOUT_MS..=MAX_EXPORT_TIMEOUT_MS).contains(&timeout_ms) {
        return Err(io::Error::other(format!(
            "grpc audit sink timeout_ms must be {MIN_EXPORT_TIMEOUT_MS}..{MAX_EXPORT_TIMEOUT_MS}"
        )));
    }
    Ok(Arc::new(RemoteJournal::open(endpoint, timeout_ms)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    use adx_protocol::egress_audit::egress_audit_server::{EgressAudit, EgressAuditServer};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status};

    use crate::egress_audit::assemble_sink;

    /// What the test collector answers.
    enum Behavior {
        /// Land every export in this journal.
        Collect(Arc<crate::egress_audit::FileJournal>),
        /// Refuse every export.
        Fail,
        /// Receive but never answer: the sink must time out.
        Silent,
        /// Refuse the first export, then land subsequent ones.
        FailOnce {
            failed: std::sync::atomic::AtomicBool,
            journal: Arc<crate::egress_audit::FileJournal>,
        },
    }

    struct TestCollector {
        behavior: Behavior,
    }

    #[async_trait::async_trait]
    impl EgressAudit for TestCollector {
        async fn export(
            &self,
            request: Request<EgressAuditRecord>,
        ) -> std::result::Result<Response<ExportReceipt>, Status> {
            match &self.behavior {
                Behavior::Collect(journal) => {
                    let record = record_from_wire(&request.into_inner())
                        .ok_or_else(|| Status::invalid_argument("unparsable audit record"))?;
                    let receipt = AuditSink::append(journal.as_ref(), record)
                        .map_err(|error| Status::unavailable(error.to_string()))?;
                    Ok(Response::new(ExportReceipt {
                        event_id: receipt.event_id,
                    }))
                }
                Behavior::Fail => Err(Status::unavailable("collector refuses exports")),
                Behavior::FailOnce { failed, journal } => {
                    if !failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        return Err(Status::unavailable("first export refused"));
                    }
                    let record = record_from_wire(&request.into_inner())
                        .ok_or_else(|| Status::invalid_argument("unparsable audit record"))?;
                    let receipt = AuditSink::append(journal.as_ref(), record)
                        .map_err(|error| Status::unavailable(error.to_string()))?;
                    Ok(Response::new(ExportReceipt {
                        event_id: receipt.event_id,
                    }))
                }
                Behavior::Silent => {
                    std::future::pending::<std::result::Result<Response<ExportReceipt>, Status>>()
                        .await
                }
            }
        }
    }

    /// Spawn the collector as a process-shaped gRPC server on a local TCP
    /// port; returns its endpoint.
    async fn spawn_collector(behavior: Behavior) -> String {
        let service = EgressAuditServer::new(TestCollector { behavior });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        address
    }

    fn grpc_config(endpoint: &str, timeout_ms: u64) -> crate::egress_audit::AuditSinkConfig {
        let mut settings = serde_json::Map::new();
        settings.insert(
            "endpoint".into(),
            serde_json::Value::String(endpoint.into()),
        );
        settings.insert("timeout_ms".into(), serde_json::Value::from(timeout_ms));
        crate::egress_audit::AuditSinkConfig {
            kind: "grpc".into(),
            settings,
        }
    }

    fn allow_record() -> AuditRecord {
        AuditRecord::allow(
            "env-1",
            Some("op-1"),
            1_000,
            2,
            Some("code-pr@1".into()),
            Some("create-pr".into()),
            Some("cb-code-pr@1".into()),
        )
    }

    fn outcome_record() -> AuditRecord {
        AuditRecord::outcome(
            "env-1",
            Some("op-1"),
            1_001,
            2,
            Outcome::new(OperationState::Responded, "HTTP 200"),
            Some("v9".into()),
            Some("code-pr@1".into()),
            Some("create-pr".into()),
            Some("cb-code-pr@1".into()),
        )
        .with_monitoring(
            Some(crate::egress_audit::Termination {
                monitor: "metrics-sidecar".into(),
                reason_code: "big_request".into(),
            }),
            Some(crate::egress_audit::Traffic {
                request_bytes: 64,
                response_bytes: 40,
                duration_ms: 12,
            }),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exports_land_in_the_remote_journal() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Arc::new(
            crate::egress_audit::FileJournal::open(directory.path().join("collector.jsonl"))
                .unwrap(),
        );
        let address = spawn_collector(Behavior::Collect(journal.clone())).await;
        let sink = assemble_sink(&[grpc_config(&address, 2_000)])
            .unwrap()
            .expect("configured sink");

        let decision = allow_record();
        let receipt = sink.append(decision.clone()).unwrap();
        assert_eq!(receipt.event_id, decision.event_id);
        sink.append(outcome_record()).unwrap();

        let contents = std::fs::read_to_string(directory.path().join("collector.jsonl")).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2);
        let decoded: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(decoded["decision"], "allow");
        assert_eq!(decoded["event_id"], decision.event_id);
        let decoded: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(decoded["outcome"]["state"], "responded");
        assert_eq!(decoded["termination"]["monitor"], "metrics-sidecar");
        assert_eq!(decoded["traffic"]["duration_ms"], 12);
    }

    #[tokio::test]
    async fn unreachable_collector_fails_the_assembly() {
        let error = assemble_sink(&[grpc_config("127.0.0.1:1", 2_000)])
            .err()
            .expect("dead endpoint fails the startup probe");
        assert!(
            error.to_string().contains("connect failed"),
            "error: {error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_errors_fail_the_append() {
        let address = spawn_collector(Behavior::Fail).await;
        let sink = assemble_sink(&[grpc_config(&address, 2_000)])
            .unwrap()
            .expect("configured sink");
        let error = sink
            .append(allow_record())
            .expect_err("collector refusal fails the append");
        assert!(
            error.to_string().contains("collector refuses"),
            "error: {error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_export_reconnects_on_the_next_append() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Arc::new(
            crate::egress_audit::FileJournal::open(directory.path().join("collector.jsonl"))
                .unwrap(),
        );
        let address = spawn_collector(Behavior::FailOnce {
            failed: std::sync::atomic::AtomicBool::new(false),
            journal,
        })
        .await;
        let sink = assemble_sink(&[grpc_config(&address, 2_000)])
            .unwrap()
            .expect("configured sink");
        let record = allow_record();
        let error = sink.append(record.clone()).unwrap_err();
        assert!(
            error.to_string().contains("first export refused"),
            "{error}"
        );
        let receipt = sink.append(record.clone()).unwrap();
        assert_eq!(receipt.event_id, record.event_id);
        let contents = std::fs::read_to_string(directory.path().join("collector.jsonl")).unwrap();
        assert_eq!(contents.lines().count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn silent_collector_times_out() {
        let address = spawn_collector(Behavior::Silent).await;
        let sink = assemble_sink(&[grpc_config(&address, 50)])
            .unwrap()
            .expect("configured sink");
        let error = sink
            .append(allow_record())
            .expect_err("no acknowledgment fails the append");
        assert!(error.to_string().contains("timed out"), "error: {error}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dual_write_lands_byte_identical_lines() {
        let directory = tempfile::tempdir().unwrap();
        let local = directory.path().join("local.jsonl");
        let journal = Arc::new(
            crate::egress_audit::FileJournal::open(directory.path().join("remote.jsonl")).unwrap(),
        );
        let address = spawn_collector(Behavior::Collect(journal)).await;
        let mut file_settings = serde_json::Map::new();
        file_settings.insert(
            "path".into(),
            serde_json::Value::String(local.to_string_lossy().into_owned()),
        );
        let configs = [
            crate::egress_audit::AuditSinkConfig {
                kind: "file".into(),
                settings: file_settings,
            },
            grpc_config(&address, 2_000),
        ];
        let sink = assemble_sink(&configs).unwrap().expect("configured sinks");
        sink.append(allow_record()).unwrap();
        sink.append(outcome_record()).unwrap();

        let left = std::fs::read_to_string(&local).unwrap();
        let right = std::fs::read_to_string(directory.path().join("remote.jsonl")).unwrap();
        assert_eq!(left, right, "dual-written journals must be byte-identical");
        assert_eq!(left.lines().count(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unix_endpoints_export_through_the_socket() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("collector.sock");
        let journal = Arc::new(
            crate::egress_audit::FileJournal::open(directory.path().join("collector.jsonl"))
                .unwrap(),
        );
        let service = EgressAuditServer::new(TestCollector {
            behavior: Behavior::Collect(journal),
        });
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
                .await;
        });
        // The bare path form (no unix:// prefix) is the registered form.
        let endpoint = socket.to_string_lossy().into_owned();
        let sink = assemble_sink(&[grpc_config(&endpoint, 2_000)])
            .unwrap()
            .expect("configured sink");
        let decision = allow_record();
        let receipt = sink.append(decision).unwrap();
        assert!(!receipt.event_id.is_empty());
        let contents = std::fs::read_to_string(directory.path().join("collector.jsonl")).unwrap();
        assert_eq!(contents.lines().count(), 1);
    }

    #[test]
    fn wire_outcome_details_are_sanitized_and_bounded() {
        let mut wire = record_to_wire(&outcome_record());
        wire.outcome.as_mut().unwrap().detail = format!("line1\nline2\t{}", "x".repeat(10_000));
        let record = record_from_wire(&wire).expect("valid state");
        let detail = record.outcome.expect("outcome").detail;
        assert!(!detail.contains('\n'));
        assert!(detail.len() <= 256);
        assert!(detail.starts_with("line1line2"));
    }

    #[test]
    fn wire_round_trip_preserves_every_field() {
        let record = outcome_record();
        let round = record_from_wire(&record_to_wire(&record)).expect("round trip");
        assert_eq!(
            serde_json::to_string(&round).unwrap(),
            serde_json::to_string(&record).unwrap()
        );
        // A wire record with an unknown outcome state does not convert.
        let mut wire = record_to_wire(&allow_record());
        wire.outcome = Some(EgressAuditOutcome {
            state: "later".into(),
            detail: "unknown state".into(),
        });
        assert!(record_from_wire(&wire).is_none());
    }

    #[tokio::test]
    async fn grpc_sink_configuration_validates() {
        // Missing endpoint and malformed shapes fail closed.
        let missing = crate::egress_audit::AuditSinkConfig {
            kind: "grpc".into(),
            settings: serde_json::Map::new(),
        };
        let error = assemble_sink(&[missing])
            .err()
            .expect("endpoint is required");
        assert!(error.to_string().contains("endpoint"), "{error}");
        for bad in ["no-port", "tcp://collector:1", "unix:"] {
            let error = assemble_sink(&[grpc_config(bad, 2_000)])
                .err()
                .expect("bad endpoint shape fails");
            assert!(
                error
                    .to_string()
                    .contains("Unix socket path or a host:port"),
                "{bad}: {error}"
            );
        }
        for timeout in [MIN_EXPORT_TIMEOUT_MS - 1, MAX_EXPORT_TIMEOUT_MS + 1] {
            let error = assemble_sink(&[grpc_config("127.0.0.1:1", timeout)])
                .err()
                .expect("timeout bounds fail");
            assert!(error.to_string().contains("timeout_ms"), "{error}");
        }
    }
}
