//! Node-local egress audit journal (Egress requirement, module M5).
//!
//! Every managed outbound decision lands here before any credential is
//! read ([`AuditSink::append`] is the precondition of dispatch), and its
//! outcome is paired back through the same journal.
//! A failed append must make the caller refuse the managed operation.
//!
//! Records carry identity and classification fields only — never
//! credential material, only the version a provider actually resolved.
//! Denials pair decision and outcome in one record; allows record the
//! decision here and pair their outcome in a second record sharing the
//! operationId. The outcome vocabulary itself belongs to the execution
//! contract ([`crate::egress_outcome`]); this journal only records it.
//! Refusal codes use the shared six-code taxonomy (M1).
//!
//! [`FileJournal`] appends JSONL with a per-record flush and a bounded
//! in-process eventId dedup set: replays answer idempotently without a
//! second line, and a refused operation always finds its decision line
//! on disk. Cross-restart dedup and central shipping are future work;
//! nothing here claims them.
//!
//! The deployment config selects the sinks (node.json
//! `egress.audit_sinks[]`, one entry per sink; "file" is the built-in
//! local kind, "grpc" ships every record to a deployment-owned external
//! collector process — [`crate::egress_audit_grpc`] — and new kinds
//! extend the table at compile time). Multiple entries dual-write
//! through [`SinkSet`] under the same fail-closed append contract;
//! [`assemble_sink`] refuses an empty list and unknown kinds.

use std::collections::{HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use adx_core::access_control::AccessErrorCode;

use crate::egress_outcome::{OperationState, Outcome};

/// Cap of the in-process eventId dedup set; oldest entries evict beyond it.
const DEDUP_CAPACITY: usize = 4096;

/// Fresh audit event identity.
pub fn new_event_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Monitor termination evidence on an outcome record (module M13): the
/// monitor that terminated the connection and the reason code it returned.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Termination {
    pub monitor: String,
    pub reason_code: String,
}

/// Traffic accounting of a monitored connection (module M13): byte counts
/// both directions and the wall-clock duration. Carried only on monitored
/// operations; headers and bodies never enter the audit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Traffic {
    pub request_bytes: u64,
    pub response_bytes: u64,
    pub duration_ms: u64,
}

/// One audit event. Denials pair decision and outcome in this single
/// record; allows record the decision here and pair their outcome in a
/// second record sharing the operationId.
#[derive(Clone, Debug, Serialize)]
pub struct AuditRecord {
    pub event_id: String,
    pub environment_id: String,
    pub operation_id: Option<String>,
    pub timestamp_unix_ms: u64,
    pub access_revision: u64,
    /// `id@version` of the authorizing policy, when known.
    pub policy: Option<String>,
    pub rule_id: Option<String>,
    /// `allow` or `deny:CODE`.
    pub decision: String,
    pub outcome: Option<Outcome>,
    /// `id@version` of the credential binding the rule selected.
    pub credential_binding: Option<String>,
    /// Version the provider actually resolved; never the value.
    pub credential_version: Option<String>,
    /// Termination evidence, present only when a bound monitor terminated
    /// the operation (module M13).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination: Option<Termination>,
    /// Traffic accounting, present only when the operation ran monitored
    /// (module M13).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traffic: Option<Traffic>,
}

impl AuditRecord {
    /// Decision record for one allow.
    #[allow(clippy::too_many_arguments)]
    pub fn allow(
        environment_id: &str,
        operation_id: Option<&str>,
        timestamp_unix_ms: u64,
        access_revision: u64,
        policy: Option<String>,
        rule_id: Option<String>,
        credential_binding: Option<String>,
    ) -> Self {
        Self {
            event_id: new_event_id(),
            environment_id: environment_id.to_string(),
            operation_id: operation_id.map(str::to_string),
            timestamp_unix_ms,
            access_revision,
            policy,
            rule_id,
            decision: "allow".into(),
            outcome: None,
            credential_binding,
            credential_version: None,
            termination: None,
            traffic: None,
        }
    }

    /// Single record for one denial: decision and outcome stay together.
    pub fn deny(
        environment_id: &str,
        operation_id: Option<&str>,
        timestamp_unix_ms: u64,
        access_revision: u64,
        code: AccessErrorCode,
        reason: &str,
    ) -> Self {
        Self {
            event_id: new_event_id(),
            environment_id: environment_id.to_string(),
            operation_id: operation_id.map(str::to_string),
            timestamp_unix_ms,
            access_revision,
            policy: None,
            rule_id: None,
            decision: format!("deny:{}", code.as_str()),
            outcome: Some(Outcome::new(OperationState::Denied, reason)),
            credential_binding: None,
            credential_version: None,
            termination: None,
            traffic: None,
        }
    }

    /// Outcome record paired to a decision record by operationId.
    #[allow(clippy::too_many_arguments)]
    pub fn outcome(
        environment_id: &str,
        operation_id: Option<&str>,
        timestamp_unix_ms: u64,
        access_revision: u64,
        outcome: Outcome,
        credential_version: Option<String>,
        policy: Option<String>,
        rule_id: Option<String>,
        credential_binding: Option<String>,
    ) -> Self {
        Self {
            event_id: new_event_id(),
            environment_id: environment_id.to_string(),
            operation_id: operation_id.map(str::to_string),
            timestamp_unix_ms,
            access_revision,
            policy,
            rule_id,
            decision: "allow".into(),
            outcome: Some(outcome),
            credential_binding,
            credential_version,
            termination: None,
            traffic: None,
        }
    }

    /// Attach monitor evidence (module M13): termination evidence when a
    /// bound monitor terminated the operation, and traffic accounting when
    /// the operation ran monitored. Chained after [`AuditRecord::outcome`].
    pub fn with_monitoring(
        mut self,
        termination: Option<Termination>,
        traffic: Option<Traffic>,
    ) -> Self {
        self.termination = termination;
        self.traffic = traffic;
        self
    }
}

/// Acknowledged append of one record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub event_id: String,
}

/// Append-only audit receiver. A failed append must make the caller
/// refuse the managed operation: no credential read.
pub trait AuditSink: Send + Sync {
    fn append(&self, record: AuditRecord) -> std::io::Result<Receipt>;
}

/// Bounded eventId dedup: replays return their receipt without writing.
#[derive(Default)]
struct Dedup {
    seen: HashSet<String>,
    order: VecDeque<String>,
}

impl Dedup {
    fn observe(&mut self, event_id: &str) -> bool {
        if self.seen.contains(event_id) {
            return false;
        }
        if self.order.len() == DEDUP_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        self.seen.insert(event_id.to_string());
        self.order.push_back(event_id.to_string());
        true
    }
}

/// JSONL file journal with per-record flush and in-process event dedup.
/// Open failure is an assembly-time refusal: a managed node does not
/// start service with an unwritable audit journal. A missing parent
/// directory is not an open failure: a node that starts on an empty
/// working directory has no directories yet, so the journal creates the
/// ones it needs, as the CA distribution does for its own directory.
pub struct FileJournal {
    path: PathBuf,
    inner: Mutex<(BufWriter<File>, Dedup)>,
}

impl FileJournal {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: path.to_path_buf(),
            inner: Mutex::new((BufWriter::new(file), Dedup::default())),
        })
    }

    /// Path of the backing file, for assembly diagnostics.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl AuditSink for FileJournal {
    fn append(&self, record: AuditRecord) -> std::io::Result<Receipt> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !inner.1.observe(&record.event_id) {
            // Idempotent replay: the line already exists.
            return Ok(Receipt {
                event_id: record.event_id,
            });
        }
        let line = serde_json::to_string(&record)
            .map_err(|error| std::io::Error::other(format!("audit record encode: {error}")))?;
        let (writer, _) = &mut *inner;
        writer.write_all(line.as_bytes())?;
        writer.write_all(b"\n")?;
        // Per-record flush: a refused operation must find its decision
        // line on disk, not in a lost buffer.
        writer.flush()?;
        Ok(Receipt {
            event_id: record.event_id,
        })
    }
}

/// One deployment-registered audit sink (node.json
/// `egress.audit_sinks[]`). Multiple entries dual-write: every record
/// lands in every sink.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditSinkConfig {
    /// Sink kind: "file" is the built-in local kind, "grpc" ships every
    /// record to an external collector process; new kinds extend the
    /// built-in table at compile time.
    pub kind: String,
    /// Journal path for the "file" kind.
    #[serde(default)]
    pub path: PathBuf,
    /// gRPC endpoint of the external collector for the "grpc" kind: a
    /// Unix-domain socket path or a `host:port` authority.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Per-export acknowledgment deadline for the "grpc" kind,
    /// 10..30000; default 2000.
    #[serde(default = "default_export_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_export_timeout_ms() -> u64 {
    2_000
}

/// Sink constructor: one table entry per sink kind.
pub type AuditSinkConstructor = fn(&AuditSinkConfig) -> std::io::Result<Arc<dyn AuditSink>>;

fn file_journal_sink(config: &AuditSinkConfig) -> std::io::Result<Arc<dyn AuditSink>> {
    if config.path.as_os_str().is_empty() {
        return Err(std::io::Error::other("file audit sink requires a path"));
    }
    Ok(Arc::new(FileJournal::open(&config.path)?))
}

/// Compile-time built-in sink kinds: the kinds every deployment can
/// reference. Extending the set for a new kind is a compile-time change —
/// implement [`AuditSink`], add a constructor and one entry here.
pub const BUILTIN_SINK_KINDS: &[(&str, AuditSinkConstructor)] = &[
    ("file", file_journal_sink),
    ("grpc", crate::egress_audit_grpc::grpc_journal_sink),
];

/// Dual-write sink set: every record lands in every member, appended in
/// configuration order, and an append failure in any member fails the
/// whole append — the fail-closed contract of one sink applies to the
/// set unchanged.
pub struct SinkSet {
    sinks: Vec<Arc<dyn AuditSink>>,
}

impl AuditSink for SinkSet {
    fn append(&self, record: AuditRecord) -> std::io::Result<Receipt> {
        let mut receipt: Option<Receipt> = None;
        for sink in &self.sinks {
            let acknowledged = sink.append(record.clone())?;
            receipt.get_or_insert(acknowledged);
        }
        match receipt {
            Some(receipt) => Ok(receipt),
            // assemble_sink rejects an empty entry list, so a set always
            // holds at least one member; a receipt from it exists.
            None => Ok(Receipt {
                event_id: record.event_id,
            }),
        }
    }
}

/// Assemble the node's audit sink from the deployment config: one entry
/// per sink, multiple entries dual-write through [`SinkSet`]. An empty
/// list fails closed — a managed node does not start service with
/// nowhere to land its audit records — and an unknown kind fails the
/// same way.
pub fn assemble_sink(configs: &[AuditSinkConfig]) -> std::io::Result<Arc<dyn AuditSink>> {
    if configs.is_empty() {
        return Err(std::io::Error::other(
            "egress audit_sinks is empty: a managed node needs at least one audit sink",
        ));
    }
    let mut sinks: Vec<Arc<dyn AuditSink>> = Vec::with_capacity(configs.len());
    for config in configs {
        let constructor = BUILTIN_SINK_KINDS
            .iter()
            .find(|(kind, _)| *kind == config.kind)
            .map(|(_, constructor)| *constructor)
            .ok_or_else(|| {
                std::io::Error::other(format!("unsupported audit sink kind: {}", config.kind))
            })?;
        sinks.push(constructor(config)?);
    }
    if sinks.len() == 1 {
        // One entry: the sink itself, without a set wrapper.
        return Ok(sinks.swap_remove(0));
    }
    Ok(Arc::new(SinkSet { sinks }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_appends_one_line_per_record_and_flushes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let record = AuditRecord::allow(
            "env-1",
            Some("op-1"),
            1_000,
            2,
            Some("code-pr@1".into()),
            Some("create-pr".into()),
            Some("cb-code-pr@1".into()),
        );
        let receipt = journal.append(record).unwrap();
        assert!(!receipt.event_id.is_empty());
        let contents = std::fs::read_to_string(directory.path().join("audit.jsonl")).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 1);
        let decoded: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(decoded["decision"], "allow");
        assert_eq!(decoded["policy"], "code-pr@1");
        assert_eq!(decoded["rule_id"], "create-pr");
        assert_eq!(decoded["credential_binding"], "cb-code-pr@1");
        assert_eq!(decoded["environment_id"], "env-1");
        assert_eq!(decoded["operation_id"], "op-1");
        assert_eq!(decoded["access_revision"], 2);
        assert!(decoded["outcome"].is_null());
    }

    #[test]
    fn journal_opens_in_a_parent_directory_that_does_not_exist_yet() {
        // A node that starts on an empty working directory (a freshly created
        // pod) has no directories yet: the journal brings its own directory
        // into being instead of failing the assembly.
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("egress").join("audit.jsonl");
        assert!(!path.parent().unwrap().exists());
        let journal = FileJournal::open(&path).unwrap();
        journal
            .append(AuditRecord::allow(
                "env-1", None, 1_000, 1, None, None, None,
            ))
            .unwrap();
        assert!(path.is_file());
        assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 1);
    }

    #[test]
    fn journal_refuses_a_parent_directory_that_cannot_be_created() {
        // A file in the way of the journal's directory is reported as such
        // and keeps its contents: the assembly fails.
        let directory = tempfile::tempdir().expect("tempdir");
        let obstacle = directory.path().join("egress");
        std::fs::write(&obstacle, b"not a directory").unwrap();
        let error = match FileJournal::open(obstacle.join("audit.jsonl")) {
            Err(error) => error,
            Ok(_) => panic!("a journal behind a file must not open"),
        };
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&obstacle).unwrap(), b"not a directory");
    }

    #[test]
    fn replayed_event_ids_write_no_second_line() {
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let record = AuditRecord::deny(
            "env-1",
            Some("op-2"),
            1_000,
            2,
            AccessErrorCode::NotReady,
            "deactivated lease",
        );
        let receipt = journal.append(record.clone()).unwrap();
        // The runtime replays the same record; the dedup key is the eventId
        // it carries, not a fresh identity.
        let replay = journal.append(record).unwrap();
        assert_eq!(receipt.event_id, replay.event_id);
        let contents = std::fs::read_to_string(directory.path().join("audit.jsonl")).unwrap();
        assert_eq!(contents.lines().count(), 1);
    }

    #[test]
    fn denial_records_carry_the_code_and_sanitized_outcome() {
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        journal
            .append(AuditRecord::deny(
                "env-1",
                None,
                1_000,
                0,
                AccessErrorCode::PermissionDenied,
                "no http rule\nauthorizes this",
            ))
            .unwrap();
        let contents = std::fs::read_to_string(directory.path().join("audit.jsonl")).unwrap();
        let decoded: serde_json::Value =
            serde_json::from_str(contents.lines().next().unwrap()).unwrap();
        assert_eq!(decoded["decision"], "deny:PERMISSION_DENIED");
        assert_eq!(decoded["outcome"]["state"], "denied");
        // The sanitizer drops non-printable characters outright, mirroring
        // the receipt rules; it never inserts replacements.
        assert_eq!(decoded["outcome"]["detail"], "no http ruleauthorizes this");
    }

    #[test]
    fn denials_use_the_shared_error_taxonomy() {
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        for code in [
            AccessErrorCode::NotReady,
            AccessErrorCode::Unsupported,
            AccessErrorCode::CredentialUnavailable,
        ] {
            journal
                .append(AuditRecord::deny("env-1", None, 1_000, 0, code, "r"))
                .unwrap();
        }
        let contents = std::fs::read_to_string(directory.path().join("audit.jsonl")).unwrap();
        let decisions: Vec<String> = contents
            .lines()
            .map(|line| {
                let decoded: serde_json::Value = serde_json::from_str(line).unwrap();
                decoded["decision"].as_str().unwrap().to_string()
            })
            .collect();
        assert_eq!(
            decisions,
            vec![
                "deny:NOT_READY".to_string(),
                "deny:UNSUPPORTED".to_string(),
                "deny:CREDENTIAL_UNAVAILABLE".to_string()
            ]
        );
    }

    #[test]
    fn outcome_records_pair_by_operation_id_and_never_the_value() {
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        journal
            .append(AuditRecord::allow(
                "env-1",
                Some("op-3"),
                1_000,
                2,
                Some("code-pr@1".into()),
                Some("create-pr".into()),
                None,
            ))
            .unwrap();
        journal
            .append(AuditRecord::outcome(
                "env-1",
                Some("op-3"),
                1_001,
                2,
                Outcome::new(OperationState::Responded, "HTTP 201"),
                Some("v9".into()),
                None,
                None,
                None,
            ))
            .unwrap();
        let contents = std::fs::read_to_string(directory.path().join("audit.jsonl")).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2);
        let decision: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        let outcome: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(decision["operation_id"], "op-3");
        assert_eq!(outcome["operation_id"], "op-3");
        assert_ne!(decision["event_id"], outcome["event_id"]);
        assert_eq!(outcome["outcome"]["state"], "responded");
        assert_eq!(outcome["credential_version"], "v9");
        assert!(
            !contents.contains("secret"),
            "journal must never carry credential material"
        );
    }

    #[test]
    fn dedup_set_is_bounded() {
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        for index in 0..DEDUP_CAPACITY {
            journal
                .append(AuditRecord::allow(
                    "env-1", None, 1_000, 1, None, None, None,
                ))
                .unwrap();
            let seen = journal
                .inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .1
                .seen
                .len();
            assert_eq!(seen, index + 1);
        }
        journal
            .append(AuditRecord::allow(
                "env-1", None, 1_000, 1, None, None, None,
            ))
            .unwrap();
        let seen = journal
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .1
            .seen
            .len();
        assert_eq!(seen, DEDUP_CAPACITY);
    }

    #[test]
    fn open_failure_surfaces_the_io_error() {
        // A directory cannot back an append journal.
        let directory = tempfile::tempdir().expect("tempdir");
        assert!(FileJournal::open(directory.path()).is_err());
    }

    #[test]
    fn audit_sink_configuration_parses_from_deployment_json() {
        let value: Vec<AuditSinkConfig> =
            serde_json::from_str(r#"[{"kind":"file","path":"/var/lib/adx/egress-audit.jsonl"}]"#)
                .unwrap();
        assert_eq!(value.len(), 1);
        assert_eq!(
            value[0].path,
            PathBuf::from("/var/lib/adx/egress-audit.jsonl")
        );
        // The grpc kind parses with its endpoint and default deadline.
        let value: Vec<AuditSinkConfig> =
            serde_json::from_str(r#"[{"kind":"grpc","endpoint":"/run/egress/audit.sock"}]"#)
                .unwrap();
        assert_eq!(value[0].endpoint.as_deref(), Some("/run/egress/audit.sock"));
        assert_eq!(value[0].timeout_ms, 2_000);
        // Unknown fields fail closed.
        assert!(serde_json::from_str::<Vec<AuditSinkConfig>>(
            r#"[{"kind":"file","path":"a","bogus":1}]"#
        )
        .is_err());
    }

    #[test]
    fn assemble_sink_requires_at_least_one_entry() {
        let error = assemble_sink(&[])
            .err()
            .expect("empty sink list fails closed");
        assert!(error.to_string().contains("audit_sinks"), "{error}");
    }

    #[test]
    fn assemble_sink_rejects_unknown_kinds_and_pathless_files() {
        let unknown = AuditSinkConfig {
            kind: "database".into(),
            path: "/tmp/unused".into(),
            endpoint: None,
            timeout_ms: 2_000,
        };
        let error = assemble_sink(&[unknown])
            .err()
            .expect("unknown kind fails closed");
        assert!(error.to_string().contains("database"), "{error}");
        let pathless = AuditSinkConfig {
            kind: "file".into(),
            path: PathBuf::new(),
            endpoint: None,
            timeout_ms: 2_000,
        };
        assert!(assemble_sink(&[pathless]).is_err());
    }

    #[test]
    fn single_file_sink_assembles_and_appends() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("audit.jsonl");
        let configs = [AuditSinkConfig {
            kind: "file".into(),
            path: path.clone(),
            endpoint: None,
            timeout_ms: 2_000,
        }];
        let sink = assemble_sink(&configs).unwrap();
        sink.append(AuditRecord::deny(
            "env-1",
            None,
            1_000,
            0,
            AccessErrorCode::PermissionDenied,
            "no http rule",
        ))
        .unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents.lines().count(), 1);
    }

    #[test]
    fn dual_write_lands_in_every_journal() {
        let left = tempfile::tempdir().expect("tempdir");
        let right = tempfile::tempdir().expect("tempdir");
        let configs = [
            AuditSinkConfig {
                kind: "file".into(),
                path: left.path().join("audit.jsonl"),
                endpoint: None,
                timeout_ms: 2_000,
            },
            AuditSinkConfig {
                kind: "file".into(),
                path: right.path().join("audit.jsonl"),
                endpoint: None,
                timeout_ms: 2_000,
            },
        ];
        let sink = assemble_sink(&configs).unwrap();
        let record = AuditRecord::allow("env-1", Some("op-1"), 1_000, 2, None, None, None);
        let receipt = sink.append(record.clone()).unwrap();
        assert_eq!(receipt.event_id, record.event_id);
        for directory in [left.path(), right.path()] {
            let contents = std::fs::read_to_string(directory.join("audit.jsonl")).unwrap();
            let lines: Vec<&str> = contents.lines().collect();
            assert_eq!(lines.len(), 1);
            let decoded: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
            assert_eq!(decoded["event_id"], record.event_id);
        }
    }

    #[test]
    fn sink_set_fails_closed_when_any_member_fails() {
        struct FailingSink;
        impl AuditSink for FailingSink {
            fn append(&self, _record: AuditRecord) -> std::io::Result<Receipt> {
                Err(std::io::Error::other("sink down"))
            }
        }
        let directory = tempfile::tempdir().expect("tempdir");
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let set = SinkSet {
            sinks: vec![Arc::new(journal), Arc::new(FailingSink)],
        };
        assert!(set
            .append(AuditRecord::allow(
                "env-1", None, 1_000, 1, None, None, None
            ))
            .is_err());
        // The surviving member still recorded the decision line before
        // the failing member refused; fail-closed never means the
        // decision lands nowhere.
        let contents = std::fs::read_to_string(directory.path().join("audit.jsonl")).unwrap();
        assert_eq!(contents.lines().count(), 1);
    }
}
