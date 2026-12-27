//! Node-local egress audit contract (Egress requirement, module M5).
//!
//! Every managed outbound decision lands on an [`AuditSink`] before any
//! credential is read ([`AuditSink::append`] is the precondition of
//! dispatch), and its outcome is paired back through the same sink. A
//! failed append must make the caller refuse the managed operation.
//!
//! Records carry identity and classification fields only — never
//! credential material, only the version a provider actually resolved.
//! Denials pair decision and outcome in one record; allows record the
//! decision here and pair their outcome in a second record sharing the
//! operationId. The outcome vocabulary itself belongs to the execution
//! contract ([`crate::egress_outcome`]); this module only records it.
//! Refusal codes use the shared six-code taxonomy (M1).
//!
//! The deployment config selects the sinks (node.json
//! `egress.audit_sinks[]`, one entry per sink). An empty list disables
//! audit: no sink is assembled and no audit work runs. Non-empty lists
//! resolve through [`SinkTable`]; the built-in `file` kind appends JSONL
//! locally, and the built-in `grpc` kind ships records to an external
//! collector process ([`crate::egress_audit_grpc`]). New kinds implement
//! [`AuditSink`] and register a constructor through [`SinkTable::with_kind`].
//! Multiple entries dual-write through [`SinkSet`] under the same
//! fail-closed append contract; an unknown kind fails assembly.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use adx_core::access_control::AccessErrorCode;

use crate::egress_outcome::{OperationState, Outcome};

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

/// Cap of the in-process eventId dedup set; oldest entries evict beyond it.
const DEDUP_CAPACITY: usize = 4096;

/// Bounded eventId dedup: replays return their receipt without writing.
#[derive(Default)]
struct Dedup {
    seen: HashSet<String>,
    order: VecDeque<String>,
}

impl Dedup {
    fn contains(&self, event_id: &str) -> bool {
        self.seen.contains(event_id)
    }

    fn mark(&mut self, event_id: &str) {
        if self.seen.contains(event_id) {
            return;
        }
        if self.order.len() == DEDUP_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        self.seen.insert(event_id.to_string());
        self.order.push_back(event_id.to_string());
    }
}

/// JSONL file journal with per-record direct write and in-process event
/// dedup. Each line is written in one call and rolled back to the prior
/// file length on failure, so a retry never duplicates or splices a
/// partial line. Open failure is an assembly-time refusal: a managed
/// node does not start service with an unwritable audit journal. A missing
/// parent directory is created, as the CA distribution does for its own
/// directory.
pub struct FileJournal {
    path: PathBuf,
    inner: Mutex<(File, Dedup)>,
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
            inner: Mutex::new((file, Dedup::default())),
        })
    }

    /// Path of the backing file, for assembly diagnostics.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

trait JournalFile {
    fn length(&self) -> io::Result<u64>;
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;
    fn truncate(&mut self, length: u64) -> io::Result<()>;
}

impl JournalFile for File {
    fn length(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        io::Write::write_all(self, bytes)
    }

    fn truncate(&mut self, length: u64) -> io::Result<()> {
        self.set_len(length)
    }
}

fn append_journal_record<W: JournalFile>(
    writer: &mut W,
    dedup: &mut Dedup,
    record: AuditRecord,
) -> io::Result<Receipt> {
    if dedup.contains(&record.event_id) {
        return Ok(Receipt {
            event_id: record.event_id,
        });
    }
    let mut line = serde_json::to_string(&record)
        .map_err(|error| io::Error::other(format!("audit record encode: {error}")))?;
    line.push('\n');
    let previous_len = writer.length()?;
    // Per-record direct write: a refused operation must find its decision
    // line on disk, not in a lost buffer. A failed write is truncated back
    // to the pre-write length so a retry cannot duplicate or splice a
    // partial line; only an acknowledged record enters dedup so a retry
    // after a failed write is not swallowed.
    if let Err(error) = writer.write_all(line.as_bytes()) {
        return Err(match writer.truncate(previous_len) {
            Ok(()) => error,
            Err(rollback) => io::Error::new(
                error.kind(),
                format!("{error}; audit journal rollback failed: {rollback}"),
            ),
        });
    }
    dedup.mark(&record.event_id);
    Ok(Receipt {
        event_id: record.event_id,
    })
}

impl AuditSink for FileJournal {
    fn append(&self, record: AuditRecord) -> std::io::Result<Receipt> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let (writer, dedup) = &mut *inner;
        append_journal_record(writer, dedup, record)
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

/// One deployment-registered audit sink (node.json
/// `egress.audit_sinks[]`). Multiple entries dual-write: every record
/// lands in every sink. `settings` carries the kind-specific fields.
#[derive(Clone, Debug, Deserialize)]
pub struct AuditSinkConfig {
    /// Registered sink kind.
    pub kind: String,
    /// Kind-specific configuration passed to the sink constructor.
    #[serde(flatten)]
    pub settings: serde_json::Map<String, serde_json::Value>,
}

/// Sink constructor: one table entry per sink kind.
pub type AuditSinkConstructor = fn(&AuditSinkConfig) -> std::io::Result<Arc<dyn AuditSink>>;

/// Sink-kind table: the compile-time registration source assembly
/// resolves through. The built-in table carries `file` and `grpc`;
/// additional kinds register constructors through [`SinkTable::with_kind`].
#[derive(Clone, Default)]
pub struct SinkTable {
    constructors: BTreeMap<String, AuditSinkConstructor>,
}

impl SinkTable {
    /// The built-in sink kinds: local JSONL `file` and remote `grpc`.
    pub fn builtins() -> Self {
        let mut table = Self::default();
        for (kind, constructor) in [
            ("file", file_journal_sink as AuditSinkConstructor),
            ("grpc", crate::egress_audit_grpc::grpc_journal_sink),
        ] {
            if let Err(error) = table.register(kind, constructor) {
                adx_observability::warn!(%error, "built-in audit sink registration failed");
            }
        }
        table
    }

    fn register(&mut self, kind: &str, constructor: AuditSinkConstructor) -> std::io::Result<()> {
        if self.constructors.contains_key(kind) {
            return Err(std::io::Error::other(format!(
                "duplicate audit sink kind: {kind}"
            )));
        }
        self.constructors.insert(kind.to_string(), constructor);
        Ok(())
    }

    /// Register one sink kind; a duplicate kind fails closed.
    pub fn with_kind(
        self,
        kind: impl Into<String>,
        constructor: AuditSinkConstructor,
    ) -> std::io::Result<Self> {
        let kind = kind.into();
        if kind.trim().is_empty() {
            return Err(std::io::Error::other("audit sink kind must not be empty"));
        }
        let mut table = self;
        table.register(&kind, constructor)?;
        Ok(table)
    }

    /// Resolve one sink kind to its constructor.
    pub fn get(&self, kind: &str) -> Option<AuditSinkConstructor> {
        self.constructors.get(kind).copied()
    }

    /// Registered sink kinds.
    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.constructors.keys().map(String::as_str)
    }
}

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

/// Assemble the node's audit sink from the deployment config through the
/// built-in table: one entry per sink, multiple entries dual-write
/// through [`SinkSet`]. An empty list disables audit and returns `None`;
/// an unknown kind fails assembly.
pub fn assemble_sink(configs: &[AuditSinkConfig]) -> std::io::Result<Option<Arc<dyn AuditSink>>> {
    assemble_sink_with(&SinkTable::builtins(), configs)
}

/// Assemble the node's audit sink through an explicit registration table.
pub fn assemble_sink_with(
    table: &SinkTable,
    configs: &[AuditSinkConfig],
) -> std::io::Result<Option<Arc<dyn AuditSink>>> {
    if configs.is_empty() {
        return Ok(None);
    }
    let mut sinks: Vec<Arc<dyn AuditSink>> = Vec::with_capacity(configs.len());
    for config in configs {
        let constructor = table.get(&config.kind).ok_or_else(|| {
            std::io::Error::other(format!("unsupported audit sink kind: {}", config.kind))
        })?;
        sinks.push(constructor(config)?);
    }
    if sinks.len() == 1 {
        return Ok(Some(sinks.swap_remove(0)));
    }
    Ok(Some(Arc::new(SinkSet { sinks })))
}

fn file_journal_sink(config: &AuditSinkConfig) -> std::io::Result<Arc<dyn AuditSink>> {
    let path = config
        .settings
        .get("path")
        .and_then(serde_json::Value::as_str)
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| std::io::Error::other("file audit sink requires a path"))?;
    Ok(Arc::new(FileJournal::open(path)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct MemorySink {
        records: Mutex<Vec<AuditRecord>>,
    }

    impl AuditSink for MemorySink {
        fn append(&self, record: AuditRecord) -> std::io::Result<Receipt> {
            self.records.lock().unwrap().push(record.clone());
            Ok(Receipt {
                event_id: record.event_id,
            })
        }
    }

    fn memory_sink(_config: &AuditSinkConfig) -> std::io::Result<Arc<dyn AuditSink>> {
        Ok(Arc::new(MemorySink {
            records: Mutex::new(Vec::new()),
        }))
    }

    fn config(kind: &str, settings: serde_json::Value) -> AuditSinkConfig {
        let mut object = serde_json::Map::new();
        object.insert("kind".into(), serde_json::Value::String(kind.into()));
        if let serde_json::Value::Object(extra) = settings {
            object.extend(extra);
        }
        serde_json::from_value(serde_json::Value::Object(object)).unwrap()
    }

    #[test]
    fn config_carries_kind_and_kind_specific_settings() {
        let value: Vec<AuditSinkConfig> =
            serde_json::from_str(r#"[{"kind":"file","path":"/var/lib/adx/egress-audit.jsonl"}]"#)
                .unwrap();
        assert_eq!(value.len(), 1);
        assert_eq!(value[0].kind, "file");
        assert_eq!(
            value[0].settings.get("path").and_then(|v| v.as_str()),
            Some("/var/lib/adx/egress-audit.jsonl")
        );
    }

    #[test]
    fn assemble_sink_skips_audit_when_empty() {
        assert!(assemble_sink(&[]).unwrap().is_none());
    }

    #[test]
    fn assemble_sink_rejects_unknown_kinds() {
        let error = assemble_sink(&[config("unknown", serde_json::json!({}))])
            .err()
            .expect("unknown kind fails closed");
        assert!(error.to_string().contains("unknown"), "{error}");
    }

    #[test]
    fn builtin_file_sink_appends_jsonl() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nested").join("audit.jsonl");
        let sink = assemble_sink(&[config(
            "file",
            serde_json::json!({"path": path.to_string_lossy()}),
        )])
        .unwrap()
        .expect("non-empty config assembles a sink");
        let record = AuditRecord::allow("env-1", Some("op-1"), 1_000, 2, None, None, None);
        let receipt = sink.append(record.clone()).unwrap();
        assert_eq!(receipt.event_id, record.event_id);
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents.lines().count(), 1);
        let decoded: serde_json::Value = serde_json::from_str(contents.trim()).unwrap();
        assert_eq!(decoded["decision"], "allow");
        assert_eq!(decoded["operation_id"], "op-1");
    }

    #[test]
    fn registered_kinds_assemble_and_dual_write() {
        let table = SinkTable::builtins()
            .with_kind("memory", memory_sink)
            .unwrap();
        let configs = [
            config("memory", serde_json::json!({})),
            config("memory", serde_json::json!({})),
        ];
        let sink = assemble_sink_with(&table, &configs)
            .unwrap()
            .expect("non-empty config assembles a sink");
        let record = AuditRecord::allow("env-1", Some("op-1"), 1_000, 2, None, None, None);
        let receipt = sink.append(record.clone()).unwrap();
        assert_eq!(receipt.event_id, record.event_id);
    }

    #[test]
    fn sink_table_rejects_duplicate_kinds() {
        let table = SinkTable::builtins()
            .with_kind("memory", memory_sink)
            .unwrap();
        assert!(table.clone().with_kind("memory", memory_sink).is_err());
        let kinds: Vec<&str> = table.kinds().collect();
        assert!(kinds.contains(&"file"));
        assert!(kinds.contains(&"grpc"));
        assert!(kinds.contains(&"memory"));
    }

    #[test]
    fn sink_set_fails_closed_when_any_member_fails() {
        struct RecordingSink(Mutex<Vec<String>>);
        impl AuditSink for RecordingSink {
            fn append(&self, record: AuditRecord) -> std::io::Result<Receipt> {
                self.0.lock().unwrap().push(record.event_id.clone());
                Ok(Receipt {
                    event_id: record.event_id,
                })
            }
        }
        struct FailingSink;
        impl AuditSink for FailingSink {
            fn append(&self, _record: AuditRecord) -> std::io::Result<Receipt> {
                Err(std::io::Error::other("sink down"))
            }
        }
        let first = Arc::new(RecordingSink(Mutex::new(Vec::new())));
        let set = SinkSet {
            sinks: vec![first.clone(), Arc::new(FailingSink)],
        };
        assert!(set
            .append(AuditRecord::allow(
                "env-1", None, 1_000, 1, None, None, None
            ))
            .is_err());
        // The surviving member still recorded the decision line before
        // the failing member refused; fail-closed never means the
        // decision lands nowhere.
        assert_eq!(first.0.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_failed_journal_write_does_not_consume_dedup() {
        struct FailingWriter {
            attempts: usize,
        }
        impl JournalFile for FailingWriter {
            fn length(&self) -> std::io::Result<u64> {
                Ok(0)
            }
            fn write_all(&mut self, _bytes: &[u8]) -> std::io::Result<()> {
                self.attempts += 1;
                Err(std::io::Error::other("disk full"))
            }
            fn truncate(&mut self, _length: u64) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut writer = FailingWriter { attempts: 0 };
        let mut dedup = Dedup::default();
        let record = AuditRecord::allow("env-1", Some("op-1"), 1_000, 2, None, None, None);
        assert!(append_journal_record(&mut writer, &mut dedup, record.clone()).is_err());
        assert!(!dedup.contains(&record.event_id));
        assert!(append_journal_record(&mut writer, &mut dedup, record.clone()).is_err());
        assert_eq!(writer.attempts, 2, "a retry reaches the writer again");
        assert!(!dedup.contains(&record.event_id));
    }

    #[test]
    fn partial_journal_write_is_rolled_back_before_retry() {
        struct PartialWriter {
            bytes: Vec<u8>,
            fail_next: bool,
        }
        impl JournalFile for PartialWriter {
            fn length(&self) -> std::io::Result<u64> {
                Ok(self.bytes.len() as u64)
            }
            fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
                if self.fail_next {
                    self.fail_next = false;
                    let half = bytes.len() / 2;
                    self.bytes.extend_from_slice(&bytes[..half]);
                    return Err(std::io::Error::other("disk full"));
                }
                self.bytes.extend_from_slice(bytes);
                Ok(())
            }
            fn truncate(&mut self, length: u64) -> std::io::Result<()> {
                self.bytes.truncate(usize::try_from(length).unwrap());
                Ok(())
            }
        }
        let mut writer = PartialWriter {
            bytes: b"existing\n".to_vec(),
            fail_next: true,
        };
        let mut dedup = Dedup::default();
        let record = AuditRecord::allow("env-1", Some("op-1"), 1_000, 2, None, None, None);
        assert!(append_journal_record(&mut writer, &mut dedup, record.clone()).is_err());
        assert_eq!(
            writer.bytes, b"existing\n",
            "a partial write is truncated back to the prior line"
        );
        assert!(!dedup.contains(&record.event_id));
        let receipt = append_journal_record(&mut writer, &mut dedup, record.clone()).unwrap();
        assert_eq!(receipt.event_id, record.event_id);
        assert!(dedup.contains(&record.event_id));
        let contents = String::from_utf8(writer.bytes).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2, "retry must not duplicate or splice lines");
        assert_eq!(lines[0], "existing");
        let decoded: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(decoded["event_id"], record.event_id);
    }
}
