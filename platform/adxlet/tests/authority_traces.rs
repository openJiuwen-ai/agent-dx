#[path = "common/authority.rs"]
mod authority;

use adx_core::{EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error, Result};
use adxlet::{
    checkpoint::{CheckpointCooperation, LocalCheckpointStore, PauseRequest},
    RuntimeDriver, RuntimeObservation,
};
use async_trait::async_trait;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use tracing_subscriber::util::SubscriberInitExt;

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        LogWriter(self.0.clone())
    }
}

impl std::io::Write for LogWriter {
    fn write(&mut self, input: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(input);
        Ok(input.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn reconciliation_events(buffer: &LogBuffer) -> Vec<serde_json::Value> {
    let output = String::from_utf8_lossy(&buffer.0.lock().unwrap()).into_owned();
    output
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|event| {
            let fields = event.get("fields")?;
            (fields.get("event").and_then(serde_json::Value::as_str)
                == Some("environment_authority_reconciliation"))
            .then(|| fields.clone())
        })
        .collect()
}

fn boolean_field(fields: &serde_json::Value, key: &str) -> Option<bool> {
    fields
        .get(key)
        .and_then(|value| value.as_bool().or_else(|| value.as_str()?.parse().ok()))
}

fn assert_reconciliation_event(
    fields: &serde_json::Value,
    outcome: &str,
    reason: &str,
    diff: &str,
    recovered: bool,
) {
    assert_eq!(fields["environment_id"].as_str(), Some("trace-authority"));
    assert_eq!(fields["outcome"].as_str(), Some(outcome));
    assert_eq!(fields["reason"].as_str(), Some(reason));
    assert_eq!(fields["diff"].as_str(), Some(diff));
    assert_eq!(boolean_field(fields, "recovered"), Some(recovered));
}

#[derive(Default)]
struct Backend {
    actual: Mutex<Vec<RuntimeObservation>>,
    fail_remove: AtomicBool,
}
#[async_trait]
impl RuntimeDriver for Backend {
    async fn start(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        let spec = launch.spec;
        self.actual.lock().unwrap().push(RuntimeObservation {
            environment_id: spec.id.clone(),
            tenant_id: spec.tenant_id.clone(),
            runtime_id: id.into(),
            generation,
            running: true,
        });
        Ok("10.0.0.2".parse().unwrap())
    }
    async fn inventory(&self) -> Result<Vec<RuntimeObservation>> {
        Ok(self.actual.lock().unwrap().clone())
    }
    async fn is_running(&self, id: &str) -> Result<bool> {
        Ok(self
            .actual
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.runtime_id == id))
    }
    async fn remove(&self, id: &str) -> Result<()> {
        if self.fail_remove.load(Ordering::Relaxed) {
            return Err(Error::Unavailable("test cleanup failure".into()));
        }
        self.actual.lock().unwrap().retain(|r| r.runtime_id != id);
        Ok(())
    }
    async fn checkpoint_supported(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn checkpoint(
        &self,
        id: &str,
        path: &std::path::Path,
        _: std::time::Duration,
    ) -> Result<()> {
        std::fs::write(path.join("state"), b"checkpoint").unwrap();
        self.remove(id).await
    }
}
#[async_trait]
impl CheckpointCooperation for Backend {
    async fn prepare(
        &self,
        _: &EnvironmentRecord,
        _: &str,
    ) -> Result<adxlet::checkpoint::PreparedCheckpoint> {
        Ok(Default::default())
    }
    async fn abort_unstarted(&self, _: &EnvironmentRecord, _: &str) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn authority_cycles_are_silent_and_log_diagnostics() {
    let logs = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_ansi(false)
        .with_target(false)
        .with_writer(logs.clone())
        .finish();
    subscriber.try_init().unwrap();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let backend = Arc::new(Backend::default());
    let storage = tempfile::tempdir().unwrap();
    let node = authority::manager(backend.clone())
        .with_checkpointing(
            Arc::new(LocalCheckpointStore::new(storage.path().to_owned()).unwrap()),
            backend.clone(),
        )
        .unwrap();
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"trace-authority", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc", "priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1024,"disk_bytes":0}
    })).unwrap();
    let pending = EnvironmentRecord {
        observation: None,
        spec: spec.clone(),
        assignment: adx_core::Assignment {
            environment_id: spec.id.clone(),
            node_id: "n".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        },
        state: EnvironmentState::Pending,
        revision: 0,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: None,
            id: format!("{}-1", spec.id),
            ip: None,
        },
        resources_held: false,
        checkpoint: None,
        snapshot_source: None,
        execution_artifacts: vec![],
        last_operation: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
    };
    let handle = node
        .environment(
            spec,
            adx_core::Assignment {
                environment_id: "trace-authority".into(),
                node_id: "n".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
        )
        .unwrap();
    *authority.authority.records.lock().unwrap() = vec![pending.clone().try_into().unwrap()];
    provider.force_flush().unwrap();
    let before_pending = exporter.get_finished_spans().unwrap().len();
    let mut event_cursor = reconciliation_events(&logs).len();
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
    }
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        before_pending,
        "an unstarted create must not produce routine reconciliation spans"
    );
    assert_eq!(
        reconciliation_events(&logs).len(),
        event_cursor,
        "healthy pending cycles must not emit diagnostics"
    );
    let mut conflict = pending.clone();
    conflict.spec.image = "conflicting-image".into();
    *authority.authority.records.lock().unwrap() = vec![conflict.try_into().unwrap()];
    assert!(authority.cycle(&node).await.is_err());
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        before_pending,
        "failed reconciliation must not export spans"
    );
    let events = reconciliation_events(&logs);
    assert_eq!(
        events.len(),
        event_cursor + 1,
        "failed reconciliation must emit one diagnostic event"
    );
    assert_reconciliation_event(
        &events[event_cursor],
        "error",
        "not_published",
        "spec",
        false,
    );
    event_cursor += 1;
    *authority.authority.records.lock().unwrap() = vec![pending.try_into().unwrap()];
    authority.cycle(&node).await.unwrap();
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        before_pending,
        "recovery of a fenced pending create must remain telemetry-silent"
    );
    let events = reconciliation_events(&logs);
    assert_eq!(
        events.len(),
        event_cursor + 1,
        "recovery must emit one diagnostic event"
    );
    assert_reconciliation_event(&events[event_cursor], "recovered", "fenced", "", true);
    event_cursor += 1;
    let running = handle.create().await.unwrap().record;
    *authority.authority.records.lock().unwrap() = vec![running.clone().try_into().unwrap()];
    provider.force_flush().unwrap();
    let before = exporter.get_finished_spans().unwrap().len();
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
        node.monitor_environments().await.unwrap();
        handle.expire_checkpoint(0).await.unwrap();
    }
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        before,
        "healthy Running cycles must be silent"
    );
    assert_eq!(
        reconciliation_events(&logs).len(),
        event_cursor,
        "healthy Running cycles must not emit diagnostics"
    );

    let paused = handle
        .pause(PauseRequest {
            disconnect_streams_after_seconds: None,
            operation_id: "pause-trace".into(),
            expected_revision: running.revision,
            retention: adx_core::lifecycle::RetentionPolicy::Forever,
            timeout_seconds: 5,
            storage: None,
        })
        .await
        .unwrap()
        .record;
    assert_eq!(paused.state, EnvironmentState::Paused);
    *authority.authority.records.lock().unwrap() = vec![paused.clone().try_into().unwrap()];
    provider.force_flush().unwrap();
    let after_pause = exporter.get_finished_spans().unwrap().len();
    assert!(
        after_pause > before,
        "explicit state changes retain lifecycle spans"
    );
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
        node.monitor_environments().await.unwrap();
        handle.expire_checkpoint(0).await.unwrap();
    }
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        after_pause,
        "healthy Paused cycles must be silent"
    );
    assert_eq!(
        reconciliation_events(&logs).len(),
        event_cursor,
        "healthy Paused cycles must not emit diagnostics"
    );

    // An error followed by a stale catalog must still emit exactly one recovery
    // event when the authoritative record converges again.
    let mut paused_conflict = paused.clone();
    paused_conflict.spec.image = "conflicting-paused-image".into();
    *authority.authority.records.lock().unwrap() = vec![paused_conflict.try_into().unwrap()];
    assert!(authority.cycle(&node).await.is_err());
    let events = reconciliation_events(&logs);
    assert_eq!(
        events.len(),
        event_cursor + 1,
        "paused reconciliation failure must emit one diagnostic event"
    );
    assert_reconciliation_event(
        &events[event_cursor],
        "error",
        "record_mismatch",
        "spec",
        false,
    );
    event_cursor += 1;

    *authority.authority.records.lock().unwrap() = vec![running.clone().try_into().unwrap()];
    let stale = authority.cycle(&node).await.unwrap_err();
    assert_eq!(stale.code(), tonic::Code::Aborted);
    assert_eq!(
        reconciliation_events(&logs).len(),
        event_cursor,
        "a stale catalog must preserve the pending recovery without emitting again"
    );

    *authority.authority.records.lock().unwrap() = vec![paused.clone().try_into().unwrap()];
    authority.cycle(&node).await.unwrap();
    let events = reconciliation_events(&logs);
    assert_eq!(
        events.len(),
        event_cursor + 1,
        "the next converged cycle must emit one recovery event"
    );
    assert_reconciliation_event(
        &events[event_cursor],
        "recovered",
        "record_mismatch",
        "spec",
        true,
    );
    event_cursor += 1;
    authority.cycle(&node).await.unwrap();
    assert_eq!(
        reconciliation_events(&logs).len(),
        event_cursor,
        "the cycle after recovery must stay silent"
    );
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        after_pause,
        "paused error, stale, and recovery cycles must not export spans"
    );

    // A newly committed terminal record requires real cleanup, independent of a backend scan.
    let mut deleted = paused;
    deleted.state = EnvironmentState::Deleted;
    deleted.revision += 1;
    deleted.checkpoint = None;
    *authority.authority.records.lock().unwrap() = vec![deleted.try_into().unwrap()];
    backend.fail_remove.store(true, Ordering::Relaxed);
    assert!(authority.cycle(&node).await.is_err());
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        after_pause,
        "failed cleanup must not export reconciliation spans"
    );
    let events = reconciliation_events(&logs);
    assert_eq!(
        events.len(),
        event_cursor + 1,
        "failed cleanup must emit one diagnostic event"
    );
    assert_reconciliation_event(
        &events[event_cursor],
        "error",
        "record_mismatch",
        "state",
        false,
    );
    event_cursor += 1;

    backend.fail_remove.store(false, Ordering::Relaxed);
    authority.cycle(&node).await.unwrap();
    assert!(backend.actual.lock().unwrap().is_empty());
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        after_pause,
        "successful recovery must not export reconciliation spans"
    );
    let events = reconciliation_events(&logs);
    assert_eq!(
        events.len(),
        event_cursor + 1,
        "successful recovery must emit one diagnostic event"
    );
    assert_reconciliation_event(&events[event_cursor], "recovered", "fenced", "state", true);
    assert_eq!(boolean_field(&events[event_cursor], "changed"), Some(true));
    assert_eq!(
        events[event_cursor]["changed_fields"].as_str(),
        Some("state")
    );
    event_cursor += 1;
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
    }
    provider.force_flush().unwrap();
    assert_eq!(
        exporter.get_finished_spans().unwrap().len(),
        after_pause,
        "normal cycles remain telemetry-silent after recovery"
    );
    assert_eq!(
        reconciliation_events(&logs).len(),
        event_cursor,
        "normal cycles must not emit diagnostics after recovery"
    );
    provider.shutdown().unwrap();
}
