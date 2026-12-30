//! Lifecycle transitions without a status scan or monitor tick.
use adx_core::{
    runtime::*, Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources, Result,
};
use adx_protocol::{runtime as pb, runtime_stream::token_hash};
use adxlet::{
    control_stream::RuntimeControlHub, runtime_control::RuntimeControlClient, Adxlet, Durability,
    Readiness, Routes, RuntimeDriver, StateSink,
};
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

#[path = "lifecycle_events/recovered_idle.rs"]
mod recovered_idle;

type ControlConnection = (
    mpsc::Sender<pb::RuntimeEvent>,
    tonic::Streaming<pb::RuntimeCommand>,
);
struct Backend {
    token: std::sync::Mutex<String>,
    live: watch::Sender<bool>,
    records: watch::Sender<Option<EnvironmentRecord>>,
    observations: AtomicUsize,
    observe_delay: AtomicU64,
    backend_unavailable: watch::Sender<bool>,
    wait_unavailable: watch::Sender<bool>,
    wait_disconnected: tokio::sync::Notify,
    execd_unavailable: watch::Sender<bool>,
    stall_data_plane: AtomicBool,
    data_plane_delay: AtomicU64,
    data_plane_completed: AtomicBool,
    runtime_admission: watch::Sender<bool>,
    data_plane_checked: tokio::sync::Notify,
    stats: AtomicUsize,
    stats_delay: AtomicU64,
    cleanup_failures: AtomicUsize,
    reopens: AtomicUsize,
    activations: AtomicUsize,
    retirements: AtomicUsize,
    proxy: watch::Sender<u64>,
    proxy_streams: AtomicU64,
    reported_proxy_revision: AtomicU64,
    idle_prepared_revision: AtomicU64,
}
impl Default for Backend {
    fn default() -> Self {
        Self {
            token: Default::default(),
            live: watch::channel(false).0,
            records: watch::channel(None).0,
            observations: AtomicUsize::new(0),
            observe_delay: AtomicU64::new(0),
            backend_unavailable: watch::channel(false).0,
            wait_unavailable: watch::channel(false).0,
            wait_disconnected: tokio::sync::Notify::new(),
            execd_unavailable: watch::channel(false).0,
            stall_data_plane: AtomicBool::new(false),
            data_plane_delay: AtomicU64::new(0),
            data_plane_completed: AtomicBool::new(false),
            runtime_admission: watch::channel(false).0,
            data_plane_checked: tokio::sync::Notify::new(),
            stats: AtomicUsize::new(0),
            stats_delay: AtomicU64::new(0),
            cleanup_failures: AtomicUsize::new(0),
            reopens: AtomicUsize::new(0),
            activations: AtomicUsize::new(0),
            retirements: AtomicUsize::new(0),
            proxy: watch::channel(1).0,
            proxy_streams: AtomicU64::new(0),
            reported_proxy_revision: AtomicU64::new(0),
            idle_prepared_revision: AtomicU64::new(0),
        }
    }
}
#[async_trait]
impl RuntimeDriver for Backend {
    async fn checkpoint_supported(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn checkpoint(&self, _: &str, path: &std::path::Path, _: Duration) -> Result<()> {
        std::fs::write(path.join("state"), b"checkpoint").unwrap();
        self.live.send_replace(false);
        Ok(())
    }
    async fn start_with_deadline(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        _: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        *self.token.lock().unwrap() = match launch.control {
            adxlet::LaunchControl::Token(token) => token,
            _ => panic!("expected token"),
        }
        .to_owned();
        self.start(launch, id, generation, devices).await
    }
    async fn start(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        self.live.send_replace(true);
        Ok("10.0.0.2".parse().unwrap())
    }
    async fn inventory(&self) -> Result<Vec<adxlet::RuntimeObservation>> {
        let records = self.records.borrow();
        let Some(record) = records.as_ref().filter(|_| *self.live.borrow()) else {
            return Ok(vec![]);
        };
        Ok(vec![adxlet::RuntimeObservation {
            environment_id: record.spec.id.clone(),
            runtime_id: record.runtime.id.clone(),
            generation: record.assignment.generation,
            tenant_id: record.spec.tenant_id.clone(),
            running: true,
        }])
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        self.observations.fetch_add(1, Ordering::SeqCst);
        let delay = self.observe_delay.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if *self.backend_unavailable.borrow() {
            return Err(adx_core::Error::Unavailable("backend unavailable".into()));
        }
        Ok(*self.live.borrow())
    }
    async fn wait_exit(&self, _: &str) -> Result<adx_core::RuntimeFailure> {
        let mut live = self.live.subscribe();
        let mut unavailable = self.backend_unavailable.subscribe();
        let mut wait_unavailable = self.wait_unavailable.subscribe();
        while *live.borrow_and_update() {
            if *unavailable.borrow_and_update() || *wait_unavailable.borrow_and_update() {
                self.wait_disconnected.notify_one();
                return Err(adx_core::Error::Unavailable("backend unavailable".into()));
            }
            tokio::select! {
                changed = live.changed() => changed.unwrap(),
                changed = unavailable.changed() => changed.unwrap(),
                changed = wait_unavailable.changed() => changed.unwrap(),
            }
        }
        Ok(adx_core::RuntimeFailure {
            reason: adx_core::RuntimeFailureReason::Exited,
            exit_code: Some(137),
            probe_failure: None,
            message: "backend exited".into(),
            quota: None,
        })
    }
    async fn remove(&self, _: &str) -> Result<()> {
        if self
            .cleanup_failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                value.checked_sub(1)
            })
            .is_ok()
        {
            return Err(adx_core::Error::Unavailable(
                "transient cleanup failure".into(),
            ));
        }
        self.live.send_replace(false);
        Ok(())
    }
    async fn stats(&self, _: &str) -> Result<adxlet::metrics::RuntimeUsage> {
        self.stats.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(
            self.stats_delay.load(Ordering::SeqCst),
        ))
        .await;
        Ok(adxlet::metrics::RuntimeUsage {
            cpu_usage_ns: 10,
            memory_usage_bytes: 20,
            memory_limit_bytes: 30,
        })
    }
}
struct EventReadiness(RuntimeControlClient, Arc<Backend>);

#[async_trait]
impl Readiness for EventReadiness {
    fn expect_runtime(&self, record: &EnvironmentRecord) -> Result<()> {
        self.0.expect_runtime(record)
    }
    async fn check_data_plane(&self, _: &EnvironmentRecord) -> Result<()> {
        let backend = &self.1;
        backend.data_plane_checked.notify_one();
        let delay = backend.data_plane_delay.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if backend.stall_data_plane.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if *backend.execd_unavailable.borrow() {
            return Err(adx_core::Error::Unavailable("Execd unreachable".into()));
        }
        backend.data_plane_completed.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn wait_ready(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Routes for Backend {
    async fn runtime_admission(&self, _: &EnvironmentRecord) -> Option<bool> {
        Some(*self.runtime_admission.borrow())
    }

    async fn set_runtime_unavailable(&self, _: &EnvironmentRecord, closed: bool) -> Result<()> {
        self.runtime_admission.send_replace(closed);
        Ok(())
    }

    async fn activate(&self, _: &EnvironmentRecord) -> Result<()> {
        self.activations.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn retire(&self, _: &EnvironmentRecord) -> Result<()> {
        self.retirements.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn activity(&self, _: &EnvironmentRecord) -> Result<(String, u64, u64)> {
        Ok((
            "proxy".into(),
            *self.proxy.borrow(),
            self.proxy_streams.load(Ordering::SeqCst),
        ))
    }
    async fn activity_changed(
        &self,
        _: &EnvironmentRecord,
        previous: Option<(String, u64, u64)>,
    ) -> Result<(String, u64, u64)> {
        let mut changes = self.proxy.subscribe();
        loop {
            let current = (
                "proxy".to_string(),
                *changes.borrow_and_update(),
                self.proxy_streams.load(Ordering::SeqCst),
            );
            if previous.as_ref() != Some(&current) {
                self.reported_proxy_revision
                    .store(current.1, Ordering::SeqCst);
                return Ok(current);
            }
            changes.changed().await.unwrap();
        }
    }
    async fn reopen(&self, _: &EnvironmentRecord) -> Result<()> {
        self.reopens.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn quiesce(&self, _: &EnvironmentRecord, _: &str, revision: u64) -> Result<bool> {
        Ok(revision == *self.proxy.borrow())
    }
}
#[async_trait]
impl StateSink for Backend {
    async fn commit(&self, record: &EnvironmentRecord) -> Result<Durability> {
        self.records.send_replace(Some(record.clone()));
        Ok(Durability::Published)
    }
}
#[async_trait]
impl adxlet::checkpoint::CheckpointCooperation for Backend {
    async fn prepare(&self, _: &EnvironmentRecord, _: &str) -> Result<()> {
        Ok(())
    }
    async fn prepare_idle(&self, _: &EnvironmentRecord, _: &str, revision: u64) -> Result<()> {
        assert_eq!(self.proxy_streams.load(Ordering::SeqCst), 0);
        self.idle_prepared_revision
            .store(revision, Ordering::SeqCst);
        Ok(())
    }
    async fn abort_unstarted(&self, _: &EnvironmentRecord, _: &str) -> Result<()> {
        Ok(())
    }
}

struct Fixture {
    node: Adxlet,
    backend: Arc<Backend>,
    hub: RuntimeControlHub,
    identity: RuntimeIdentity,
    address: String,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new() -> Self {
        Self::with_lifecycle(serde_json::json!({})).await
    }
    async fn with_lifecycle(lifecycle: serde_json::Value) -> Self {
        Self::with_health(lifecycle, None).await
    }
    async fn with_health(lifecycle: serde_json::Value, threshold: Option<u32>) -> Self {
        let backend = Arc::new(Backend::default());
        let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
        let control = RuntimeControlClient::new(50090, Duration::from_secs(1))
            .unwrap()
            .with_stream(hub.clone());
        let node = Adxlet::new(
            "node".into(),
            backend.clone(),
            Arc::new(EventReadiness(control.clone(), backend.clone())),
            backend.clone(),
            backend.clone(),
        )
        .with_runtime_control(control)
        .unwrap()
        .with_health_check(threshold)
        .unwrap();
        node.update_capacity(
            Resources {
                cpu_millis: 100,
                memory_bytes: 4096,
                disk_bytes: 0,
            },
            Duration::from_secs(60),
        )
        .unwrap();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"event", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc", "priority":0, "lifecycle": lifecycle,
            "resources":{"cpu_millis":1,"memory_bytes":1024,"disk_bytes":0}
        })).unwrap();
        let handle = node
            .environment(
                spec,
                Assignment {
                    environment_id: "event".into(),
                    node_id: "node".into(),
                    shard_id: 0,
                    generation: 1,
                    devices: vec![],
                },
            )
            .unwrap();
        let record = handle.create().await.unwrap().record;
        let identity = RuntimeControlClient::identity(&record);
        let hash = token_hash(&backend.token.lock().unwrap());
        assert_eq!(record.runtime.control_token_hash, Some(hash));
        assert!(hub.subscribe(&identity).is_ok());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let server_hub = hub.clone();
        let server = tokio::spawn(async move {
            server_hub.serve(listener).await.unwrap();
        });
        Self {
            node,
            backend,
            hub,
            identity,
            address,
            server,
        }
    }
    fn status(&self) -> RuntimeStatus {
        RuntimeStatus {
            required_services: Default::default(),
            identity: self.identity.clone(),
            revision: 1,
            phase: RuntimePhase::Running,
            failure: None,
            checkpoint: None,
            requested_checkpoint: None,
            supports_source_ip_control: false,
            requested_checkpoint_deadline_unix_millis: None,
            active_requests: 0,
            active_commands: 0,
            activity_revision: 1,
        }
    }
    async fn connect(&self, status: RuntimeStatus) -> ControlConnection {
        self.connect_result(status).await.unwrap()
    }
    async fn connect_result(
        &self,
        status: RuntimeStatus,
    ) -> std::result::Result<ControlConnection, tonic::Status> {
        let mut client = pb::runtime_control_service_client::RuntimeControlServiceClient::connect(
            self.address.clone(),
        )
        .await
        .unwrap();
        let (send, receive) = mpsc::channel(16);
        let token = self.backend.token.lock().unwrap().clone();
        send.send(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Hello(pb::RuntimeHello {
                token,
                status_json: serde_json::to_vec(&status).unwrap(),
            })),
        })
        .await
        .unwrap();
        let commands = client
            .open_control(tokio_stream::wrappers::ReceiverStream::new(receive))
            .await?
            .into_inner();
        Ok((send, commands))
    }
    async fn failed(&self) -> EnvironmentRecord {
        let mut records = self.backend.records.subscribe();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(record) = records
                    .borrow_and_update()
                    .as_ref()
                    .filter(|record| record.state == EnvironmentState::Failed)
                {
                    return record.clone();
                }
                records.changed().await.unwrap();
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn metrics_sampling_does_not_observe_or_advance_lifecycle() {
    let test = Fixture::new().await;
    let baseline = test.backend.observations.load(Ordering::SeqCst);
    for _ in 0..3 {
        test.node.sample_metrics().await.unwrap();
    }
    assert_eq!(test.backend.stats.load(Ordering::SeqCst), 3);
    assert_eq!(test.backend.observations.load(Ordering::SeqCst), baseline);
    assert_eq!(
        test.backend.records.borrow().as_ref().unwrap().state,
        EnvironmentState::Running
    );
}
#[tokio::test]
async fn backend_exit_commits_failure_without_polling() {
    let test = Fixture::new().await;
    test.backend.live.send_replace(false);
    let record = test.failed().await;
    assert_eq!(record.failure.unwrap().exit_code, Some(137));
    assert!(!record.resources_held);
}
async fn disconnect(
    connection: ControlConnection,
    status: &mut watch::Receiver<Option<RuntimeStatus>>,
) {
    drop(connection);
    tokio::time::timeout(Duration::from_secs(1), status.wait_for(Option::is_none))
        .await
        .unwrap()
        .unwrap();
}

async fn wait_for_admission(admission: &mut watch::Receiver<bool>, closed: bool) {
    tokio::time::timeout(
        Duration::from_secs(20),
        admission.wait_for(|actual| *actual == closed),
    )
    .await
    .expect("runtime admission did not converge")
    .unwrap();
}

async fn status_request(commands: &mut tonic::Streaming<pb::RuntimeCommand>) -> u64 {
    let command = tokio::time::timeout(Duration::from_secs(15), commands.message())
        .await
        .expect("missing active Status request")
        .unwrap()
        .unwrap();
    assert!(matches!(
        serde_json::from_slice(&command.operation_json).unwrap(),
        adx_protocol::runtime_stream::ControlOperation::Status
    ));
    command.request_id
}

async fn answer_status(connection: &mut ControlConnection, status: RuntimeStatus) {
    let request_id = status_request(&mut connection.1).await;
    connection
        .0
        .send(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
                request_id,
                status_json: serde_json::to_vec(&status).unwrap(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn control_loss_admission_smoke() {
    for sustained in [false, true] {
        let test = Fixture::new().await;
        let mut status = test.hub.subscribe(&test.identity).unwrap();
        let mut admission = test.backend.runtime_admission.subscribe();
        let mut connection = test.connect(test.status()).await;
        tokio::time::pause();
        test.backend.execd_unavailable.send_replace(true);
        disconnect(connection, &mut status).await;
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(!admission.has_changed().unwrap());
        if sustained {
            wait_for_admission(&mut admission, true).await;
            assert!(*test.backend.live.borrow());
        }
        test.backend.execd_unavailable.send_replace(false);
        tokio::time::resume();
        connection = test.connect(test.status()).await;
        if sustained {
            answer_status(&mut connection, test.status()).await;
            wait_for_admission(&mut admission, false).await;
        } else {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(2)).await;
            test.backend.backend_unavailable.send_replace(true);
            test.backend.execd_unavailable.send_replace(true);
            assert!(tokio::time::timeout(
                Duration::from_secs(2),
                admission.wait_for(|closed| *closed),
            )
            .await
            .is_err());
            test.backend.backend_unavailable.send_replace(false);
            test.backend.execd_unavailable.send_replace(false);
            tokio::time::resume();
        }
    }
}

#[tokio::test]
async fn backend_loss_admission_smoke() {
    let test = Fixture::new().await;
    let mut admission = test.backend.runtime_admission.subscribe();
    let mut connection = test.connect(test.status()).await;
    test.backend.backend_unavailable.send_replace(true);
    answer_status(&mut connection, test.status()).await;
    tokio::time::timeout(
        Duration::from_secs(1),
        test.backend.data_plane_checked.notified(),
    )
    .await
    .unwrap();
    test.backend.execd_unavailable.send_replace(true);
    status_request(&mut connection.1).await;
    assert!(!admission.has_changed().unwrap());
    wait_for_admission(&mut admission, true).await;
    assert!(test.hub.observed(&test.identity).unwrap().is_some());
    assert!(*test.backend.live.borrow());
    test.backend.backend_unavailable.send_replace(false);
    test.backend.execd_unavailable.send_replace(false);
    answer_status(&mut connection, test.status()).await;
    wait_for_admission(&mut admission, false).await;
}

#[tokio::test]
async fn fenced_reconnect_and_loss_admission_smoke() {
    for threshold in [None, Some(3)] {
        let test = Fixture::with_health(serde_json::json!({}), threshold).await;
        let mut status = test.hub.subscribe(&test.identity).unwrap();
        let mut admission = test.backend.runtime_admission.subscribe();
        let record = test.backend.records.borrow().clone().unwrap();
        let connection = test.connect(test.status()).await;
        tokio::time::pause();
        disconnect(connection, &mut status).await;
        assert!(test.node.reconcile(vec![record.clone()]).await.is_err());

        tokio::time::resume();
        let mut connection = test.connect(test.status()).await;
        tokio::time::pause();
        tokio::time::timeout(
            Duration::from_secs(16),
            test.backend.data_plane_checked.notified(),
        )
        .await
        .unwrap();
        tokio::time::resume();
        let mut snapshot = test.status();
        snapshot.revision = 2;
        answer_status(&mut connection, snapshot).await;
        tokio::time::timeout(
            Duration::from_secs(1),
            status.wait_for(|value| value.as_ref().is_some_and(|status| status.revision == 2)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!*admission.borrow_and_update());
        test.backend.execd_unavailable.send_replace(true);
        tokio::time::pause();
        disconnect(connection, &mut status).await;
        wait_for_admission(&mut admission, true).await;
        let handle = test
            .node
            .environment(record.spec, record.assignment)
            .unwrap();
        assert!(matches!(
            handle.delete().await,
            Err(adx_core::Error::Unavailable(_))
        ));
        assert!(
            test.backend
                .records
                .borrow()
                .as_ref()
                .unwrap()
                .resources_held
        );
        tokio::time::resume();
    }
}

#[tokio::test]
async fn configured_health_cleanup_handles_both_control_failures() {
    for disconnected in [false, true] {
        let test = Fixture::with_health(
            serde_json::json!({
                "restart":{"max_attempts":1,"initial_backoff_seconds":1,"max_backoff_seconds":1}
            }),
            Some(3),
        )
        .await;
        let mut status = test.hub.subscribe(&test.identity).unwrap();
        let mut admission = test.backend.runtime_admission.subscribe();
        let mut records = test.backend.records.subscribe();
        let runtime_id = records.borrow().as_ref().unwrap().runtime.id.clone();
        let mut connection = Some(test.connect(test.status()).await);
        test.backend
            .cleanup_failures
            .store(usize::MAX, Ordering::SeqCst);
        for recover in [true, false] {
            tokio::time::pause();
            if disconnected {
                disconnect(connection.take().unwrap(), &mut status).await;
            }
            test.backend.backend_unavailable.send_replace(true);
            test.backend.execd_unavailable.send_replace(true);
            wait_for_admission(&mut admission, true).await;
            drop(admission.borrow_and_update());
            tokio::time::timeout(Duration::from_secs(8), admission.changed())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                records.borrow().as_ref().unwrap().state,
                EnvironmentState::Running
            );
            if recover {
                test.backend.backend_unavailable.send_replace(false);
                test.backend.execd_unavailable.send_replace(false);
                tokio::time::resume();
                let mut restored = test.connect(test.status()).await;
                answer_status(&mut restored, test.status()).await;
                wait_for_admission(&mut admission, false).await;
                connection = Some(restored);
            }
        }
        tokio::time::timeout(
            Duration::from_secs(38),
            records.wait_for(|record| {
                record
                    .as_ref()
                    .is_some_and(|record| record.state == EnvironmentState::Failed)
            }),
        )
        .await
        .expect("configured control failure must enter cleanup")
        .unwrap();
        tokio::time::advance(Duration::from_secs(3)).await;
        let current = records.borrow();
        let current = current.as_ref().unwrap();
        assert_eq!(current.runtime.id, runtime_id);
        assert!(current.resources_held);
        assert_eq!(current.restart_attempts, 0);
        tokio::time::resume();
    }
}

#[tokio::test]
async fn availability_check_cannot_delay_the_configured_disconnect_check() {
    for stalled in [false, true] {
        let test = Fixture::with_health(serde_json::json!({}), Some(1)).await;
        let connection = test.connect(test.status()).await;
        let mut status = test.hub.subscribe(&test.identity).unwrap();
        let mut records = test.backend.records.subscribe();
        tokio::time::pause();
        test.backend.wait_unavailable.send_replace(true);
        tokio::time::timeout(
            Duration::from_millis(500),
            test.backend.wait_disconnected.notified(),
        )
        .await
        .unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        disconnect(connection, &mut status).await;
        test.backend.execd_unavailable.send_replace(true);
        test.backend
            .stall_data_plane
            .store(stalled, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_millis(5500),
            records.wait_for(|record| {
                record
                    .as_ref()
                    .is_some_and(|record| record.state == EnvironmentState::Failed)
            }),
        )
        .await
        .expect("HTTP must not extend the configured disconnect deadline")
        .unwrap();
        assert!(!records.borrow().as_ref().unwrap().resources_held);
        tokio::time::resume();
    }
}

#[tokio::test]
async fn slow_backend_preserves_the_http_probe_budget() {
    for stalled in [false, true] {
        let test = Fixture::with_health(
            serde_json::json!({
                "restart":{"max_attempts":1,"initial_backoff_seconds":1,"max_backoff_seconds":1}
            }),
            Some(1),
        )
        .await;
        let connection = test.connect(test.status()).await;
        let mut status = test.hub.subscribe(&test.identity).unwrap();
        let mut records = test.backend.records.subscribe();
        let runtime_id = records.borrow().as_ref().unwrap().runtime.id.clone();
        test.backend.observe_delay.store(6000, Ordering::SeqCst);
        test.backend.data_plane_delay.store(10, Ordering::SeqCst);
        test.backend
            .stall_data_plane
            .store(stalled, Ordering::SeqCst);
        test.backend
            .cleanup_failures
            .store(usize::MAX, Ordering::SeqCst);
        tokio::time::pause();
        test.backend.backend_unavailable.send_replace(true);
        disconnect(connection, &mut status).await;
        let started = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(15),
            test.backend.data_plane_checked.notified(),
        )
        .await
        .unwrap();
        let probe_started = tokio::time::Instant::now();
        let deadline = if stalled {
            probe_started + Duration::from_millis(5500)
        } else {
            started + Duration::from_secs(20)
        };
        let failed = tokio::time::timeout_at(
            deadline,
            records.wait_for(|record| {
                record
                    .as_ref()
                    .is_some_and(|record| record.state == EnvironmentState::Failed)
            }),
        )
        .await
        .is_ok();
        assert_eq!(failed, stalled);
        assert_eq!(
            test.backend.data_plane_completed.load(Ordering::SeqCst),
            !stalled
        );
        if stalled {
            assert!(probe_started.elapsed() >= Duration::from_secs(5));
            tokio::time::advance(Duration::from_secs(3)).await;
        }
        let current = records.borrow();
        let current = current.as_ref().unwrap();
        assert_eq!(current.runtime.id, runtime_id);
        assert!(current.resources_held);
        assert_eq!(current.restart_attempts, 0);
        if !stalled {
            assert_eq!(current.state, EnvironmentState::Running);
            assert!(!*test.backend.runtime_admission.borrow());
            assert_eq!(test.backend.retirements.load(Ordering::SeqCst), 0);
        }
        tokio::time::resume();
    }
}

#[tokio::test]
async fn explicit_control_failure_commits_without_a_monitor_tick() {
    let test = Fixture::new().await;
    let (send, _commands) = test.connect(test.status()).await;
    let mut status = test.status();
    status.phase = RuntimePhase::Failed;
    status.revision = 2;
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::StatusJson(
            serde_json::to_vec(&status).unwrap(),
        )),
    })
    .await
    .unwrap();
    assert!(!test.failed().await.resources_held);
}
#[tokio::test]
async fn required_service_failure_retires_route_without_a_monitor_tick() {
    let test = Fixture::new().await;
    let mut status = test.status();
    status.required_services.insert(
        "helper".into(),
        RequiredServiceStatus {
            phase: RequiredServicePhase::Ready,
            version: None,
            error: None,
        },
    );
    let (send, _commands) = test.connect(status.clone()).await;
    test.hub.wait_ready(&test.identity).await.unwrap();
    let baseline = test.backend.retirements.load(Ordering::SeqCst);
    status.revision += 1;
    status.required_services.get_mut("helper").unwrap().phase = RequiredServicePhase::Failed;
    // Execd remains Running so diagnostics and explicit cleanup stay available.
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::StatusJson(
            serde_json::to_vec(&status).unwrap(),
        )),
    })
    .await
    .unwrap();
    assert!(!test.failed().await.resources_held);
    assert!(test.backend.retirements.load(Ordering::SeqCst) > baseline);
}

#[tokio::test]
async fn stream_reconnect_keeps_execution_and_replays_latest_failure() {
    let test = Fixture::new().await;
    let (send, commands) = test.connect(test.status()).await;
    test.hub.wait_ready(&test.identity).await.unwrap();
    let baseline = test.backend.observations.load(Ordering::SeqCst);
    drop(send);
    drop(commands);
    tokio::time::timeout(Duration::from_secs(1), async {
        while test.hub.observed(&test.identity).unwrap().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        test.backend.records.borrow().as_ref().unwrap().state,
        EnvironmentState::Running
    );
    let mut status = test.status();
    status.phase = RuntimePhase::Failed;
    status.revision = 2;
    // A terminal Hello can retire its TCP transport before response headers
    // arrive. The replay must still commit failure without a backend poll.
    let _connection = test.connect_result(status).await;
    test.failed().await;
    assert_eq!(test.backend.observations.load(Ordering::SeqCst), baseline);
}

#[tokio::test]
async fn slow_stats_do_not_block_exit_or_restore_a_retired_sample() {
    let test = Fixture::new().await;
    test.backend.stats_delay.store(1000, Ordering::SeqCst);
    let node = test.node.clone();
    let sampling = tokio::spawn(async move {
        node.sample_metrics().await.unwrap();
    });
    while test.backend.stats.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    test.backend.live.send_replace(false);
    test.failed().await;
    assert!(
        !sampling.is_finished(),
        "exit handling must not wait for a slow sample"
    );
    sampling.await.unwrap();
    assert!(!test
        .node
        .environment_metrics()
        .contains("environment_id=\"event\""));
}

#[tokio::test]
async fn idle_deadline_uses_fresh_two_sided_barrier_without_polling() {
    let test = Fixture::with_lifecycle(serde_json::json!({"idle_timeout_seconds":1})).await;
    let (send, mut commands) = test.connect(test.status()).await;
    let baseline = test.backend.observations.load(Ordering::SeqCst);
    let first = tokio::time::timeout(Duration::from_secs(3), commands.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let operation: adx_protocol::runtime_stream::ControlOperation =
        serde_json::from_slice(&first.operation_json).unwrap();
    assert!(matches!(
        operation,
        adx_protocol::runtime_stream::ControlOperation::Quiesce {
            activity_revision: 1,
            ..
        }
    ));
    // New direct activity invalidates the cached idle decision at the runtime barrier.
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
            request_id: first.request_id,
            error_code: "CONFLICT".into(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    assert_eq!(
        test.backend.records.borrow().as_ref().unwrap().state,
        EnvironmentState::Running
    );
    let reopen = tokio::time::timeout(Duration::from_secs(3), commands.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        serde_json::from_slice::<adx_protocol::runtime_stream::ControlOperation>(
            &reopen.operation_json
        )
        .unwrap(),
        adx_protocol::runtime_stream::ControlOperation::ReopenIdle { .. }
    ));
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
            request_id: reopen.request_id,
            status_json: serde_json::to_vec(&test.status()).unwrap(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(3), commands.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
            request_id: second.request_id,
            status_json: serde_json::to_vec(&test.status()).unwrap(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut records = test.backend.records.subscribe();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if records
                .borrow_and_update()
                .as_ref()
                .is_some_and(|record| record.state == EnvironmentState::Deleted)
            {
                break;
            }
            records.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(test.backend.observations.load(Ordering::SeqCst), baseline);
    assert!(!*test.backend.live.borrow());
}

#[tokio::test]
async fn lost_control_stream_confirms_backend_only_after_recovery_grace() {
    let test = Fixture::new().await;
    let (send, commands) = test.connect(test.status()).await;
    test.hub.wait_ready(&test.identity).await.unwrap();
    let baseline = test.backend.observations.load(Ordering::SeqCst);
    drop(send);
    drop(commands);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(test.backend.observations.load(Ordering::SeqCst), baseline);
    tokio::time::timeout(Duration::from_secs(7), async {
        while test.backend.observations.load(Ordering::SeqCst) == baseline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        test.backend.records.borrow().as_ref().unwrap().state,
        EnvironmentState::Running
    );
    let (_send, _commands) = test.connect(test.status()).await;
    test.hub.wait_ready(&test.identity).await.unwrap();
    assert_eq!(
        test.backend.observations.load(Ordering::SeqCst),
        baseline + 1
    );
}

#[tokio::test]
async fn backend_failure_retries_cleanup_after_leaving_running() {
    let test = Fixture::new().await;
    test.backend.cleanup_failures.store(1, Ordering::SeqCst);
    test.backend.live.send_replace(false);
    let mut records = test.backend.records.subscribe();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if records.borrow_and_update().as_ref().is_some_and(|record| {
                record.state == EnvironmentState::Failed && !record.resources_held
            }) {
                break;
            }
            records.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(test.node.used(), Resources::default());
}

#[tokio::test]
async fn restart_deadline_is_bounded_and_does_not_require_a_monitor_tick() {
    let test = Fixture::with_lifecycle(serde_json::json!({
        "restart":{"max_attempts":1,"initial_backoff_seconds":1,"max_backoff_seconds":1}
    }))
    .await;
    test.backend.live.send_replace(false);
    let mut records = test.backend.records.subscribe();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if records.borrow_and_update().as_ref().is_some_and(|record| {
                record.state == EnvironmentState::Running && record.restart_attempts == 1
            }) {
                break;
            }
            records.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(*test.backend.live.borrow());
    test.backend.live.send_replace(false);
    let failed = test.failed().await;
    assert_eq!(failed.restart_attempts, 1);
    assert!(!failed.restart_pending);
    assert!(!failed.resources_held);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!*test.backend.live.borrow());
}

#[tokio::test]
async fn passive_commands_do_not_postpone_a_pending_restart() {
    let test = Fixture::with_lifecycle(serde_json::json!({
        "restart":{"max_attempts":1,"initial_backoff_seconds":1,"max_backoff_seconds":1}
    }))
    .await;
    let record = test.backend.records.borrow().as_ref().unwrap().clone();
    let handle = test
        .node
        .environment(record.spec, record.assignment)
        .unwrap();
    test.backend.live.send_replace(false);
    assert!(test.failed().await.restart_pending);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let record = handle.sync().await.unwrap().record;
            if record.state == EnvironmentState::Running && record.restart_attempts == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("passive commands must not keep moving the restart deadline");
}

#[tokio::test]
async fn lost_idle_barrier_reply_reopens_runtime_before_proxy_after_reconnect() {
    let test = Fixture::with_lifecycle(serde_json::json!({"idle_timeout_seconds":1})).await;
    let (send, mut commands) = test.connect(test.status()).await;
    let command = tokio::time::timeout(Duration::from_secs(3), commands.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        serde_json::from_slice::<adx_protocol::runtime_stream::ControlOperation>(
            &command.operation_json
        )
        .unwrap(),
        adx_protocol::runtime_stream::ControlOperation::Quiesce { .. }
    ));
    // Runtime may have closed admission; drop its reply and reconnect with full state.
    drop(send);
    drop(commands);
    tokio::time::timeout(Duration::from_secs(1), async {
        while test.hub.observed(&test.identity).unwrap().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(test.backend.reopens.load(Ordering::SeqCst), 0);
    let (send, mut commands) = test.connect(test.status()).await;
    let reopen = tokio::time::timeout(Duration::from_secs(4), commands.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        serde_json::from_slice::<adx_protocol::runtime_stream::ControlOperation>(
            &reopen.operation_json
        )
        .unwrap(),
        adx_protocol::runtime_stream::ControlOperation::ReopenIdle { .. }
    ));
    assert_eq!(test.backend.reopens.load(Ordering::SeqCst), 0);
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
            request_id: reopen.request_id,
            status_json: serde_json::to_vec(&test.status()).unwrap(),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while test.backend.reopens.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        test.backend.records.borrow().as_ref().unwrap().state,
        EnvironmentState::Running
    );
}

#[tokio::test]
async fn node_recovery_reopens_runtime_admission_before_publishing_route() {
    let test = Fixture::new().await;
    let (send, mut commands) = test.connect(test.status()).await;
    test.hub.wait_ready(&test.identity).await.unwrap();
    let node = test.node.clone();
    let record = test.backend.records.borrow().clone().unwrap();
    let recovering = tokio::spawn(async move { node.reconcile(vec![record]).await });
    let before = test.backend.activations.load(Ordering::SeqCst);
    loop {
        let command = tokio::time::timeout(Duration::from_secs(3), commands.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let operation: adx_protocol::runtime_stream::ControlOperation =
            serde_json::from_slice(&command.operation_json).unwrap();
        let reopened = matches!(
            operation,
            adx_protocol::runtime_stream::ControlOperation::ReopenIdle { .. }
        );
        assert!(
            reopened
                || matches!(
                    operation,
                    adx_protocol::runtime_stream::ControlOperation::Status
                )
        );
        assert_eq!(test.backend.activations.load(Ordering::SeqCst), before);
        send.send(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
                request_id: command.request_id,
                status_json: serde_json::to_vec(&test.status()).unwrap(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
        if reopened {
            break;
        }
    }
    tokio::time::timeout(Duration::from_secs(3), recovering)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(test.backend.activations.load(Ordering::SeqCst), before + 1);
}
