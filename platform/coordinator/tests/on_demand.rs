//! Real Redis and gRPC; runtime memory and object storage are controlled fixtures.
#[path = "common/inspection.rs"]
mod inspection;
use inspection::inspect as receive_inspection;
mod common;
#[path = "common/mounts.rs"]
mod mounts;
#[path = "common/node_reporting.rs"]
mod node_reporting;
#[path = "support/recovery_profile.rs"]
mod recovery_profile;
#[path = "common/redis_proxy.rs"]
pub mod redis_proxy;
#[path = "on_demand/retarget.rs"]
mod retarget;
#[path = "on_demand/source_session.rs"]
mod source_session;
#[path = "on_demand/stream_continuity.rs"]
mod stream_continuity;
use adx_checkpoint_storage::ObjectCheckpointStore;
use adx_coordinator::{rpc::CoordinatorRpc, storage::Session, Placement};
use adx_core::{EnvironmentRecord, EnvironmentSpec, Resources, Result};
use adx_protocol::{
    auth::{Peers, Principal},
    control as pb,
};
use adx_transport::rpc::{RpcChannel, RpcClient};
use adxlet::{
    checkpoint::CheckpointCooperation,
    rpc::{CoordinatorStateSink, NodeRpc},
    Adxlet, Durability, Readiness, Routes, RuntimeDriver, StateSink,
};
use async_trait::async_trait;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};

fn spec() -> EnvironmentSpec {
    let mut spec = EnvironmentSpec {
        access: None,
        envd: None,
        id: "sleep".into(),
        tenant_id: "tenant".into(),
        image: "image".into(),
        runtime_class: "test-runtime".into(),
        resources: Resources {
            cpu_millis: 100,
            memory_bytes: 128,
            disk_bytes: 0,
        },
        lifecycle: adx_core::lifecycle::LifecyclePolicy {
            pause: Some(adx_core::lifecycle::PausePolicy {
                storage: adx_core::lifecycle::CheckpointStorage::Shared,
                ..Default::default()
            }),
            ..Default::default()
        },
        snapshot_id: None,
        runtime_profile: None,
        env: Default::default(),
        priority: 0,
        scheduling: Default::default(),
        execution: Default::default(),
        run_policy: None,
        compatibility: None,
    };
    recovery_profile::qualify(&mut spec);
    spec
}
fn caller() -> Option<pb::CallerContext> {
    Some(pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    })
}

#[derive(Default)]
struct Backend {
    relay: Mutex<Option<Arc<data_plane_gateway::node::Relay>>>,
    versioned_routes: Mutex<Option<Arc<adxlet::routes::UdsRoutes>>>,
    running: Mutex<BTreeMap<String, adxlet::RuntimeObservation>>,
    restored: AtomicUsize,
    inventory_hold_ms: AtomicUsize,
    fail_inventory: AtomicBool,
    unsupported_checkpoint: AtomicBool,
    missing_recovery_profile: AtomicBool,
    incompatible_restore: AtomicBool,
    checkpoint_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    checkpoint_entered: tokio::sync::Notify,
    restore_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    restore_entered: tokio::sync::Notify,
    fail_after_gate: AtomicBool,
    restore_input_publication: Mutex<Option<bool>>,
    restore_input_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    lose_restore_result_ack: AtomicBool,
    lose_restore_result_publication: AtomicBool,
    forbid_overlapping_restore: AtomicBool,
}
#[async_trait]
impl RuntimeDriver for Backend {
    fn runtime_rootfs_identity(&self) -> Option<adxlet::RuntimeRootfsIdentity> {
        Some(adxlet::RuntimeRootfsIdentity {
            path: "/runtime/rootfs".into(),
            sha256: "c".repeat(64),
        })
    }
    fn recovery_profile(
        &self,
        spec: &EnvironmentSpec,
        _: Option<&adxlet::execd_history::VerifiedTree>,
        _: adx_core::checkpoint::CaptureMode,
    ) -> Result<BTreeMap<String, String>> {
        if self.missing_recovery_profile.load(Ordering::SeqCst) {
            return Ok(BTreeMap::new());
        }
        let mut profile = recovery_profile::qualify(&mut spec.clone());
        if let Some(bind) = spec.execd_bind() {
            profile.extend([
                ("ADX_RECOVERY_EXECD_BIND".into(), bind.root.clone()),
                (
                    "ADX_RECOVERY_EXECD_SHA256".into(),
                    bind.execd_digest().unwrap().into(),
                ),
                ("ADX_RECOVERY_EXECD_HISTORY".into(), "/runtime".into()),
            ]);
        }
        Ok(profile)
    }
    async fn inventory(&self) -> Result<Vec<adxlet::RuntimeObservation>> {
        if self.fail_inventory.load(Ordering::SeqCst) {
            return Err(adx_core::Error::Unavailable("inventory unavailable".into()));
        }
        let delay = self.inventory_hold_ms.load(Ordering::SeqCst);
        if delay != 0 {
            tokio::time::sleep(Duration::from_millis(delay as u64)).await;
        }
        Ok(self.running.lock().unwrap().values().cloned().collect())
    }
    async fn start(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        runtime: &str,
        generation: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        let spec = launch.spec;
        self.running.lock().unwrap().insert(
            runtime.into(),
            adxlet::RuntimeObservation {
                environment_id: spec.id.clone(),
                tenant_id: spec.tenant_id.clone(),
                runtime_id: runtime.into(),
                generation,
                running: true,
            },
        );
        Ok("127.0.0.1".parse().unwrap())
    }
    async fn is_running(&self, runtime: &str) -> Result<bool> {
        Ok(self.running.lock().unwrap().contains_key(runtime))
    }
    async fn set_network_policy(
        &self,
        runtime: &str,
        _: Option<&adx_core::execution::NetworkPolicy>,
        _: &[u16],
        _: Option<u16>,
    ) -> Result<()> {
        if self.is_running(runtime).await? {
            Ok(())
        } else {
            Err(adx_core::Error::Conflict)
        }
    }
    async fn remove(&self, runtime: &str) -> Result<()> {
        self.running.lock().unwrap().remove(runtime);
        Ok(())
    }
    async fn checkpoint_supported(&self, _: &str) -> Result<()> {
        if self.unsupported_checkpoint.load(Ordering::SeqCst) {
            return Err(adx_core::Error::UnsupportedCapability(
                adx_core::UnsupportedCapability::CheckpointRestore,
            ));
        }
        Ok(())
    }
    async fn checkpoint(&self, _: &str, path: &Path, _: Duration) -> Result<()> {
        let gate = self.checkpoint_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.checkpoint_entered.notify_one();
            gate.notified().await;
        }
        std::fs::write(path.join("memory"), b"continued-state:42").unwrap();
        Ok(())
    }
    async fn restore_from(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        runtime: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        source: adxlet::RestoreSource<'_>,
    ) -> Result<std::net::IpAddr> {
        if self.incompatible_restore.swap(false, Ordering::SeqCst) {
            return Err(adx_core::Error::Invalid(
                "checkpoint EROFS superblock is incompatible".into(),
            ));
        }
        let spec = launch.spec;
        assert_eq!(
            std::fs::read(source.path.join("memory")).unwrap(),
            b"continued-state:42"
        );
        if self.forbid_overlapping_restore.load(Ordering::SeqCst) {
            assert!(
                !self.running.lock().unwrap().values().any(|observation| {
                    observation.environment_id == spec.id && observation.running
                }),
                "source restore started before the surviving backend stopped"
            );
        }
        self.restored.fetch_add(1, Ordering::SeqCst);
        let ip = self.start(launch, runtime, generation, devices).await?;
        self.restore_entered.notify_one();
        let gate = self.restore_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if self.fail_after_gate.load(Ordering::SeqCst) {
            return Err(adx_core::Error::Unavailable(
                "node process terminated during restore".into(),
            ));
        }
        Ok(ip)
    }
}
#[async_trait]
impl Readiness for Backend {
    async fn activity(&self, _: &EnvironmentRecord) -> Result<(u64, u64)> {
        Ok((1, 0))
    }
    async fn wait_ready(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Routes for Backend {
    async fn activity(&self, _: &EnvironmentRecord) -> Result<(String, u64, u64)> {
        Ok(("relay".into(), 1, 0))
    }
    async fn begin_reconcile(&self) -> Result<()> {
        let routes = self.versioned_routes.lock().unwrap().clone();
        if let Some(routes) = routes {
            routes.begin_reconcile().await?;
        }
        Ok(())
    }
    async fn finish_reconcile(&self) -> Result<()> {
        let routes = self.versioned_routes.lock().unwrap().clone();
        if let Some(routes) = routes {
            routes.finish_reconcile().await?;
        }
        Ok(())
    }
    async fn activate(&self, record: &EnvironmentRecord) -> Result<()> {
        let routes = self.versioned_routes.lock().unwrap().clone();
        if let Some(routes) = routes {
            return routes.activate(record).await;
        }
        let relay = self.relay.lock().unwrap().clone();
        if let Some(relay) = relay {
            relay
                .activate_route(
                    record.spec.id.clone(),
                    record.runtime.id.clone(),
                    record.runtime.ip.unwrap(),
                )
                .await;
        }
        Ok(())
    }
    async fn retire(&self, record: &EnvironmentRecord) -> Result<()> {
        let routes = self.versioned_routes.lock().unwrap().clone();
        if let Some(routes) = routes {
            return routes.retire(record).await;
        }
        let relay = self.relay.lock().unwrap().clone();
        if let Some(relay) = relay {
            relay
                .retire_route(record.spec.id.clone(), record.runtime.id.clone())
                .await;
        }
        Ok(())
    }
    async fn retire_orphan(&self, _: &adxlet::RuntimeObservation) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl CheckpointCooperation for Backend {
    async fn prepare_plan(
        &self,
        _: &EnvironmentRecord,
        _: adxlet::checkpoint::PreparePlan,
    ) -> Result<adxlet::checkpoint::PreparedCheckpoint> {
        Ok(Default::default())
    }
    async fn abort_unstarted_until(
        &self,
        _: &EnvironmentRecord,
        _: &str,
        _: tokio::time::Instant,
    ) -> Result<()> {
        Ok(())
    }
}

struct RestorePublicationFault {
    coordinator: CoordinatorStateSink,
    backend: Arc<Backend>,
}

#[async_trait]
impl StateSink for RestorePublicationFault {
    async fn has_current_assignment(&self, record: &EnvironmentRecord) -> Result<bool> {
        self.coordinator.has_current_assignment(record).await
    }

    async fn prepare_execution(
        &self,
        record: &EnvironmentRecord,
        previous: &str,
    ) -> Result<EnvironmentSpec> {
        self.coordinator.prepare_execution(record, previous).await
    }

    async fn commit(&self, record: &EnvironmentRecord) -> Result<Durability> {
        self.commit_releasing(record, &[]).await
    }

    async fn commit_releasing(
        &self,
        record: &EnvironmentRecord,
        stopped: &[String],
    ) -> Result<Durability> {
        if record.state == adx_core::EnvironmentState::Paused
            && !record.execution_artifacts.is_empty()
        {
            let gate = self.backend.restore_input_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            let lost_ack = self
                .backend
                .restore_input_publication
                .lock()
                .unwrap()
                .take();
            if let Some(commit_first) = lost_ack {
                if commit_first {
                    self.coordinator.commit_releasing(record, stopped).await?;
                }
                return Ok(Durability::Journaled);
            }
        }
        if record.state == adx_core::EnvironmentState::Running
            && record.last_operation.as_ref().is_some_and(|op| {
                op.kind == adx_core::LifecycleKind::Resume && op.id.starts_with("task:")
            })
        {
            if self
                .backend
                .lose_restore_result_publication
                .load(Ordering::SeqCst)
            {
                return Ok(Durability::Journaled);
            }
            if self
                .backend
                .lose_restore_result_ack
                .swap(false, Ordering::SeqCst)
            {
                self.coordinator.commit_releasing(record, stopped).await?;
                return Ok(Durability::Journaled);
            }
        }
        self.coordinator.commit_releasing(record, stopped).await
    }

    async fn commit_deleted(
        &self,
        record: &EnvironmentRecord,
        cleanup: &[adx_core::CheckpointArtifact],
        stopped: &[String],
    ) -> Result<Durability> {
        self.coordinator
            .commit_deleted(record, cleanup, stopped)
            .await
    }
}

struct Worker {
    store: Arc<ObjectCheckpointStore>,
    sink: CoordinatorStateSink,
    manager: Arc<Adxlet>,
    backend: Arc<Backend>,
    report: pb::RegisterNodeRequest,
    task: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn channel(address: &str, principal: Principal) -> RpcChannel {
    RpcClient::network(principal).wrap(
        Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap(),
    )
}
async fn worker(
    id: &str,
    coordinator: &str,
    remote: Arc<object_store::memory::InMemory>,
    address: Option<&str>,
) -> Worker {
    worker_with_gate(id, coordinator, remote, address, None).await
}
async fn worker_with_gate(
    id: &str,
    coordinator: &str,
    remote: Arc<object_store::memory::InMemory>,
    address: Option<&str>,
    gate: Option<std::path::PathBuf>,
) -> Worker {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(Backend::default());
    let session = format!("{id}-{}", uuid::Uuid::new_v4());
    let sink = CoordinatorStateSink::with_rpc_channel(
        channel(coordinator, Principal::Node(id.into())).await,
        Duration::from_secs(2),
    )
    .unwrap()
    .with_session(session.clone());
    let store = Arc::new(
        ObjectCheckpointStore::new_scoped(
            "obs".into(),
            "test-shared".into(),
            remote,
            "checkpoints".into(),
            dir.path().into(),
            1024,
        )
        .unwrap(),
    );
    let manager = Arc::new(
        Adxlet::new(
            id.into(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
            Arc::new(RestorePublicationFault {
                coordinator: sink.clone(),
                backend: backend.clone(),
            }),
        )
        .with_checkpointing(store.clone(), backend.clone())
        .unwrap()
        .with_upgrade_control(
            gate.unwrap_or_else(|| dir.path().join("upgrade.json")),
            session.clone(),
        )
        .unwrap(),
    );
    manager
        .update_capacity(spec().resources, Duration::from_secs(60))
        .unwrap();
    let listener = TcpListener::bind(address.unwrap_or("127.0.0.1:0"))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let node = NodeRpc::new(manager.clone(), Peers::network(), session.clone());
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(pb::node_service_server::NodeServiceServer::new(node))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    Worker {
        store,
        sink,
        manager,
        backend,
        task,
        _dir: dir,
        report: pb::RegisterNodeRequest {
            node_id: id.into(),
            node_address: address.to_string(),
            proxy_address: format!("{id}:9002"),
            capacity: Some(spec().resources.into()),
            runtime_classes: vec!["test-runtime".into()],
            checkpoint_scopes: vec!["test-shared".into()],
            labels: recovery_profile::qualify(&mut spec())
                .into_iter()
                .chain([
                    ("ADX_CHECKPOINT_STORAGE".into(), "obs".into()),
                    ("ADX_CHECKPOINT_SCOPE".into(), "test-shared".into()),
                ])
                .collect(),
            session_id: session,
            heartbeat_sequence: 1,
            reconciling: true,
            ..Default::default()
        },
    }
}
async fn register(address: &str, worker: &mut Worker) {
    worker.manager.pause_lifecycle().await;
    worker
        .sink
        .reconnect(channel(address, Principal::Node(worker.report.node_id.clone())).await)
        .unwrap();
    worker.report.reconciling = true;
    worker.report.accepting_allocations = false;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, Principal::Node(worker.report.node_id.clone())).await,
    );
    client.register_node(worker.report.clone()).await.unwrap();
    let catalog = receive_inspection(
        client
            .inspect_node(pb::InspectNodeRequest {
                node_id: worker.report.node_id.clone(),
                session_id: worker.report.session_id.clone(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap()
    .into_inner();
    worker
        .manager
        .reconcile(
            catalog
                .records
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
        )
        .await
        .unwrap();
    worker.report.heartbeat_sequence += 1;
    worker.report.reconciling = false;
    worker.report.accepting_allocations = true;
    client.register_node(worker.report.clone()).await.unwrap();
}
struct Rig {
    _redis: common::Redis,
    session: Session,
    rpc: CoordinatorRpc,
    routes: adx_coordinator::routes::RoutePublisher,
    address: String,
    server: tokio::task::JoinHandle<()>,
    remote: Arc<object_store::memory::InMemory>,
    source: Worker,
    target: Worker,
}
impl Drop for Rig {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Rig {
    async fn new(timeout: Duration) -> Self {
        Self::with_ttl(timeout, 3600).await
    }
    async fn with_ttl(timeout: Duration, ttl_seconds: u64) -> Self {
        Self::with_spec(timeout, ttl_seconds, spec()).await
    }
    async fn with_spec(
        timeout: Duration,
        ttl_seconds: u64,
        specification: EnvironmentSpec,
    ) -> Self {
        let redis = common::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        Self::with_session(timeout, ttl_seconds, specification, redis, session).await
    }
    async fn with_session(
        timeout: Duration,
        ttl_seconds: u64,
        specification: EnvironmentSpec,
        redis: common::Redis,
        session: Session,
    ) -> Self {
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            timeout,
        )
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let service = rpc.clone();
        let routes =
            adx_coordinator::routes::RoutePublisher::new(session.clone(), Peers::network());
        routes.refresh().await.unwrap();
        let route_service = routes.clone();
        let auth_service = adx_coordinator::auth::AuthRpc::new(session.clone(), Peers::network());
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(pb::auth_service_server::AuthServiceServer::new(
                    auth_service,
                ))
                .add_service(pb::route_service_server::RouteServiceServer::new(
                    route_service,
                ))
                .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let remote = Arc::new(object_store::memory::InMemory::new());
        let mut source = worker("a", &address, remote.clone(), None).await;
        let mut target = worker("b", &address, remote.clone(), None).await;
        if specification.execd_bind().is_some() {
            for (worker, version) in [(&mut source, "a"), (&mut target, "b")] {
                let mut node = specification.clone();
                node.runtime_profile.as_mut().unwrap().bootstrap.root =
                    format!("/runtime/execd/{}", version.repeat(64));
                worker.report.runtime_classes = vec![node.runtime_class.clone()];
                worker.report.labels.extend(
                    worker
                        .backend
                        .recovery_profile(&node, None, adx_core::checkpoint::CaptureMode::Full)
                        .unwrap(),
                );
            }
        }
        register(&address, &mut source).await;
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&address, Principal::ApiServer).await,
        );
        let created = client
            .create_environment(pb::CreateEnvironmentRequest {
                request_id: String::new(),
                spec: Some(specification.into()),
                caller: caller(),
                schedule_timeout_seconds: 3,
                create_timeout_seconds: 10,
                create_deadline_unix_millis: 0,
                expected_assignment: None,
            })
            .await
            .unwrap()
            .into_inner();
        let record = created.record.unwrap();
        let mut node = pb::node_service_client::NodeServiceClient::new(
            channel(&source.report.node_address, Principal::ApiServer).await,
        );
        node.pause_environment(pb::PauseEnvironmentRequest {
            mode: 0,
            disconnect_streams_after_seconds: None,
            assignment: record.assignment,
            caller: caller(),
            operation_id: "pause-original".into(),

            node_session_id: String::new(),
            expected_revision: record.revision,
            retention: Some(adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds }.into()),
            timeout_seconds: 10,
        })
        .await
        .unwrap();
        register(&address, &mut target).await;
        Self {
            _redis: redis,
            session,
            rpc,
            routes,
            address,
            server,
            remote,
            source,
            target,
        }
    }
    async fn restart_coordinator(&mut self, register_nodes: bool) {
        self.restart_coordinator_with(
            register_nodes,
            Duration::from_secs(30),
            3,
            Duration::from_secs(600),
        )
        .await;
    }
    async fn restart_coordinator_with(
        &mut self,
        register_nodes: bool,
        heartbeat_timeout: Duration,
        unconfirmed_probe_failures: u32,
        unconfirmed_retention: Duration,
    ) {
        self.server.abort();
        let _ = (&mut self.server).await;
        self.session = self._redis.store().await.begin(1).await.unwrap();
        self.rpc = CoordinatorRpc::with_node_recovery_limits(
            self.session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
            heartbeat_timeout,
            unconfirmed_probe_failures,
            unconfirmed_retention,
        )
        .await
        .unwrap();
        let listener = TcpListener::bind(&self.address).await.unwrap();
        let service = self.rpc.clone();
        self.server = tokio::spawn(async move {
            Server::builder()
                .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        if register_nodes {
            for worker in [&mut self.source, &mut self.target] {
                worker.report.heartbeat_sequence += 1;
                worker.report.reconciling = true;
                register(&self.address, worker).await;
            }
        }
    }
    async fn resume(
        &self,
        traffic: bool,
    ) -> std::result::Result<pb::GetEnvironmentResponse, tonic::Status> {
        let role = if traffic {
            Principal::Ingress
        } else {
            Principal::ApiServer
        };
        pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&self.address, role).await,
        )
        .ensure_running(pb::EnsureRunningRequest {
            explicit_resume: false,
            run_timeout_seconds: None,
            expected_runtime_id: "sleep-1".into(),
            environment_id: "sleep".into(),
            caller: caller(),

            timeout_seconds: 3,
        })
        .await
        .map(tonic::Response::into_inner)
    }
}

async fn post_upgrade(
    address: std::net::SocketAddr,
    path: &str,
    body: serde_json::Value,
) -> serde_json::Value {
    upgrade_request(address, "POST", path, body.to_string()).await
}

async fn upgrade_request(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: String,
) -> serde_json::Value {
    let (status, body) = upgrade_response(address, method, path, body).await;
    assert_eq!(status, 200, "{body}");
    body
}

async fn upgrade_response(
    address: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: String,
) -> (u16, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/v1/node-upgrades/{path}")
    };
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(8), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let response = String::from_utf8(bytes).unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}

const MIGRATE_PATH: &str = "tasks/planned-migration/migrate";

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn drain_abort_settles_an_accepted_resume_before_fencing_the_source() {
    use serde_json::json;

    let rig = Rig::new(Duration::from_secs(2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let source = &rig.source.report;
    let binding = json!({
        "node_id": source.node_id, "node_session_id": source.session_id, "pod_uid": "source-pod"
    });
    post_upgrade(
        address,
        "tasks",
        json!({"task_id":"drain", "epoch":1, "namespace":"test", "daemonset_uid":"daemonset",
               "target_image":format!("image@sha256:{}", "d".repeat(64)), "nodes":[binding]}),
    )
    .await;
    post_upgrade(
        address,
        "tasks/drain/drain-node",
        json!({"task_id":"drain", "epoch":1, "operation_id":"prepare", "node_id":source.node_id,
               "node_session_id":source.session_id, "pod_uid":"source-pod"}),
    )
    .await;
    let accepted = rig.session.request_resume("sleep", 0).await.unwrap();
    assert!(accepted.resume.is_some());

    let freeze = json!({"task_id":"drain", "epoch":1, "operation_id":"freeze", "stage":"freeze"});
    let (status, body) =
        upgrade_response(address, "POST", "tasks/drain/abort", freeze.to_string()).await;
    assert_eq!(status, 409, "{body}");
    let task = upgrade_request(address, "GET", "tasks/drain", String::new()).await;
    assert_eq!(task["phase"], "Aborting");
    assert_eq!(task["nodes"]["a"]["phase"], "draining");

    rig.resume(false).await.unwrap();
    let resumed = rig.session.get("sleep").await.unwrap();
    assert_eq!(resumed.assignment, accepted.assignment);
    assert_eq!(
        resumed.result.unwrap().state,
        adx_core::EnvironmentState::Running
    );
    assert!(resumed.resume.is_none());
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    assert!(matches!(
        rig.session.request_resume("sleep", 0).await,
        Err(adx_core::Error::Unavailable(_))
    ));
    let frozen = post_upgrade(address, "tasks/drain/abort", freeze).await;
    assert_eq!(frozen["nodes"]["a"]["phase"], "evacuating");
    let mut reporting_node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::Node(source.node_id.clone())).await,
    );
    let mut report = source.clone();
    report.heartbeat_sequence += 1;
    report.accepting_allocations = false;
    report.admission_blockers = vec![pb::NodeAdmissionBlocker::DiskPressure as i32];
    reporting_node.register_node(report.clone()).await.unwrap();
    post_upgrade(
        address,
        "tasks/drain/abort",
        json!({"task_id":"drain", "epoch":1, "operation_id":"restore", "stage":"restore-original",
               "node_id":source.node_id, "node_session_id":source.session_id, "pod_uid":"source-pod"}),
    )
    .await;
    let aborted = post_upgrade(
        address,
        "tasks/drain/abort",
        json!({"task_id":"drain", "epoch":1, "operation_id":"finalize", "stage":"finalize", "template_restored":true}),
    )
    .await;
    assert_eq!(aborted["phase"], "Aborted");
    assert!(rig.source.manager.accepting_allocations());
    let snapshot = rig.session.snapshot().await.unwrap();
    let restored = &snapshot.nodes["a"];
    assert!(!restored.scheduling_paused);
    assert!(restored.upgrade_pause.is_none());
    assert!(!restored.node.available);

    report.heartbeat_sequence += 1;
    report.accepting_allocations = true;
    report.admission_blockers.clear();
    reporting_node.register_node(report).await.unwrap();
    assert!(
        rig.session.snapshot().await.unwrap().nodes["a"]
            .node
            .available
    );
    server.abort();
}

async fn prepare_migration(
    rig: &Rig,
    running: pb::EnvironmentRecord,
) -> (
    std::net::SocketAddr,
    tokio::task::JoinHandle<std::io::Result<()>>,
    serde_json::Value,
) {
    use serde_json::json;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let task = "planned-migration";
    let source = &rig.source.report;
    let binding = json!({
        "node_id": source.node_id, "node_session_id": source.session_id, "pod_uid": "source-pod"
    });
    post_upgrade(
        address,
        "tasks",
        json!({
            "task_id": task, "epoch": 1, "namespace": "test", "daemonset_uid": "daemonset",
            "target_image": format!("image@sha256:{}", "d".repeat(64)), "nodes": [binding]
        }),
    )
    .await;
    post_upgrade(
        address,
        "tasks/planned-migration/prepare-node",
        json!({
            "task_id": task, "epoch": 1, "operation_id": "prepare",
            "node_id": source.node_id, "node_session_id": source.session_id, "pod_uid": "source-pod"
        }),
    )
    .await;
    let migrate = json!({
        "task_id": task, "epoch": 1, "operation_id": "migrate",
        "environment_id": "sleep", "node_id": source.node_id, "node_session_id": source.session_id,
        "pod_uid": "source-pod", "target_node_id": rig.target.report.node_id,
        "expected_source_generation": running.assignment.unwrap().generation,
        "expected_source_revision": running.revision, "checkpoint_storage_alias": "obs"
    });
    (address, server, migrate)
}

async fn report(
    worker: &mut Worker,
    coordinator: &str,
    period: Duration,
) -> std::result::Result<(), tonic::Status> {
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(coordinator, Principal::Node(worker.report.node_id.clone())).await,
    );
    node_reporting::reconcile(
        &mut client,
        &mut worker.report,
        &worker.manager,
        Duration::from_secs(2),
        period,
    )
    .await
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn planned_migration_wakes_both_nodes_before_the_next_periodic_reconciliation() {
    run_planned_migration(spec()).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn planned_migration_running_bind_to_new_version() {
    let mut request = spec();
    request.runtime_class = "runsc".into();
    let runtime = request.runtime_profile.as_mut().unwrap();
    runtime.rootfs.runtime_class = "runsc".into();
    runtime.bootstrap.r#type = "bind".into();
    runtime.bootstrap.root = format!("/runtime/execd/{}", "a".repeat(64));
    runtime.bootstrap.entrypoint = vec![adx_core::runtime_profile::INIT_ENTRY.into()];
    runtime.bootstrap.target = "/__adx".into();
    run_planned_migration(request).await;
}

async fn run_planned_migration(request: EnvironmentSpec) {
    use tokio::time::{interval_at, timeout, Instant};

    let mut rig = Rig::with_spec(Duration::from_secs(4), 3600, request).await;
    let running = rig.resume(false).await.unwrap().record.unwrap();
    let (address, server, migrate) = prepare_migration(&rig, running).await;
    let operation = migrate.clone();
    let mut migration =
        tokio::spawn(async move { post_upgrade(address, MIGRATE_PATH, operation).await });

    let period = Duration::from_secs(60);
    let next_tick = Instant::now() + period;
    let mut source_tick = interval_at(next_tick, period);
    let mut target_tick = interval_at(next_tick, period);
    timeout(Duration::from_secs(3), async {
        tokio::join!(
            rig.source.manager.wait_for_reconciliation(&mut source_tick),
            rig.target.manager.wait_for_reconciliation(&mut target_tick)
        )
    })
    .await
    .expect("both ownership handoffs must be triggered before the first periodic tick");

    let (task, node) = timeout(Duration::from_millis(750), async {
        tokio::join!(
            upgrade_request(address, "GET", "tasks/planned-migration", String::new()),
            upgrade_request(address, "GET", "nodes/a/inspect", String::new())
        )
    })
    .await
    .expect("read requests must finish while migration is still in progress");
    assert_eq!(task["operations"]["migrate"]["phase"], "Assigned");
    assert_eq!(node["node_id"], "a");

    report(&mut rig.target, &rig.address, period).await.unwrap();
    assert!(
        timeout(Duration::from_millis(250), &mut migration)
            .await
            .is_err(),
        "target adoption alone cannot authorize Restore"
    );
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    report(&mut rig.source, &rig.address, period).await.unwrap();
    let completed = timeout(Duration::from_secs(3), &mut migration)
        .await
        .expect("migration should complete before the first periodic tick")
        .unwrap();
    assert_eq!(completed["node_id"], "b");
    assert_eq!(completed["state"], "Running");
    assert_eq!(
        post_upgrade(address, MIGRATE_PATH, migrate).await,
        completed
    );
    assert!(rig.source.backend.running.lock().unwrap().is_empty());
    assert_eq!(
        rig.source
            .manager
            .inspect_upgrade()
            .await
            .unwrap()
            .controllers,
        0
    );
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 1);
    let mut target = pb::node_service_client::NodeServiceClient::new(
        channel(&rig.target.report.node_address, Principal::Coordinator).await,
    );
    target
        .wake_node_reconciliation(pb::WakeNodeReconciliationRequest {
            node_session_id: rig.target.report.session_id.clone(),
        })
        .await
        .unwrap();
    timeout(
        Duration::from_secs(1),
        rig.target.manager.wait_for_reconciliation(&mut target_tick),
    )
    .await
    .unwrap();
    assert!(!rig.target.report.reconciling);
    report(&mut rig.target, &rig.address, period)
        .await
        .expect("a late wake on a reconciled session uses the ordinary report");
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn coordinator_autoscaling_http_queries_authoritative_node_ownership_without_credentials() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let pending = spec();
    let mut pending = EnvironmentSpec {
        id: "a-pending".into(),
        ..pending
    };
    let assignment = adx_core::Assignment {
        environment_id: pending.id.clone(),
        node_id: "a".into(),
        shard_id: 0,
        generation: 100,
        devices: vec![],
    };
    rig.session
        .reserve(pending.clone(), assignment)
        .await
        .unwrap();
    pending.id = "b-pending".into();
    pending.tenant_id = "other".into();
    rig.session
        .reserve(
            pending.clone(),
            adx_core::Assignment {
                environment_id: pending.id.clone(),
                node_id: "b".into(),
                shard_id: 0,
                generation: 101,
                devices: vec![],
            },
        )
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let rpc = rig.rpc.clone();
    let task = tokio::spawn(adx_coordinator::autoscaling::serve(listener, rpc));
    async fn call(
        address: std::net::SocketAddr,
        method: &str,
        path: &str,
    ) -> (u16, serde_json::Value) {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), socket.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8(bytes).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        (
            headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
            serde_json::from_str(body).unwrap(),
        )
    }
    let mut redis = redis::Client::open(rig._redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: String = redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async(&mut redis)
        .await
        .unwrap();
    let base = "/instance-manager/query-tenant-instances";
    let (code, page) = call(address, "GET", &format!("{base}?node_id=a&page_size=1")).await;
    assert_eq!(code, 200);
    assert_eq!(page["count"], 2);
    assert_eq!(page["instanceInfos"][0]["instanceID"], "a-pending");
    assert_eq!(page["instanceInfos"][0]["status"], "pending");
    assert_eq!(page["instanceInfos"][0]["resources_held"], true);
    let (_, page) = call(
        address,
        "GET",
        &format!("{base}?node_id=a&page_size=1&page=2"),
    )
    .await;
    assert_eq!(page["count"], 2);
    assert_eq!(page["instanceInfos"][0]["instanceID"], "sleep");
    assert_eq!(page["instanceInfos"][0]["resources_held"], false);
    assert_eq!(page["instanceInfos"][0]["node_id"], "a");
    for (filter, count) in [
        ("tenant_id=other", 1),
        ("instance_id=sleep&node_id=b", 0),
        ("node_id=a&page=9", 2),
    ] {
        let (code, page) = call(address, "GET", &format!("{base}?{filter}")).await;
        assert_eq!(code, 200);
        assert_eq!(page["count"], count);
    }
    for invalid in [
        "page=0",
        "page_size=1001",
        "page=18446744073709551615&page_size=1000",
        "node_id=",
        "node_id=a&node_id=b",
        "nodeId=a",
    ] {
        assert_eq!(
            call(address, "GET", &format!("{base}?{invalid}")).await.0,
            400
        );
    }
    assert_eq!(
        call(address, "GET", &format!("{base}?node_id=missing"))
            .await
            .0,
        404
    );
    let stats: redis::InfoDict = redis::cmd("INFO")
        .arg("COMMANDSTATS")
        .query_async(&mut redis)
        .await
        .unwrap();
    assert!(
        stats.get::<String>("cmdstat_hgetall").is_none(),
        "autoscaling sampling must use committed publication"
    );
    let (code, queue) = call(address, "GET", "/global-scheduler/scheduling_queue").await;
    assert_eq!(code, 200);
    assert_eq!(queue, serde_json::json!({"count": 0, "instanceInfos": []}));
    for (method, status, paused) in [("POST", "evicting", true), ("DELETE", "normal", false)] {
        let (code, body) = call(
            address,
            method,
            "/global-scheduler/node/localschedulingstatus?node_id=a",
        )
        .await;
        assert_eq!(code, 200);
        assert_eq!(body["status"], status);
        assert_eq!(
            rig.session.snapshot().await.unwrap().nodes["a"].scheduling_paused,
            paused
        );
        let (_, page) = call(address, "GET", &format!("{base}?node_id=a")).await;
        assert_eq!(page["node"]["scheduling_paused"], paused);
        if paused {
            assert_eq!(page["node"]["accepting_allocations"], false);
            let rpc_address = rig.address.clone();
            let create = tokio::spawn(async move {
                let mut queued = spec();
                queued.id = "http-queued".into();
                queued
                    .scheduling
                    .required_node
                    .push(adx_core::scheduling::LabelSelector {
                        expressions: vec![adx_core::scheduling::LabelRequirement {
                            key: "NODE_ID".into(),
                            op: adx_core::scheduling::SelectorOp::In,
                            values: vec!["a".into()],
                        }],
                        ..Default::default()
                    });
                pb::coordinator_service_client::CoordinatorServiceClient::new(
                    channel(&rpc_address, Principal::ApiServer).await,
                )
                .create_environment(pb::CreateEnvironmentRequest {
                    request_id: String::new(),
                    spec: Some(queued.into()),
                    caller: caller(),
                    schedule_timeout_seconds: 1,
                    create_timeout_seconds: 10,
                    create_deadline_unix_millis: 0,
                    expected_assignment: None,
                })
                .await
            });
            tokio::time::timeout(Duration::from_millis(900), async {
                loop {
                    let (code, queue) =
                        call(address, "GET", "/global-scheduler/scheduling_queue").await;
                    assert_eq!(code, 200);
                    if queue["count"] == 1 {
                        assert_eq!(queue["instanceInfos"][0]["instanceID"], "http-queued");
                        assert_eq!(queue["instanceInfos"][0]["resources"]["cpu"], "100m");
                        assert_eq!(
                            queue["instanceInfos"][0]["schedulingRequirements"],
                            serde_json::json!({"runtimeClass": "test-runtime"})
                        );
                        assert!(queue["instanceInfos"][0]["waitDurationMs"].is_string());
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(create.await.unwrap().is_err());
        }
    }
    assert_eq!(
        call(
            address,
            "POST",
            "/global-scheduler/node/localschedulingstatus"
        )
        .await
        .0,
        400
    );
    assert_eq!(
        call(
            address,
            "POST",
            "/global-scheduler/node/localschedulingstatus?node_id=missing"
        )
        .await
        .0,
        404
    );
    let mut reporting_node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(
            &rig.address,
            Principal::Node(rig.target.report.node_id.clone()),
        )
        .await,
    );
    let mut report = rig.target.report.clone();
    report.heartbeat_sequence += 1;
    report.accepting_allocations = false;
    report.admission_blockers = vec![
        pb::NodeAdmissionBlocker::DiskPressure as i32,
        pb::NodeAdmissionBlocker::MemoryPressure as i32,
        pb::NodeAdmissionBlocker::DiskOvercommit as i32,
    ];
    reporting_node.register_node(report.clone()).await.unwrap();
    let (code, page) = call(address, "GET", &format!("{base}?node_id=b")).await;
    assert_eq!(code, 200);
    assert_eq!(page["node"]["scheduling_paused"], false);
    assert_eq!(page["node"]["accepting_allocations"], false);
    assert_eq!(
        page["node"]["admission_blockers"],
        serde_json::json!(["disk_overcommit", "disk_pressure", "memory_pressure"])
    );
    assert_eq!(page["node"]["admission_session_id"], report.session_id);
    assert!(page["node"]["admission_heartbeat_age_millis"].is_u64());
    report.heartbeat_sequence += 1;
    report.admission_blockers.clear();
    reporting_node.register_node(report).await.unwrap();
    let (code, page) = call(address, "GET", &format!("{base}?node_id=b")).await;
    assert_eq!(code, 200);
    assert_eq!(page["node"]["accepting_allocations"], false);
    assert_eq!(
        page["node"]["admission_blockers"],
        serde_json::json!(["unknown"])
    );
    rig._redis.crash();
    let (code, page) = call(address, "GET", &format!("{base}?node_id=a")).await;
    assert_eq!(code, 200);
    assert_eq!(page["count"], 2);
    assert_eq!(page["node"]["scheduling_paused"], false);
    let (code, error) = call(
        address,
        "POST",
        "/global-scheduler/node/localschedulingstatus?node_id=a",
    )
    .await;
    assert_eq!(code, 503);
    assert_eq!(error["error"]["code"], "Unavailable");
    task.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn operator_pause_blocks_manual_and_traffic_restore_until_unpaused() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    client
        .set_node_scheduling(pb::SetNodeSchedulingRequest {
            node_id: "a".into(),
            accepting_allocations: false,
        })
        .await
        .unwrap();
    for traffic in [false, true] {
        let response = tokio::time::timeout(Duration::from_millis(150), rig.resume(traffic)).await;
        assert!(
            response.is_err(),
            "paused node accepted restore: {response:?}"
        );
        assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 0);
        assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    }
    client
        .set_node_scheduling(pb::SetNodeSchedulingRequest {
            node_id: "a".into(),
            accepting_allocations: true,
        })
        .await
        .unwrap();
    let restored = rig.resume(false).await.unwrap().record.unwrap();
    assert_eq!(restored.assignment.unwrap().node_id, "a");
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn multiple_ingress_and_manual_resume_restore_once_on_original_node() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let mut requests = Vec::new();
    for i in 0..12 {
        let address = rig.address.clone();
        requests.push(tokio::spawn(async move {
            pb::coordinator_service_client::CoordinatorServiceClient::new(
                channel(
                    &address,
                    if i % 2 == 0 {
                        Principal::Ingress
                    } else {
                        Principal::ApiServer
                    },
                )
                .await,
            )
            .ensure_running(pb::EnsureRunningRequest {
                explicit_resume: false,
                run_timeout_seconds: None,
                expected_runtime_id: "sleep-1".into(),
                environment_id: "sleep".into(),
                caller: caller(),

                timeout_seconds: 3,
            })
            .await
            .unwrap()
            .into_inner()
        }));
    }
    for request in requests {
        assert_eq!(
            request
                .await
                .unwrap()
                .record
                .unwrap()
                .assignment
                .unwrap()
                .node_id,
            "a"
        );
    }
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    assert_eq!(rig.source.backend.running.lock().unwrap().len(), 1);
    assert!(rig.session.get("sleep").await.unwrap().resume.is_none());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn incompatible_resume_stays_paused_until_new_demand() {
    for backend_rejects in [false, true] {
        let rig = Rig::new(Duration::from_secs(2)).await;
        let paused = rig.session.get("sleep").await.unwrap().result.unwrap();
        let backend = &rig.source.backend;
        backend
            .missing_recovery_profile
            .store(!backend_rejects, Ordering::SeqCst);
        backend
            .incompatible_restore
            .store(backend_rejects, Ordering::SeqCst);
        let error = rig.resume(false).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let reason = if backend_rejects {
            "checkpoint EROFS superblock"
        } else {
            "checkpoint recovery profile"
        };
        assert!(error.message().contains(reason));

        backend
            .missing_recovery_profile
            .store(false, Ordering::SeqCst);
        let rejected = rig.session.get("sleep").await.unwrap();
        assert!(rejected.resume.is_none());
        let result = rejected.result.unwrap();
        assert_eq!(result.state, adx_core::EnvironmentState::Paused);
        assert_eq!(result.checkpoint, paused.checkpoint);
        if !backend_rejects {
            assert_eq!(result, paused);
        }
        assert_eq!(rig.rpc.resume_pending().await.unwrap(), 0);
        assert_eq!(backend.restored.load(Ordering::SeqCst), 0);
        rig.resume(false).await.unwrap();
        assert_eq!(backend.restored.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn reject_cleanup_outlives_foreground_deadline() {
    let redis = common::Redis::new().await;
    let proxy = redis_proxy::Proxy::all_connections(&redis.url).await;
    let store =
        adx_coordinator::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(10))
            .await
            .unwrap();
    let session = store.begin(1).await.unwrap();
    let rig = Rig::with_session(Duration::from_secs(2), 3600, spec(), redis, session).await;
    let backend = &rig.source.backend;
    backend
        .missing_recovery_profile
        .store(true, Ordering::SeqCst);
    let pending = rig.session.request_resume("sleep", 1).await.unwrap();

    // Joining an existing wake is read-only. Hold the rejection CAS before Redis.
    proxy.hold_matching_command(b"wake-");
    let request = rig.resume(false);
    tokio::pin!(request);
    tokio::select! {
        _ = proxy.gate.reached.notified() => {}
        result = &mut request => panic!("Resume finished before rejection CAS: {result:?}"),
    }
    let error = request.await.unwrap_err();
    proxy.release();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        error.message(),
        "resume outcome unknown; retry the same Environment"
    );

    // This read follows the held CAS on the same Redis connection.
    let saved = rig.session.get("sleep").await.unwrap();
    assert_eq!(saved.result, pending.result);
    assert!(saved.resume.is_none());
    backend
        .missing_recovery_profile
        .store(false, Ordering::SeqCst);
    assert_eq!(rig.rpc.resume_pending().await.unwrap(), 0);
    assert_eq!(backend.restored.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn background_resume_keeps_demand_while_profile_is_incompatible() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let pending = rig.session.request_resume("sleep", 1).await.unwrap();
    rig.restart_coordinator(true).await;
    let backend = &rig.source.backend;
    backend
        .missing_recovery_profile
        .store(true, Ordering::SeqCst);
    assert_eq!(rig.rpc.resume_pending().await.unwrap(), 0);
    assert_eq!(
        rig.session.get("sleep").await.unwrap().resume,
        pending.resume
    );
    backend
        .missing_recovery_profile
        .store(false, Ordering::SeqCst);
    assert_eq!(rig.rpc.resume_pending().await.unwrap(), 1);
    assert_eq!(backend.restored.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn definite_local_capacity_rejection_restores_same_state_on_another_node() {
    use adx_checkpoint_storage::CheckpointAccess;
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    rig.source
        .manager
        .update_capacity(
            Resources {
                cpu_millis: 50,
                memory_bytes: 64,
                disk_bytes: 0,
            },
            Duration::from_secs(60),
        )
        .unwrap();
    let restored = rig.resume(false).await.unwrap().record.unwrap();
    let assignment = restored.assignment.unwrap();
    assert_eq!(assignment.node_id, "b");
    assert!(assignment.generation > 1);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 0);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 1);
    assert!(rig.source.backend.running.lock().unwrap().is_empty());
    assert_eq!(rig.target.backend.running.lock().unwrap().len(), 1);
    let checkpoint = rig
        .session
        .get("sleep")
        .await
        .unwrap()
        .result
        .unwrap()
        .checkpoint
        .unwrap()
        .artifact;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::Node("a".into())).await,
    );
    rig.source.report.heartbeat_sequence += 1;
    assert_eq!(
        client
            .register_node(rig.source.report.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    rig.source.manager.pause_lifecycle().await;
    rig.source.report.heartbeat_sequence += 1;
    rig.source.report.reconciling = true;
    rig.source.report.accepting_allocations = false;
    client
        .register_node(rig.source.report.clone())
        .await
        .unwrap();
    let catalog = receive_inspection(
        client
            .inspect_node(pb::InspectNodeRequest {
                node_id: "a".into(),
                session_id: rig.source.report.session_id.clone(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap()
    .into_inner();
    rig.source
        .manager
        .reconcile_retained(
            catalog
                .records
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            catalog
                .snapshots
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            catalog
                .delta
                .upsert
                .into_iter()
                .map(adx_core::CheckpointArtifact::try_from)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
        )
        .await
        .unwrap();
    rig.source.report.heartbeat_sequence += 1;
    rig.source.report.reconciling = false;
    rig.source.report.accepting_allocations = true;
    client
        .register_node(rig.source.report.clone())
        .await
        .unwrap();
    assert_eq!(rig.source.manager.drain().await.unwrap(), 0);
    rig.target
        .store
        .validate_artifact(&checkpoint)
        .await
        .unwrap();
    assert_eq!(rig.target.backend.running.lock().unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn all_nodes_reject_capacity_without_repeated_assignment_churn() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    for worker in [&rig.source, &rig.target] {
        worker
            .manager
            .update_capacity(
                Resources {
                    cpu_millis: 50,
                    memory_bytes: 64,
                    disk_bytes: 0,
                },
                Duration::from_secs(60),
            )
            .unwrap();
    }
    assert_eq!(
        rig.resume(true).await.unwrap_err().code(),
        tonic::Code::DeadlineExceeded
    );
    let stalled = rig.session.get("sleep").await.unwrap();
    assert_eq!(stalled.assignment.node_id, "b");
    assert_eq!(
        stalled.result.unwrap().state,
        adx_core::EnvironmentState::Paused
    );
    assert_eq!(stalled.resume.as_ref().unwrap().rejected_nodes.len(), 2);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 0);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    rig.rpc.resume_pending().await.unwrap();
    assert_eq!(
        rig.session.get("sleep").await.unwrap().assignment,
        stalled.assignment
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn transient_owner_rpc_deadline_waits_within_the_resume_budget() {
    let rig = Arc::new(Rig::new(Duration::from_millis(150)).await);
    let gate = Arc::new(tokio::sync::Notify::new());
    *rig.source.backend.restore_gate.lock().unwrap() = Some(gate.clone());
    let wake = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.resume(true).await })
    };
    rig.source.backend.restore_entered.notified().await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !wake.is_finished(),
        "a node RPC deadline must not end the longer caller resume budget"
    );
    let pending = rig.session.get("sleep").await.unwrap();
    assert_eq!(pending.assignment.node_id, "a");
    assert!(pending.resume.is_some());
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    gate.notify_one();
    let restored = wake.await.unwrap().unwrap().record.unwrap();
    assert_eq!(
        restored.state,
        adx_protocol::control::EnvironmentState::Running as i32
    );
    assert_eq!(restored.assignment.unwrap().node_id, "a");
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert_eq!(rig.source.backend.running.lock().unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn ambiguous_resume_deadline_retains_owner_and_never_starts_another_node() {
    for (ttl, before_input) in [(3600, false), (2, false), (2, true)] {
        ambiguous_resume_deadline(ttl, before_input).await;
    }
}

async fn ambiguous_resume_deadline(ttl: u64, before_input: bool) {
    let rig = Rig::with_ttl(Duration::from_millis(150), ttl).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    // A timed-out restore may be preparing its input or already executing.
    let blocked = if before_input {
        &rig.source.backend.restore_input_gate
    } else {
        &rig.source.backend.restore_gate
    };
    *blocked.lock().unwrap() = Some(gate.clone());
    let error = rig.resume(true).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    let pending = rig.session.get("sleep").await.unwrap();
    assert_eq!(pending.assignment.node_id, "a");
    assert!(!pending.resume.unwrap().local_rejected);
    assert_eq!(
        pending.result.unwrap().execution_artifacts.is_empty(),
        before_input
    );
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    gate.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if rig
                .session
                .get("sleep")
                .await
                .unwrap()
                .result
                .unwrap()
                .state
                == adx_core::EnvironmentState::Running
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        rig.resume(false)
            .await
            .unwrap()
            .record
            .unwrap()
            .assignment
            .unwrap()
            .node_id,
        "a"
    );
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn sleeping_node_loss_only_restores_after_demand() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    rig.session
        .invalidate_node("a", &rig.source.report.session_id)
        .await
        .unwrap();
    // Load the staged loss into the live catalog and only rejoin the survivor.
    // Production invalidation updates both storage and the live Coordinator.
    rig.restart_coordinator(false).await;
    rig.target.report.heartbeat_sequence += 1;
    register(&rig.address, &mut rig.target).await;
    assert_eq!(
        rig.session
            .get("sleep")
            .await
            .unwrap()
            .result
            .unwrap()
            .state,
        adx_core::EnvironmentState::Paused
    );
    assert_eq!(rig.rpc.recover_environments().await.unwrap(), 0);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    assert_eq!(
        rig.resume(true)
            .await
            .unwrap()
            .record
            .unwrap()
            .assignment
            .unwrap()
            .node_id,
        "b"
    );
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn cached_background_sweep_retries_a_live_committed_wake_after_timeout() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    client
        .set_node_scheduling(pb::SetNodeSchedulingRequest {
            node_id: "a".into(),
            accepting_allocations: false,
        })
        .await
        .unwrap();
    let error = client
        .ensure_running(pb::EnsureRunningRequest {
            explicit_resume: false,
            run_timeout_seconds: None,
            expected_runtime_id: "sleep-1".into(),
            environment_id: "sleep".into(),
            caller: caller(),
            timeout_seconds: 1,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(rig.session.get("sleep").await.unwrap().resume.is_some());
    client
        .set_node_scheduling(pb::SetNodeSchedulingRequest {
            node_id: "a".into(),
            accepting_allocations: true,
        })
        .await
        .unwrap();
    assert_eq!(rig.rpc.resume_pending().await.unwrap(), 1);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert!(rig.session.get("sleep").await.unwrap().resume.is_none());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn redis_restart_preserves_pending_wake_and_restore_point() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let pending = rig.session.request_resume("sleep", 1).await.unwrap();
    rig.restart_coordinator(true).await;
    rig._redis.crash();
    rig._redis.start().await;
    let after = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match rig.session.get("sleep").await {
                Ok(record) => break record,
                Err(adx_core::Error::Unavailable(_)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(after, pending);
    // Drive the production maintenance phase that repairs a reconnected store.
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 0);
    assert_eq!(rig.rpc.resume_pending().await.unwrap(), 1);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
}

/// relay-01: a Coordinator restart must not destroy the Envs of a node that
/// is alive but has not re-registered within the heartbeat grace. Ownership
/// is retained while the node is unconfirmed; a late registration confirms
/// it without a new identity.
#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn restart_retains_unconfirmed_node_ownership_until_registration() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let before = rig.session.get("sleep").await.unwrap();
    // Restart without re-registering, with a registration grace far shorter
    // than the node's report cadence: the false-invalidation window.
    rig.restart_coordinator_with(
        false,
        Duration::from_millis(300),
        3,
        Duration::from_secs(600),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    // Past the grace the node is unconfirmed, not lost. The liveness probe
    // finds the node process at its stored address; ownership survives.
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 0);
    let retained = rig.session.get("sleep").await.unwrap();
    assert!(!retained.invalidated);
    assert_eq!(retained.assignment, before.assignment);
    assert_eq!(retained.result, before.result);
    // A registration that arrives past the grace confirms the node; the
    // record is unchanged by the whole cycle.
    rig.source.report.heartbeat_sequence += 1;
    register(&rig.address, &mut rig.source).await;
    let confirmed = rig.session.get("sleep").await.unwrap();
    assert!(!confirmed.invalidated);
    assert_eq!(confirmed.assignment, before.assignment);
    assert_eq!(confirmed.result, before.result);
}

/// relay-01 negative: retention is bounded by evidence, not permanent. An
/// unconfirmed node whose stored address stops answering is declared lost
/// after the configured consecutive probe failures, while a live peer
/// retained in the same pass stays untouched.
#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn unconfirmed_node_declared_lost_after_failed_probes() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    // The node process is gone and will not register again; the peer stays
    // alive so the per-node isolation of the verdict is visible.
    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    rig.restart_coordinator_with(
        false,
        Duration::from_millis(300),
        2,
        Duration::from_secs(600),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    // First pass: one failed probe; retention holds.
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 0);
    assert!(!rig.session.get("sleep").await.unwrap().invalidated);
    // The second consecutive failure reaches the limit: the lost node's
    // ownership is revoked while the answering peer is retained.
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 1);
    assert!(rig.session.get("sleep").await.unwrap().invalidated);
}

/// relay-01 negative: a node that answers probes but never registers again
/// cannot be retained forever — the hard cap revokes its ownership.
#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn unconfirmed_retention_cap_expires_a_never_registering_node() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    rig.restart_coordinator_with(
        false,
        Duration::from_millis(200),
        1000,
        Duration::from_millis(1500),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    // Alive, answering, still inside the cap: retained.
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 0);
    assert!(!rig.session.get("sleep").await.unwrap().invalidated);
    // Past the cap the ownership is revoked even though the probes succeed.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 2);
    assert!(rig.session.get("sleep").await.unwrap().invalidated);
}

/// relay-01 guard: the fix must not turn real failures off. A node that
/// registered under this process and then went silent is expired by the
/// pre-existing heartbeat rule, immediately, without a probe.
#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn registered_node_silence_still_expires_without_probing() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    rig.restart_coordinator_with(
        true,
        Duration::from_millis(300),
        3,
        Duration::from_secs(600),
    )
    .await;
    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    // Refresh the peer so only the silent node is expired.
    rig.target.report.heartbeat_sequence += 1;
    register(&rig.address, &mut rig.target).await;
    assert_eq!(rig.rpc.expire_nodes().await.unwrap(), 1);
    assert!(rig.session.get("sleep").await.unwrap().invalidated);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn coordinator_restart_reconciles_the_durable_wake_without_new_identity() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let pending = rig.session.request_resume("sleep", 1).await.unwrap();
    rig.restart_coordinator(true).await;
    assert_eq!(
        rig.session.get("sleep").await.unwrap().resume,
        pending.resume
    );
    assert_eq!(rig.rpc.resume_pending().await.unwrap(), 1);
    assert_eq!(
        rig.session.get("sleep").await.unwrap().assignment,
        pending.assignment
    );
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn coordinator_restart_during_uncommitted_restore_cleans_then_retries() {
    coordinator_restart_uncommitted_restore(false).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn coordinator_restart_reconciles_uncommitted_restore_with_real_versioned_relay() {
    coordinator_restart_uncommitted_restore(true).await;
}

struct VersionedRelay {
    routes: Arc<adxlet::routes::UdsRoutes>,
    task: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}
impl Drop for VersionedRelay {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl VersionedRelay {
    async fn start() -> Self {
        use data_plane_gateway::node::route_control::proto::relay_service_server::RelayServiceServer;
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("relay.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let relay = Arc::new(
            data_plane_gateway::node::Relay::new(
                data_plane_gateway::common::protocol::GatewayPolicy::for_local_mock(vec![
                    "127.0.0.0/8".parse().unwrap(),
                ]),
            )
            .with_route_enforcement(),
        );
        let service = data_plane_gateway::node::route_control::BindingService::new(relay);
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(RelayServiceServer::new(service))
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
                .await
                .unwrap();
        });
        let routes =
            Arc::new(adxlet::routes::UdsRoutes::new(socket, Duration::from_secs(2)).unwrap());
        routes.begin_reconcile().await.unwrap();
        routes.finish_reconcile().await.unwrap();
        Self {
            routes,
            task,
            _directory: directory,
        }
    }
}

async fn coordinator_restart_uncommitted_restore(versioned_routes: bool) {
    let mut rig = Rig::new(Duration::from_millis(150)).await;
    let relay = if versioned_routes {
        Some(VersionedRelay::start().await)
    } else {
        None
    };
    if let Some(relay) = &relay {
        *rig.source.backend.versioned_routes.lock().unwrap() = Some(relay.routes.clone());
    }
    let gate = Arc::new(tokio::sync::Notify::new());
    *rig.source.backend.restore_gate.lock().unwrap() = Some(gate.clone());
    assert!(rig.resume(true).await.is_err());
    let pending = rig.session.get("sleep").await.unwrap();
    let orphan = rig
        .source
        .backend
        .running
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    assert_eq!(
        pending.result.as_ref().unwrap().state,
        adx_core::EnvironmentState::Paused
    );
    rig.server.abort();
    let _ = (&mut rig.server).await;
    rig.session = rig._redis.store().await.begin(1).await.unwrap();
    rig.rpc = CoordinatorRpc::new(
        rig.session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind(&rig.address).await.unwrap();
    let service = rig.rpc.clone();
    rig.server = tokio::spawn(async move {
        Server::builder()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    rig.source
        .sink
        // Keep publication rejected while every accepted retry drains. Otherwise
        // a queued sync can legitimately publish Running during re-registration,
        // and this fixture no longer tests an uncommitted execution.
        .reconnect(channel(&rig.address, Principal::Node("b".into())).await).unwrap();
    gate.notify_one();
    rig.source.manager.pause_lifecycle().await;
    let handle = rig
        .source
        .manager
        .environment(pending.spec.clone(), pending.assignment.clone())
        .unwrap();
    assert!(handle.sync().await.is_err());
    assert_eq!(
        rig.session
            .get("sleep")
            .await
            .unwrap()
            .result
            .unwrap()
            .state,
        adx_core::EnvironmentState::Paused
    );
    rig.source
        .sink
        .reconnect(channel(&rig.address, Principal::Node("a".into())).await)
        .unwrap();
    *rig.source.backend.restore_gate.lock().unwrap() = None;
    for worker in [&mut rig.source, &mut rig.target] {
        worker.report.heartbeat_sequence += 1;
        register(&rig.address, worker).await;
    }
    assert!(!rig
        .source
        .backend
        .running
        .lock()
        .unwrap()
        .contains_key(&orphan));
    assert_eq!(
        rig.session.get("sleep").await.unwrap().resume,
        pending.resume
    );
    let restored = rig.resume(false).await.unwrap().record.unwrap();
    assert_eq!(restored.assignment.unwrap().node_id, "a");
    assert_eq!(rig.source.backend.running.lock().unwrap().len(), 1);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 2);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn adxlet_restart_cleans_an_uncommitted_restore_before_retrying() {
    let mut rig = Rig::new(Duration::from_millis(150)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *rig.source.backend.restore_gate.lock().unwrap() = Some(gate.clone());
    assert!(rig.resume(true).await.is_err());
    let old = rig.source.backend.clone();
    old.fail_after_gate.store(true, Ordering::SeqCst);
    let old_runtime = old.running.lock().unwrap().keys().next().unwrap().clone();
    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    // A new node process uses the same execution backend and shared object store.
    let mut replacement = worker(
        "a",
        &rig.address,
        rig.remote.clone(),
        Some(&rig.source.report.node_address),
    )
    .await;
    // The old backend remains observable after process death. Copy its inventory
    // into the replacement fixture before authoritative reconciliation.
    *replacement.backend.running.lock().unwrap() = old.running.lock().unwrap().clone();
    gate.notify_one();
    tokio::task::yield_now().await;
    register(&rig.address, &mut replacement).await;
    assert!(!replacement
        .backend
        .running
        .lock()
        .unwrap()
        .contains_key(&old_runtime));
    rig.source = replacement;
    let restored = rig.resume(false).await.unwrap().record.unwrap();
    assert_eq!(restored.assignment.unwrap().node_id, "a");
    assert_eq!(rig.source.backend.running.lock().unwrap().len(), 1);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn first_traffic_through_multiple_real_ingress_instances_wakes_and_forwards() {
    multiple_ingress_traffic(false).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn timed_out_http_requests_retry_through_other_ingress_replicas_and_restore_once() {
    multiple_ingress_traffic(true).await;
}

async fn multiple_ingress_traffic(timeout_retry: bool) {
    use data_plane_gateway::{
        common::protocol::GatewayPolicy,
        ingress::{
            coordinator_routes::CoordinatorConnection, AccessKind, DataPlaneL4Connector,
            H2PoolConfig, Ingress, IngressAuthenticator, IngressRouteResolver, RouteStore,
        },
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    const KEY: &str = "valid-ingress-wake-test-key-at-least-32-bytes";
    rig.session
        .bootstrap_credential(
            KEY,
            &adx_coordinator::auth::Credential {
                tenant_id: "tenant".into(),
                administrator: false,
                expires_at_unix_seconds: 0,
                metadata: Default::default(),
            },
        )
        .await
        .unwrap();
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = backend.local_addr().unwrap().port();
    let executions = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let counted = executions.clone();
    let echo = tokio::spawn(async move {
        loop {
            let (mut socket, _) = backend.accept().await.unwrap();
            let counted = counted.clone();
            tokio::spawn(async move {
                if timeout_retry {
                    let mut request = Vec::new();
                    let mut byte = [0; 1];
                    while !request.ends_with(b"\r\n\r\n") {
                        if socket.read_exact(&mut byte).await.is_err() {
                            return;
                        }
                        request.extend_from_slice(&byte);
                    }
                    let request = String::from_utf8(request).unwrap();
                    assert!(!request
                        .to_ascii_lowercase()
                        .contains("x-adx-processing-timeout-ms"));
                    let id = request
                        .lines()
                        .find_map(|line| {
                            line.split_once(':')
                                .filter(|(key, _)| key.eq_ignore_ascii_case("x-adx-request-id"))
                                .map(|(_, value)| value.trim())
                        })
                        .unwrap()
                        .to_owned();
                    *counted.lock().unwrap().entry(id.clone()).or_default() += 1;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{id}",
                        id.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                    return;
                }
                let (mut read, mut write) = socket.split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    let relay = Arc::new(
        data_plane_gateway::node::Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
            .parse()
            .unwrap()]))
        .with_route_enforcement(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    rig.source.report.proxy_address = listener.local_addr().unwrap().to_string();
    rig.source.report.heartbeat_sequence += 1;
    *rig.source.backend.relay.lock().unwrap() = Some(relay.clone());
    register(&rig.address, &mut rig.source).await;
    let relay_task = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let relay = relay.clone();
            tokio::spawn(async move {
                let _ = relay.serve_h2(socket).await;
            });
        }
    });
    rig.session
        .advertise(
            "test",
            &format!("http://{}", rig.address),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    let publisher = {
        let routes = rig.routes.clone();
        tokio::spawn(async move {
            routes.run(Duration::from_millis(10)).await;
        })
    };
    let mut watchers = Vec::new();
    let mut ingresses = Vec::new();
    for _ in 0..3 {
        let store = Arc::new(RouteStore::new());
        let connection = Arc::new(CoordinatorConnection::new(serde_json::from_value(serde_json::json!({
            "redis_url":rig._redis.url, "namespace":"test", "tls":{"mode":"network"}, "rpc_timeout_seconds":2,
            "refresh_seconds":1, "auth_cache_seconds":1,"auth_cache_entries":10
        })).unwrap()).unwrap());
        watchers.push({
            let connection = connection.clone();
            let store = store.clone();
            tokio::spawn(async move {
                connection.run(store).await;
            })
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !store.ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let resolver = Arc::new(
            IngressRouteResolver::new(store)
                .stream_only()
                .with_demand_resolver(connection.clone()),
        );
        ingresses.push(Arc::new(
            Ingress::new(
                resolver,
                DataPlaneL4Connector::new(H2PoolConfig {
                    tls_config: None,
                    connections_per_node: 1,
                    max_connections_per_node: 1,
                    ..Default::default()
                }),
                IngressAuthenticator::with_verifier(connection),
                port,
                8765,
                "127.0.0.1:1",
                vec![],
            )
            .with_client_acl(vec!["127.0.0.0/8".parse().unwrap()], false),
        ));
    }
    let mut requests = Vec::new();
    assert!(ingresses[0]
        .open_l4_stream(
            "sleep",
            port,
            AccessKind::Direct,
            "invalid-key",
            "unauthorized-probe".into()
        )
        .await
        .is_err());
    assert!(rig.source.backend.restored.load(Ordering::SeqCst) <= 1);
    if timeout_retry {
        let gate = Arc::new(tokio::sync::Notify::new());
        *rig.source.backend.restore_gate.lock().unwrap() = Some(gate.clone());
        for i in 0..12 {
            let ingress = ingresses[i % 3].clone();
            requests.push(tokio::spawn(async move {
                let response =
                    ingress_http_attempt(ingress, port, KEY, &format!("logical-{i}"), 1000).await;
                assert!(response.starts_with("HTTP/1.1 503"), "{response}");
                assert!(response.contains("ENV_RESUMING"), "{response}");
                assert!(
                    response.contains("\"requestForwarded\":false"),
                    "{response}"
                );
            }));
        }
        for request in requests.drain(..) {
            request.await.unwrap();
        }
        assert!(
            executions.lock().unwrap().is_empty(),
            "timed-out requests must not reach the backend"
        );
        let intent = rig.session.get("sleep").await.unwrap().resume.unwrap();
        assert!(!intent.local_rejected);
        assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
        for i in 0..12 {
            // Every retry uses a different replica and the same timeout configured
            // for both HTTP attempts; each gateway has its own route store and pool.
            let ingress = ingresses[(i + 1) % 3].clone();
            requests.push(tokio::spawn(async move {
                let response =
                    ingress_http_attempt(ingress, port, KEY, &format!("logical-{i}"), 1000).await;
                assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                assert!(response.ends_with(&format!("logical-{i}")), "{response}");
            }));
        }
        // Retries are already waiting on other replicas while the original
        // physical restore is still gated. They must join its durable intent.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(executions.lock().unwrap().is_empty());
        assert_eq!(
            rig.session
                .get("sleep")
                .await
                .unwrap()
                .resume
                .unwrap()
                .operation_id,
            intent.operation_id
        );
        assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
        gate.notify_one();
        for request in requests.drain(..) {
            request.await.unwrap();
        }
        assert!(rig.session.get("sleep").await.unwrap().resume.is_none());
        let counts = executions.lock().unwrap();
        assert_eq!(counts.len(), 12);
        assert!(counts.values().all(|count| *count == 1));
    } else {
        for ingress in ingresses {
            requests.push(tokio::spawn(async move {
                let mut stream = ingress
                    .open_l4_stream(
                        "sleep",
                        port,
                        AccessKind::Direct,
                        KEY,
                        "first-business-request".into(),
                    )
                    .await
                    .unwrap();
                stream.write_all(b"resume-then-forward").await.unwrap();
                let mut response = [0u8; 19];
                stream.read_exact(&mut response).await.unwrap();
                assert_eq!(&response, b"resume-then-forward");
            }));
        }
        for request in requests {
            tokio::time::timeout(Duration::from_secs(5), request)
                .await
                .unwrap()
                .unwrap();
        }
    }
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    for task in watchers {
        task.abort();
    }
    publisher.abort();
    relay_task.abort();
    echo.abort();
}

async fn ingress_http_attempt(
    ingress: Arc<data_plane_gateway::ingress::Ingress>,
    port: u16,
    key: &str,
    request_id: &str,
    timeout_ms: u64,
) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let cert = include_bytes!("../../../gateway/tests/fixtures/ingress-cert.pem");
    let key_pem = include_bytes!("../../../gateway/tests/fixtures/ingress-key.pem");
    let certificates = rustls_pemfile::certs(&mut &cert[..])
        .collect::<std::io::Result<Vec<_>>>()
        .unwrap();
    let private_key = rustls_pemfile::private_key(&mut &key_pem[..])
        .unwrap()
        .unwrap();
    let server = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates.clone(), private_key)
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    for cert in certificates {
        roots.add(cert).unwrap();
    }
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = tokio::sync::watch::channel(false);
    let service = tokio::spawn(ingress.serve_http_tls(
        listener,
        tokio_rustls::TlsAcceptor::from(Arc::new(server)),
        stopped,
    ));
    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut socket = tokio_rustls::TlsConnector::from(Arc::new(client))
        .connect(
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            socket,
        )
        .await
        .unwrap();
    socket.write_all(format!("POST /sleep/{port}/invoke HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {key}\r\nX-ADX-Request-ID: {request_id}\r\nX-ADX-Processing-Timeout-Ms: {timeout_ms}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    shutdown.send(true).unwrap();
    service.await.unwrap().unwrap();
    String::from_utf8(response).unwrap()
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn delete_serializes_with_restore_and_fences_its_late_result() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *rig.source.backend.restore_gate.lock().unwrap() = Some(gate.clone());
    let wake = {
        let address = rig.address.clone();
        tokio::spawn(async move {
            pb::coordinator_service_client::CoordinatorServiceClient::new(
                channel(&address, Principal::Ingress).await,
            )
            .ensure_running(pb::EnsureRunningRequest {
                explicit_resume: false,
                run_timeout_seconds: None,
                environment_id: "sleep".into(),
                caller: caller(),

                timeout_seconds: 3,
                expected_runtime_id: "sleep-1".into(),
            })
            .await
        })
    };
    rig.source.backend.restore_entered.notified().await;
    let paused = rig.session.get("sleep").await.unwrap().result.unwrap();
    let mut node = pb::node_service_client::NodeServiceClient::new(
        channel(&rig.source.report.node_address, Principal::ApiServer).await,
    );
    let mut deleting = Box::pin(node.delete_environment(pb::DeleteEnvironmentRequest {
        expected_revision: None,
        assignment: Some(paused.assignment.clone().try_into().unwrap()),
        caller: caller(),
        failed_revision: None,

        node_session_id: String::new(),
        coordinator_epoch: 0,
        termination: None,
    }));
    assert!(futures_util::poll!(deleting.as_mut()).is_pending());
    gate.notify_one();
    let deleted = deleting.await.unwrap().into_inner();
    assert_eq!(
        deleted.record.unwrap().state,
        pb::EnvironmentState::Deleted as i32
    );
    let _ = wake.await.unwrap();
    assert!(rig.source.backend.running.lock().unwrap().is_empty());
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    assert!(rig.resume(true).await.is_err());
    let mut late = paused;
    late.state = adx_core::EnvironmentState::Running;
    late.revision += 10;
    late.resources_held = true;
    late.runtime.id = "sleep-1-r100".into();
    late.runtime.ip = Some("127.0.0.1".parse().unwrap());
    late.last_operation = Some(adx_core::CompletedOperation {
        id: "late-resume".into(),
        kind: adx_core::LifecycleKind::Resume,
        expected_revision: 4,
    });
    assert_eq!(
        rig.session.commit(late).await,
        Err(adx_core::Error::NotFound)
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn expired_dormant_restore_point_cannot_be_awakened() {
    let rig = Rig::with_ttl(Duration::from_secs(2), 1).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(
        rig.resume(true).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 0);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    rig.source.manager.expire_checkpoints().await.unwrap();
    assert_eq!(
        rig.session.get("sleep").await,
        Err(adx_core::Error::NotFound)
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn deletion_and_expiry_retire_dormancy_when_the_source_is_lost() {
    for expired in [false, true] {
        let mut rig = Rig::with_ttl(Duration::from_secs(2), if expired { 1 } else { 3600 }).await;
        rig.session
            .invalidate_node("a", &rig.source.report.session_id)
            .await
            .unwrap();
        if expired {
            // Load the staged lost-node catalog through startup, as production
            // invalidation normally updates the live Coordinator cache itself.
            rig.restart_coordinator(false).await;
            tokio::time::sleep(Duration::from_millis(1100)).await;
            assert_eq!(rig.rpc.expire_dormant().await.unwrap(), 1);
        } else {
            let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                channel(&rig.address, Principal::ApiServer).await,
            );
            let result = client
                .retire_dormant(pb::RetireDormantRequest {
                    environment_id: "sleep".into(),
                    caller: caller(),
                    termination: None,
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                result.record.unwrap().state,
                pb::EnvironmentState::Deleted as i32
            );
        }
        assert_eq!(
            rig.session.get("sleep").await,
            Err(adx_core::Error::NotFound)
        );
        assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
        assert!(rig.resume(true).await.is_err());
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn quota_termination_retire_keeps_the_failed_record_and_blocks_recovery() {
    let rig = Rig::with_ttl(Duration::from_secs(2), 3600).await;
    // Make the retained checkpoint local so retirement must enqueue its
    // deletion: a shared artifact is already covered by the registry, while a
    // local one has no other owner after the references are cleared.
    let stored = rig.session.get("sleep").await.unwrap();
    let mut paused = stored.result.clone().unwrap();
    paused.revision += 1;
    let checkpoint = paused.checkpoint.as_mut().unwrap();
    checkpoint.artifact.storage = "local".into();
    checkpoint.artifact.scope.clear();
    let local_artifact = checkpoint.artifact.clone();
    rig.session.commit(paused).await.unwrap();
    rig.session
        .invalidate_node("a", &rig.source.report.session_id)
        .await
        .unwrap();
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    let result = client
        .retire_dormant(pb::RetireDormantRequest {
            environment_id: "sleep".into(),
            caller: caller(),
            termination: Some(pb::Termination {
                reason: pb::termination::TerminationReason::WorkspaceQuotaExceeded as i32,
                message: "workspace usage exceeds quota".into(),
                quota: Some(pb::WorkspaceQuota {
                    host_path: "/mnt/sfs/workspaces/tenant-a/user-1".into(),
                    quota_bytes: 1_099_511_627_776,
                    usage_bytes: 1_154_483_189_186,
                    sampled_at_unix_millis: 1_767_168_000_000,
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    let record = result.record.unwrap();
    assert_eq!(record.state, pb::EnvironmentState::Failed as i32);
    let failure = record.failure.unwrap();
    assert_eq!(
        failure.reason,
        pb::runtime_failure::Reason::WorkspaceQuotaExceeded as i32
    );
    assert_eq!(failure.quota.unwrap().quota_bytes, 1_099_511_627_776);
    // Clearing the local checkpoint reference and enqueuing its deletion are
    // one durable commit: the outbox must retain the retired artifact.
    let cleanups = rig.session.checkpoint_cleanups().await.unwrap();
    assert!(
        cleanups
            .iter()
            .any(|cleanup| cleanup.artifacts.contains(&local_artifact)),
        "local checkpoint missing from cleanup outbox: {cleanups:?}"
    );
    // The retained Failed record still answers reads and still blocks resume.
    let stored = rig.session.get("sleep").await.unwrap();
    assert_eq!(
        stored.result.as_ref().unwrap().state,
        adx_core::EnvironmentState::Failed
    );
    assert!(rig.resume(true).await.is_err());
    // EnsureRunning answers as a structured terminal rejection.
    let error = client
        .ensure_running(pb::EnsureRunningRequest {
            explicit_resume: false,
            environment_id: "sleep".into(),
            caller: caller(),
            timeout_seconds: 1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(adx_protocol::quota_recovery_blocked(&error).is_some());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn quota_terminated_record_is_releasable_by_plain_delete_after_node_loss() {
    let rig = Rig::with_ttl(Duration::from_secs(2), 3600).await;
    rig.session
        .invalidate_node("a", &rig.source.report.session_id)
        .await
        .unwrap();
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    let terminated = client
        .retire_dormant(pb::RetireDormantRequest {
            environment_id: "sleep".into(),
            caller: caller(),
            termination: Some(pb::Termination {
                reason: pb::termination::TerminationReason::WorkspaceQuotaExceeded as i32,
                message: "workspace usage exceeds quota".into(),
                quota: Some(pb::WorkspaceQuota {
                    host_path: "/mnt/sfs/workspaces/tenant-a/user-1".into(),
                    quota_bytes: 1_099_511_627_776,
                    usage_bytes: 1_154_483_189_186,
                    sampled_at_unix_millis: 1_767_168_000_000,
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        terminated.record.unwrap().state,
        pb::EnvironmentState::Failed as i32
    );
    // The original node stays invalidated: a plain delete must still release
    // the Failed record and its name without any node participation.
    let released = client
        .retire_dormant(pb::RetireDormantRequest {
            environment_id: "sleep".into(),
            caller: caller(),
            termination: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        released.record.unwrap().state,
        pb::EnvironmentState::Deleted as i32
    );
    assert_eq!(
        rig.session.get("sleep").await,
        Err(adx_core::Error::NotFound)
    );
    // The name is free again: a same-name create must land on the surviving
    // node. The denied host path is not on the denylist here, so admission
    // itself is not what this case exercises; it proves the retained record no
    // longer owns the identity.
    let recreated = client
        .create_environment(pb::CreateEnvironmentRequest {
            request_id: String::new(),
            spec: Some(spec().into()),
            caller: caller(),
            schedule_timeout_seconds: 3,
            create_timeout_seconds: 10,
            create_deadline_unix_millis: 0,
            expected_assignment: None,
        })
        .await
        .unwrap()
        .into_inner();
    let record = recreated.record.unwrap();
    assert_eq!(record.spec.as_ref().unwrap().id, "sleep");
    assert_eq!(
        record.assignment.as_ref().unwrap().node_id,
        "b",
        "the replacement must avoid the invalidated node"
    );
    assert_ne!(
        record.state,
        pb::EnvironmentState::Failed as i32,
        "the replacement must not inherit the quota failure"
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn rejecting_a_live_node_retirement_leaves_global_recovery_untouched() {
    let rig = Rig::with_ttl(Duration::from_secs(2), 3600).await;
    // A settled quota failure whose node is still valid. The retirement is
    // ineligible because nothing invalidated the node, and that refusal must
    // not close the global gate: doing so clears node session authority and
    // stalls unrelated control-plane work.
    let stored = rig.session.get("sleep").await.unwrap();
    let mut record = stored.result.clone().unwrap();
    record.revision += 1;
    record.state = adx_core::EnvironmentState::Failed;
    record.resources_held = false;
    record.checkpoint = None;
    record.failure = Some(adx_core::RuntimeFailure {
        reason: adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded,
        exit_code: None,
        probe_failure: None,
        quota: Some(adx_core::WorkspaceQuota {
            host_path: "/mnt/sfs/workspaces/tenant-a".into(),
            quota_bytes: 1,
            usage_bytes: 2,
            sampled_at_unix_millis: 3,
        }),
        message: "workspace usage exceeds quota".into(),
    });
    rig.session.commit(record).await.unwrap();
    assert!(
        rig.rpc.environment_metrics().await.is_ok(),
        "recovery must be healthy before the rejected retirement"
    );
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    let error = client
        .retire_dormant(pb::RetireDormantRequest {
            environment_id: "sleep".into(),
            caller: caller(),
            termination: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        rig.rpc.environment_metrics().await.is_ok(),
        "an expected refusal must not close the global recovery gate"
    );
    // The refused record is untouched, so the record and its name still stand.
    assert_eq!(
        rig.session
            .get("sleep")
            .await
            .unwrap()
            .result
            .unwrap()
            .state,
        adx_core::EnvironmentState::Failed
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn ordinary_failure_is_not_retirable_without_its_node() {
    let rig = Rig::with_ttl(Duration::from_secs(2), 3600).await;
    let stored = rig.session.get("sleep").await.unwrap();
    let mut record = stored.result.clone().unwrap();
    record.revision += 1;
    record.state = adx_core::EnvironmentState::Failed;
    record.resources_held = false;
    record.checkpoint = None;
    record.failure = Some(adx_core::RuntimeFailure {
        reason: adx_core::RuntimeFailureReason::OomKilled,
        exit_code: Some(137),
        probe_failure: None,
        quota: None,
        message: "environment backend was OOM-killed".into(),
    });
    rig.session.commit(record).await.unwrap();
    rig.session
        .invalidate_node("a", &rig.source.report.session_id)
        .await
        .unwrap();
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    // Only a settled quota termination may bypass the node; an ordinary failure
    // keeps requiring it so the restart policy stays authoritative.
    let error = client
        .retire_dormant(pb::RetireDormantRequest {
            environment_id: "sleep".into(),
            caller: caller(),
            termination: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        rig.session
            .get("sleep")
            .await
            .unwrap()
            .result
            .unwrap()
            .state,
        adx_core::EnvironmentState::Failed
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn quota_failed_checkpoint_is_not_recovered_or_cleared() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let stored = rig.session.get("sleep").await.unwrap();
    let mut record = stored.result.clone().unwrap();
    record.revision += 1;
    record.state = adx_core::EnvironmentState::Failed;
    record.failure = Some(adx_core::RuntimeFailure {
        reason: adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded,
        exit_code: None,
        probe_failure: None,
        quota: Some(adx_core::WorkspaceQuota {
            host_path: "/mnt/sfs/workspaces/tenant-a".into(),
            quota_bytes: 1,
            usage_bytes: 2,
            sampled_at_unix_millis: 3,
        }),
        message: "workspace usage exceeds quota".into(),
    });
    rig.session.commit(record).await.unwrap();
    rig.session
        .invalidate_node("a", &rig.source.report.session_id)
        .await
        .unwrap();

    assert_eq!(rig.rpc.recover_environments().await.unwrap(), 0);
    let stored = rig.session.get("sleep").await.unwrap();
    assert_eq!(stored.assignment.node_id, "a");
    let record = stored.result.unwrap();
    assert_eq!(record.state, adx_core::EnvironmentState::Failed);
    assert_eq!(
        record.failure.as_ref().map(|failure| failure.reason),
        Some(adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded)
    );
    assert!(record.checkpoint.is_some());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn background_resume_round_does_not_starve_later_intents() {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let template = rig.session.get("sleep").await.unwrap().result.unwrap();
    for index in 0..16 {
        let id = format!("a-blocked-{index:02}");
        let mut record = template.clone();
        record.spec.id = id.clone();
        record.assignment.environment_id = id.clone();
        record.assignment.node_id = "b".into();
        record.assignment.generation = index + 2;
        record.runtime.id = format!("{id}-{}", index + 2);
        record.checkpoint.as_mut().unwrap().source_runtime_id = record.runtime.id.clone();
        rig.session
            .reserve(record.spec.clone(), record.assignment.clone())
            .await
            .unwrap();
        rig.session.commit(record).await.unwrap();
        rig.session.request_resume(&id, 1).await.unwrap();
    }
    rig.session.request_resume("sleep", 1).await.unwrap();
    // Only the source rejoins. The blocked intents must not prevent two bounded
    // rounds from reaching it, regardless of the randomized catalog shard order.
    rig.restart_coordinator(false).await;
    rig.source.report.heartbeat_sequence += 1;
    rig.source.report.reconciling = true;
    register(&rig.address, &mut rig.source).await;
    let completed =
        rig.rpc.resume_pending().await.unwrap() + rig.rpc.resume_pending().await.unwrap();
    assert_eq!(completed, 1);
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert!(rig.session.get("sleep").await.unwrap().resume.is_none());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn original_checkpoint_cache_pressure_does_not_reject_resume() {
    use adx_checkpoint_storage::CheckpointAccess;
    let rig = Rig::new(Duration::from_secs(2)).await;
    let stage = rig.source.store.begin_capture().await.unwrap();
    std::fs::write(stage.join("occupied"), vec![42; 1024]).unwrap();
    let artifact = rig.source.store.seal(&stage).await.unwrap();
    let active = rig.source.store.prepare_restore(&artifact).await.unwrap();
    let restored = rig.resume(false).await.unwrap().record.unwrap();
    assert_eq!(restored.assignment.unwrap().node_id, "a");
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    assert_eq!(
        std::fs::read(active.join("occupied")).unwrap(),
        vec![42; 1024]
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn local_checkpoint_waits_for_volume_without_rejecting_its_owner_node() {
    resume_with_volume(false).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn missing_volume_domain_during_failover_preserves_pending_resume() {
    resume_with_volume(true).await;
}

async fn resume_with_volume(lost_owner: bool) {
    use adx_core::{
        execution::{Mount, MountSource},
        volumes::{AccessMode, StorageDomain, VolumeRef, VolumeSource, VolumeSpec},
    };
    let redis = common::Redis::new().await;
    let proxy = redis_proxy::Proxy::new(&redis.url).await;
    let store =
        adx_coordinator::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(2))
            .await
            .unwrap();
    let session = store.begin(1).await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let relative = directory
        .path()
        .strip_prefix("/")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    std::fs::create_dir(directory.path().join("workspace")).unwrap();
    let backend = mounts::backend_id(std::path::Path::new("/"));
    let domains = BTreeMap::from([(
        "test".into(),
        StorageDomain {
            dynamic_nodes: false,
            backend_id: backend,
            node_roots: BTreeMap::from([("a".into(), "/".into())]),
            base_path: None,
            tenant_paths: BTreeMap::from([("tenant".into(), relative.clone())]),
        },
    )]);
    let volume = session
        .ensure_volume(
            VolumeSpec {
                tenant_id: "tenant".into(),
                id: "workspace".into(),
                source: VolumeSource::Directory {
                    storage_domain: "test".into(),
                    path: format!("{relative}/workspace"),
                },
                access_mode: AccessMode::Exclusive,
                create_if_missing: false,
                create_options: None,
            },
            &domains,
        )
        .await
        .unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_volume_domains(domains.clone())
    .unwrap();
    let config = rpc.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(
                pb::volume_execution_service_server::VolumeExecutionServiceServer::new(rpc.clone()),
            )
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(rpc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let remote = Arc::new(object_store::memory::InMemory::new());
    let mut source = worker("a", &address, remote.clone(), None).await;
    register(&address, &mut source).await;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&address, Principal::ApiServer).await,
    );
    let request = |spec: EnvironmentSpec| pb::CreateEnvironmentRequest {
        request_id: String::new(),
        spec: Some(spec.into()),
        caller: caller(),
        schedule_timeout_seconds: 3,
        create_timeout_seconds: 10,
        create_deadline_unix_millis: 0,
        expected_assignment: None,
    };
    let mut desired = spec();
    if !lost_owner {
        desired.lifecycle.pause.as_mut().unwrap().storage =
            adx_core::lifecycle::CheckpointStorage::Local;
    }
    desired.execution.mounts.push(Mount {
        kind: "bind".into(),
        target: "/workspace".into(),
        options: vec!["rw".into()],
        source: MountSource::Volume(VolumeRef {
            id: "workspace".into(),
            uid: Some(volume.uid),
        }),
        create_if_missing: false,
        create_options: None,
    });
    let created = client
        .create_environment(request(desired.clone()))
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    let mut node = pb::node_service_client::NodeServiceClient::new(
        channel(&source.report.node_address, Principal::ApiServer).await,
    );
    let paused = node
        .pause_environment(pb::PauseEnvironmentRequest {
            mode: 0,
            disconnect_streams_after_seconds: None,
            node_session_id: String::new(),
            assignment: created.assignment,
            caller: caller(),
            operation_id: "pause-volume".into(),
            expected_revision: created.revision,
            retention: Some(adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds: 600 }.into()),
            timeout_seconds: 10,
        })
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    let storage = &paused
        .checkpoint
        .as_ref()
        .unwrap()
        .artifact
        .as_ref()
        .unwrap()
        .storage;
    if lost_owner {
        assert_ne!(storage, "local");
        session
            .invalidate_node("a", &source.report.session_id)
            .await
            .unwrap();
    } else {
        assert_eq!(storage, "local");
    }
    // A missing storage domain is rejected before sending a restore RPC.
    config.clone().with_volume_domains(BTreeMap::new()).unwrap();
    let error = client
        .ensure_running(pb::EnsureRunningRequest {
            environment_id: "sleep".into(),
            caller: caller(),
            timeout_seconds: 5,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.message().contains("unknown Volume storage domain"));
    if lost_owner {
        assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
        let stored = session.get("sleep").await.unwrap();
        assert!(stored.invalidated && stored.resume.is_some());
        server.abort();
        return;
    }
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    config.clone().with_volume_domains(domains).unwrap();
    assert!(session.get("sleep").await.unwrap().resume.is_none());
    assert_eq!(config.resume_pending().await.unwrap(), 0);

    let mut holder = desired;
    holder.id = "holder".into();
    let holder = client
        .create_environment(request(holder))
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    // The volume lookup for sleep follows the initial resume admission reads.
    // Start observing retries only once Redis has answered that lookup.
    proxy.hold_matching_response(br#"["environment:sleep"]"#);
    let mut waking_client = client.clone();
    let mut waking = tokio::spawn(async move {
        waking_client
            .ensure_running(pb::EnsureRunningRequest {
                explicit_resume: false,
                run_timeout_seconds: None,
                environment_id: "sleep".into(),
                caller: caller(),
                timeout_seconds: 5,
                expected_runtime_id: String::new(),
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), proxy.gate.reached.notified())
        .await
        .expect("resume must reach the volume lookup");
    proxy.gate.commands.lock().unwrap().clear();
    proxy.release();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut waking)
            .await
            .is_err()
    );
    assert!(
        !proxy
            .gate
            .commands
            .lock()
            .unwrap()
            .iter()
            .any(|command| command.as_slice() == b"HMGET"),
        "volume wait reread Redis"
    );
    let waiting = session.get("sleep").await.unwrap();
    assert!(!waiting.resume.as_ref().unwrap().local_rejected);
    assert_eq!(
        waiting.result.as_ref().unwrap().runtime.id,
        paused.runtime.as_ref().unwrap().id
    );
    assert_eq!(source.backend.restored.load(Ordering::SeqCst), 0);
    // A Volume wait on a does not hold the scheduler or block an inline workload on b.
    let mut other = worker("b", &address, remote, None).await;
    register(&address, &mut other).await;
    let mut unrelated = spec();
    unrelated.id = "unrelated".into();
    let unrelated = client
        .create_environment(request(unrelated))
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    assert_eq!(unrelated.assignment.as_ref().unwrap().node_id, "b");
    node.delete_environment(pb::DeleteEnvironmentRequest {
        expected_revision: None,

        assignment: holder.assignment,
        caller: caller(),
        failed_revision: None,
        node_session_id: String::new(),
        coordinator_epoch: 0,
        termination: None,
    })
    .await
    .unwrap();
    let running = waking.await.unwrap().unwrap().into_inner().record.unwrap();
    assert_eq!(running.state, pb::EnvironmentState::Running as i32);
    assert_eq!(running.assignment, paused.assignment);
    assert_eq!(source.backend.restored.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn resume_duration_survives_delayed_followup_on_original_and_replacement_owner() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    for transferred in [false, true] {
        let mut specification = spec();
        specification.run_policy = Some(RunPolicy {
            timeout_seconds: 1,
            action: RunExpiryAction::Delete,
        });
        let rig = Rig::with_spec(Duration::from_secs(2), 3600, specification).await;
        if transferred {
            rig.source
                .manager
                .update_capacity(
                    Resources {
                        cpu_millis: 50,
                        memory_bytes: 64,
                        disk_bytes: 0,
                    },
                    Duration::from_secs(60),
                )
                .unwrap();
        }
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&rig.address, Principal::ApiServer).await,
        );
        let request = pb::EnsureRunningRequest {
            explicit_resume: false,
            environment_id: "sleep".into(),
            caller: caller(),
            timeout_seconds: 3,
            expected_runtime_id: "sleep-1".into(),
            run_timeout_seconds: Some(30),
        };
        let running = client
            .ensure_running(request.clone())
            .await
            .unwrap()
            .into_inner()
            .record
            .unwrap();
        assert_eq!(
            running.assignment.as_ref().unwrap().node_id,
            if transferred { "b" } else { "a" }
        );
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        let mut controls = pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&rig.address, Principal::ApiServer).await,
        );
        let query = pb::GetEnvironmentControlRequest {
            id: "sleep".into(),
            caller: caller(),
        };
        let before = controls
            .get_environment_control(query.clone())
            .await
            .unwrap()
            .into_inner();
        assert!(before.expires_at_unix_ms >= before.started_at_unix_ms + 29_000);
        let stored = rig.session.get("sleep").await.unwrap();
        assert_eq!(
            stored.result.as_ref().unwrap().state,
            adx_core::EnvironmentState::Running
        );
        assert_eq!(stored.spec.run_policy.as_ref().unwrap().timeout_seconds, 1);
        client.ensure_running(request).await.unwrap();
        let after = controls
            .get_environment_control(query)
            .await
            .unwrap()
            .into_inner();
        assert!(
            after.expires_at_unix_ms.abs_diff(before.expires_at_unix_ms) < 100,
            "replayed wake must not restart the timer"
        );
        assert_eq!(
            rig.source.backend.restored.load(Ordering::SeqCst)
                + rig.target.backend.restored.load(Ordering::SeqCst),
            1
        );
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn background_recovery_keeps_the_durable_resume_duration_after_restart() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    let mut specification = spec();
    specification.run_policy = Some(RunPolicy {
        timeout_seconds: 1,
        action: RunExpiryAction::Delete,
    });
    let mut rig = Rig::with_spec(Duration::from_secs(2), 3600, specification).await;
    rig.source
        .manager
        .update_capacity(
            Resources {
                cpu_millis: 50,
                memory_bytes: 64,
                disk_bytes: 0,
            },
            Duration::from_secs(60),
        )
        .unwrap();
    let pending = rig
        .session
        .request_resume_with_timeout("sleep", 1, Some(30))
        .await
        .unwrap();
    // A coalescing caller and the background one-second wait budget cannot overwrite it.
    let coalesced = rig
        .session
        .request_resume_with_timeout("sleep", 2, Some(5))
        .await
        .unwrap();
    assert_eq!(coalesced.resume, pending.resume);
    rig.session
        .reject_local_resume(
            &pending.assignment,
            &pending.resume.as_ref().unwrap().operation_id,
            2,
        )
        .await
        .unwrap();
    let moved = rig
        .session
        .reserve_recovery(
            &pending.assignment,
            adx_core::Assignment {
                node_id: "b".into(),
                generation: pending.assignment.generation + 1,
                ..pending.assignment.clone()
            },
            3,
        )
        .await
        .unwrap();
    rig.restart_coordinator(true).await;
    assert_eq!(rig.session.get("sleep").await.unwrap().resume, moved.resume);
    // Exercise the independent background RecoverEnvironment sender, not drive_resume.
    assert_eq!(rig.rpc.recover_environments().await.unwrap(), 1);
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let mut controls = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    let control = controls
        .get_environment_control(pb::GetEnvironmentControlRequest {
            id: "sleep".into(),
            caller: caller(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(control.expires_at_unix_ms >= control.started_at_unix_ms + 29_000);
    assert_eq!(
        rig.session.get("sleep").await.unwrap().assignment.node_id,
        "b"
    );
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn expired_dormant_pending_resume_after_node_failure() {
    let mut rig = Rig::with_ttl(Duration::from_secs(2), 2).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let pending = rig.session.request_resume("sleep", now).await.unwrap();
    assert!(pending.resume.is_some());
    rig.session
        .invalidate_node("a", &rig.source.report.session_id)
        .await
        .unwrap();
    rig.restart_coordinator(false).await;
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let old = rig.session.get("sleep").await.unwrap();
    assert!(old.invalidated && old.resume.is_some());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(old
        .result
        .as_ref()
        .unwrap()
        .checkpoint
        .as_ref()
        .unwrap()
        .expired(now));
    let retry = rig.session.request_resume("sleep", now).await.unwrap_err();
    let mut resumed = 0;
    let mut expired = 0;
    for _ in 0..6 {
        resumed += rig.rpc.resume_pending().await.unwrap();
        expired += rig.rpc.expire_dormant().await.unwrap();
        if expired > 0 {
            break;
        }
    }
    let remains = rig.session.get("sleep").await.is_ok();
    println!("maintenance_expired_resume invalidated=true pending=true foreground={retry:?} resumed={resumed} retired={expired} retained={remains}");
    assert_eq!(expired, 1);
    assert!(!remains);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn ensure_running_propagates_trace_and_external_correlation_to_adxlet() {
    const ISOLATED: &str = "ADX_ON_DEMAND_RESTORE_TRACE_CHILD";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "ensure_running_propagates_trace_and_external_correlation_to_adxlet",
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && (stdout.contains("1 passed") || stderr.contains("1 passed")),
            "isolated test did not run and pass: status={} stdout={stdout} stderr={stderr}",
            output.status
        );
        return;
    }
    let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    for (index, principal) in [Principal::ApiServer, Principal::Ingress]
        .into_iter()
        .enumerate()
    {
        let rig = Rig::new(Duration::from_secs(2)).await;
        provider.force_flush().unwrap();
        exporter.reset();
        let correlation = format!("restore-entry-{index}");
        let entry_trace_id = adx_observability::trace::derived_trace_id(&correlation);
        adx_observability::trace::Trace::remote_derived("test.entry", &correlation)
            .with_request_correlation_values(Some("gw-parent-restore"), Some("session-restore"))
            .run(async {
                let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                    channel(&rig.address, principal).await,
                );
                let got = client
                    .get_environment(pb::GetEnvironmentRequest {
                        environment_id: "sleep".into(),
                        caller: caller(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(
                    got.record.unwrap().state,
                    pb::EnvironmentState::Paused as i32
                );
                client
                    .ensure_running(pb::EnsureRunningRequest {
                        explicit_resume: false,
                        run_timeout_seconds: None,
                        expected_runtime_id: "sleep-1".into(),
                        environment_id: "sleep".into(),
                        caller: caller(),
                        timeout_seconds: 3,
                    })
                    .await
                    .unwrap();
            })
            .await;
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        for name in [
            "environment.queue",
            "environment.execute",
            "environment.state.commit",
        ] {
            let matching: Vec<_> = spans.iter().filter(|span| span.name == name).collect();
            assert!(
                !matching.is_empty(),
                "case {index}: missing {name} in {:?}",
                spans
                    .iter()
                    .map(|span| span.name.clone())
                    .collect::<Vec<_>>()
            );
            for span in matching {
                assert_eq!(
                    span.span_context.trace_id().to_string(),
                    entry_trace_id,
                    "case {index}: {name} trace"
                );
                let attribute = |key: &str| {
                    span.attributes
                        .iter()
                        .find(|attribute| attribute.key.as_str() == key)
                        .map(|attribute| attribute.value.to_string())
                };
                assert_eq!(
                    attribute("adx.parent_request_id").as_deref(),
                    Some("gw-parent-restore"),
                    "case {index}: {name} parent request"
                );
                assert_eq!(
                    attribute("gen_ai.conversation.id").as_deref(),
                    Some("session-restore"),
                    "case {index}: {name} session"
                );
            }
        }
    }
}
