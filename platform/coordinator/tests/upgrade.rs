//! Upgrade management through real HTTP, Redis, and source-node gRPC boundaries.
mod common;
#[path = "common/inspection.rs"]
mod inspection;
use adx_coordinator::{rpc::CoordinatorRpc, storage::Session, Placement};
use adx_core::{Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources};
use adx_protocol::{
    auth::{Peers, Principal},
    control as pb,
};
use adx_transport::rpc::RpcClient;
use pb::coordinator_service_server::CoordinatorService;
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

struct Servers(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Servers {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}
#[derive(Clone, Default)]
struct SourceNode {
    pauses: Arc<Mutex<Vec<pb::PauseEnvironmentRequest>>>,
    control: Arc<Mutex<Option<pb::NodeUpgradeControl>>>,
    record: Arc<Mutex<Option<EnvironmentRecord>>>,
    pause_race: Arc<Mutex<Option<bool>>>,
    pause_entered: Arc<tokio::sync::Notify>,
    pause_release: Arc<tokio::sync::Notify>,
    restores: Arc<Mutex<usize>>,
    restore_requirements: Arc<Mutex<Vec<Option<String>>>>,
}
impl SourceNode {
    fn inspection(&self, environment: bool) -> pb::NodeUpgradeInspection {
        let control = self.control.lock().unwrap().clone().unwrap_or_default();
        let record = self.record.lock().unwrap().clone();
        pb::NodeUpgradeInspection {
            protocol_version: 3,
            node_session_id: "boot".into(),
            runtime_rootfs_path: "/runtime/root.erofs".into(),
            runtime_rootfs_sha256: "a".repeat(64),
            task_id: control.task_id,
            epoch: control.epoch,
            revision: control.revision,
            phase: control.phase,
            grants: control.grants,
            backends: u64::from(record.as_ref().is_some_and(|r| r.resources_held)),
            environment: if environment {
                record.map(|record| pb::EnvironmentResult {
                    record: Some(record.try_into().unwrap()),
                    durability: pb::Durability::Published as i32,
                    ..Default::default()
                })
            } else {
                None
            },
            ..Default::default()
        }
    }
}
#[tonic::async_trait]
impl pb::node_service_server::NodeService for SourceNode {
    async fn inspect_node_upgrade(
        &self,
        request: Request<pb::NodeUpgradeInspectRequest>,
    ) -> Result<Response<pb::NodeUpgradeInspection>, Status> {
        Ok(Response::new(
            self.inspection(!request.get_ref().environment_id.is_empty()),
        ))
    }
    async fn pause_environment(
        &self,
        request: Request<pb::PauseEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        assert_eq!(
            Peers::network().authenticate(&request).unwrap(),
            Principal::Coordinator
        );
        self.pauses.lock().unwrap().push(request.into_inner());
        let race = *self.pause_race.lock().unwrap();
        if let Some(paused_before_abort) = race {
            if paused_before_abort {
                let mut record = self.record.lock().unwrap();
                let record = record.as_mut().unwrap();
                let operation = self.pauses.lock().unwrap().last().unwrap().clone();
                record.state = EnvironmentState::Paused;
                record.resources_held = false;
                record.runtime.ip = None;
                record.revision += 1;
                let artifact = adx_core::CheckpointArtifact {
                    storage: "shared".into(),
                    scope: "test".into(),
                    location: "checkpoint".into(),
                    size_bytes: 1,
                };
                record.execution_artifacts.push(artifact.clone());
                record.checkpoint = Some(adx_core::RestorePoint {
                    id: operation.operation_id.clone(),
                    artifact,
                    origin: None,
                    supports_source_ip_control: false,
                    recovery_profile: Default::default(),
                    expires_at_unix_seconds: None,
                    source_runtime_id: record.runtime.id.clone(),
                });
                record.last_operation = Some(adx_core::CompletedOperation {
                    id: operation.operation_id,
                    kind: adx_core::LifecycleKind::Pause,
                    expected_revision: operation.expected_revision,
                });
            }
            self.pause_entered.notify_one();
            self.pause_release.notified().await;
            if paused_before_abort {
                return Ok(Response::new(self.inspection(true).environment.unwrap()));
            }
            return Err(Status::failed_precondition("pause grant revoked"));
        }
        // Stop at the source RPC boundary; this test proves forwarding, not runtime migration.
        Err(Status::unavailable("source pause captured"))
    }
    async fn get_environment_control(
        &self,
        _: Request<pb::NodeGetEnvironmentControlRequest>,
    ) -> Result<Response<pb::EnvironmentControlRecord>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn batch_get_environment_control(
        &self,
        _: Request<pb::NodeBatchGetEnvironmentControlRequest>,
    ) -> Result<Response<pb::BatchGetEnvironmentControlResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn update_environment_control(
        &self,
        _: Request<pb::NodeUpdateEnvironmentControlRequest>,
    ) -> Result<Response<pb::EnvironmentControlRecord>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn apply_node_upgrade_control(
        &self,
        request: Request<pb::NodeUpgradeControl>,
    ) -> Result<Response<pb::NodeUpgradeInspection>, Status> {
        let control = request.into_inner();
        let previous = self.control.lock().unwrap().replace(control.clone());
        if let Some(previous) = previous {
            assert!(control.revision > previous.revision);
        }
        if control.phase == "evacuating"
            && !control
                .grants
                .iter()
                .any(|g| g.actions.iter().any(|a| a == "pause"))
        {
            self.pause_release.notify_one();
        }
        Ok(Response::new(self.inspection(false)))
    }
    async fn ensure_environment_running(
        &self,
        request: Request<pb::EnsureEnvironmentRunningRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        let required = request
            .metadata()
            .get(adx_protocol::capabilities::REQUIRED)
            .map(|value| value.to_str().unwrap().to_owned());
        let request = request.into_inner();
        let mut record = self.record.lock().unwrap();
        let record = record.as_mut().unwrap();
        assert_eq!(record.state, EnvironmentState::Paused);
        assert!(self
            .control
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .grants
            .iter()
            .any(|g| {
                g.environment_id == record.spec.id && g.actions.iter().any(|a| a == "resume")
            }));
        let mut attempts = self.restore_requirements.lock().unwrap();
        attempts.push(required);
        if record.spec.access.is_some() && attempts.len() == 1 {
            return Err(Status::unavailable("retry the source restore"));
        }
        record.state = EnvironmentState::Running;
        record.resources_held = true;
        record.runtime.ip = Some("10.0.0.2".parse().unwrap());
        let expected_revision = record.revision;
        record.revision += 1;
        record.runtime.id = adx_core::runtime_id_for_revision(
            &record.spec.id,
            record.assignment.generation,
            record.revision,
        );
        record.last_operation = Some(adx_core::CompletedOperation {
            id: request.operation_id,
            kind: adx_core::LifecycleKind::Resume,
            expected_revision,
        });
        *self.restores.lock().unwrap() += 1;
        Ok(Response::new(pb::EnvironmentResult {
            record: Some(record.clone().try_into().unwrap()),
            durability: pb::Durability::Published as i32,
            ..Default::default()
        }))
    }
    async fn check_node_recovery_admission(
        &self,
        _: Request<pb::NodeRecoveryAdmissionRequest>,
    ) -> Result<Response<pb::NodeRecoveryAdmissionResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn wake_node_reconciliation(
        &self,
        _: Request<pb::WakeNodeReconciliationRequest>,
    ) -> Result<Response<pb::WakeNodeReconciliationResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn create_local_environment(
        &self,
        _: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn recover_environment(
        &self,
        _: Request<pb::RecoverEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn get_session(
        &self,
        _: Request<pb::GetNodeSessionRequest>,
    ) -> Result<Response<pb::GetNodeSessionResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn create_environment(
        &self,
        _: Request<pb::StartAssignedEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn delete_environment(
        &self,
        _: Request<pb::DeleteEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn resume_environment(
        &self,
        _: Request<pb::ResumeEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn update_network_policy(
        &self,
        _: Request<pb::UpdateNetworkPolicyRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn reload_environment(
        &self,
        _: Request<pb::ReloadEnvironmentRequest>,
    ) -> Result<Response<pb::EnvironmentResult>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn create_snapshot(
        &self,
        _: Request<pb::CreateSnapshotRequest>,
    ) -> Result<Response<pb::CreateSnapshotResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn collect_snapshot(
        &self,
        _: Request<pb::CollectSnapshotRequest>,
    ) -> Result<Response<pb::CollectSnapshotResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
    async fn collect_checkpoint_cleanup(
        &self,
        _: Request<pb::CollectCheckpointCleanupRequest>,
    ) -> Result<Response<pb::CollectCheckpointCleanupResponse>, Status> {
        Err(Status::unimplemented("unused upgrade fixture RPC"))
    }
}
fn node_request<T>(id: &str, value: T) -> Request<T> {
    let mut request = Request::new(value);
    request
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    request.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(id.as_bytes()),
    );
    request
}
async fn register(rpc: &CoordinatorRpc, id: &str, address: SocketAddr) {
    let mut value = pb::RegisterNodeRequest {
        node_id: id.into(),
        session_id: "boot".into(),
        node_address: address.to_string(),
        proxy_address: address.to_string(),
        capacity: Some(
            Resources {
                cpu_millis: 1000,
                memory_bytes: 1024,
                disk_bytes: 1024,
            }
            .into(),
        ),
        runtime_classes: vec!["runsc".into()],
        heartbeat_sequence: 1,
        reconciling: true,
        ..Default::default()
    };
    rpc.register_node(node_request(id, value.clone()))
        .await
        .unwrap();
    inspection::inspect(
        rpc.inspect_node(node_request(
            id,
            pb::InspectNodeRequest {
                node_id: id.into(),
                session_id: "boot".into(),
                ..Default::default()
            },
        ))
        .await,
    )
    .await
    .unwrap();
    value.heartbeat_sequence = 2;
    value.reconciling = false;
    value.accepting_allocations = true;
    rpc.register_node(node_request(id, value)).await.unwrap();
}
async fn fixture(session: Session) -> (SocketAddr, Servers, SourceNode) {
    let rpc = CoordinatorRpc::new(
        session,
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let source = SourceNode::default();
    let mut servers = Servers(vec![]);
    for (id, handler) in [
        ("source", source.clone()),
        ("target", SourceNode::default()),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_address = listener.local_addr().unwrap();
        servers.0.push(tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(pb::node_service_server::NodeServiceServer::new(handler))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        }));
        register(&rpc, id, node_address).await;
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    servers.0.push(tokio::spawn(async move {
        adx_coordinator::autoscaling::serve(listener, rpc)
            .await
            .unwrap();
    }));
    (address, servers, source)
}
async fn http(address: SocketAddr, method: &str, path: &str, body: Value) -> (u16, Value) {
    let body = body.to_string();
    let mut socket = TcpStream::connect(address).await.unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    (
        head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body).unwrap(),
    )
}
fn begin(grace: Option<u64>) -> Value {
    json!({"task_id":"task","epoch":1,"namespace":"test","daemonset_uid":"ds", "target_image":format!("node@sha256:{}", "a".repeat(64)),
        "disconnect_streams_after_seconds":grace,
        "nodes":[{"node_id":"source","pod_uid":"pod","node_session_id":"boot"}, {"node_id":"target","pod_uid":"target-pod","node_session_id":"boot"}]})
}
#[tokio::test]
async fn begin_validates_persists_replays_and_fences_disconnect_policy() {
    let mut redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let (address, _servers, _) = fixture(session.clone()).await;
    assert_eq!(
        http(
            address,
            "POST",
            "/v1/node-upgrades/tasks",
            begin(Some(3601))
        )
        .await
        .0,
        400
    );
    let mut invalid = begin(Some(3600));
    invalid["nodes"][0]["node_id"] = json!(true);
    assert_eq!(
        http(address, "POST", "/v1/node-upgrades/tasks", invalid)
            .await
            .0,
        400
    );
    assert!(session.upgrade_task().await.unwrap().is_none());
    let mut extended = begin(Some(3600));
    extended["nodes"][0]["migration_targte"] = json!(true);
    let (status, task) = http(address, "POST", "/v1/node-upgrades/tasks", extended).await;
    assert!(!task.to_string().contains("migration_targte"));
    assert_eq!(status, 200, "{task}");
    assert_eq!(task["disconnect_streams_after_seconds"], 3600);
    assert_eq!(
        http(
            address,
            "POST",
            "/v1/node-upgrades/tasks",
            begin(Some(3600))
        )
        .await,
        (200, task.clone())
    );
    for changed in [Some(0), Some(1), None] {
        assert_eq!(
            http(address, "POST", "/v1/node-upgrades/tasks", begin(changed))
                .await
                .0,
            409
        );
    }
    assert_eq!(
        http(address, "GET", "/v1/node-upgrades/tasks/task", Value::Null).await,
        (200, task.clone())
    );
    redis.crash();
    redis.start().await;
    let reopened = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .upgrade_task()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(serde_json::to_value(reopened).unwrap(), task);
}
#[tokio::test]
async fn omitted_disconnect_policy_defaults_to_none_and_replays() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let (address, _servers, _) = fixture(session.clone()).await;
    let mut request = begin(None);
    request
        .as_object_mut()
        .unwrap()
        .remove("disconnect_streams_after_seconds");
    let (status, task) = http(address, "POST", "/v1/node-upgrades/tasks", request.clone()).await;
    assert_eq!(status, 200, "{task}");
    assert_eq!(
        task.get("disconnect_streams_after_seconds"),
        Some(&Value::Null)
    );
    assert_eq!(
        http(address, "POST", "/v1/node-upgrades/tasks", request).await,
        (200, task)
    );
    assert_eq!(
        http(address, "POST", "/v1/node-upgrades/tasks", begin(Some(0)))
            .await
            .0,
        409
    );
    // Missing stored field must deserialize to the default as well.
    let mut stored = serde_json::to_value(session.upgrade_task().await.unwrap().unwrap()).unwrap();
    stored
        .as_object_mut()
        .unwrap()
        .remove("disconnect_streams_after_seconds");
    let decoded: adx_coordinator::storage::UpgradeTask = serde_json::from_value(stored).unwrap();
    assert_eq!(
        serde_json::to_value(decoded)
            .unwrap()
            .get("disconnect_streams_after_seconds"),
        Some(&Value::Null)
    );
}
#[tokio::test]
async fn migrate_forwards_persisted_disconnect_policy_to_source_pause_rpc() {
    for grace in [None, Some(0), Some(1)] {
        let redis = common::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let (address, _servers, source) = fixture(session.clone()).await;
        let record = running_record();
        session
            .reserve(record.spec.clone(), record.assignment.clone())
            .await
            .unwrap();
        session.commit(record).await.unwrap();
        let (status, task) = http(address, "POST", "/v1/node-upgrades/tasks", begin(grace)).await;
        assert_eq!(status, 200, "{task}");
        let mut task = session.upgrade_task().await.unwrap().unwrap();
        // Replay a durable Prepared migration, exercising the real management
        // migrate handler without requiring a target runtime or checkpoint store.
        task.nodes.get_mut("source").unwrap().phase = "evacuating".into();
        task.operations.insert(
            "migration".into(),
            adx_coordinator::storage::UpgradeOperation {
                environment_id: "environment".into(),
                source_node_id: "source".into(),
                target_node_id: "target".into(),
                automatic_target: false,
                source_generation: 1,
                source_revision: 2,
                source_stopped_revision: None,
                retry_target_admission: false,
                source_session_id: "boot".into(),
                target_session_id: "boot".into(),
                was_running: true,
                phase: "Prepared".into(),
            },
        );
        let revision = task.revision;
        session.save_upgrade(task, Some(revision)).await.unwrap();
        let (status, error) = http(address, "POST", "/v1/node-upgrades/tasks/task/migrate", json!({
            "task_id":"task","epoch":1,"operation_id":"migration","node_id":"source","pod_uid":"pod","node_session_id":"boot","environment_id":"environment","target_node_id":"target"
        })).await;
        assert_eq!(status, 503, "{error}");
        let pauses = source.pauses.lock().unwrap();
        assert_eq!(pauses.len(), 1, "{error}");
        assert_eq!(pauses[0].disconnect_streams_after_seconds, grace);
        assert_eq!(pauses[0].operation_id, "task:task:migration");
        assert_eq!(pauses[0].assignment.as_ref().unwrap().node_id, "source");
    }
}

fn running_record() -> EnvironmentRecord {
    let spec = EnvironmentSpec {
        access: None,
        id: "environment".into(),
        tenant_id: "tenant".into(),
        image: String::new(),
        runtime_class: "runsc".into(),
        resources: Resources {
            cpu_millis: 100,
            memory_bytes: 128,
            disk_bytes: 0,
        },
        priority: 0,
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: Some(serde_json::from_value(json!({
            "rootfs": {"runtime_class":"runsc","type":"local","path":"/runtime/root.erofs"},
            "bootstrap": {"type":"erofs","root":"/runtime/root.erofs","target":"/opt/adx","entrypoint":["/opt/adx/bin/execd"]}
        })).unwrap()),
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        scheduling: Default::default(),
        execution: Default::default(),
    };
    let assignment = Assignment {
        environment_id: spec.id.clone(),
        node_id: "source".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    EnvironmentRecord {
        spec,
        assignment,
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "environment-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
        observation: None,
        failure: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        restart_attempts: 0,
        restart_pending: false,
    }
}

#[tokio::test]
async fn abort_freeze_revokes_inflight_gentle_pause_and_restores_racing_checkpoint() {
    for (paused_before_abort, disconnect_client, inline) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, false, true),
    ] {
        let redis = common::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let (address, _servers, source) = fixture(session.clone()).await;
        let mut running = running_record();
        if inline {
            running.spec.access = Some(
                serde_json::from_value(json!({
                    "inlinePolicy": {"rules": [{"match": {"host": "api.example.com"}}]}
                }))
                .unwrap(),
            );
        }
        session
            .reserve(running.spec.clone(), running.assignment.clone())
            .await
            .unwrap();
        session.commit(running.clone()).await.unwrap();
        *source.record.lock().unwrap() = Some(running);
        *source.pause_race.lock().unwrap() = Some(paused_before_abort);
        let (status, task) = http(address, "POST", "/v1/node-upgrades/tasks", begin(None)).await;
        assert_eq!(status, 200, "{task}");
        let (status, task) = http(address, "POST", "/v1/node-upgrades/tasks/task/prepare-node", json!({
            "task_id":"task","epoch":1,"operation_id":"prepare","node_id":"source","pod_uid":"pod","node_session_id":"boot"
        })).await;
        assert_eq!(status, 200, "{task}");
        let mut task = session.upgrade_task().await.unwrap().unwrap();
        task.operations.insert(
            "migration".into(),
            adx_coordinator::storage::UpgradeOperation {
                environment_id: "environment".into(),
                source_node_id: "source".into(),
                target_node_id: "target".into(),
                automatic_target: false,
                source_generation: 1,
                source_revision: 2,
                source_stopped_revision: None,
                retry_target_admission: false,
                source_session_id: "boot".into(),
                target_session_id: "boot".into(),
                was_running: true,
                phase: "Prepared".into(),
            },
        );
        let revision = task.revision;
        session.save_upgrade(task, Some(revision)).await.unwrap();
        let migrate_body = json!({"task_id":"task","epoch":1,"operation_id":"migration",
            "node_id":"source","pod_uid":"pod","node_session_id":"boot",
            "environment_id":"environment","target_node_id":"target"});
        let body = migrate_body.clone();
        let migrating = tokio::spawn(async move {
            http(
                address,
                "POST",
                "/v1/node-upgrades/tasks/task/migrate",
                body,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), source.pause_entered.notified())
            .await
            .unwrap();
        assert!(!migrating.is_finished());
        let duplicate = tokio::time::timeout(
            Duration::from_secs(1),
            http(
                address,
                "POST",
                "/v1/node-upgrades/tasks/task/migrate",
                migrate_body,
            ),
        )
        .await
        .expect("concurrent migration retry must not wait for gentle pause");
        assert_eq!(duplicate.0, 503, "{duplicate:?}");
        assert_eq!(source.pauses.lock().unwrap().len(), 1);
        if disconnect_client {
            migrating.abort();
        }
        let freeze = || {
            http(
                address,
                "POST",
                "/v1/node-upgrades/tasks/task/abort",
                json!({"task_id":"task","epoch":1,"operation_id":"freeze","stage":"freeze"}),
            )
        };
        if inline {
            let rejected = freeze().await;
            assert_eq!(rejected.0, 503, "{rejected:?}");
            assert_eq!(*source.restores.lock().unwrap(), 0);
        }
        let started = tokio::time::Instant::now();
        let (status, frozen) = tokio::time::timeout(Duration::from_secs(1), freeze())
            .await
            .expect("freeze must revoke pause without waiting for its 300s timeout");
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(
            status, 200,
            "paused_before_abort={paused_before_abort}: {frozen}"
        );
        assert_eq!(frozen["phase"], "Aborting");
        assert_eq!(frozen["operations"]["migration"]["phase"], "Cancelled");
        if disconnect_client {
            assert!(migrating.await.unwrap_err().is_cancelled());
        } else {
            let migration = migrating.await.unwrap();
            assert_eq!(migration.0, 409, "{migration:?}");
        }
        let control = source.control.lock().unwrap().clone().unwrap();
        assert!(control
            .grants
            .iter()
            .all(|g| !g.actions.iter().any(|a| a == "pause")));
        assert_eq!(
            frozen["nodes"]["source"]["control_revision"],
            control.revision
        );
        let stored = session.get("environment").await.unwrap();
        assert_eq!(stored.assignment.node_id, "source");
        assert_eq!(stored.assignment.generation, 1);
        assert_eq!(stored.result.unwrap().state, EnvironmentState::Running);
        assert_eq!(
            *source.restores.lock().unwrap(),
            usize::from(paused_before_abort)
        );
        let attempts = usize::from(paused_before_abort) + usize::from(inline);
        assert_eq!(
            *source.restore_requirements.lock().unwrap(),
            vec![inline.then(|| "inline-access-v1".to_owned()); attempts]
        );
        for (operation, body) in [
            (
                "restore",
                json!({"stage":"restore-original","node_id":"source","pod_uid":"pod","node_session_id":"boot"}),
            ),
            (
                "finalize",
                json!({"stage":"finalize","template_restored":true}),
            ),
        ] {
            let mut body = body;
            body["task_id"] = json!("task");
            body["epoch"] = json!(1);
            body["operation_id"] = json!(operation);
            let (status, response) =
                http(address, "POST", "/v1/node-upgrades/tasks/task/abort", body).await;
            assert_eq!(status, 200, "{response}");
        }
        assert_eq!(
            session.upgrade_task().await.unwrap().unwrap().phase,
            "Aborted"
        );
    }
}
