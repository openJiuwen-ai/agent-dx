//! Real RPC transport with a deliberately stale API Server ownership cache.
use adx_apiserver::{
    clients::Clients,
    config::Config,
    operations::{Kind, Operations},
};
use adx_protocol::control as pb;
use serde_json::json;
use std::sync::{Arc, Mutex};
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct Service(Arc<Mutex<State>>);

struct State {
    owner: pb::GetEnvironmentResponse,
    lookups: usize,
    reloads: usize,
    deletes: Vec<u64>,
    replace_at_dispatch: bool,
    worker_missing: bool,
    worker_holds_resources: bool,
    worker_reply: Option<pb::EnvironmentResult>,
    resumes: usize,
    pause_modes: Vec<i32>,
    executions: usize,
    lookup_unavailable: bool,
    reload_unavailable: bool,
}

// Expand before async_trait so every generated method receives its RPC lifetime.
macro_rules! service_impl {
    ($trait:path, { $($implemented:item)* }, [$($name:ident($request:ident) -> $response:ident),* $(,)?]) => {
        #[tonic::async_trait]
        impl $trait for Service {
            $($implemented)*
            $(async fn $name(&self, _: Request<pb::$request>) -> Result<Response<pb::$response>, Status> {
                Err(Status::unimplemented("unused test RPC"))
            })*
        }
    };
}

service_impl!(pb::coordinator_service_server::CoordinatorService, {
    type InspectNodeStream = futures_util::stream::Empty<Result<pb::InspectNodeResponse, Status>>;
    async fn inspect_node(&self, _: Request<pb::InspectNodeRequest>) -> Result<Response<Self::InspectNodeStream>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    type WatchNodesStream = futures_util::stream::Empty<Result<pb::NodeDirectory, Status>>;
    type WatchHostPathPolicyStream = futures_util::stream::Empty<Result<pb::HostPathPolicyFrame, Status>>;
    async fn watch_host_path_policy(&self, _: Request<pb::WatchHostPathPolicyRequest>) -> Result<Response<Self::WatchHostPathPolicyStream>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn watch_nodes(&self, _: Request<pb::WatchNodesRequest>) -> Result<Response<Self::WatchNodesStream>, Status> {
        Err(Status::unimplemented("directory updates intentionally withheld"))
    }
    async fn get_environment(&self, request: Request<pb::GetEnvironmentRequest>) -> Result<Response<pb::GetEnvironmentResponse>, Status> {
        let mut state = self.0.lock().unwrap();
        state.lookups += 1;
        if state.lookup_unavailable {
            return Err(Status::unavailable("coordinator unavailable"));
        }
        assert_eq!(request.get_ref().environment_id, "environment");
        assert_eq!(request.get_ref().caller.as_ref().unwrap().tenant_id, "tenant");
        Ok(Response::new(state.owner.clone()))
    }
    async fn ensure_running(&self, request: Request<pb::EnsureRunningRequest>) -> Result<Response<pb::GetEnvironmentResponse>, Status> {
        assert_eq!(request.get_ref().environment_id, "environment");
        assert_eq!(request.get_ref().caller.as_ref().unwrap().tenant_id, "tenant");
        assert_eq!(request.get_ref().timeout_seconds, 300);
        let mut state = self.0.lock().unwrap();
        state.resumes += 1;
        if state.lookup_unavailable { return Err(Status::unavailable("coordinator unavailable")); }
        Ok(Response::new(state.owner.clone()))
    }
}, [
    get_capabilities(GetCapabilitiesRequest) -> GetCapabilitiesResponse,
    get_environment_control(GetEnvironmentControlRequest) -> EnvironmentControlRecord,
    batch_get_environment_control(BatchGetEnvironmentControlRequest) -> BatchGetEnvironmentControlResponse,
    update_environment_control(UpdateEnvironmentControlRequest) -> EnvironmentControlRecord,
    get_scheduling_queue(GetSchedulingQueueRequest) -> GetSchedulingQueueResponse,
    set_node_scheduling(SetNodeSchedulingRequest) -> NodeSchedulingState,
    prepare_create(LocalEnvironmentCreateRequest) -> PreparedEnvironment,
    reserve_local_environment(ClaimEnvironmentRequest) -> ClaimEnvironmentResponse,
    claim_environment(ClaimEnvironmentRequest) -> ClaimEnvironmentResponse,
    forward_create(LocalEnvironmentCreateRequest) -> EnvironmentResult,
    unregister_node(UnregisterNodeRequest) -> UnregisterNodeResponse,
    register_node(RegisterNodeRequest) -> RegisterNodeResponse,
    create_environment(CreateEnvironmentRequest) -> EnvironmentResult,
    commit_environment(CommitEnvironmentRequest) -> CommitEnvironmentResponse,
    retire_dormant(RetireDormantRequest) -> EnvironmentResult,
    add_denied_host_path(AddDeniedHostPathRequest) -> AddDeniedHostPathResponse,
    remove_denied_host_path(RemoveDeniedHostPathRequest) -> RemoveDeniedHostPathResponse,
    list_denied_host_paths(ListDeniedHostPathsRequest) -> ListDeniedHostPathsResponse,
]);

service_impl!(pb::node_service_server::NodeService, {
    async fn pause_environment(&self, request: Request<pb::PauseEnvironmentRequest>) -> Result<Response<pb::EnvironmentResult>, Status> {
        self.0.lock().unwrap().pause_modes.push(request.into_inner().mode);
        Err(Status::unavailable("pause result is uncertain"))
    }
    async fn reload_environment(&self, request: Request<pb::ReloadEnvironmentRequest>) -> Result<Response<pb::EnvironmentResult>, Status> {
        let request = request.into_inner();
        let mut state = self.0.lock().unwrap();
        state.reloads += 1;
        if state.reload_unavailable {
            return Err(Status::unavailable("reload recovery point is unavailable"));
        }
        let record = state.owner.record.as_mut().unwrap();
        assert_eq!(request.assignment, record.assignment);
        assert_eq!(request.caller.as_ref().unwrap().tenant_id, "tenant");
        let replay = record.last_operation.as_ref().is_some_and(|op| {
            op.id == request.operation_id
                && op.kind == pb::LifecycleKind::Reload as i32
                && op.expected_revision == request.expected_revision
        });
        if !replay {
            if request.expected_revision != record.revision {
                return Err(Status::failed_precondition("identity or version conflict"));
            }
            record.revision += 1;
            record.last_operation = Some(pb::CompletedOperation {
                id: request.operation_id,
                kind: pb::LifecycleKind::Reload as i32,
                expected_revision: request.expected_revision,
            });
        }
        let result = pb::EnvironmentResult {
            newly_created: false,
            record: Some(record.clone()),
            durability: pb::Durability::Published as i32,
         ..Default::default()};
        if !replay {
            state.executions += 1;
        }
        Ok(Response::new(result))
    }
    async fn delete_environment(&self, request: Request<pb::DeleteEnvironmentRequest>) -> Result<Response<pb::EnvironmentResult>, Status> {
        let mut state = self.0.lock().unwrap();
        let assignment = request.into_inner().assignment.unwrap();
        state.deletes.push(assignment.generation);
        if state.replace_at_dispatch {
            state.owner.record.as_mut().unwrap().assignment.as_mut().unwrap().generation += 1;
        }
        let mut record = state.owner.record.clone().unwrap();
        if state.worker_missing || record.assignment.as_ref() != Some(&assignment) {
            return Err(Status::not_found("assignment is no longer on this worker"));
        }
        if let Some(reply) = &state.worker_reply {
            return Ok(Response::new(reply.clone()));
        }
        record.state = pb::EnvironmentState::Deleted as i32;
        record.resources_held = state.worker_holds_resources;
        Ok(Response::new(pb::EnvironmentResult {
            newly_created: false,
            record: Some(record),
            durability: pb::Durability::Published as i32,
         ..Default::default()}))
    }
}, [
    get_environment_control(NodeGetEnvironmentControlRequest) -> EnvironmentControlRecord,
    batch_get_environment_control(NodeBatchGetEnvironmentControlRequest) -> BatchGetEnvironmentControlResponse,
    update_environment_control(NodeUpdateEnvironmentControlRequest) -> EnvironmentControlRecord,
    create_local_environment(LocalEnvironmentCreateRequest) -> EnvironmentResult,
    apply_node_upgrade_control(NodeUpgradeControl) -> NodeUpgradeInspection,
    inspect_node_upgrade(NodeUpgradeInspectRequest) -> NodeUpgradeInspection,
    check_node_recovery_admission(NodeRecoveryAdmissionRequest) -> NodeRecoveryAdmissionResponse,
    wake_node_reconciliation(WakeNodeReconciliationRequest) -> WakeNodeReconciliationResponse,
    recover_environment(RecoverEnvironmentRequest) -> EnvironmentResult,
    get_session(GetNodeSessionRequest) -> GetNodeSessionResponse,
    create_environment(StartAssignedEnvironmentRequest) -> EnvironmentResult,
    resume_environment(ResumeEnvironmentRequest) -> EnvironmentResult,
    ensure_environment_running(EnsureEnvironmentRunningRequest) -> EnvironmentResult,
    update_network_policy(UpdateNetworkPolicyRequest) -> EnvironmentResult,
    create_snapshot(CreateSnapshotRequest) -> CreateSnapshotResponse,
    collect_snapshot(CollectSnapshotRequest) -> CollectSnapshotResponse,
    collect_checkpoint_cleanup(CollectCheckpointCleanupRequest) -> CollectCheckpointCleanupResponse,
]);

struct Fixture {
    clients: Arc<Clients>,
    operations: Operations,
    state: Arc<Mutex<State>>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let owner = pb::GetEnvironmentResponse {
            record: Some(pb::EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: None,
                failure: None,
                spec: Some(pb::EnvironmentSpec {
                    compatibility: None,
                    id: "environment".into(),
                    tenant_id: "tenant".into(),
                    ..Default::default()
                }),
                assignment: Some(pb::Assignment {
                    environment_id: "environment".into(),
                    node_id: "node".into(),
                    generation: 1,
                    ..Default::default()
                }),
                state: pb::EnvironmentState::Running as i32,
                revision: 3,
                resources_held: true,
                ..Default::default()
            }),
            node_address: address.clone(),
            relay_address: "127.0.0.1:9999".into(),
        };
        let state = Arc::new(Mutex::new(State {
            owner: owner.clone(),
            lookups: 0,
            reloads: 0,
            deletes: Vec::new(),
            replace_at_dispatch: false,
            worker_missing: false,
            worker_holds_resources: false,
            worker_reply: None,
            resumes: 0,
            pause_modes: Vec::new(),
            executions: 0,
            lookup_unavailable: false,
            reload_unavailable: false,
        }));
        let service = Service(state.clone());
        let server = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .add_service(
                    pb::coordinator_service_server::CoordinatorServiceServer::new(service.clone()),
                )
                .add_service(pb::node_service_server::NodeServiceServer::new(service))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let config: Config = serde_json::from_value(json!({
            "listen": "127.0.0.1:0", "coordinator_address": address,
            "internal_security": "network", "ingress_mode": "standalone",
            "rpc_timeout_seconds": 2, "cache_entries": 1, "auth_cache_ttl_seconds": 1
        }))
        .unwrap();
        let clients = Clients::new(config).unwrap();
        let mut stale = owner;
        // Checkpoint has been published at revision 3, but its watch delta has not arrived.
        stale.record.as_mut().unwrap().revision = 2;
        clients.put_owner(stale).await.unwrap();
        Self {
            operations: Operations::new(clients.clone()),
            clients,
            state,
            server,
        }
    }

    async fn execute(&self, kind: Kind) -> Result<serde_json::Value, Status> {
        self.operations
            .execute(
                kind,
                "environment",
                "reload-test",
                json!({}),
                &pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                },
            )
            .await
    }
}

#[tokio::test]
async fn pause_replay_equates_default_and_explicit_full_without_accepting_a_mode_change() {
    let fixture = Fixture::new().await;
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    for input in [json!({}), json!({"mode": "full"})] {
        let error = fixture
            .operations
            .execute(Kind::Pause, "environment", "pause-test", input, &caller)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }
    let error = fixture
        .operations
        .execute(
            Kind::Pause,
            "environment",
            "pause-test",
            json!({"mode": "filesystem"}),
            &caller,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        fixture.state.lock().unwrap().pause_modes,
        [pb::CaptureMode::Full as i32; 4]
    );
}

#[tokio::test]
async fn reload_refreshes_checkpoint_revision_and_replays_without_new_execution() {
    let fixture = Fixture::new().await;
    assert_eq!(
        fixture.execute(Kind::Reload).await.unwrap(),
        json!({"success": true})
    );
    assert_eq!(
        fixture.execute(Kind::Reload).await.unwrap(),
        json!({"success": true})
    );
    let state = fixture.state.lock().unwrap();
    assert_eq!(state.lookups, 2);
    assert_eq!(state.reloads, 2);
    assert_eq!(state.executions, 1);
    assert_eq!(state.owner.record.as_ref().unwrap().revision, 4);
}

#[tokio::test]
async fn delete_still_uses_cached_owner_when_coordinator_is_unavailable() {
    let fixture = Fixture::new().await;
    fixture.state.lock().unwrap().lookup_unavailable = true;
    assert_eq!(
        fixture.execute(Kind::Delete).await.unwrap(),
        serde_json::Value::Null
    );
    assert_eq!(fixture.state.lock().unwrap().lookups, 0);
    // The confirmed delete clears the old ownership. This fixture deliberately
    // withholds the initial watch snapshot, so a missing entry is Unavailable
    // rather than a directory-wide authoritative NotFound.
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    let error = fixture
        .clients
        .owner("environment", &caller, false)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn reload_does_not_execute_from_stale_cache_when_refresh_fails() {
    let fixture = Fixture::new().await;
    fixture.state.lock().unwrap().lookup_unavailable = true;
    assert_eq!(
        fixture.execute(Kind::Reload).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    let state = fixture.state.lock().unwrap();
    // Coordinator reads may retry within their budget; none may fall back to
    // executing a reload from the stale cached owner.
    assert!(state.lookups > 0);
    assert_eq!(state.reloads, 0);
    assert_eq!(state.executions, 0);
}

#[tokio::test]
async fn unknown_reload_cannot_exhaust_cache_or_block_delete() {
    let fixture = Fixture::new().await;
    fixture.state.lock().unwrap().reload_unavailable = true;
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    for index in 0..12 {
        let error = fixture
            .operations
            .execute(
                Kind::Reload,
                "environment",
                &format!("unavailable-reload-{index}"),
                json!({}),
                &caller,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }
    assert_eq!(fixture.state.lock().unwrap().reloads, 24);
    let deleted = fixture
        .operations
        .execute(
            Kind::Delete,
            "environment",
            "delete-after-unknown-reload",
            json!({}),
            &caller,
        )
        .await
        .unwrap();
    assert_eq!(deleted, serde_json::Value::Null);
}

#[tokio::test]
async fn manual_resume_uses_coordinator_and_returns_new_owner_from_stale_cache() {
    let fixture = Fixture::new().await;
    fixture
        .state
        .lock()
        .unwrap()
        .owner
        .record
        .as_mut()
        .unwrap()
        .assignment
        .as_mut()
        .unwrap()
        .node_id = "new-node".into();
    let result = fixture.execute(Kind::Resume).await.unwrap();
    assert_eq!(result["nodeId"], "new-node");
    assert_eq!(result["state"], "running");
    assert_eq!(fixture.state.lock().unwrap().resumes, 1);
    assert_eq!(fixture.state.lock().unwrap().lookups, 0);
    let owner = fixture
        .clients
        .owner(
            "environment",
            &pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: false,
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        owner.record.unwrap().assignment.unwrap().node_id,
        "new-node"
    );
}

#[tokio::test]
async fn coordinator_resume_failure_does_not_fall_back_to_direct_node_resume() {
    let fixture = Fixture::new().await;
    fixture.state.lock().unwrap().lookup_unavailable = true;
    assert_eq!(
        fixture.execute(Kind::Resume).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(fixture.state.lock().unwrap().resumes, 1);
}

#[tokio::test]
async fn conditional_stop_fences_name_reuse_and_requires_a_published_worker_result() {
    let f = Fixture::new().await;
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    let stop = |generation| {
        f.operations.execute(
            Kind::Stop,
            "environment",
            "delete-strict",
            json!({"generation": generation}),
            &caller,
        )
    };
    assert_eq!(
        stop(0).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    f.state
        .lock()
        .unwrap()
        .owner
        .record
        .as_mut()
        .unwrap()
        .assignment
        .as_mut()
        .unwrap()
        .generation = 2;
    assert_eq!(
        stop(1).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert!(f.state.lock().unwrap().deletes.is_empty());
    {
        let mut state = f.state.lock().unwrap();
        state.owner.record.as_mut().unwrap().state = pb::EnvironmentState::Paused as i32;
        state.worker_missing = true;
    }
    assert!(stop(2).await.is_err());
    {
        let mut state = f.state.lock().unwrap();
        state.worker_missing = false;
        state.owner.record.as_mut().unwrap().state = pb::EnvironmentState::Failed as i32;
        state.worker_holds_resources = true;
    }
    assert!(stop(2).await.is_err());
    f.state.lock().unwrap().worker_holds_resources = false;
    assert_eq!(
        stop(2).await.unwrap(),
        json!({"environmentId":"environment", "generation":2,
        "requestId":"delete-strict", "state":"deleted", "resourcesHeld":false})
    );
    assert!(f
        .state
        .lock()
        .unwrap()
        .deletes
        .iter()
        .all(|&generation| generation == 2));
}

#[tokio::test]
async fn conditional_stop_rejects_incomplete_worker_evidence() {
    use pb::{Durability, EnvironmentState};

    let f = Fixture::new().await;
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    let stop = || {
        f.operations.execute(
            Kind::Stop,
            "environment",
            "delete-evidence",
            json!({"generation":1}),
            &caller,
        )
    };
    for (durability, state, generation) in [
        (Durability::Journaled, EnvironmentState::Deleted, 1),
        (Durability::Published, EnvironmentState::Deleting, 1),
        (Durability::Published, EnvironmentState::Deleted, 2),
    ] {
        {
            let mut fixture = f.state.lock().unwrap();
            let mut record = fixture.owner.record.clone().unwrap();
            record.state = state as i32;
            record.resources_held = false;
            record.assignment.as_mut().unwrap().generation = generation;
            fixture.worker_reply = Some(pb::EnvironmentResult {
                record: Some(record),
                durability: durability as i32,
                ..Default::default()
            });
        }
        let failure = stop().await.unwrap_err();
        assert_eq!(failure.code(), tonic::Code::Unavailable);
        assert_eq!(failure.message(), "operation is not durably confirmed");
    }
    f.state.lock().unwrap().worker_reply = None;
    assert_eq!(stop().await.unwrap()["state"], "deleted");
}

#[tokio::test]
async fn conditional_stop_keeps_the_worker_rpc_fenced_if_the_owner_changes_during_dispatch() {
    let f = Fixture::new().await;
    f.state.lock().unwrap().replace_at_dispatch = true;
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    let error = f
        .operations
        .execute(
            Kind::Stop,
            "environment",
            "delete-race",
            json!({"generation":1}),
            &caller,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    let state = f.state.lock().unwrap();
    assert_eq!(state.deletes, vec![1]);
    let current = state.owner.record.as_ref().unwrap();
    assert_eq!(current.assignment.as_ref().unwrap().generation, 2);
    assert_eq!(current.state, pb::EnvironmentState::Running as i32);
}
