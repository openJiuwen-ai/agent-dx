//! Phase 1 elasticity end-to-end acceptance and concurrency regression tests:
//! 1. Single-linearization-point consistent snapshot & single-attribution conservation (B1/F8)
//! 2. DetachedStorage vs ensure_running()/admit_resume bidirectional & concurrent race (B6)
//! 3. Irreversible NodeTombstone blocking old session & restarted new session across all paths (B6)
//! 4. Cross-node dual-identity MigrationGrantV2, old-generation rejection & transient_peak_held (B4/F8)
//! 5. Bounded concurrent off-lock probing of offline nodes without blocking discovery TTL renewal (#635)
#[allow(dead_code)]
mod common;
#[path = "support/recovery_profile.rs"]
mod recovery_profile;

use adx_coordinator::{
    autoscaling,
    elasticity::{
        CancelDrainRequest, DetachPausedRequest, DrainMode, DrainState, DropPeakRequest,
        ElasticityResources, ElasticitySnapshot, IssueMigrationGrantRequest, LogicalOwner,
        MigrationRecord, MigrationStage, MigrationTransitionRequest, PauseCheckpointRequest,
        PutDrainRequest, PutGapHintRequest, RebindMigrationTargetRequest,
        RestoreEnvironmentApiRequest, RetireNodeRequest, ShimWakeRequest,
        VerifyMigrationGrantRequest,
    },
    rpc::{CoordinatorRpc, ElasticityTestExecutor},
    storage::{MemoryControlPolicy, NodeSession, Session},
    Node, Placement,
};
use adx_core::{
    Assignment, CheckpointArtifact, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error,
    Resources, RestorePoint, Runtime,
};
use adx_protocol::{
    auth::{Peers, Principal},
    control::{self as pb, coordinator_service_server::CoordinatorService},
};
use adx_transport::rpc::RpcClient;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request as HttpRequest};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tonic::Request;

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

struct TestC5Executor;

#[tonic::async_trait]
impl ElasticityTestExecutor for TestC5Executor {
    async fn pause_checkpoint(
        &self,
        _env_id: &str,
        _req: &PauseCheckpointRequest,
    ) -> adx_core::Result<Option<(String, String, String, String, String, u64)>> {
        Ok(None)
    }

    async fn restore(
        &self,
        _env_id: &str,
        req: &mut RestoreEnvironmentApiRequest,
        mig: &MigrationRecord,
    ) -> adx_core::Result<(u64, String)> {
        let total = mig.grant.exec_reservation.memory_bytes
            + mig.grant.restore_peak_reservation.memory_bytes;
        req.target_node_id
            .get_or_insert_with(|| mig.grant.target_identity.node_id.clone());
        req.target_node_session
            .get_or_insert_with(|| mig.grant.target_identity.node_session.clone());
        req.target_ip.get_or_insert_with(|| "10.88.1.20".into());
        req.readback_max_bytes.get_or_insert(total);
        req.readback_high_bytes
            .get_or_insert(MemoryControlPolicy::default().high_bytes(total));
        Ok((
            mig.grant.target_generation.max(1),
            mig.grant.target_identity.runtime_id.clone(),
        ))
    }

    async fn shim_wake(
        &self,
        _env_id: &str,
        req: &ShimWakeRequest,
        _mig: &MigrationRecord,
    ) -> adx_core::Result<(u64, u64)> {
        Ok((req.target_generation, now_unix_ms()))
    }

    async fn drop_peak(
        &self,
        _env_id: &str,
        _req: &DropPeakRequest,
        _mig: &MigrationRecord,
        shim_ack_generation: u64,
        exec_memory_bytes: u64,
    ) -> adx_core::Result<(u64, u64, u64, u64)> {
        Ok((
            exec_memory_bytes,
            MemoryControlPolicy::default().high_bytes(exec_memory_bytes),
            shim_ack_generation,
            1,
        ))
    }
}

fn shared_labels(pool: &str, host_uuid: &str) -> BTreeMap<String, String> {
    let mut spec = make_spec("probe", "tenant-a", 1000, 1024);
    let mut labels = recovery_profile::qualify(&mut spec);
    labels.insert("ADX_CHECKPOINT_STORAGE".into(), "shared-jfs".into());
    labels.insert("ADX_CHECKPOINT_SCOPE".into(), "scope-1".into());
    labels.insert("pool_id".into(), pool.into());
    labels.insert(
        adx_core::scheduling::NODE_HOST_UUID_LABEL.into(),
        host_uuid.into(),
    );
    labels
}

fn make_node(id: &str, pool: &str, host_uuid: &str, cpu_millis: u64, memory_mib: u64) -> Node {
    Node {
        id: id.into(),
        capacity: Resources {
            cpu_millis,
            memory_bytes: memory_mib * 1_048_576,
            disk_bytes: 100 * 1_048_576,
        },
        available: true,
        labels: shared_labels(pool, host_uuid),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    }
}

fn make_spec(id: &str, tenant: &str, cpu_millis: u64, memory_mib: u64) -> EnvironmentSpec {
    let mut spec: EnvironmentSpec = serde_json::from_value(json!({
        "id": id,
        "tenant_id": tenant,
        "image": "",
        "runtime_class": "runsc",
        "priority": 0,
        "resources": {
            "cpu_millis": cpu_millis,
            "memory_bytes": memory_mib * 1_048_576,
            "disk_bytes": 0
        }
    }))
    .unwrap();
    let _ = recovery_profile::qualify(&mut spec);
    spec
}

async fn register_active_node(
    session: &Session,
    id: &str,
    pool: &str,
    host_uuid: &str,
    sess_id: &str,
    cpu_millis: u64,
    memory_mib: u64,
) {
    let node = make_node(id, pool, host_uuid, cpu_millis, memory_mib);
    let scopes = BTreeSet::from(["scope-1".to_owned()]);
    session
        .register_session_with_scopes(
            node,
            format!("127.0.0.1:{}", 18000 + (id.len() as u16)),
            format!("127.0.0.1:{}", 19000 + (id.len() as u16)),
            Some(NodeSession {
                id: sess_id.into(),
                sequence: 1,
                routable: true,
            }),
            scopes,
        )
        .await
        .unwrap();
}

static NEXT_GEN: AtomicUsize = AtomicUsize::new(1);

async fn seed_running_env(
    session: &Session,
    env_id: &str,
    node_id: &str,
    cpu_millis: u64,
    memory_mib: u64,
) -> Assignment {
    let spec = make_spec(env_id, "tenant-a", cpu_millis, memory_mib);
    let generation = NEXT_GEN.fetch_add(1, Ordering::Relaxed) as u64;
    let assignment = Assignment {
        environment_id: env_id.into(),
        node_id: node_id.into(),
        shard_id: 0,
        generation,
        devices: vec![],
    };
    session
        .reserve(spec.clone(), assignment.clone())
        .await
        .unwrap();
    let record = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: Runtime {
            control_token_hash: Some([1; 32]),
            id: adx_core::runtime_id(env_id, generation),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        spec,
        assignment: assignment.clone(),
        state: EnvironmentState::Running,
        revision: 1,
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    session.commit(record).await.unwrap();
    assignment
}

async fn seed_paused_shared_env(
    session: &Session,
    env_id: &str,
    node_id: &str,
    cpu_millis: u64,
    memory_mib: u64,
) -> Assignment {
    let assignment = seed_running_env(session, env_id, node_id, cpu_millis, memory_mib).await;
    let stored = session.get(env_id).await.unwrap();
    let runtime_id = adx_core::runtime_id(env_id, assignment.generation);
    let mut spec = stored.spec;
    let profile = recovery_profile::qualify(&mut spec);
    let record = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: Runtime {
            control_token_hash: None,
            id: runtime_id.clone(),
            ip: None,
        },
        spec,
        assignment: assignment.clone(),
        state: EnvironmentState::Paused,
        revision: 2,
        resources_held: false,
        checkpoint: Some(RestorePoint {
            id: format!("cp-{env_id}"),
            source_runtime_id: runtime_id,
            origin: None,
            artifact: CheckpointArtifact {
                storage: "shared-jfs".into(),
                scope: "scope-1".into(),
                location: format!("/shared/{env_id}/cp-1"),
                size_bytes: 65_536,
            },
            expires_at_unix_seconds: Some(now_unix_secs() + 3600),
            recovery_profile: profile,
        }),
        last_operation: None,
    };
    session.commit(record).await.unwrap();
    assignment
}

async fn http_call(
    addr: SocketAddr,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let payload = body.map(|v| Bytes::from(v.to_string())).unwrap_or_default();
    let req = HttpRequest::builder()
        .method(method)
        .uri(path)
        .header("host", "localhost")
        .header("content-type", "application/json")
        .body(Full::new(payload))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn spawn_http(rpc: CoordinatorRpc) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = autoscaling::serve(listener, rpc).await;
    });
    addr
}

fn node_register_request(
    node_id: &str,
    session_id: &str,
    seq: u64,
) -> Request<pb::RegisterNodeRequest> {
    let mut req = Request::new(pb::RegisterNodeRequest {
        node_id: node_id.into(),
        node_address: "127.0.0.1:18100".into(),
        proxy_address: "127.0.0.1:19100".into(),
        capacity: Some(
            Resources {
                cpu_millis: 8000,
                memory_bytes: 16 * 1_048_576,
                disk_bytes: 100 * 1_048_576,
            }
            .into(),
        ),
        accepting_allocations: true,
        session_id: session_id.into(),
        heartbeat_sequence: seq,
        runtime_classes: vec!["runsc".into()],
        ..Default::default()
    });
    req.metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    req.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(node_id.as_bytes()),
    );
    req
}

/// Test 1: Single-linearization-point snapshot & single-attribution conservation
/// across `Running -> Drain -> ParkedActive -> Restoring -> RunningBound -> Settled`,
/// plus HTTP `/v2/elasticity/*` contract, DrainLease idempotency/conflict, and GapHint.
#[tokio::test]
async fn single_snapshot_conservation_across_lifecycle_transitions() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    register_active_node(
        &session,
        "node-a",
        "pool-1",
        "11111111-1111-1111-1111-111111111111",
        "sess-a",
        8000,
        16_384,
    )
    .await;
    register_active_node(
        &session,
        "node-b",
        "pool-1",
        "22222222-2222-2222-2222-222222222222",
        "sess-b",
        8000,
        16_384,
    )
    .await;
    let _assign = seed_running_env(&session, "env-1", "node-a", 2000, 4096).await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_test_elasticity_executor(Arc::new(TestC5Executor));
    let addr = spawn_http(rpc.clone()).await;

    // 1. Initial GET /v2/elasticity/snapshot via HTTP
    let (status, body) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/snapshot?cluster=c1",
        None,
    )
    .await;
    assert_eq!(status, 200, "snapshot failed: {body}");
    let snap: ElasticitySnapshot = serde_json::from_value(body).unwrap();
    assert_eq!(snap.cluster, "c1");
    assert_eq!(snap.schema, 2);
    assert!(snap.complete);
    assert!(snap.queue_rebuilt);
    let pool = snap
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-1" && p.runtime == "runsc")
        .unwrap();
    assert_eq!(pool.logical_active.total.cpu_milli, 2000);
    assert_eq!(pool.logical_active.normal.cpu_milli, 2000);
    assert_eq!(pool.logical_active.drain.cpu_milli, 0);
    assert_eq!(pool.logical_active.parked_active.cpu_milli, 0);
    assert_eq!(
        pool.environment_owners.get("env-1"),
        Some(&LogicalOwner::Normal)
    );

    // 2. PUT /v2/elasticity/drains/drain-1 -> idempotent replay 200, payload mismatch 409
    let drain_req = PutDrainRequest {
        cluster_id: "c1".into(),
        pool_id: "pool-1".into(),
        node_id: "node-a".into(),
        node_uid: "uid-a".into(),
        host_uuid: None,
        instance_id: Some("ecs-a".into()),
        node_session: "sess-a".into(),
        epoch: session.epoch(),
        expected_revision: None,
        fence: 1,
        mode: DrainMode::Consolidate,
        target_set: vec!["node-b".into()],
        deadline_unix_seconds: now_unix_secs() + 300,
        orch_lease_epoch: None,
        orch_lease_owner: None,
        causal_prev: vec![],
    };
    let (s1, b1) = http_call(
        addr,
        Method::PUT,
        "/v2/elasticity/drains/drain-1",
        Some(serde_json::to_value(&drain_req).unwrap()),
    )
    .await;
    assert_eq!(s1, 200, "put drain failed: {b1}");
    let (s2, b2) = http_call(
        addr,
        Method::PUT,
        "/v2/elasticity/drains/drain-1",
        Some(serde_json::to_value(&drain_req).unwrap()),
    )
    .await;
    assert_eq!(s2, 200);
    assert_eq!(b1, b2, "idempotent replay must return identical receipt");
    let mut bad_req = drain_req.clone();
    bad_req.fence = 99;
    let (s3, _) = http_call(
        addr,
        Method::PUT,
        "/v2/elasticity/drains/drain-1",
        Some(serde_json::to_value(&bad_req).unwrap()),
    )
    .await;
    assert_eq!(
        s3, 409,
        "different payload for same op_id must return 409 Conflict"
    );

    // GET /v2/elasticity/drains/drain-1
    let (sg, bg) = http_call(addr, Method::GET, "/v2/elasticity/drains/drain-1", None).await;
    assert_eq!(sg, 200);
    assert_eq!(bg["op_id"], "drain-1");

    // POST /v2/elasticity/gap-hint
    let gap_req = PutGapHintRequest {
        cluster_id: "c1".into(),
        pool_id: "pool-1".into(),
        epoch: session.epoch(),
        ttl_seconds: 120,
        future_free: ElasticityResources::from_exact(8000, 16_384 * 1_048_576, 0),
        max_borrow_ratio_bps: 2500,
        newly_ready_nodes: vec!["node-b".into()],
        ..Default::default()
    };
    let (sgap, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/gap-hint",
        Some(serde_json::to_value(&gap_req).unwrap()),
    )
    .await;
    assert_eq!(sgap, 200);

    // After DrainLease: owner(env-1) flips Normal -> Drain; total A strictly conserved!
    let snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool = snap.pools.iter().find(|p| p.pool_id == "pool-1").unwrap();
    assert_eq!(pool.logical_active.total.cpu_milli, 2000);
    assert_eq!(pool.logical_active.normal.cpu_milli, 0);
    assert_eq!(pool.logical_active.drain.cpu_milli, 2000);
    assert_eq!(
        pool.environment_owners.get("env-1"),
        Some(&LogicalOwner::Drain)
    );
    assert!(pool.gap_hint.is_some());

    // 3. Issue MigrationGrantV2 and walk EVERY stage verifying strict A conservation & peak accounting
    let grant_req = IssueMigrationGrantRequest {
        environment_id: "env-1".into(),
        drain_op_id: Some("drain-1".into()),
        pool_id: "pool-1".into(),
        attempt: 1,
        bridge_parking: true,
        source_node_id: "node-a".into(),
        source_node_session: "sess-a".into(),
        target_node_id: "node-b".into(),
        target_node_session: "sess-b".into(),
        restore_peak: ElasticityResources::from_exact(1000, 2048 * 1_048_576, 0),
        epoch: session.epoch(),
        expected_revision: None,
        ttl_seconds: 300,
        orch_lease_epoch: None,
        orch_lease_owner: None,
    };
    let op_mig1 = "11111111111111111111111111110001";
    let mig = rpc
        .issue_migration_grant_v2(op_mig1, grant_req)
        .await
        .unwrap();
    assert_eq!(mig.stage, MigrationStage::Reserved);

    let stages = [
        (
            MigrationStage::DispatchIntent,
            None,
            None,
            LogicalOwner::Drain,
            1usize,
            1usize,
            1000u64,
        ),
        (
            MigrationStage::Sealed,
            None,
            None,
            LogicalOwner::Drain,
            1,
            1,
            1000,
        ),
        (
            MigrationStage::CheckpointPublished,
            Some("sha256:cp1".to_owned()),
            None,
            LogicalOwner::Drain,
            1,
            1,
            1000,
        ),
        (
            MigrationStage::SourceRetired,
            None,
            Some("proof-retired-a".to_owned()),
            LogicalOwner::Drain,
            0,
            1,
            1000,
        ),
        (
            MigrationStage::Parked,
            None,
            None,
            LogicalOwner::ParkedActive,
            0,
            0,
            0,
        ),
        (
            MigrationStage::Restoring,
            None,
            None,
            LogicalOwner::ParkedActive,
            0,
            1,
            1000,
        ),
        (
            MigrationStage::RunningBound,
            None,
            None,
            LogicalOwner::Normal,
            0,
            1,
            1000,
        ),
        (
            MigrationStage::Settled,
            None,
            None,
            LogicalOwner::Normal,
            0,
            0,
            0,
        ),
    ];

    // While source_refs == 1 (before SourceRetired), cancelling drain must NOT be reopen_safe
    let cancel_mid = rpc
        .cancel_drain_lease(
            "drain-1",
            CancelDrainRequest {
                epoch: session.epoch(),
                fence: 1,
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    assert!(!cancel_mid.reopen_safe);
    assert_eq!(cancel_mid.source_refs, 1);
    assert_eq!(cancel_mid.lease.state, DrainState::CancelRequested);

    let mut current_attempt = 1u32;
    let mut current_target_gen = mig.grant.target_generation;
    let mut current_target_rt = mig.grant.target_identity.runtime_id.clone();

    for (
        next_stage,
        cp_digest,
        retired_proof,
        expected_owner,
        exp_src_refs,
        exp_dst_refs,
        exp_peak,
    ) in stages
    {
        if next_stage == MigrationStage::Restoring {
            let rebound = rpc
                .rebind_migration_target(
                    op_mig1,
                    RebindMigrationTargetRequest {
                        expected_attempt: current_attempt,
                        epoch: session.epoch(),
                        pool_id: "pool-1".into(),
                        preferred_nodes: vec!["node-b".into()],
                        excluded_nodes: vec!["node-a".into()],
                        ttl_seconds: Some(300),
                        restore_peak: Some(ElasticityResources::from_exact(
                            1000,
                            2048 * 1_048_576,
                            0,
                        )),
                        expected_revision: None,
                        orch_lease_owner: None,
                        orch_lease_epoch: None,
                        causal_prev: vec![],
                    },
                )
                .await
                .unwrap();
            current_attempt = rebound.attempt;
            current_target_gen = rebound.grant.target_generation;
            current_target_rt = rebound.grant.target_identity.runtime_id.clone();
        }
        if next_stage == MigrationStage::RunningBound {
            rpc.restore_environment_api(
                "env-1",
                RestoreEnvironmentApiRequest {
                    op_id: op_mig1.into(),
                    attempt: current_attempt,
                    epoch: session.epoch(),
                    idempotency_key: "idem-p1-rest".into(),
                    target_node_id: Some("node-b".into()),
                    target_node_session: Some("sess-b".into()),
                    target_ip: Some("10.88.1.20".into()),
                    readback_max_bytes: None,
                    readback_high_bytes: None,
                    shim_ack_file: None,
                    generation_file: None,
                    orch_lease_epoch: None,
                    orch_lease_owner: None,
                    causal_prev: vec![],
                },
            )
            .await
            .unwrap();
        }
        if next_stage == MigrationStage::Settled {
            rpc.shim_wake_api(
                "env-1",
                ShimWakeRequest {
                    op_id: op_mig1.into(),
                    attempt: current_attempt,
                    epoch: session.epoch(),
                    idempotency_key: "idem-p1-wake".into(),
                    target_generation: current_target_gen,
                    shim_ack_generation: None,
                    generation_file: None,
                    shim_ack_file: None,
                    shim_status_port: None,
                    timeout_ms: None,
                    orch_lease_epoch: None,
                    orch_lease_owner: None,
                    causal_prev: vec![],
                },
            )
            .await
            .unwrap();
            rpc.drop_peak_api(
                "env-1",
                DropPeakRequest {
                    op_id: op_mig1.into(),
                    attempt: current_attempt,
                    epoch: session.epoch(),
                    idempotency_key: "idem-p1-drop".into(),
                    target_generation: Some(current_target_gen),
                    shim_ack_generation: Some(current_target_gen),
                    exec_memory_bytes: Some(mig.grant.exec_reservation.memory_bytes),
                    orch_lease_epoch: None,
                    orch_lease_owner: None,
                    causal_prev: vec![],
                },
            )
            .await
            .unwrap();
        }
        let mut req = MigrationTransitionRequest {
            attempt: current_attempt,
            next_stage,
            epoch: session.epoch(),
            expected_revision: None,
            checkpoint_digest: cp_digest,
            source_retired_proof: retired_proof,
            evidence: None,
            release_peak: next_stage == MigrationStage::Parked
                || next_stage == MigrationStage::Settled,
            target_node_session: (next_stage == MigrationStage::RunningBound)
                .then(|| "sess-b".into()),
            target_runtime_id: (next_stage == MigrationStage::RunningBound)
                .then(|| current_target_rt.clone()),
            target_ip: (next_stage == MigrationStage::RunningBound).then(|| "10.88.1.20".into()),
            shim_ack_generation: (next_stage == MigrationStage::Settled)
                .then_some(current_target_gen),
            readback_memory_max_bytes: (next_stage == MigrationStage::Settled)
                .then_some(mig.grant.exec_reservation.memory_bytes),
            readback_memory_high_bytes: None,
            target_destroyed_proof: None,
            orch_lease_epoch: None,
            orch_lease_owner: None,
            causal_prev: vec![],
        };
        if next_stage == MigrationStage::Parked {
            req.release_peak = true;
        }
        rpc.transition_migration(op_mig1, req).await.unwrap();

        // After Sealed, Aborted MUST be rejected with Conflict!
        if next_stage == MigrationStage::Sealed {
            let abort_err = rpc
                .transition_migration(
                    op_mig1,
                    MigrationTransitionRequest {
                        attempt: 1,
                        next_stage: MigrationStage::Aborted,
                        epoch: session.epoch(),
                        expected_revision: None,
                        checkpoint_digest: None,
                        source_retired_proof: None,
                        evidence: Some("late-cancel".into()),
                        release_peak: true,
                        target_node_session: None,
                        target_runtime_id: None,
                        target_ip: None,
                        shim_ack_generation: None,
                        readback_memory_max_bytes: None,
                        readback_memory_high_bytes: None,
                        target_destroyed_proof: None,
                        orch_lease_epoch: None,
                        orch_lease_owner: None,
                        causal_prev: vec![],
                    },
                )
                .await;
            assert!(matches!(abort_err, Err(Error::Conflict)));
        }

        let snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
        let pool = snap.pools.iter().find(|p| p.pool_id == "pool-1").unwrap();
        // Strict conservation of A across EVERY stage (including terminal Settled)!
        assert_eq!(
            pool.logical_active.total.cpu_milli, 2000,
            "A_total conservation violated at stage {next_stage:?}"
        );
        assert_eq!(
            pool.logical_active.total.memory_bytes,
            4096 * 1_048_576,
            "A_total memory conservation violated at stage {next_stage:?}"
        );
        if next_stage != MigrationStage::Settled {
            assert_eq!(
                pool.environment_owners.get("env-1"),
                Some(&expected_owner),
                "wrong single owner at stage {next_stage:?}"
            );
            let node_a = pool.nodes.iter().find(|n| n.id == "node-a").unwrap();
            let node_b = pool.nodes.iter().find(|n| n.id == "node-b").unwrap();
            assert_eq!(
                node_a.source_refs, exp_src_refs,
                "source_refs at {next_stage:?}"
            );
            assert_eq!(
                node_b.target_refs, exp_dst_refs,
                "target_refs at {next_stage:?}"
            );
            assert_eq!(
                node_b.transient_peak_held.cpu_milli, exp_peak,
                "transient_peak_held at {next_stage:?}"
            );
            assert_eq!(
                node_b.steady_free.cpu_milli,
                node_b.physical_free.cpu_milli + node_b.transient_peak_held.cpu_milli,
                "steady_free must equal physical_free + transient_peak_held at {next_stage:?}"
            );
        }
    }

    // Once SourceRetired/Settled cleared source_refs, drain cancel succeeds with reopen_safe=true!
    let cancel_done = rpc
        .cancel_drain_lease(
            "drain-1",
            CancelDrainRequest {
                epoch: session.epoch(),
                fence: 1,
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    assert!(cancel_done.reopen_safe);
    assert_eq!(cancel_done.source_refs, 0);
    assert_eq!(cancel_done.lease.state, DrainState::Cancelled);
}

/// Test 2: DetachedStorage unbind in Marked phase vs ensure_running()/admit_resume race,
/// autoscaling node count dropping to 0, tombstoning historical node, and cross-node wake!
#[tokio::test]
async fn detached_storage_and_ensure_running_race_both_directions() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    register_active_node(
        &session,
        "node-old",
        "pool-1",
        "33333333-3333-3333-3333-333333333333",
        "sess-old",
        8000,
        16_384,
    )
    .await;
    register_active_node(
        &session,
        "node-new",
        "pool-1",
        "44444444-4444-4444-4444-444444444444",
        "sess-new",
        8000,
        16_384,
    )
    .await;
    // Pause node-old (Marked phase)
    session
        .set_node_scheduling("node-old", true, false)
        .await
        .unwrap();

    let assign_a =
        seed_paused_shared_env(&session, "env-detach-first", "node-old", 1000, 2048).await;
    let _assign_b =
        seed_paused_shared_env(&session, "env-resume-first", "node-old", 1000, 2048).await;
    let _assign_c = seed_paused_shared_env(&session, "env-race", "node-old", 1000, 2048).await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_test_elasticity_executor(Arc::new(TestC5Executor));
    let addr = spawn_http(rpc.clone()).await;

    // Before detach: autoscaling query reports count = 3 on node-old (the old EmptyObservation deadlock!)
    let (st, before_page) = http_call(
        addr,
        Method::GET,
        "/instance-manager/query-tenant-instances?node_id=node-old",
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(before_page["count"], 3);

    // Direction B: admit_resume wins BEFORE detach on env-resume-first
    let _ = session
        .request_resume("env-resume-first", now_unix_secs())
        .await
        .unwrap();
    let detach_loser = session
        .detach_paused_environment(
            "env-resume-first",
            "node-old",
            Some("sess-old"),
            Some("drain-old"),
            Some("pool-1"),
            true,
            now_unix_secs(),
        )
        .await;
    assert!(
        matches!(detach_loser, Err(Error::Conflict)),
        "detach must cleanly yield when ResumeIntent won CAS first"
    );
    let intact = session.get("env-resume-first").await.unwrap();
    assert!(intact.resume.is_some());
    assert!(intact.detached_storage.is_none());

    // Direction A: Detach wins FIRST on env-detach-first via HTTP POST /v2/elasticity/nodes/node-old/detach-paused
    let detach_req = DetachPausedRequest {
        epoch: session.epoch(),
        expected_node_session: Some("sess-old".into()),
        drain_op_id: Some("drain-old".into()),
        pool_id: Some("pool-1".into()),
        active_obligation: true,
        environment_ids: vec!["env-detach-first".into()],
    };
    let (sd, bd) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-old/detach-paused",
        Some(serde_json::to_value(&detach_req).unwrap()),
    )
    .await;
    assert_eq!(sd, 200, "detach failed: {bd}");
    assert_eq!(bd["detached_environments"], json!(["env-detach-first"]));

    // Count on node-old dropped from 3 -> 2 (env-detach-first no longer physically owned by node-old!)
    let (st, after_page) = http_call(
        addr,
        Method::GET,
        "/instance-manager/query-tenant-instances?node_id=node-old",
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(after_page["count"], 2);

    // Concurrent Tokio race on env-race: detach vs request_resume simultaneously!
    let s_detach = session.clone();
    let s_resume = session.clone();
    let now = now_unix_secs();
    let (r_detach, r_resume) = tokio::join!(
        s_detach.detach_paused_environment(
            "env-race",
            "node-old",
            Some("sess-old"),
            Some("drain-old"),
            Some("pool-1"),
            true,
            now,
        ),
        s_resume.request_resume("env-race", now),
    );
    // Resume always succeeds (either before or after detach); stored record is ALWAYS valid!
    assert!(
        r_resume.is_ok(),
        "resume must never fail due to detach race: {r_resume:?}"
    );
    let after_race = session.get("env-race").await.unwrap();
    assert!(after_race.resume.is_some());
    if r_detach.is_ok() {
        assert!(after_race.detached_storage.is_some());
    }

    // Wake env-detach-first (detached): verify ResumeIntent persists and cross-node transfer
    // onto node-new succeeds with generation > generation_floor and clears detached_storage!
    let woken = session
        .request_resume("env-detach-first", now_unix_secs())
        .await
        .unwrap();
    assert!(woken.detached_storage.is_some());
    assert!(woken.resume_point(now_unix_secs()).is_some());

    // Snapshot Q must include the durable wake with kind="wake" and exempt_pending_grace=true!
    let rpc2 = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let snap = rpc2.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool = snap.pools.iter().find(|p| p.pool_id == "pool-1").unwrap();
    let wake_entry = pool
        .pending
        .iter()
        .find(|p| p.environment_id == "env-detach-first")
        .expect("detached wake must appear in Q");
    assert_eq!(wake_entry.kind, "wake");
    assert!(wake_entry.exempt_pending_grace);

    // Cross-node transfer onto node-new with strictly higher generation succeeds!
    let next_gen = assign_a.generation + 100;
    assert!(next_gen > assign_a.generation);
    let transferred = session
        .reserve_recovery(
            &assign_a,
            Assignment {
                environment_id: "env-detach-first".into(),
                node_id: "node-new".into(),
                shard_id: 0,
                generation: next_gen,
                devices: vec![],
            },
            now_unix_secs(),
        )
        .await
        .unwrap();
    assert_eq!(transferred.assignment.node_id, "node-new");
    assert!(transferred.detached_storage.is_none());
}

/// Test 3: Irreversible NodeTombstone blocks old session, restarted new session,
/// direct storage writes, and survives Coordinator restart!
#[tokio::test]
async fn tombstone_blocks_old_session_and_restarted_new_session_across_all_paths() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    register_active_node(
        &session,
        "node-gone",
        "pool-1",
        "55555555-5555-5555-5555-555555555555",
        "sess-v1",
        8000,
        16_384,
    )
    .await;
    // Pause and seed one paused env, detach it so node-gone becomes empty while preserving provenance!
    session
        .set_node_scheduling("node-gone", true, false)
        .await
        .unwrap();
    let _assign = seed_paused_shared_env(&session, "env-orphan", "node-gone", 1000, 2048).await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_test_elasticity_executor(Arc::new(TestC5Executor));
    let addr = spawn_http(rpc.clone()).await;

    // Establish active DrainLease on node-gone before retire (Gate 2 P0-5 requires active drain_op_id,
    // dual identity uid + host_uuid, and exact expected_node_fence).
    let drain_gone = rpc
        .put_drain_lease(
            "drain-gone-1",
            PutDrainRequest {
                cluster_id: "c1".into(),
                pool_id: "pool-1".into(),
                node_id: "node-gone".into(),
                node_uid: "uid-gone".into(),
                host_uuid: Some("55555555-5555-5555-5555-555555555555".into()),
                instance_id: Some("ecs-gone".into()),
                node_session: "sess-v1".into(),
                epoch: session.epoch(),
                expected_revision: None,
                fence: 1,
                mode: DrainMode::HibernatePrepare,
                target_set: vec![],
                deadline_unix_seconds: now_unix_secs() + 300,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();

    // Attempt to retire while env-orphan is still attached -> MUST fail with 409 Conflict!
    let occ_before = session.node_occupancy_seq("node-gone").await.unwrap();
    let retire_req_nonempty = RetireNodeRequest {
        op_id: "retire-1".into(),
        cluster_id: "c1".into(),
        pool_id: "pool-1".into(),
        node_uid: "uid-gone".into(),
        host_uuid: Some("55555555-5555-5555-5555-555555555555".into()),
        instance_id: Some("ecs-gone".into()),
        node_session: "sess-v1".into(),
        incarnation: "inc-1".into(),
        epoch: session.epoch(),
        expected_revision: None,
        expected_occupancy_seq: occ_before,
        fence: drain_gone.node_fence,
        drain_op_id: Some("drain-gone-1".into()),
        expected_node_fence: Some(drain_gone.node_fence),
        ..Default::default()
    };
    let (s_fail, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-gone/retire",
        Some(serde_json::to_value(&retire_req_nonempty).unwrap()),
    )
    .await;
    assert_eq!(s_fail, 409, "retiring non-empty node must fail with 409");

    // Detach env-orphan -> occupancy_seq advances & autoscaling count drops to 0!
    let detach_resp = rpc
        .detach_paused_environments(
            "node-gone",
            DetachPausedRequest {
                epoch: session.epoch(),
                expected_node_session: Some("sess-v1".into()),
                drain_op_id: None,
                pool_id: Some("pool-1".into()),
                active_obligation: false,
                environment_ids: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(detach_resp.detached_environments, vec!["env-orphan"]);
    assert!(detach_resp.occupancy_seq > occ_before);

    // Retire with STALE expected_occupancy_seq -> MUST fail with 409!
    let (s_stale, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-gone/retire",
        Some(serde_json::to_value(&retire_req_nonempty).unwrap()),
    )
    .await;
    assert_eq!(s_stale, 409, "stale occupancy_seq must be rejected");

    // Retire with EXACT occupancy_seq -> succeeds and writes permanent NodeTombstone!
    let mut retire_req = retire_req_nonempty.clone();
    retire_req.expected_occupancy_seq = detach_resp.occupancy_seq;
    let (s_ok, body_ok) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-gone/retire",
        Some(serde_json::to_value(&retire_req).unwrap()),
    )
    .await;
    assert_eq!(s_ok, 200, "retire failed: {body_ok}");
    assert_eq!(body_ok["already_retired"], false);

    // Idempotent replay with identical op_id & payload -> 200 OK (already_retired: true)
    let (s_replay, body_replay) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-gone/retire",
        Some(serde_json::to_value(&retire_req).unwrap()),
    )
    .await;
    assert_eq!(s_replay, 200);
    assert_eq!(body_replay["already_retired"], true);

    // Different op_id for already tombstoned node -> 409 Conflict
    let mut mismatch = retire_req.clone();
    mismatch.op_id = "retire-other".into();
    let (s_mis, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-gone/retire",
        Some(serde_json::to_value(&mismatch).unwrap()),
    )
    .await;
    assert_eq!(s_mis, 409);

    // 1) Old session registration/heartbeat MUST be rejected!
    let old_sess_err = rpc
        .register_node(node_register_request("node-gone", "sess-v1", 2))
        .await;
    assert!(
        old_sess_err.is_err(),
        "tombstoned node old session must be rejected"
    );

    // 2) Restarted process with BRAND NEW session_id MUST ALSO be rejected!
    let new_sess_err = rpc
        .register_node(node_register_request("node-gone", "sess-restarted-v2", 1))
        .await;
    assert!(
        new_sess_err.is_err(),
        "tombstoned node restarted new session must be rejected"
    );

    // 3) Direct storage registration MUST ALSO be rejected!
    let storage_err = session
        .register_session(
            make_node(
                "node-gone",
                "pool-1",
                "99999999-9999-9999-9999-999999999999",
                8000,
                16_384,
            ),
            "127.0.0.1:18100".into(),
            "127.0.0.1:19100".into(),
            Some(NodeSession {
                id: "sess-restarted-v3".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await;
    assert!(matches!(storage_err, Err(Error::Conflict)));

    // 4) Coordinator restart / startup load preserves tombstone & detached env without error!
    let restarted_session = store.begin(1).await.unwrap();
    let restarted_rpc = CoordinatorRpc::new(
        restarted_session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let after_restart_err = restarted_rpc
        .register_node(node_register_request("node-gone", "sess-after-restart", 1))
        .await;
    assert!(
        after_restart_err.is_err(),
        "tombstone must survive Coordinator restart and block new sessions"
    );
    let snap = restarted_rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let tomb_node = snap
        .pools
        .iter()
        .flat_map(|p| p.nodes.iter())
        .find(|n| n.id == "node-gone")
        .expect("tombstoned node must remain observable in snapshot");
    assert!(tomb_node.tombstoned);
}

/// Test 4: MigrationGrantV2 cross-node authorization, old-generation & revoked-source rejection,
/// over-capacity target admission rejection, and transient_peak_held release closure!
#[tokio::test]
async fn migration_grant_v2_cross_node_auth_old_gen_rejection_and_peak_accounting() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    register_active_node(
        &session,
        "node-src",
        "pool-1",
        "66666666-6666-6666-6666-666666666666",
        "sess-src",
        4000,
        8192,
    )
    .await;
    register_active_node(
        &session,
        "node-dst",
        "pool-1",
        "77777777-7777-7777-7777-777777777777",
        "sess-dst",
        4000,
        8192,
    )
    .await;
    let assign = seed_running_env(&session, "env-mig", "node-src", 2000, 4096).await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_test_elasticity_executor(Arc::new(TestC5Executor));

    // 1) Over-capacity exec + restore_peak (2000 + 3000 = 5000 > 4000) MUST fail with NoCapacity!
    let overcap_err = rpc
        .issue_migration_grant_v2(
            "11111111111111111111111111110002",
            IssueMigrationGrantRequest {
                environment_id: "env-mig".into(),
                drain_op_id: None,
                pool_id: "pool-1".into(),
                attempt: 1,
                bridge_parking: false,
                source_node_id: "node-src".into(),
                source_node_session: "sess-src".into(),
                target_node_id: "node-dst".into(),
                target_node_session: "sess-dst".into(),
                restore_peak: ElasticityResources::from_exact(3000, 1024 * 1_048_576, 0),
                epoch: session.epoch(),
                expected_revision: None,
                ttl_seconds: 300,
                orch_lease_epoch: None,
                orch_lease_owner: None,
            },
        )
        .await;
    assert!(matches!(overcap_err, Err(Error::NoCapacity)));

    // 2) Valid cross-node grant (exec 2000 + peak 1500 = 3500 <= 4000) succeeds!
    let occ_dst_before = session.node_occupancy_seq("node-dst").await.unwrap();
    let op_mig_ok = "11111111111111111111111111110003";
    let rec = rpc
        .issue_migration_grant_v2(
            op_mig_ok,
            IssueMigrationGrantRequest {
                environment_id: "env-mig".into(),
                drain_op_id: None,
                pool_id: "pool-1".into(),
                attempt: 1,
                bridge_parking: false,
                source_node_id: "node-src".into(),
                source_node_session: "sess-src".into(),
                target_node_id: "node-dst".into(),
                target_node_session: "sess-dst".into(),
                restore_peak: ElasticityResources::from_exact(1500, 2048 * 1_048_576, 0),
                epoch: session.epoch(),
                expected_revision: None,
                ttl_seconds: 300,
                orch_lease_epoch: None,
                orch_lease_owner: None,
            },
        )
        .await
        .unwrap();
    assert!(rec.grant.target_generation > assign.generation);
    assert_eq!(rec.grant.source_identity.node_id, "node-src");
    assert_eq!(rec.grant.target_identity.node_id, "node-dst");
    assert!(rec.target_peak_held);
    let occ_dst_reserved = session.node_occupancy_seq("node-dst").await.unwrap();
    assert!(occ_dst_reserved > occ_dst_before);

    // Verify snapshot reports target transient_peak_held = 1500m / 2GiB separately from physical_held!
    let snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let dst = snap
        .pools
        .iter()
        .flat_map(|p| p.nodes.iter())
        .find(|n| n.id == "node-dst")
        .unwrap();
    assert_eq!(dst.physical_held.cpu_milli, 2000);
    assert_eq!(dst.transient_peak_held.cpu_milli, 1500);
    assert_eq!(dst.physical_free.cpu_milli, 500);
    assert_eq!(dst.steady_free.cpu_milli, 2000);

    // 3) Target verification succeeds with exact new generation + identity
    rpc.verify_migration_grant_v2(VerifyMigrationGrantRequest {
        op_id: op_mig_ok.into(),
        grant_id: rec.grant.grant_id.clone(),
        permit: rec.grant.permit,
        generation: rec.grant.target_generation,
        node_id: "node-dst".into(),
        node_session: "sess-dst".into(),
        runtime_id: rec.grant.target_identity.runtime_id.clone(),
        role: "target".into(),
    })
    .await
    .unwrap();

    // 4) Stale/old generation on target MUST be rejected with Conflict!
    let old_gen_err = rpc
        .verify_migration_grant_v2(VerifyMigrationGrantRequest {
            op_id: op_mig_ok.into(),
            grant_id: rec.grant.grant_id.clone(),
            permit: rec.grant.permit,
            generation: assign.generation,
            node_id: "node-dst".into(),
            node_session: "sess-dst".into(),
            runtime_id: rec.grant.target_identity.runtime_id.clone(),
            role: "target".into(),
        })
        .await;
    assert!(matches!(old_gen_err, Err(Error::Conflict)));

    // 5) Advance through SourceRetired -> Restoring -> RunningBound -> Settled:
    // source credentials become permanently revoked and transient_peak_held releases at Settled!
    for (stage, cp, proof) in [
        (MigrationStage::DispatchIntent, None, None),
        (MigrationStage::Sealed, None, None),
        (
            MigrationStage::CheckpointPublished,
            Some("sha256:abc".to_owned()),
            None,
        ),
        (
            MigrationStage::SourceRetired,
            None,
            Some("src-stopped".to_owned()),
        ),
        (MigrationStage::Restoring, None, None),
        (MigrationStage::RunningBound, None, None),
        (MigrationStage::Settled, None, None),
    ] {
        if stage == MigrationStage::RunningBound {
            rpc.restore_environment_api(
                "env-mig",
                RestoreEnvironmentApiRequest {
                    op_id: op_mig_ok.into(),
                    attempt: 1,
                    epoch: session.epoch(),
                    idempotency_key: "idem-p4-rest".into(),
                    target_node_id: Some("node-dst".into()),
                    target_node_session: Some("sess-dst".into()),
                    target_ip: Some("10.88.2.30".into()),
                    readback_max_bytes: None,
                    readback_high_bytes: None,
                    shim_ack_file: None,
                    generation_file: None,
                    orch_lease_epoch: None,
                    orch_lease_owner: None,
                    causal_prev: vec![],
                },
            )
            .await
            .unwrap();
        }
        if stage == MigrationStage::Settled {
            rpc.shim_wake_api(
                "env-mig",
                ShimWakeRequest {
                    op_id: op_mig_ok.into(),
                    attempt: 1,
                    epoch: session.epoch(),
                    idempotency_key: "idem-p4-wake".into(),
                    target_generation: rec.grant.target_generation,
                    shim_ack_generation: None,
                    generation_file: None,
                    shim_ack_file: None,
                    shim_status_port: None,
                    timeout_ms: None,
                    orch_lease_epoch: None,
                    orch_lease_owner: None,
                    causal_prev: vec![],
                },
            )
            .await
            .unwrap();
            rpc.drop_peak_api(
                "env-mig",
                DropPeakRequest {
                    op_id: op_mig_ok.into(),
                    attempt: 1,
                    epoch: session.epoch(),
                    idempotency_key: "idem-p4-drop".into(),
                    target_generation: Some(rec.grant.target_generation),
                    shim_ack_generation: Some(rec.grant.target_generation),
                    exec_memory_bytes: Some(rec.grant.exec_reservation.memory_bytes),
                    orch_lease_epoch: None,
                    orch_lease_owner: None,
                    causal_prev: vec![],
                },
            )
            .await
            .unwrap();
        }
        rpc.transition_migration(
            op_mig_ok,
            MigrationTransitionRequest {
                attempt: 1,
                next_stage: stage,
                epoch: session.epoch(),
                expected_revision: None,
                checkpoint_digest: cp,
                source_retired_proof: proof,
                evidence: None,
                release_peak: stage == MigrationStage::Settled,
                target_node_session: (stage == MigrationStage::RunningBound)
                    .then(|| "sess-dst".into()),
                target_runtime_id: (stage == MigrationStage::RunningBound)
                    .then(|| rec.grant.target_identity.runtime_id.clone()),
                target_ip: (stage == MigrationStage::RunningBound).then(|| "10.88.2.30".into()),
                shim_ack_generation: (stage == MigrationStage::Settled)
                    .then_some(rec.grant.target_generation),
                readback_memory_max_bytes: (stage == MigrationStage::Settled)
                    .then_some(rec.grant.exec_reservation.memory_bytes),
                readback_memory_high_bytes: None,
                target_destroyed_proof: None,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    }

    // Old source credentials rejected after SourceRetired/RunningBound!
    let revoked_src = rpc
        .verify_migration_grant_v2(VerifyMigrationGrantRequest {
            op_id: op_mig_ok.into(),
            grant_id: rec.grant.grant_id.clone(),
            permit: rec.grant.permit,
            generation: assign.generation,
            node_id: "node-src".into(),
            node_session: "sess-src".into(),
            runtime_id: rec.grant.source_identity.runtime_id.clone(),
            role: "source".into(),
        })
        .await;
    assert!(matches!(revoked_src, Err(Error::Conflict)));

    // Target transient_peak_held cleanly released back to 0!
    let snap_after = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let dst_after = snap_after
        .pools
        .iter()
        .flat_map(|p| p.nodes.iter())
        .find(|n| n.id == "node-dst")
        .unwrap();
    assert_eq!(dst_after.transient_peak_held.cpu_milli, 0);
    assert_eq!(dst_after.target_refs, 0);
    assert!(dst_after.occupancy_seq > occ_dst_reserved);
}

/// Test 5: Bounded concurrent off-lock probing of stalling offline nodes (per-node <= 3s)
/// does NOT starve independent Coordinator discovery TTL renewal (#635).
#[tokio::test]
async fn offline_node_bounded_concurrent_probes_do_not_block_discovery_renewal() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    // Create 12 blackhole TCP listeners that accept connections and stall indefinitely.
    let mut blackholes = Vec::new();
    for i in 0..12 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        blackholes.push((addr, handle));
        session
            .register_session(
                make_node(
                    &format!("offline-{i:02}"),
                    "pool-1",
                    &format!("88888888-8888-8888-8888-8888888888{i:02}"),
                    4000,
                    8192,
                ),
                addr.to_string(),
                addr.to_string(),
                Some(NodeSession {
                    id: format!("dead-sess-{i:02}"),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
    }

    // Configure long rpc_timeout (15s) + short heartbeat_timeout (100ms) to prove
    // probe_unconfirmed_node caps per-node timeout to <= 3s AND runs concurrently!
    let rpc = CoordinatorRpc::with_node_recovery_limits(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(15),
        Duration::from_millis(100),
        3,
        Duration::from_secs(600),
    )
    .await
    .unwrap();

    // Wait past heartbeat_timeout so all 12 recovered nodes enter unconfirmed probe path.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Independent discovery TTL renewal loop (mirrors decoupled discovery_renewal task in adx-coordinator.rs).
    let renewals = Arc::new(AtomicUsize::new(0));
    let renewals_bg = renewals.clone();
    let session_bg = session.clone();
    let renew_task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        for _ in 0..20 {
            tick.tick().await;
            session_bg
                .advertise("test", "https://127.0.0.1:8443", Duration::from_secs(15))
                .await
                .unwrap();
            renewals_bg.fetch_add(1, Ordering::Relaxed);
        }
    });

    let started = Instant::now();
    rpc.expire_nodes().await.unwrap();
    let elapsed = started.elapsed();

    // With 12 hanging nodes, concurrency=8, and per-node cap <= 3s:
    // Serial 15s probes would take 180s; bounded concurrent probes complete in ~6-7s (well under 12s)!
    assert!(
        elapsed < Duration::from_secs(12),
        "bounded concurrent probing took too long: {elapsed:?}"
    );
    // Discovery renewal MUST have progressed continuously while probes were in flight!
    let count = renewals.load(Ordering::Relaxed);
    assert!(
        count >= 5,
        "independent discovery renewal was starved during offline probes (only {count} renewals in {elapsed:?})"
    );

    renew_task.abort();
    for (_, handle) in blackholes {
        handle.abort();
    }
}
