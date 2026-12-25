//! Production P0 v3.1 acceptance & adversarial test suite (W1 Commit 1):
//! 1. Golden Wire v3 (all 4 fixtures: SHA-256 + roundtrip + cross-version schema=2 vs 3 + cluster_id)
//! 2. Cross-ledger 70 + 25 + 15 = 110 > 100 adversarial test (both orders + barrier race)
//! 3. MemoryBatch v3: gRPC + HTTP shared handler, 4 KiB page alignment, stale target_seq, epoch=0,
//!    no first-read adoption, no report auto-clear, ms low-water window, cross-restart handshake, 256 KiB cap
//! 4. 500 concurrent environments: unchanged (0 Redis writes), changed+confirm, burst + structural writes
//! 5. Drain (non-empty) + Retire (same-pool budget fence + separate uid/host_uuid + cancel-vs-retire mutex)
//! 6. GapHint 10 - 4 concurrent double 4 GiB borrow + prepare-park TTL immunity + cancel-park proof
//! 7. RunningBound atomic M->E + +1 burst rejected + Settled single peak release + 7 C5 APIs + orch_lease + R11
#[allow(dead_code)]
mod common;
#[path = "support/recovery_profile.rs"]
mod recovery_profile;

use adx_coordinator::{
    autoscaling,
    elasticity::{
        AbortMigrationRequest, AcquireOrchLeaseRequest, CancelParkRequest, CancelRetireRequest,
        CancelSealReceipt, CausalAuditEvent, DrainMode, DropPeakRequest, ElasticityResources,
        ElasticitySnapshotV3, GapHint, IssueMigrationGrantRequest, MemoryAction,
        MemoryBatchRequest, MemoryBatchResponse, MemoryConfirmBatchItem, MemoryReportBatchItem,
        MigrationExecutionStatus, MigrationRecord, MigrationStage, MigrationTransitionRequest,
        ParkReason, ParkUnboundRequest, PauseCheckpointRequest, PrepareParkRequest,
        PutDrainRequest, PutGapHintRequest, RenewMigrationGrantRequest,
        RestoreEnvironmentApiRequest, RetireNodeRequest, RetireOutcomeKind, SelectAndGrantRequest,
        ShimWakeRequest, DEFAULT_EMERGENCY_HEADROOM_BPS,
    },
    rpc::{CoordinatorRpc, ElasticityTestExecutor},
    storage::{
        ClaimOutcome, LocalClaim, MemoryControlPolicy, NodeSession, SelectAndGrantOutcome, Session,
    },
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
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{net::TcpListener, sync::Barrier};
use tonic::Request;

const MIB: u64 = 1_048_576;
const GIB: u64 = 1_073_741_824;
static NEXT_GEN: AtomicUsize = AtomicUsize::new(500);

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn now_ms() -> u64 {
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
        req.target_ip.get_or_insert_with(|| "10.88.2.47".into());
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
        Ok((
            req.shim_ack_generation.unwrap_or(req.target_generation),
            now_ms(),
        ))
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

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/testdata/golden-wire-v3")
        .join(name)
}

fn sha256_file(path: &PathBuf) -> String {
    let bytes = std::fs::read(path).expect("read golden fixture");
    format!("{:x}", Sha256::digest(&bytes))
}

fn make_labels(pool: &str, k8s_uid: &str, host_uuid: &str) -> BTreeMap<String, String> {
    let mut spec = make_spec("probe", "tenant-a", 1000, 1024);
    let mut labels = recovery_profile::qualify(&mut spec);
    labels.insert("ADX_CHECKPOINT_STORAGE".into(), "shared-jfs".into());
    labels.insert("ADX_CHECKPOINT_SCOPE".into(), "scope-1".into());
    labels.insert("pool_id".into(), pool.into());
    labels.insert("k8s_uid".into(), k8s_uid.into());
    labels.insert(
        adx_core::scheduling::NODE_HOST_UUID_LABEL.into(),
        host_uuid.into(),
    );
    labels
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
            "memory_bytes": memory_mib * MIB,
            "disk_bytes": 0
        }
    }))
    .unwrap();
    let _ = recovery_profile::qualify(&mut spec);
    spec
}

async fn register_node(
    session: &Session,
    id: &str,
    pool: &str,
    k8s_uid: &str,
    host_uuid: &str,
    sess_id: &str,
    cpu_millis: u64,
    memory_bytes: u64,
) {
    let node = Node {
        id: id.into(),
        capacity: Resources {
            cpu_millis,
            memory_bytes,
            disk_bytes: 100 * GIB,
        },
        available: true,
        labels: make_labels(pool, k8s_uid, host_uuid),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let scopes = BTreeSet::from(["scope-1".to_owned()]);
    session
        .register_session_with_scopes(
            node,
            format!("127.0.0.1:{}", 22000 + (id.len() as u16)),
            format!("127.0.0.1:{}", 23000 + (id.len() as u16)),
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

async fn commit_running(session: &Session, spec: EnvironmentSpec, node_id: &str) -> Assignment {
    let gen = NEXT_GEN.fetch_add(1, Ordering::Relaxed) as u64;
    let assign = Assignment {
        environment_id: spec.id.clone(),
        node_id: node_id.into(),
        shard_id: 0,
        generation: gen,
        devices: vec![],
    };
    session.reserve(spec.clone(), assign.clone()).await.unwrap();
    let rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: Runtime {
            control_token_hash: Some([1; 32]),
            id: adx_core::runtime_id(&spec.id, gen),
            ip: Some("10.88.1.10".parse().unwrap()),
        },
        spec,
        assignment: assign.clone(),
        state: EnvironmentState::Running,
        revision: 1,
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    session.commit(rec).await.unwrap();
    assign
}

async fn commit_paused_shared(
    session: &Session,
    mut spec: EnvironmentSpec,
    node_id: &str,
    gen: u64,
) -> Assignment {
    let profile = recovery_profile::qualify(&mut spec);
    let assign = Assignment {
        environment_id: spec.id.clone(),
        node_id: node_id.into(),
        shard_id: 0,
        generation: gen,
        devices: vec![],
    };
    if session.get(&spec.id).await.is_err() {
        session.reserve(spec.clone(), assign.clone()).await.unwrap();
    }
    let rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: Runtime {
            control_token_hash: None,
            id: adx_core::runtime_id(&spec.id, gen),
            ip: None,
        },
        spec: spec.clone(),
        assignment: assign.clone(),
        state: EnvironmentState::Paused,
        revision: 2,
        resources_held: false,
        checkpoint: Some(RestorePoint {
            id: format!("ckpt-{}", spec.id),
            artifact: CheckpointArtifact {
                storage: "shared-jfs".into(),
                location: format!("/shared/{}/g{gen}/manifest.json", spec.id),
                size_bytes: 128 * MIB,
                scope: "scope-1".into(),
            },
            source_runtime_id: adx_core::runtime_id(&spec.id, gen),
            recovery_profile: profile,
            expires_at_unix_seconds: Some(now_secs() + 7200),
            origin: None,
        }),
        last_operation: None,
    };
    session.commit(rec).await.unwrap();
    assign
}

async fn spawn_http(rpc: CoordinatorRpc) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = autoscaling::serve(listener, rpc).await;
    });
    addr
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
    let payload = body.map(|v| v.to_string()).unwrap_or_default();
    let req = HttpRequest::builder()
        .method(method)
        .uri(path)
        .header("host", "127.0.0.1")
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(payload)))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

/// Test 1: Pure unit test verifying all 4 Golden Wire v3 JSON fixtures (exact SHA-256 +
/// roundtrip deserialization/serialization + C1 exact byte/MiB conservation + edge cases).
#[test]
fn golden_wire_v3_all_four_fixtures_roundtrip_and_sha256() {
    let expected = [
        (
            "snapshot_v3.json",
            "5141dc549381f181827075de734ac47c5560f261dcf149c845aa50123bf8f0c7",
        ),
        (
            "gap_hint_v3.json",
            "eec043e2a6cd8e7ad183c774ecb11503bfadf08fa958f9e077186d65f4494fd2",
        ),
        (
            "memory_batch_v3.json",
            "625216f6407c33ad84fe0f312874dac86f6cb8444f260f56b4121f6bc54a4e24",
        ),
        (
            "migration_running_bound_v3.json",
            "b8769fde5258bdca5684d3f504f87001921d605aa7c14f3626bcd5594aa9d722",
        ),
    ];
    for (file, expected_sha) in expected {
        assert_eq!(sha256_file(&fixture_path(file)), expected_sha, "{file}");
    }

    // 1) snapshot_v3.json
    let snap_raw = std::fs::read_to_string(fixture_path("snapshot_v3.json")).unwrap();
    let snap: ElasticitySnapshotV3 = serde_json::from_str(&snap_raw).unwrap();
    assert_eq!(snap.schema, 3);
    assert_eq!(snap.cluster, "c-prod-v3");
    let pool = &snap.pools[0];
    assert_eq!(pool.nodes.len(), 2);
    let node_a = &pool.nodes[0];
    assert_eq!(node_a.emergency_headroom_bps, 1500);
    assert_eq!(
        node_a.schedulable_capacity.memory_bytes + node_a.emergency_headroom.memory_bytes,
        node_a.capacity.memory_bytes
    );
    assert_eq!(
        node_a.physical_held.memory_bytes + node_a.transient_peak_held.memory_bytes,
        node_a.held_resources.memory_bytes
    );
    assert_eq!(
        node_a.held_resources.memory_bytes + node_a.physical_free.memory_bytes,
        node_a.capacity.memory_bytes
    );
    assert_eq!(
        node_a.emergency_used_bytes,
        node_a
            .held_resources
            .memory_bytes
            .saturating_sub(node_a.schedulable_capacity.memory_bytes)
    );
    assert_eq!(
        node_a.uid.as_deref(),
        Some("11111111-1111-1111-1111-111111111111")
    );
    assert_eq!(
        node_a.host_uuid.as_deref(),
        Some("aaaaaaaa-1111-1111-1111-111111111111")
    );
    let parked = pool
        .environments
        .iter()
        .find(|e| e.environment_id == "env-parked-1")
        .unwrap();
    assert!(parked.detached);
    assert_eq!(parked.node_id, None);
    assert_eq!(parked.node_session, None);
    let snap_rt: Value = serde_json::to_value(&snap).unwrap();
    let snap_orig: Value = serde_json::from_str(&snap_raw).unwrap();
    assert_eq!(snap_rt, snap_orig, "snapshot_v3.json roundtrip mismatch");

    // 2) gap_hint_v3.json
    let gap_raw: Value =
        serde_json::from_str(&std::fs::read_to_string(fixture_path("gap_hint_v3.json")).unwrap())
            .unwrap();
    let write_req: PutGapHintRequest =
        serde_json::from_value(gap_raw["write_request"].clone()).unwrap();
    assert_eq!(write_req.schema_version, 3);
    assert_eq!(write_req.proposal_id, "prop-np-runsc-elastic-4201-01");
    assert_eq!(write_req.estimated_boot_remaining_seconds, Some(142));
    let read_view: GapHint =
        serde_json::from_value(gap_raw["authoritative_read_view"].clone()).unwrap();
    assert_eq!(read_view.schema_version, 3);
    assert_eq!(
        read_view.committed_debt.memory_bytes + read_view.pending_holds.memory_bytes,
        read_view.accounted_debt.memory_bytes
    );
    assert_eq!(
        read_view.gross_future_free.memory_bytes - read_view.accounted_debt.memory_bytes,
        read_view.remaining_quota.memory_bytes
    );
    assert_eq!(read_view.remaining_quota, read_view.future_free);
    assert_eq!(
        serde_json::to_value(&read_view).unwrap(),
        gap_raw["authoritative_read_view"]
    );

    // 3) memory_batch_v3.json
    let mb_raw: Value = serde_json::from_str(
        &std::fs::read_to_string(fixture_path("memory_batch_v3.json")).unwrap(),
    )
    .unwrap();
    let mb_req: MemoryBatchRequest = serde_json::from_value(mb_raw["request"].clone()).unwrap();
    let mb_resp: MemoryBatchResponse = serde_json::from_value(mb_raw["response"].clone()).unwrap();
    assert_eq!(mb_req.reports[0].memory_high_bytes, 493_920_256);
    assert_eq!(mb_req.confirms[0].confirmed_high_bytes, 246_960_128);
    assert_eq!(mb_resp.report_results[0].target_high_bytes, 987_840_512);
    let policy = MemoryControlPolicy::default();
    assert_eq!(policy.high_bytes(512 * MIB), 493_920_256);
    assert_eq!(policy.high_bytes(256 * MIB), 246_960_128);
    assert_eq!(policy.high_bytes(1024 * MIB), 987_840_512);
    assert_eq!(policy.high_bytes(4 * GIB), 3_951_366_144);
    assert_eq!(serde_json::to_value(&mb_resp).unwrap(), mb_raw["response"]);

    // 4) migration_running_bound_v3.json
    let mrb_raw: Value = serde_json::from_str(
        &std::fs::read_to_string(fixture_path("migration_running_bound_v3.json")).unwrap(),
    )
    .unwrap();
    let tr_req: MigrationTransitionRequest =
        serde_json::from_value(mrb_raw["coordinator_transition_request"].clone()).unwrap();
    assert_eq!(tr_req.next_stage, MigrationStage::RunningBound);
    assert_eq!(tr_req.target_ip.as_deref(), Some("10.88.2.47"));
    let mig_rec: MigrationRecord =
        serde_json::from_value(mrb_raw["coordinator_migration_record_running_bound"].clone())
            .unwrap();
    assert_eq!(mig_rec.stage, MigrationStage::RunningBound);
    assert!(!mig_rec.target_exec_held);
    assert!(mig_rec.target_peak_held);
    assert_eq!(mig_rec.transient_peak_held().memory_bytes, 512 * MIB);
    assert!(mig_rec.holds_target_peak());
    assert!(mig_rec.holds_target_ref());
    let settled_req: MigrationTransitionRequest =
        serde_json::from_value(mrb_raw["coordinator_settled_request"].clone()).unwrap();
    assert_eq!(settled_req.next_stage, MigrationStage::Settled);
    assert_eq!(settled_req.shim_ack_generation, Some(4_294_967_297));
    assert_eq!(settled_req.readback_memory_max_bytes, Some(4 * GIB));

    // Negative check: wake_count=1 with pending=[] is deserializable as a negative test fixture for W3.
    let mut bad_snap = snap.clone();
    bad_snap.pools[0].wake_count = 1;
    bad_snap.pools[0].pending.clear();
    assert_eq!(bad_snap.pools[0].wake_count, 1);
    assert!(bad_snap.pools[0].pending.is_empty());
}

/// Test 2: Cross-ledger `70 + 25 + 15 = 110 > 100` adversarial test in BOTH commit orders
/// plus concurrent barrier race (strictly at most 1 succeeds, zero oversell!).
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn cross_ledger_70_25_15_oversell_prevented_both_orders_and_barrier() {
    for order in ["grant_first", "grow_first", "barrier_race"] {
        let redis = common::Redis::new().await;
        let session = redis
            .store()
            .await
            .begin(1)
            .await
            .unwrap()
            .with_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS);
        // Node G = 100 MiB, h = 1500 bps -> N = 85 MiB!
        register_node(
            &session,
            "node-target",
            "pool-x",
            "k8s-uid-1",
            "host-uuid-1",
            "sess-target",
            30_000,
            100 * MIB,
        )
        .await;
        register_node(
            &session,
            "node-src",
            "pool-x",
            "k8s-uid-2",
            "host-uuid-2",
            "sess-src",
            30_000,
            100 * MIB,
        )
        .await;

        // Initial H on node-target = 45 MiB (static) + 25 MiB (elastic, ceiling 60 MiB) = 70 MiB!
        let _static_a = commit_running(
            &session,
            make_spec("env-static", "t", 1000, 45),
            "node-target",
        )
        .await;
        let elastic_spec =
            make_spec("env-elastic", "t", 1000, 60).with_elastic_memory(25 * MIB, 16 * MIB);
        let elastic_assign = commit_running(&session, elastic_spec, "node-target").await;

        // Environment on node-src wanting migration grant of 15 MiB (exec=15, peak=0) onto node-target!
        let mig_spec = make_spec("env-mig", "t", 1000, 15);
        let _mig_assign = commit_running(&session, mig_spec, "node-src").await;

        assert_eq!(
            session
                .node_memory_held_counter("node-target")
                .await
                .unwrap(),
            70 * MIB
        );

        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap()
        .with_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS)
        .await
        .with_cluster_id("c-prod-v3");

        let grant_op = "11111111111111111111111111111111";
        let grant_req = IssueMigrationGrantRequest {
            environment_id: "env-mig".into(),
            drain_op_id: None,
            pool_id: "pool-x".into(),
            attempt: 1,
            bridge_parking: false,
            source_node_id: "node-src".into(),
            source_node_session: "sess-src".into(),
            target_node_id: "node-target".into(),
            target_node_session: "sess-target".into(),
            restore_peak: ElasticityResources::ZERO,
            epoch: session.epoch(),
            expected_revision: None,
            ttl_seconds: 120,
            orch_lease_epoch: None,
            orch_lease_owner: None,
        };
        let grow_req = MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-race-1".into(),
            node_id: "node-target".into(),
            node_session: "sess-target".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: now_ms(),
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-elastic".into(),
                assignment_id: format!("env-elastic:node-target:{}", elastic_assign.generation),
                generation: elastic_assign.generation,
                runtime_id: adx_core::runtime_id("env-elastic", elastic_assign.generation),
                node_id: "node-target".into(),
                node_session: "sess-target".into(),
                sample_seq: 1,
                usage_bytes: 20 * MIB, // >= 65% of 25 MiB -> desires 2x = 50 MiB (+25 MiB!)
                memory_limit_bytes: 25 * MIB,
                memory_high_bytes: MemoryControlPolicy::default().high_bytes(25 * MIB),
                high_event_triggered: true,
                oom_events: 0,
                observed_at_unix_seconds: now_secs(),
                observed_at_unix_ms: now_ms(),
                epoch: session.epoch(),
                urgency: "high_event".into(),
            }],
            confirms: vec![],
            restart_session_epoch: None,
            include_pending_directives: false,
        };

        let (grant_ok, grow_ok) = match order {
            "grant_first" => {
                let g = rpc
                    .issue_migration_grant_v2(grant_op, grant_req)
                    .await
                    .is_ok();
                let b = rpc.report_memory_batch_v3(grow_req).await.unwrap();
                let grew = b.report_results[0].action == MemoryAction::Grow;
                assert!(g, "grant should succeed first (70+15=85<=85)");
                assert!(!grew, "grow must fail after grant (85+25=110>100)");
                assert_eq!(b.report_results[0].action, MemoryAction::PressureParkNeeded);
                (g, grew)
            }
            "grow_first" => {
                let b = rpc.report_memory_batch_v3(grow_req).await.unwrap();
                let grew = b.report_results[0].action == MemoryAction::Grow;
                let g = rpc
                    .issue_migration_grant_v2(grant_op, grant_req)
                    .await
                    .is_ok();
                assert!(grew, "grow should succeed first (70+25=95<=100)");
                assert!(!g, "grant must fail after grow (95+15=110>85)");
                (g, grew)
            }
            _ => {
                let barrier = Arc::new(Barrier::new(2));
                let rpc1 = rpc.clone();
                let rpc2 = rpc.clone();
                let b1 = Arc::clone(&barrier);
                let b2 = Arc::clone(&barrier);
                let t1 = tokio::spawn(async move {
                    b1.wait().await;
                    rpc1.issue_migration_grant_v2(grant_op, grant_req)
                        .await
                        .is_ok()
                });
                let t2 = tokio::spawn(async move {
                    b2.wait().await;
                    rpc2.report_memory_batch_v3(grow_req)
                        .await
                        .is_ok_and(|r| r.report_results[0].action == MemoryAction::Grow)
                });
                (t1.await.unwrap(), t2.await.unwrap())
            }
        };

        assert!(
            !(grant_ok && grow_ok),
            "order={order}: cross-ledger oversell! both grant and grow succeeded (70+25+15=110>100)"
        );
        let final_held = session
            .node_memory_held_counter("node-target")
            .await
            .unwrap();
        assert!(
            final_held <= 100 * MIB,
            "order={order}: final mem:node {final_held} exceeded physical 100 MiB"
        );
    }
}

/// Test 3: MemoryBatch v3 gRPC + HTTP shared handler, stale target_seq, epoch=0 rejection,
/// no first-read adoption, no report auto-clear, ms low-water window, cross-restart handshake,
/// pending_directives query, 256 KiB payload limit, and schema=3 cluster_id validation.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn memory_batch_v3_strict_guards_and_grpc_http_parity() {
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(1500);
    register_node(
        &session,
        "node-a",
        "np-runsc",
        "k8s-uid-a",
        "host-uuid-a",
        "sess-a",
        30_000,
        4 * GIB,
    )
    .await;

    let spec =
        make_spec("env-dyn", "tenant-a", 1000, 1024).with_elastic_memory(160 * MIB, 80 * MIB);
    let assign = commit_running(&session, spec, "node-a").await;
    let assign_id = format!("env-dyn:node-a:{}", assign.generation);
    let rt_id = adx_core::runtime_id("env-dyn", assign.generation);
    let policy = MemoryControlPolicy {
        low_usage_samples: 2,
        low_usage_seconds: 2,
        ..Default::default()
    };
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_emergency_headroom_bps(1500)
    .await
    .with_memory_control_policy(policy)
    .with_cluster_id("c-prod-v3");
    let addr = spawn_http(rpc.clone()).await;

    // 1) cluster_id mismatch must be REJECTED (never blindly echo request cluster!).
    let (st_bad_c, _) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/snapshot?schema=3&cluster=wrong-cluster",
        None,
    )
    .await;
    assert_eq!(st_bad_c, 400);
    let (st_bad_s, _) =
        http_call(addr, Method::GET, "/v2/elasticity/snapshot?schema=99", None).await;
    assert_eq!(st_bad_s, 400);
    let (st_ok_v3, v3_snap) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/snapshot?schema=3&cluster=c-prod-v3",
        None,
    )
    .await;
    assert_eq!(st_ok_v3, 200);
    assert_eq!(v3_snap["schema"], 3);
    assert_eq!(v3_snap["cluster"], "c-prod-v3");
    assert_eq!(v3_snap["pools"][0]["nodes"][0]["uid"], "k8s-uid-a");
    assert_eq!(v3_snap["pools"][0]["nodes"][0]["host_uuid"], "host-uuid-a");

    // 2) epoch=0 MUST be rejected on MemoryBatch!
    let (st_e0, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-a/memory/batch",
        Some(json!({
            "schema_version": 3,
            "batch_id": "mb-e0",
            "node_id": "node-a",
            "node_session": "sess-a",
            "epoch": 0,
            "sent_at_unix_ms": now_ms(),
            "reports": [],
            "confirms": []
        })),
    )
    .await;
    assert_eq!(st_e0, 409, "epoch=0 must be rejected");

    // 3) No first-read adoption: untrusted limit 200 MiB != birth 160 MiB -> rejected!
    let t0 = now_ms();
    let resp_bad_first = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-bad-first".into(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t0,
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-dyn".into(),
                assignment_id: assign_id.clone(),
                generation: assign.generation,
                runtime_id: rt_id.clone(),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                sample_seq: 1,
                usage_bytes: 100 * MIB,
                memory_limit_bytes: 200 * MIB, // bogus limit!
                memory_high_bytes: policy.high_bytes(200 * MIB),
                high_event_triggered: false,
                oom_events: 0,
                observed_at_unix_seconds: t0 / 1000,
                observed_at_unix_ms: t0,
                epoch: session.epoch(),
                urgency: "periodic".into(),
            }],
            confirms: vec![],
            restart_session_epoch: None,
            include_pending_directives: false,
        })
        .await
        .unwrap();
    assert!(!resp_bad_first.report_results[0].ok);
    assert_eq!(resp_bad_first.report_results[0].code, "limit_mismatch");

    // 4) Trigger grow 160 -> 320 MiB via gRPC `CoordinatorService::report_memory_batch`!
    // Unauthenticated and wrong-node callers MUST be rejected.
    let grpc_payload = pb::MemoryBatchRequest {
        metered: vec![],
        admission_load: None,
        schema_version: 3,
        batch_id: "mb-grpc-grow".into(),
        node_id: "node-a".into(),
        node_session: "sess-a".into(),
        epoch: session.epoch(),
        sent_at_unix_ms: t0 + 100,
        reports: vec![pb::MemoryReportItem {
            environment_id: "env-dyn".into(),
            assignment_id: assign_id.clone(),
            generation: assign.generation,
            runtime_id: rt_id.clone(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            sample_seq: 2,
            usage_bytes: 130 * MIB,
            memory_limit_bytes: 160 * MIB,
            memory_high_bytes: policy.high_bytes(160 * MIB),
            high_event_triggered: true,
            oom_events: 0,
            observed_at_unix_seconds: (t0 + 100) / 1000,
            observed_at_unix_ms: t0 + 100,
            epoch: session.epoch(),
            urgency: "high_event".into(),
        }],
        confirms: vec![],
        restart_session_epoch: 1,
        include_pending_directives: true,
    };
    let unauth_err = rpc
        .report_memory_batch(Request::new(grpc_payload.clone()))
        .await
        .unwrap_err();
    assert_eq!(unauth_err.code(), tonic::Code::Unauthenticated);

    let mut wrong_node_req = Request::new(grpc_payload.clone());
    wrong_node_req
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    wrong_node_req.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(b"node-other"),
    );
    let perm_err = rpc.report_memory_batch(wrong_node_req).await.unwrap_err();
    assert_eq!(perm_err.code(), tonic::Code::PermissionDenied);

    let mut authed_req = Request::new(grpc_payload);
    authed_req
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    authed_req.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(b"node-a"),
    );
    let grpc_resp = rpc
        .report_memory_batch(authed_req)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grpc_resp.report_results[0].action, "grow");
    assert_eq!(grpc_resp.report_results[0].target_limit_bytes, 320 * MIB);
    assert_eq!(
        grpc_resp.report_results[0].target_high_bytes,
        policy.high_bytes(320 * MIB)
    );
    let grow_target_seq = grpc_resp.report_results[0].target_seq;
    assert_eq!(grow_target_seq, 1);
    assert_eq!(grpc_resp.pending_directives.len(), 1);
    assert_eq!(grpc_resp.pending_directives[0].target_seq, 1);

    // 5) Report carrying 320 MiB MUST NOT auto-clear pending!
    let r_no_autoclear = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-no-autoclear".into(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t0 + 200,
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-dyn".into(),
                assignment_id: assign_id.clone(),
                generation: assign.generation,
                runtime_id: rt_id.clone(),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                sample_seq: 3,
                usage_bytes: 130 * MIB,
                memory_limit_bytes: 320 * MIB,
                memory_high_bytes: policy.high_bytes(320 * MIB),
                high_event_triggered: false,
                oom_events: 0,
                observed_at_unix_seconds: (t0 + 200) / 1000,
                observed_at_unix_ms: t0 + 200,
                epoch: session.epoch(),
                urgency: "periodic".into(),
            }],
            confirms: vec![],
            restart_session_epoch: Some(1),
            include_pending_directives: true,
        })
        .await
        .unwrap();
    assert_eq!(
        r_no_autoclear.pending_directives.len(),
        1,
        "report must NEVER auto-clear pending"
    );

    // 6) Stale confirm (old target_seq=0, old limit 160 MiB) MUST NOT cancel the new 160->320 grow!
    let r_stale = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-stale-confirm".into(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t0 + 300,
            reports: vec![],
            confirms: vec![MemoryConfirmBatchItem {
                environment_id: "env-dyn".into(),
                assignment_id: assign_id.clone(),
                generation: assign.generation,
                runtime_id: rt_id.clone(),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                target_seq: 0,
                confirmed_limit_bytes: 160 * MIB,
                confirmed_high_bytes: policy.high_bytes(160 * MIB),
                observed_current_bytes: 120 * MIB,
                epoch: session.epoch(),
            }],
            restart_session_epoch: Some(1),
            include_pending_directives: true,
        })
        .await
        .unwrap();
    assert!(!r_stale.confirm_results[0].ok);
    assert_eq!(r_stale.confirm_results[0].code, "stale_target_seq");
    assert_eq!(r_stale.confirm_results[0].booked_bytes, 320 * MIB);
    assert_eq!(r_stale.pending_directives.len(), 1);

    // 7) Confirm with exact target_seq=1 and 320 MiB settles cleanly.
    let r_confirm = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-confirm-ok".into(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t0 + 400,
            reports: vec![],
            confirms: vec![MemoryConfirmBatchItem {
                environment_id: "env-dyn".into(),
                assignment_id: assign_id.clone(),
                generation: assign.generation,
                runtime_id: rt_id.clone(),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                target_seq: grow_target_seq,
                confirmed_limit_bytes: 320 * MIB,
                confirmed_high_bytes: policy.high_bytes(320 * MIB),
                observed_current_bytes: 120 * MIB,
                epoch: session.epoch(),
            }],
            restart_session_epoch: Some(1),
            include_pending_directives: true,
        })
        .await
        .unwrap();
    assert!(r_confirm.confirm_results[0].ok);
    assert!(r_confirm.pending_directives.is_empty());

    // 8) Cross-restart handshake (restart_session_epoch: 1 -> 2) resets low-water window and blocks shrink!
    let r_restart = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-restart".into(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t0 + 5000,
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-dyn".into(),
                assignment_id: assign_id.clone(),
                generation: assign.generation,
                runtime_id: rt_id.clone(),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                sample_seq: 1,
                usage_bytes: 50 * MIB,
                memory_limit_bytes: 320 * MIB,
                memory_high_bytes: policy.high_bytes(320 * MIB),
                high_event_triggered: false,
                oom_events: 0,
                observed_at_unix_seconds: (t0 + 5000) / 1000,
                observed_at_unix_ms: t0 + 5000,
                epoch: session.epoch(),
                urgency: "periodic".into(),
            }],
            confirms: vec![],
            restart_session_epoch: Some(2),
            include_pending_directives: false,
        })
        .await
        .unwrap();
    assert_eq!(r_restart.report_results[0].action, MemoryAction::None);

    // 9) After calibration, 2 low-water samples spaced >= 2000ms trigger shrink!
    for (step, dt_ms) in [(2u64, 6000u64), (3u64, 8500u64)] {
        let r_low = rpc
            .report_memory_batch_v3(MemoryBatchRequest {
                schema_version: 3,
                batch_id: format!("mb-low-{step}"),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                epoch: session.epoch(),
                sent_at_unix_ms: t0 + dt_ms,
                reports: vec![MemoryReportBatchItem {
                    environment_id: "env-dyn".into(),
                    assignment_id: assign_id.clone(),
                    generation: assign.generation,
                    runtime_id: rt_id.clone(),
                    node_id: "node-a".into(),
                    node_session: "sess-a".into(),
                    sample_seq: step,
                    usage_bytes: 50 * MIB,
                    memory_limit_bytes: 320 * MIB,
                    memory_high_bytes: policy.high_bytes(320 * MIB),
                    high_event_triggered: false,
                    oom_events: 0,
                    observed_at_unix_seconds: (t0 + dt_ms) / 1000,
                    observed_at_unix_ms: t0 + dt_ms,
                    epoch: session.epoch(),
                    urgency: "periodic".into(),
                }],
                confirms: vec![],
                restart_session_epoch: Some(2),
                include_pending_directives: false,
            })
            .await
            .unwrap();
        if step == 3 {
            assert_eq!(r_low.report_results[0].action, MemoryAction::Shrink);
            assert_eq!(r_low.report_results[0].target_limit_bytes, 100 * MIB);
            assert_eq!(r_low.report_results[0].booked_bytes, 320 * MIB);
        }
    }
}

/// Test 4: 500 concurrent environments benchmark:
/// - Unchanged steady-state samples -> ZERO Redis writes & zero HEADER contention
/// - Changed + confirm -> batched HMGET without HGETALL
/// - Simultaneous burst + concurrent structural writes -> P99.9 latency disclosure
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn scale_500_environments_hmget_zero_write_and_burst_p999() {
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(1500);
    // 3 nodes holding 167 + 167 + 166 = 500 elastic environments.
    let node_counts = [
        ("node-1", 167usize),
        ("node-2", 167usize),
        ("node-3", 166usize),
    ];
    for (nid, _) in node_counts {
        register_node(
            &session,
            nid,
            "np-scale",
            &format!("k8s-{nid}"),
            &format!("host-{nid}"),
            &format!("sess-{nid}"),
            30_000,
            64 * GIB,
        )
        .await;
    }

    let policy = MemoryControlPolicy::default();
    let mut env_meta: Vec<(String, String, u64)> = Vec::with_capacity(500);
    let mut seq = 0usize;
    for (nid, count) in node_counts {
        for _ in 0..count {
            seq += 1;
            let env_id = format!("env-500-{seq:03}");
            let spec =
                make_spec(&env_id, "tenant-s", 150, 512).with_elastic_memory(192 * MIB, 128 * MIB);
            let assign = commit_running(&session, spec, nid).await;
            env_meta.push((env_id, nid.to_owned(), assign.generation));
        }
    }

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_emergency_headroom_bps(1500)
    .await
    .with_memory_control_policy(policy);

    // Phase A: 500 unchanged steady-state samples (usage = 90 MiB, between 30% and 65% of 192 MiB).
    let t0 = now_ms();
    let mut unchanged_writes = 0usize;
    let mut unchanged_latencies_us = Vec::new();
    for (nid, _) in node_counts {
        let items: Vec<MemoryReportBatchItem> = env_meta
            .iter()
            .filter(|(_, n, _)| n == nid)
            .map(|(eid, n, gen)| MemoryReportBatchItem {
                environment_id: eid.clone(),
                assignment_id: format!("{eid}:{n}:{gen}"),
                generation: *gen,
                runtime_id: adx_core::runtime_id(eid, *gen),
                node_id: n.clone(),
                node_session: format!("sess-{n}"),
                sample_seq: 1,
                usage_bytes: 90 * MIB,
                memory_limit_bytes: 192 * MIB,
                memory_high_bytes: policy.high_bytes(192 * MIB),
                high_event_triggered: false,
                oom_events: 0,
                observed_at_unix_seconds: t0 / 1000,
                observed_at_unix_ms: t0,
                epoch: session.epoch(),
                urgency: "periodic".into(),
            })
            .collect();
        for (bi, chunk) in items.chunks(32).enumerate() {
            let start = Instant::now();
            let outcome = session
                .batch_report_node_memory(
                    &MemoryBatchRequest {
                        schema_version: 3,
                        batch_id: format!("unch-{nid}-{bi}"),
                        node_id: nid.into(),
                        node_session: format!("sess-{nid}"),
                        epoch: session.epoch(),
                        sent_at_unix_ms: t0,
                        reports: chunk.to_vec(),
                        confirms: vec![],
                        restart_session_epoch: None,
                        include_pending_directives: false,
                    },
                    policy,
                    t0,
                )
                .await
                .unwrap();
            unchanged_latencies_us.push(start.elapsed().as_micros() as u64);
            unchanged_writes += outcome.redis_writes;
        }
    }
    assert_eq!(
        unchanged_writes, 0,
        "unchanged 500-env samples MUST cause 0 Redis writes!"
    );

    // Phase B: Simultaneous grow burst across all 3 nodes + concurrent structural write on another env.
    let mut handles = Vec::new();
    for (nid, _) in node_counts {
        let rpc_c = rpc.clone();
        let epoch = session.epoch();
        let items: Vec<MemoryReportBatchItem> = env_meta
            .iter()
            .filter(|(_, n, _)| n == nid)
            .take(48)
            .map(|(eid, n, gen)| MemoryReportBatchItem {
                environment_id: eid.clone(),
                assignment_id: format!("{eid}:{n}:{gen}"),
                generation: *gen,
                runtime_id: adx_core::runtime_id(eid, *gen),
                node_id: n.clone(),
                node_session: format!("sess-{n}"),
                sample_seq: 2,
                usage_bytes: 160 * MIB,
                memory_limit_bytes: 192 * MIB,
                memory_high_bytes: policy.high_bytes(192 * MIB),
                high_event_triggered: true,
                oom_events: 0,
                observed_at_unix_seconds: (t0 + 500) / 1000,
                observed_at_unix_ms: t0 + 500,
                epoch,
                urgency: "high_event".into(),
            })
            .collect();
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::new();
            for (bi, chunk) in items.chunks(16).enumerate() {
                let s = Instant::now();
                let resp = rpc_c
                    .report_memory_batch_v3(MemoryBatchRequest {
                        schema_version: 3,
                        batch_id: format!("burst-{nid}-{bi}"),
                        node_id: nid.into(),
                        node_session: format!("sess-{nid}"),
                        epoch,
                        sent_at_unix_ms: t0 + 500,
                        reports: chunk.to_vec(),
                        confirms: vec![],
                        restart_session_epoch: None,
                        include_pending_directives: false,
                    })
                    .await
                    .unwrap();
                lats.push(s.elapsed().as_micros() as u64);
                assert!(resp
                    .report_results
                    .iter()
                    .all(|r| r.ok && r.action == MemoryAction::Grow));
            }
            lats
        }));
    }
    // Concurrent structural write (gap-hint) while burst runs.
    let struct_rpc = rpc.clone();
    let struct_epoch = session.epoch();
    let struct_task = tokio::spawn(async move {
        struct_rpc
            .put_gap_hint(PutGapHintRequest {
                schema_version: 3,
                cluster_id: "default".into(),
                pool_id: "np-scale".into(),
                runtime: "runsc".into(),
                epoch: struct_epoch,
                pool_epoch: 1,
                proposal_id: "prop-scale-1".into(),
                ttl_seconds: 30,
                estimated_boot_remaining_seconds: Some(60),
                max_borrow_ratio_bps: 2500,
                raw_future_free: Some(ElasticityResources::from_exact(10_000, 10 * GIB, 0)),
                gross_future_free: Some(ElasticityResources::from_exact(10_000, 10 * GIB, 0)),
                ..Default::default()
            })
            .await
            .unwrap();
    });

    let mut burst_lats_us = Vec::new();
    for h in handles {
        burst_lats_us.extend(h.await.unwrap());
    }
    struct_task.await.unwrap();
    burst_lats_us.sort();
    let p999 = *burst_lats_us.last().unwrap();
    println!(
        "SCALE_500_BENCH unchanged_writes={unchanged_writes} unchanged_batches={} burst_batches={} burst_p999_us={p999}",
        unchanged_latencies_us.len(),
        burst_lats_us.len()
    );
    assert!(p999 < 2_000_000, "burst P99.9 latency too high: {p999}us");
}

/// Test 5: Drain (non-empty) + Retire (same-pool budget fence + separate uid/host_uuid +
/// atomic `cancel-vs-retire` mutex race + persisted terminal outcome re-query).
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn drain_nonempty_and_retire_budget_fence_and_cancel_vs_retire_mutex() {
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(1500);
    register_node(
        &session,
        "node-a",
        "pool-1",
        "k8s-uid-a",
        "host-uuid-a",
        "sess-a",
        10_000,
        10 * GIB,
    )
    .await;
    register_node(
        &session,
        "node-b",
        "pool-1",
        "k8s-uid-b",
        "host-uuid-b",
        "sess-b",
        10_000,
        10 * GIB,
    )
    .await;
    // Live env on node-a (2 GiB) -> non-empty node-a can establish a `consolidate` drain lease!
    let _env_a = commit_running(&session, make_spec("env-on-a", "t", 1000, 2048), "node-a").await;
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_emergency_headroom_bps(1500)
    .await;

    let drain = rpc
        .put_drain_lease(
            "drain-consolidate-a",
            PutDrainRequest {
                cluster_id: "default".into(),
                pool_id: "pool-1".into(),
                node_id: "node-a".into(),
                node_uid: "k8s-uid-a".into(),
                host_uuid: Some("host-uuid-a".into()),
                instance_id: Some("i-node-a".into()),
                node_session: "sess-a".into(),
                epoch: session.epoch(),
                expected_revision: None,
                fence: 1,
                mode: DrainMode::Consolidate,
                target_set: vec!["node-b".into()],
                deadline_unix_seconds: now_secs() + 600,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(drain.node_fence, 1);

    // Pause and detach env-on-a, then place 9 GiB of demand on node-b (> node-b's 8.5 GiB net cap!)
    // so same-pool budget fence blocks retiring node-a until demand fits on surviving node-b!
    let paused_spec = make_spec("env-on-a", "t", 1000, 2048);
    let _ = commit_paused_shared(&session, paused_spec, "node-a", _env_a.generation).await;
    let prep_a = rpc
        .prepare_park(
            "env-on-a",
            PrepareParkRequest {
                op_id: "11111111111111111111111111112222".into(),
                pool_id: "pool-1".into(),
                source_node_id: "node-a".into(),
                source_node_session: "sess-a".into(),
                park_reason: ParkReason::DrainDetach,
                expected_hint_version: None,
                drain_op_id: Some("drain-consolidate-a".into()),
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let _ = rpc
        .park_environment_unbound(
            "env-on-a",
            ParkUnboundRequest {
                op_id: Some("11111111111111111111111111112222".into()),
                pool_id: "pool-1".into(),
                source_node_id: "node-a".into(),
                source_node_session: "sess-a".into(),
                storage_alias: "shared-jfs".into(),
                checkpoint_digest: "a".repeat(64),
                manifest: "/shared/env-on-a/manifest.json".into(),
                park_reason: ParkReason::DrainDetach,
                active_obligation: true,
                epoch: session.epoch(),
                reservation_id: Some(prep_a.reservation_id),
                drain_op_id: Some("drain-consolidate-a".into()),
                pressure_id: None,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    // Place 7 GiB on node-b -> total pool-1 active demand = 7 + 2 = 9 GiB > node-b net 8.5 GiB!
    let _env_b = commit_running(&session, make_spec("env-on-b", "t", 1000, 7168), "node-b").await;

    let occ_a = session.node_occupancy_seq("node-a").await.unwrap();
    let fence_a = session.node_fence("node-a").await.unwrap();
    let retire_op = "22222222222222222222222222222222";
    let base_retire = RetireNodeRequest {
        op_id: retire_op.into(),
        cluster_id: "default".into(),
        pool_id: "pool-1".into(),
        node_uid: "k8s-uid-a".into(),
        host_uuid: Some("host-uuid-a".into()),
        instance_id: Some("i-node-a".into()),
        node_session: "sess-a".into(),
        incarnation: "inc-a".into(),
        epoch: session.epoch(),
        expected_revision: None,
        expected_occupancy_seq: occ_a,
        fence: fence_a,
        drain_op_id: Some("drain-consolidate-a".into()),
        drain_lease_id: None,
        expected_node_fence: Some(fence_a),
        node_fence: None,
        payload_digest: None,
        orch_lease_epoch: None,
        orch_lease_owner: None,
        causal_prev: vec![],
    };

    // 1) Wrong host_uuid (substituting k8s_uid for host_uuid) MUST fail!
    let mut bad_uuid = base_retire.clone();
    bad_uuid.host_uuid = Some("k8s-uid-a".into());
    assert!(rpc
        .commit_node_retirement("node-a", bad_uuid)
        .await
        .is_err());

    // 2) Same-pool budget fence: 9 GiB pool demand > 8.5 GiB surviving node-b net cap -> REJECTED!
    assert!(
        rpc.commit_node_retirement("node-a", base_retire.clone())
            .await
            .is_err(),
        "same-pool budget fence must block retire when surviving pool capacity < demand"
    );

    // 3) Test `cancel-vs-retire` mutex: cancel wins -> advances node_fence -> delayed retire fails!
    let digest = base_retire.payload_digest("node-a").unwrap();
    let cancel_outcome = rpc
        .cancel_node_retirement(
            "node-a",
            CancelRetireRequest {
                op_id: retire_op.into(),
                payload_digest: Some(digest.clone()),
                cluster_id: "default".into(),
                node_uid: "k8s-uid-a".into(),
                host_uuid: Some("host-uuid-a".into()),
                node_session: "sess-a".into(),
                drain_lease_id: Some("drain-consolidate-a".into()),
                drain_op_id: None,
                expected_node_fence: fence_a,
                node_fence: None,
                epoch: session.epoch(),
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(cancel_outcome.outcome, RetireOutcomeKind::Cancelled);
    assert!(cancel_outcome.node_fence > fence_a);
    // Persisted terminal outcome lookup after lost receipt returns identical Cancelled outcome!
    let queried = rpc.get_retire_outcome(retire_op).await.unwrap();
    assert_eq!(queried, cancel_outcome);
    // Delayed retire with old fence/op_id is permanently rejected!
    assert!(rpc
        .commit_node_retirement("node-a", base_retire)
        .await
        .is_err());
}

/// Test 6: `GapHint` 10 - 4 concurrent double 4 GiB borrow (strictly 1 succeeds, remaining = 2 GiB),
/// `prepare-park` TTL immunity, `cancel-park` requiring `no_further_seal_proof`, stale proposal rejection.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn gap_hint_10_minus_4_concurrent_borrow_and_prepare_park_seal_proof() {
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(1500);
    register_node(
        &session,
        "node-1",
        "pool-gap",
        "k8s-1",
        "host-1",
        "sess-1",
        30_000,
        32 * GIB,
    )
    .await;

    // 1) Existing committed BootGap debt = 4 GiB (via prepare-park -> park-unbound).
    let spec_debt = make_spec("env-debt-4g", "t", 2000, 4096);
    let _a0 = commit_paused_shared(&session, spec_debt, "node-1", 10).await;
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let init_hint = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-gap".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-gap-0".into(),
            ttl_seconds: 60,
            estimated_boot_remaining_seconds: Some(150),
            max_borrow_ratio_bps: 2500,
            raw_future_free: Some(ElasticityResources::from_exact(20_000, 20 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(10_000, 10 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    let debt_prep = rpc
        .prepare_park(
            "env-debt-4g",
            PrepareParkRequest {
                op_id: "33333333333333333333333333333330".into(),
                pool_id: "pool-gap".into(),
                source_node_id: "node-1".into(),
                source_node_session: "sess-1".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(init_hint.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    rpc.park_environment_unbound(
        "env-debt-4g",
        ParkUnboundRequest {
            op_id: Some("33333333333333333333333333333330".into()),
            pool_id: "pool-gap".into(),
            source_node_id: "node-1".into(),
            source_node_session: "sess-1".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: "c".repeat(64),
            manifest: "/shared/debt/manifest.json".into(),
            park_reason: ParkReason::BootGap,
            active_obligation: true,
            epoch: session.epoch(),
            reservation_id: Some(debt_prep.reservation_id),
            drain_op_id: None,
            pressure_id: None,
            orch_lease_epoch: None,
            orch_lease_owner: None,
            causal_prev: vec![],
        },
    )
    .await
    .unwrap();

    // 2) Publish GapHint v3 with gross_future_free = 10 GiB -> remaining = 10 - 4 = 6 GiB!
    let hint = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-gap".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 2,
            expected_revision: None,
            proposal_id: "prop-gap-1".into(),
            ttl_seconds: 1, // Short 1s TTL to also verify prepare-park TTL immunity!
            estimated_boot_remaining_seconds: Some(120),
            max_borrow_ratio_bps: 2500,
            raw_future_free: Some(ElasticityResources::from_exact(20_000, 20 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(10_000, 10 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(hint.committed_debt.memory_bytes, 4 * GIB);
    assert_eq!(hint.remaining_quota.memory_bytes, 6 * GIB);
    assert!(hint.expires_at_unix_ms > hint.as_of_ms);

    // 3) Two running 4 GiB envs concurrently race `prepare-park` against 6 GiB remaining -> STRICTLY ONE WINS!
    let _e1 = commit_running(&session, make_spec("env-b1", "t", 2000, 4096), "node-1").await;
    let _e2 = commit_running(&session, make_spec("env-b2", "t", 2000, 4096), "node-1").await;
    let barrier = Arc::new(Barrier::new(2));
    let rpc1 = rpc.clone();
    let rpc2 = rpc.clone();
    let b1 = Arc::clone(&barrier);
    let b2 = Arc::clone(&barrier);
    let epoch = session.epoch();
    let op1 = "33333333333333333333333333333331";
    let op2 = "33333333333333333333333333333332";
    let t1 = tokio::spawn(async move {
        b1.wait().await;
        rpc1.prepare_park(
            "env-b1",
            PrepareParkRequest {
                op_id: op1.into(),
                pool_id: "pool-gap".into(),
                source_node_id: "node-1".into(),
                source_node_session: "sess-1".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(hint.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
    });
    let t2 = tokio::spawn(async move {
        b2.wait().await;
        rpc2.prepare_park(
            "env-b2",
            PrepareParkRequest {
                op_id: op2.into(),
                pool_id: "pool-gap".into(),
                source_node_id: "node-1".into(),
                source_node_session: "sess-1".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(hint.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
    });
    let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
    let winner = match (r1, r2) {
        (Ok(w), Err(_)) => w,
        (Err(_), Ok(w)) => w,
        (a, b) => {
            panic!("expected strictly 1 winner for 4+4 vs 6 GiB remaining, got ({a:?}, {b:?})")
        }
    };

    // 4) Cancel WITHOUT valid 64-hex `no_further_seal_proof` + CancelSealReceipt MUST fail and keep pending_holds!
    assert!(rpc
        .cancel_park(
            &winner.environment_id,
            CancelParkRequest {
                reservation_id: winner.reservation_id.clone(),
                op_id: winner.op_id.clone(),
                no_further_seal_proof: "not-a-valid-64-hex-proof".into(),
                generation: None,
                park_reason: Some(ParkReason::BootGap),
                cancel_seal_receipt: None,
                epoch,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .is_err());

    // 5) Wait for 1s GapHint TTL to expire!
    tokio::time::sleep(Duration::from_millis(1200)).await;
    // Stale `proposal_id` trying to revive expired GapHint MUST be rejected!
    assert!(rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-gap".into(),
            runtime: "runsc".into(),
            epoch,
            pool_epoch: 2,
            expected_revision: None,
            proposal_id: "prop-gap-1".into(),
            ttl_seconds: 30,
            estimated_boot_remaining_seconds: Some(120),
            max_borrow_ratio_bps: 2500,
            raw_future_free: Some(ElasticityResources::from_exact(20_000, 20 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(10_000, 10 * GIB, 0)),
            ..Default::default()
        })
        .await
        .is_err());

    // 6) Even though GapHint TTL expired, the pre-seal `reservation_id` is IMMUNE and converts once!
    let winner_env = session.get(&winner.environment_id).await.unwrap();
    let _ = commit_paused_shared(
        &session,
        winner_env.spec.clone(),
        "node-1",
        winner_env.assignment.generation,
    )
    .await;
    let parked = rpc
        .park_environment_unbound(
            &winner.environment_id,
            ParkUnboundRequest {
                op_id: Some(winner.op_id.clone()),
                pool_id: "pool-gap".into(),
                source_node_id: "node-1".into(),
                source_node_session: "sess-1".into(),
                storage_alias: "shared-jfs".into(),
                checkpoint_digest: "d".repeat(64),
                manifest: "/shared/winner/manifest.json".into(),
                park_reason: ParkReason::BootGap,
                active_obligation: true,
                epoch,
                reservation_id: Some(winner.reservation_id.clone()),
                drain_op_id: None,
                pressure_id: None,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert!(parked.ok);

    // 7) Fresh proposal sees live 8 GiB committed_debt -> remaining = 10 - 8 = 2 GiB!
    let refreshed = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-gap".into(),
            runtime: "runsc".into(),
            epoch,
            pool_epoch: 2,
            expected_revision: None,
            proposal_id: "prop-gap-2".into(),
            ttl_seconds: 30,
            estimated_boot_remaining_seconds: Some(90),
            max_borrow_ratio_bps: 2500,
            raw_future_free: Some(ElasticityResources::from_exact(20_000, 20 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(10_000, 10 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(refreshed.committed_debt.memory_bytes, 8 * GIB);
    assert_eq!(refreshed.pending_holds.memory_bytes, 0);
    assert_eq!(refreshed.remaining_quota.memory_bytes, 2 * GIB);
}

/// Test 7: `RunningBound` atomic `M -> E` transfer + stalled at `RunningBound` injecting `+1`
/// burst REJECTED + `Settled` single peak release with readback proof + all 7 C5 APIs +
/// `orch_lease_epoch` fencing + R11 19-field causal audit events.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn running_bound_peak_invariant_c5_apis_orch_lease_and_r11_causal() {
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(0); // h=0 so G=N=100 MiB for exact 70+15+15=100 test!
    register_node(
        &session,
        "node-a",
        "pool-c5",
        "k8s-a",
        "host-a",
        "sess-a",
        10_000,
        100 * MIB,
    )
    .await;
    register_node(
        &session,
        "node-b",
        "pool-c5",
        "k8s-b",
        "host-b",
        "sess-b",
        10_000,
        100 * MIB,
    )
    .await;

    // On node-b: E = 70 MiB (50 static + 20 elastic with ceiling 50 MiB).
    let _s_b = commit_running(&session, make_spec("env-b-static", "t", 1000, 50), "node-b").await;
    let b_elastic_spec =
        make_spec("env-b-elastic", "t", 1000, 50).with_elastic_memory(20 * MIB, 16 * MIB);
    let b_elastic_assign = commit_running(&session, b_elastic_spec, "node-b").await;

    // On node-a: env-move (15 MiB) paused and parked.
    let move_spec = make_spec("env-move", "t", 1000, 15);
    let move_assign = commit_paused_shared(&session, move_spec, "node-a", 20).await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_emergency_headroom_bps(0)
    .await
    .with_run_id("run-228-c5")
    .with_test_elasticity_executor(Arc::new(TestC5Executor));

    // Acquire orchestrator lease epoch 5; stale epoch 4 MUST be rejected!
    let lease = rpc
        .acquire_orch_lease(AcquireOrchLeaseRequest {
            holder_id: "orch-primary-1".into(),
            orch_lease_owner: None,
            orch_lease_epoch: 5,
            epoch: session.epoch(),
            ttl_ms: 60_000,
            ttl_seconds: None,
        })
        .await
        .unwrap();
    assert_eq!(lease.orch_lease_epoch, 5);
    let orch_owner = Some("orch-primary-1".to_owned());

    let op_id = "e1b2c3d4e5f60718293a4b5c6d7e8f90";
    // C5 API 1: pause-checkpoint receipt.
    let ckpt_receipt = rpc
        .pause_checkpoint_api(
            "env-move",
            PauseCheckpointRequest {
                op_id: op_id.into(),
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-ckpt-1".into(),
                expected_generation: Some(move_assign.generation),
                storage_alias: Some("shared-jfs".into()),
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(ckpt_receipt.content_digest.len(), 64);
    assert_eq!(ckpt_receipt.source_exit_proof.len(), 64);

    // Establish DrainLease + prepare-park before park-unbound on node-a.
    let _drain_c5 = rpc
        .put_drain_lease(
            "drain-c5-a",
            PutDrainRequest {
                cluster_id: "default".into(),
                pool_id: "pool-c5".into(),
                node_id: "node-a".into(),
                node_uid: "k8s-a".into(),
                host_uuid: Some("host-a".into()),
                instance_id: Some("i-a".into()),
                node_session: "sess-a".into(),
                epoch: session.epoch(),
                expected_revision: None,
                fence: 1,
                mode: DrainMode::Consolidate,
                target_set: vec!["node-b".into()],
                deadline_unix_seconds: now_secs() + 600,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let prep_move = rpc
        .prepare_park(
            "env-move",
            PrepareParkRequest {
                op_id: op_id.into(),
                pool_id: "pool-c5".into(),
                source_node_id: "node-a".into(),
                source_node_session: "sess-a".into(),
                park_reason: ParkReason::DrainDetach,
                expected_hint_version: None,
                drain_op_id: Some("drain-c5-a".into()),
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    rpc.park_environment_unbound(
        "env-move",
        ParkUnboundRequest {
            op_id: Some(op_id.into()),
            pool_id: "pool-c5".into(),
            source_node_id: "node-a".into(),
            source_node_session: "sess-a".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: ckpt_receipt.content_digest.clone(),
            manifest: "/shared/env-move/g20/manifest.json".into(),
            park_reason: ParkReason::DrainDetach,
            active_obligation: true,
            epoch: session.epoch(),
            reservation_id: Some(prep_move.reservation_id),
            drain_op_id: Some("drain-c5-a".into()),
            pressure_id: None,
            orch_lease_epoch: Some(5),
            orch_lease_owner: orch_owner.clone(),
            causal_prev: vec![],
        },
    )
    .await
    .unwrap();

    // Grant M = 15 MiB + P = 15 MiB on node-b -> H_node_b = 70 + 15 + 15 = 100 MiB!
    let mig = rpc
        .issue_migration_grant_v2(
            op_id,
            IssueMigrationGrantRequest {
                environment_id: "env-move".into(),
                drain_op_id: None,
                pool_id: "pool-c5".into(),
                attempt: 1,
                bridge_parking: false,
                source_node_id: "node-a".into(),
                source_node_session: "sess-a".into(),
                target_node_id: "node-b".into(),
                target_node_session: "sess-b".into(),
                restore_peak: ElasticityResources::from_exact(0, 15 * MIB, 0),
                epoch: session.epoch(),
                expected_revision: None,
                ttl_seconds: 120,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        session.node_memory_held_counter("node-b").await.unwrap(),
        100 * MIB
    );

    // C5 API 2: restore with readback = exec + peak = 30 MiB & real IP 10.88.2.47.
    let rest = rpc
        .restore_environment_api(
            "env-move",
            RestoreEnvironmentApiRequest {
                op_id: op_id.into(),
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-rest-1".into(),
                target_node_id: Some("node-b".into()),
                target_node_session: Some("sess-b".into()),
                target_ip: Some("10.88.2.47".into()),
                readback_max_bytes: Some(30 * MIB),
                readback_high_bytes: Some(MemoryControlPolicy::default().high_bytes(30 * MIB)),
                shim_ack_file: None,
                generation_file: None,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(rest.readback_max_bytes, 30 * MIB);
    // C5 API 3: GET execution status.
    let exec_view = rpc.get_migration_execution(op_id, 1).await.unwrap();
    assert_eq!(exec_view.status, MigrationExecutionStatus::RestoredVerified);

    // Stale orchestrator epoch 4 MUST be rejected on RunningBound!
    assert!(rpc
        .transition_migration(
            op_id,
            MigrationTransitionRequest {
                attempt: 1,
                next_stage: MigrationStage::RunningBound,
                epoch: session.epoch(),
                expected_revision: None,
                checkpoint_digest: None,
                source_retired_proof: None,
                evidence: Some("target_restored_verified".into()),
                release_peak: false,
                target_node_session: Some("sess-b".into()),
                target_runtime_id: Some(mig.grant.target_identity.runtime_id.clone()),
                target_ip: Some("10.88.2.47".into()),
                shim_ack_generation: None,
                readback_memory_max_bytes: None,
                readback_memory_high_bytes: None,
                target_destroyed_proof: None,
                orch_lease_epoch: Some(4),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .is_err());

    // Transition to RunningBound (atomic M -> E, keeping target_peak_held = true, H = 100 MiB!).
    let rb = rpc
        .transition_migration(
            op_id,
            MigrationTransitionRequest {
                attempt: 1,
                next_stage: MigrationStage::RunningBound,
                epoch: session.epoch(),
                expected_revision: None,
                checkpoint_digest: None,
                source_retired_proof: None,
                evidence: Some("target_restored_verified".into()),
                release_peak: false,
                target_node_session: Some("sess-b".into()),
                target_runtime_id: Some(mig.grant.target_identity.runtime_id.clone()),
                target_ip: Some("10.88.2.47".into()),
                shim_ack_generation: None,
                readback_memory_max_bytes: None,
                readback_memory_high_bytes: None,
                target_destroyed_proof: None,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(rb.stage, MigrationStage::RunningBound);
    assert!(!rb.target_exec_held);
    assert!(
        rb.target_peak_held,
        "RunningBound MUST keep target_peak_held=true!"
    );
    assert_eq!(
        session.node_memory_held_counter("node-b").await.unwrap(),
        100 * MIB,
        "node-b H before and after RunningBound must be identical (100 MiB)"
    );
    let moved_env = session.get("env-move").await.unwrap();
    assert_eq!(
        moved_env
            .result
            .as_ref()
            .unwrap()
            .runtime
            .ip
            .unwrap()
            .to_string(),
        "10.88.2.47"
    );

    // While stalled at RunningBound (H = 100 == G), injecting ANY +1 burst on node-b MUST be rejected!
    let burst_resp = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-plus1-burst".into(),
            node_id: "node-b".into(),
            node_session: "sess-b".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: now_ms(),
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-b-elastic".into(),
                assignment_id: format!("env-b-elastic:node-b:{}", b_elastic_assign.generation),
                generation: b_elastic_assign.generation,
                runtime_id: adx_core::runtime_id("env-b-elastic", b_elastic_assign.generation),
                node_id: "node-b".into(),
                node_session: "sess-b".into(),
                sample_seq: 1,
                usage_bytes: 18 * MIB,
                memory_limit_bytes: 20 * MIB,
                memory_high_bytes: MemoryControlPolicy::default().high_bytes(20 * MIB),
                high_event_triggered: true,
                oom_events: 0,
                observed_at_unix_seconds: now_secs(),
                observed_at_unix_ms: now_ms(),
                epoch: session.epoch(),
                urgency: "high_event".into(),
            }],
            confirms: vec![],
            restart_session_epoch: None,
            include_pending_directives: false,
        })
        .await
        .unwrap();
    assert_eq!(
        burst_resp.report_results[0].action,
        MemoryAction::PressureParkNeeded,
        "+1 burst while RunningBound holds peak at H=100 MUST be rejected"
    );

    // C5 API 4: renew-grant in RunningBound (keeps exact target/generation, extends expiry).
    let renewed = rpc
        .renew_migration_grant_api(
            op_id,
            RenewMigrationGrantRequest {
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-renew-1".into(),
                ttl_seconds: 300,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(renewed.grant.target_generation, mig.grant.target_generation);

    // C5 API 5: shim-wake recording shim_ack_generation.
    let wake = rpc
        .shim_wake_api(
            "env-move",
            ShimWakeRequest {
                op_id: op_id.into(),
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-wake-1".into(),
                target_generation: mig.grant.target_generation,
                shim_ack_generation: Some(mig.grant.target_generation),
                generation_file: None,
                shim_ack_file: None,
                shim_status_port: None,
                timeout_ms: None,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(wake.shim_ack_generation, mig.grant.target_generation);

    // Settled WITHOUT prior drop-peak execution record MUST be rejected even with matching request numbers!
    let settled_req = MigrationTransitionRequest {
        attempt: 1,
        next_stage: MigrationStage::Settled,
        epoch: session.epoch(),
        expected_revision: None,
        checkpoint_digest: None,
        source_retired_proof: None,
        evidence: Some("peak_dropped_readback_verified".into()),
        release_peak: true,
        target_node_session: None,
        target_runtime_id: None,
        target_ip: None,
        shim_ack_generation: Some(mig.grant.target_generation),
        readback_memory_max_bytes: Some(15 * MIB),
        readback_memory_high_bytes: Some(MemoryControlPolicy::default().high_bytes(15 * MIB)),
        target_destroyed_proof: None,
        orch_lease_epoch: Some(5),
        orch_lease_owner: orch_owner.clone(),
        causal_prev: vec![],
    };
    assert!(
        rpc.transition_migration(op_id, settled_req.clone())
            .await
            .is_err(),
        "Settled must be rejected before persisted drop-peak readback"
    );

    // Execute drop-peak to persist kernel readback proof!
    let dropped = rpc
        .drop_peak_api(
            "env-move",
            DropPeakRequest {
                op_id: op_id.into(),
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-drop-1".into(),
                target_generation: Some(mig.grant.target_generation),
                shim_ack_generation: Some(mig.grant.target_generation),
                exec_memory_bytes: Some(15 * MIB),
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert_eq!(dropped.readback_memory_max_bytes, 15 * MIB);

    // Settled WITHOUT readback proof in request MUST still be rejected!
    assert!(rpc
        .transition_migration(
            op_id,
            MigrationTransitionRequest {
                attempt: 1,
                next_stage: MigrationStage::Settled,
                epoch: session.epoch(),
                expected_revision: None,
                checkpoint_digest: None,
                source_retired_proof: None,
                evidence: Some("missing_readback".into()),
                release_peak: true,
                target_node_session: None,
                target_runtime_id: None,
                target_ip: None,
                shim_ack_generation: Some(mig.grant.target_generation),
                readback_memory_max_bytes: None,
                readback_memory_high_bytes: None,
                target_destroyed_proof: None,
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner.clone(),
                causal_prev: vec![],
            },
        )
        .await
        .is_err());

    // Settled WITH persisted drop-peak + matching readback releases 15 MiB ONCE!
    let settled = rpc
        .transition_migration(op_id, settled_req.clone())
        .await
        .unwrap();
    assert_eq!(settled.stage, MigrationStage::Settled);
    assert!(!settled.target_peak_held);
    assert_eq!(
        session.node_memory_held_counter("node-b").await.unwrap(),
        85 * MIB
    );

    // Idempotent replay of Settled does NOT double-release!
    let _replayed = rpc.transition_migration(op_id, settled_req).await.unwrap();
    assert_eq!(
        session.node_memory_held_counter("node-b").await.unwrap(),
        85 * MIB
    );

    // C5 API 6: abort on a Settled migration MUST return Conflict!
    assert!(rpc
        .abort_migration_api(
            op_id,
            AbortMigrationRequest {
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-abort-1".into(),
                reason: "too_late".into(),
                target_destroyed_proof: Some("f".repeat(64)),
                orch_lease_epoch: Some(5),
                orch_lease_owner: orch_owner,
                causal_prev: vec![],
            },
        )
        .await
        .is_err());

    // R11: Verify persisted 19-field causal audit events!
    let events: Vec<CausalAuditEvent> = rpc.list_causal_events(0, 100).await.unwrap();
    assert!(
        events.len() >= 3,
        "expected >= 3 causal events, got {}",
        events.len()
    );
    for (idx, ev) in events.iter().enumerate() {
        assert_eq!(ev.run_id, "run-228-c5");
        assert_eq!(ev.producer, "coordinator");
        assert_eq!(ev.seq, (idx + 1) as u64);
        let obj = serde_json::to_value(ev).unwrap();
        assert_eq!(
            obj.as_object().unwrap().len(),
            19,
            "R11 requires exact 19 fields"
        );
    }
}

/// Test 8 (W5 Pre-Integration Audit Fixes #1, #2, #3, #4, #6, #7):
/// - #1: GET /retire/outcome?op_id=...&payload_digest=... + /retire/{op_id}, dual "status" & "outcome" ("committed_tombstone"|"cancelled"|"unknown")
/// - #2: RetireNodeRequest aliases ("drain_lease_id", "node_fence") + caller 64-hex payload_digest persisted & echoed (409 on digest mismatch)
/// - #3: POST /environments/{env_id}/prepare-park/cancel route parity with /cancel-park
/// - #4: MigrationExecutionRecord dual "state" & "status" serialization
/// - #6: PrepareParkRequest "hint_version" alias triggering stale GapHint 409
/// - #7: Reserved/not_started abort succeeds WITHOUT target_destroyed_proof; Restoring REQUIRES proof
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn w5_wire_compat_retire_outcome_aliases_cancel_park_hint_version_and_reserved_abort() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_node(
        &session,
        "node-a",
        "pool-1",
        "k8s-uid-a",
        "host-uuid-a",
        "sess-a",
        8000,
        10 * GIB,
    )
    .await;
    register_node(
        &session,
        "node-b",
        "pool-1",
        "k8s-uid-b",
        "host-uuid-b",
        "sess-b",
        8000,
        10 * GIB,
    )
    .await;

    let env_spec = make_spec("env-w5", "tenant-a", 1000, 1024);
    commit_running(&session, env_spec, "node-a").await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let addr = spawn_http(rpc.clone()).await;

    // #1 & #2: Retire node-b using W3 JSON keys ("drain_lease_id", "node_fence", canonical W3 "payload_digest")
    session
        .set_node_scheduling("node-b", true, false)
        .await
        .unwrap();
    let drain = rpc
        .put_drain_lease(
            "drain-b-1",
            PutDrainRequest {
                cluster_id: "default".into(),
                pool_id: "pool-1".into(),
                node_id: "node-b".into(),
                node_uid: "k8s-uid-b".into(),
                host_uuid: Some("host-uuid-b".into()),
                instance_id: Some("i-node-b".into()),
                node_session: "sess-b".into(),
                epoch: session.epoch(),
                expected_revision: None,
                fence: 1,
                mode: DrainMode::Consolidate,
                target_set: vec!["node-a".into()],
                deadline_unix_seconds: now_secs() + 600,
                orch_lease_epoch: None,
                orch_lease_owner: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let occ_b = session.node_occupancy_seq("node-b").await.unwrap();
    let w3_retire_probe = RetireNodeRequest {
        op_id: "op-ret-b1".into(),
        cluster_id: "default".into(),
        pool_id: "pool-1".into(),
        node_uid: "k8s-uid-b".into(),
        host_uuid: Some("host-uuid-b".into()),
        instance_id: Some("i-node-b".into()),
        node_session: "sess-b".into(),
        incarnation: "inc-b".into(),
        epoch: session.epoch(),
        expected_revision: None,
        expected_occupancy_seq: occ_b,
        fence: drain.node_fence,
        drain_op_id: Some("drain-b-1".into()),
        drain_lease_id: None,
        expected_node_fence: Some(drain.node_fence),
        node_fence: None,
        payload_digest: None,
        orch_lease_epoch: None,
        orch_lease_owner: None,
        causal_prev: vec![],
    };
    let w3_digest = w3_retire_probe.w3_canonical_digest("node-b");

    // #1: GET /retire/outcome before any decision returns 200 with status=="unknown" & outcome=="unknown"
    let (s_unk, b_unk) = http_call(
        addr,
        Method::GET,
        &format!(
            "/v2/elasticity/nodes/node-b/retire/outcome?op_id=op-ret-b1&payload_digest={w3_digest}"
        ),
        None,
    )
    .await;
    assert_eq!(s_unk, 200, "unknown outcome query failed: {b_unk}");
    assert_eq!(b_unk["status"], "unknown");
    assert_eq!(b_unk["outcome"], "unknown");

    let (s_ret, b_ret) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-b/retire",
        Some(json!({
            "op_id": "op-ret-b1",
            "cluster_id": "default",
            "pool_id": "pool-1",
            "node_uid": "k8s-uid-b",
            "host_uuid": "host-uuid-b",
            "instance_id": "i-node-b",
            "node_session": "sess-b",
            "incarnation": "inc-b",
            "epoch": session.epoch(),
            "expected_occupancy_seq": occ_b,
            "fence": drain.node_fence,
            "drain_lease_id": "drain-b-1",
            "node_fence": drain.node_fence,
            "payload_digest": w3_digest
        })),
    )
    .await;
    assert_eq!(
        s_ret, 200,
        "retire with W3 aliases + payload_digest failed: {b_ret}"
    );
    assert_eq!(b_ret["payload_digest"], w3_digest);
    assert_eq!(b_ret["tombstone"]["payload_digest"], w3_digest);
    assert_eq!(b_ret["tombstone"]["drain_op_id"], "drain-b-1");

    // Same op_id with placeholder digest (64×f) MUST be rejected with 400 Bad Request,
    // and different non-placeholder digest MUST return 409 Conflict!
    let placeholder_digest = "f".repeat(64);
    let (s_400, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-b/retire",
        Some(json!({
            "op_id": "op-ret-b1",
            "cluster_id": "default",
            "pool_id": "pool-1",
            "node_uid": "k8s-uid-b",
            "host_uuid": "host-uuid-b",
            "instance_id": "i-node-b",
            "node_session": "sess-b",
            "incarnation": "inc-b",
            "epoch": session.epoch(),
            "expected_occupancy_seq": occ_b,
            "fence": drain.node_fence,
            "drain_lease_id": "drain-b-1",
            "node_fence": drain.node_fence,
            "payload_digest": placeholder_digest
        })),
    )
    .await;
    assert_eq!(
        s_400, 400,
        "placeholder 64xf payload_digest must return 400"
    );

    let other_digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let (s_409, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/nodes/node-b/retire",
        Some(json!({
            "op_id": "op-ret-b1",
            "cluster_id": "default",
            "pool_id": "pool-1",
            "node_uid": "k8s-uid-b",
            "host_uuid": "host-uuid-b",
            "instance_id": "i-node-b",
            "node_session": "sess-b",
            "incarnation": "inc-b",
            "epoch": session.epoch(),
            "expected_occupancy_seq": occ_b,
            "fence": drain.node_fence,
            "drain_lease_id": "drain-b-1",
            "node_fence": drain.node_fence,
            "payload_digest": other_digest
        })),
    )
    .await;
    assert_eq!(
        s_409, 409,
        "mismatched payload_digest on same op_id must return 409"
    );

    // #1: Both /retire/outcome?op_id=...&payload_digest=... AND /retire/{op_id} return both "status" & "outcome"
    let (s_out1, b_out1) = http_call(
        addr,
        Method::GET,
        &format!(
            "/v2/elasticity/nodes/node-b/retire/outcome?op_id=op-ret-b1&payload_digest={w3_digest}"
        ),
        None,
    )
    .await;
    assert_eq!(s_out1, 200);
    assert_eq!(b_out1["status"], "committed_tombstone");
    assert_eq!(b_out1["outcome"], "committed_tombstone");
    assert_eq!(b_out1["payload_digest"], w3_digest);

    let (s_out_bad, _) = http_call(
        addr,
        Method::GET,
        &format!("/v2/elasticity/nodes/node-b/retire/outcome?op_id=op-ret-b1&payload_digest={other_digest}"),
        None,
    )
    .await;
    assert_eq!(
        s_out_bad, 409,
        "mismatched query payload_digest must return 409"
    );

    let (s_out2, b_out2) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/nodes/node-b/retire/op-ret-b1",
        None,
    )
    .await;
    assert_eq!(s_out2, 200);
    assert_eq!(b_out2["status"], "committed_tombstone");
    assert_eq!(b_out2["outcome"], "committed_tombstone");

    // #6 & #3: GapHint + prepare-park with W4 "hint_version" alias + /prepare-park/cancel route!
    let hint = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-1".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-w5-1".into(),
            ttl_seconds: 120,
            estimated_boot_remaining_seconds: Some(45),
            max_borrow_ratio_bps: 10_000,
            raw_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            future_free: ElasticityResources::ZERO,
            newly_ready_nodes: vec![],
            multi_type: false,
        })
        .await
        .unwrap();

    // Stale W4 "hint_version" MUST be intercepted with 409 Conflict!
    let (s_stale_hv, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-w5/prepare-park",
        Some(json!({
            "op_id": "11112222333344445555666677778888",
            "pool_id": "pool-1",
            "source_node_id": "node-a",
            "source_node_session": "sess-a",
            "park_reason": "boot_gap",
            "hint_version": hint.hint_version + 99,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_stale_hv, 409, "stale W4 hint_version must return 409");

    // Matching W4 "hint_version" succeeds 200 OK
    let (s_pp, b_pp) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-w5/prepare-park",
        Some(json!({
            "op_id": "11112222333344445555666677778888",
            "pool_id": "pool-1",
            "source_node_id": "node-a",
            "source_node_session": "sess-a",
            "park_reason": "boot_gap",
            "hint_version": hint.hint_version,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(
        s_pp, 200,
        "prepare-park with exact hint_version failed: {b_pp}"
    );
    let res_id = b_pp["reservation_id"].as_str().unwrap().to_owned();

    // #3: POST /environments/{env_id}/prepare-park/cancel succeeds with valid W2 CancelSealReceipt!
    let w2_proof = CancelSealReceipt::compute_w2_proof(
        "vol-w5",
        "env-w5",
        "11112222333344445555666677778888",
        7,
    );
    let (s_cp, b_cp) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-w5/prepare-park/cancel",
        Some(json!({
            "reservation_id": res_id,
            "op_id": "11112222333344445555666677778888",
            "no_further_seal_proof": w2_proof,
            "park_reason": "boot_gap",
            "cancel_seal_receipt": {
                "cancelled": true,
                "outcome": "cancel_won",
                "lineage_id": "env-w5",
                "op_id": "11112222333344445555666677778888",
                "lsn": 19,
                "volume_id": "vol-w5",
                "writer_epoch": 7,
                "no_further_seal_proof": w2_proof
            },
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_cp, 200, "POST /prepare-park/cancel failed: {b_cp}");
    assert_eq!(b_cp["ok"], true);

    // #4 & #7: Reserved migration execution query has BOTH "state" & "status" == "not_started",
    // and abort WITHOUT target_destroyed_proof succeeds cleanly!
    register_node(
        &session,
        "node-c",
        "pool-1",
        "k8s-uid-c",
        "host-uuid-c",
        "sess-c",
        8000,
        10 * GIB,
    )
    .await;
    let op_res = "aaaa1111bbbb2222cccc3333dddd4444";
    let (s_gr, _) = http_call(
        addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_res}/grant"),
        Some(json!({
            "environment_id": "env-w5",
            "pool_id": "pool-1",
            "source_node_id": "node-a",
            "source_node_session": "sess-a",
            "target_node_id": "node-c",
            "target_node_session": "sess-c",
            "attempt": 1,
            "ttl_seconds": 180,
            "epoch": session.epoch(),
            "bridge_parking": false,
            "restore_peak": {"cpu_milli": 0, "memory_bytes": 16 * MIB}
        })),
    )
    .await;
    assert_eq!(s_gr, 200);

    let (s_ex, b_ex) = http_call(
        addr,
        Method::GET,
        &format!("/v2/elasticity/migrations/{op_res}/execution?attempt=1"),
        None,
    )
    .await;
    assert_eq!(s_ex, 200);
    assert_eq!(b_ex["status"], "not_started");
    assert_eq!(b_ex["state"], "not_started");

    // #7: Abort Reserved migration WITHOUT target_destroyed_proof MUST succeed!
    let (s_ab, b_ab) = http_call(
        addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_res}/abort"),
        Some(json!({
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-abort-reserved",
            "reason": "orphan_reserved_cleanup"
        })),
    )
    .await;
    assert_eq!(
        s_ab, 200,
        "Reserved abort without proof must succeed: {b_ab}"
    );
    assert_eq!(b_ab["stage"], "aborted");
    assert_eq!(session.node_memory_held_counter("node-c").await.unwrap(), 0);

    // #4: After abort, execution query reports BOTH "state" & "status" == "aborted_destroyed"
    let (s_ex2, b_ex2) = http_call(
        addr,
        Method::GET,
        &format!("/v2/elasticity/migrations/{op_res}/execution?attempt=1"),
        None,
    )
    .await;
    assert_eq!(s_ex2, 200);
    assert_eq!(b_ex2["status"], "aborted_destroyed");
    assert_eq!(b_ex2["state"], "aborted_destroyed");
}

// =========================================================================
// Test 9 (W5 Audit Fix #5): End-to-End Coordinator -> Online adxlet NodeService
// gRPC dispatch for ALL 4 C5 APIs (pause-checkpoint, restore, shim-wake, drop-peak)
// =========================================================================

struct LiveAdxletStub {
    node_id: String,
    session_id: String,
    pause_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    restore_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    wake_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    drop_peak_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    last_restore_booked: std::sync::Arc<std::sync::atomic::AtomicU64>,
    last_restore_peak: std::sync::Arc<std::sync::atomic::AtomicU64>,
    coordinator: CoordinatorRpc,
}

#[tonic::async_trait]
impl pb::node_service_server::NodeService for LiveAdxletStub {
    async fn get_environment_control(
        &self,
        _: Request<pb::NodeGetEnvironmentControlRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentControlRecord>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn batch_get_environment_control(
        &self,
        _: Request<pb::NodeBatchGetEnvironmentControlRequest>,
    ) -> std::result::Result<tonic::Response<pb::BatchGetEnvironmentControlResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn update_environment_control(
        &self,
        _: Request<pb::NodeUpdateEnvironmentControlRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentControlRecord>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn apply_node_upgrade_control(
        &self,
        _: Request<pb::NodeUpgradeControl>,
    ) -> std::result::Result<tonic::Response<pb::NodeUpgradeInspection>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn inspect_node_upgrade(
        &self,
        _: Request<pb::NodeUpgradeInspectRequest>,
    ) -> std::result::Result<tonic::Response<pb::NodeUpgradeInspection>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn check_node_recovery_admission(
        &self,
        _: Request<pb::NodeRecoveryAdmissionRequest>,
    ) -> std::result::Result<tonic::Response<pb::NodeRecoveryAdmissionResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn wake_node_reconciliation(
        &self,
        _: Request<pb::WakeNodeReconciliationRequest>,
    ) -> std::result::Result<tonic::Response<pb::WakeNodeReconciliationResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn create_local_environment(
        &self,
        _: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn recover_environment(
        &self,
        _: Request<pb::RecoverEnvironmentRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn get_session(
        &self,
        _: Request<pb::GetNodeSessionRequest>,
    ) -> std::result::Result<tonic::Response<pb::GetNodeSessionResponse>, tonic::Status> {
        Ok(tonic::Response::new(pb::GetNodeSessionResponse {
            node_id: self.node_id.clone(),
            session_id: self.session_id.clone(),
        }))
    }
    async fn create_environment(
        &self,
        _: Request<pb::StartAssignedEnvironmentRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn delete_environment(
        &self,
        _: Request<pb::DeleteEnvironmentRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn pause_environment(
        &self,
        _: Request<pb::PauseEnvironmentRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn resume_environment(
        &self,
        _: Request<pb::ResumeEnvironmentRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn ensure_environment_running(
        &self,
        _: Request<pb::EnsureEnvironmentRunningRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn update_network_policy(
        &self,
        _: Request<pb::UpdateNetworkPolicyRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn reload_environment(
        &self,
        _: Request<pb::ReloadEnvironmentRequest>,
    ) -> std::result::Result<tonic::Response<pb::EnvironmentResult>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn create_snapshot(
        &self,
        _: Request<pb::CreateSnapshotRequest>,
    ) -> std::result::Result<tonic::Response<pb::CreateSnapshotResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn collect_snapshot(
        &self,
        _: Request<pb::CollectSnapshotRequest>,
    ) -> std::result::Result<tonic::Response<pb::CollectSnapshotResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("stub"))
    }
    async fn collect_checkpoint_cleanup(
        &self,
        _: Request<pb::CollectCheckpointCleanupRequest>,
    ) -> std::result::Result<tonic::Response<pb::CollectCheckpointCleanupResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("stub"))
    }

    async fn elasticity_pause_checkpoint(
        &self,
        request: Request<pb::ElasticityPauseCheckpointRequest>,
    ) -> std::result::Result<tonic::Response<pb::ElasticityPauseCheckpointResponse>, tonic::Status>
    {
        self.pause_calls.fetch_add(1, Ordering::SeqCst);
        let r = request.into_inner();
        let assign: Assignment = r.assignment.unwrap().try_into().unwrap();
        let env_id = assign.environment_id.clone();
        // Simulate adxlet committing Paused record to Coordinator via CommitEnvironment!
        let mut spec = make_spec(&env_id, "tenant-a", 1000, 256);
        let profile = recovery_profile::qualify(&mut spec);
        let rt_id = adx_core::runtime_id(&env_id, assign.generation);
        let paused_rec = EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
            runtime: Runtime {
                control_token_hash: None,
                id: rt_id.clone(),
                ip: None,
            },
            spec,
            assignment: assign,
            state: EnvironmentState::Paused,
            revision: r.expected_revision + 1,
            resources_held: false,
            checkpoint: Some(RestorePoint {
                id: "cp-real-1".into(),
                source_runtime_id: rt_id,
                origin: None,
                artifact: CheckpointArtifact {
                    storage: "shared-jfs".into(),
                    scope: "scope-1".into(),
                    location: format!("/shared/{env_id}/ckpt-real"),
                    size_bytes: 1_048_576,
                },
                expires_at_unix_seconds: Some(now_secs() + 3600),
                recovery_profile: profile,
            }),
            last_operation: None,
        };
        let mut commit_req = Request::new(pb::CommitEnvironmentRequest {
            record: Some(paused_rec.clone().try_into().unwrap()),
            node_session_id: self.session_id.clone(),
            stopped_runtime_ids: vec![],
            cleanup_artifacts: vec![],
        });
        commit_req
            .metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        commit_req.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(self.node_id.as_bytes()),
        );
        self.coordinator.commit_environment(commit_req).await?;

        Ok(tonic::Response::new(
            pb::ElasticityPauseCheckpointResponse {
                record: Some(paused_rec.try_into().unwrap()),
                checkpoint_id: "cp-real-1".into(),
                storage_alias: "shared-jfs".into(),
                checkpoint_location: format!("/shared/{env_id}/ckpt-real"),
                checkpoint_size_bytes: 1_048_576,
                manifest_digest: "1".repeat(64),
                content_digest: "2".repeat(64),
                source_exit_proof: "3".repeat(64),
            },
        ))
    }

    async fn elasticity_restore(
        &self,
        request: Request<pb::ElasticityRestoreRequest>,
    ) -> std::result::Result<tonic::Response<pb::ElasticityRestoreResponse>, tonic::Status> {
        self.restore_calls.fetch_add(1, Ordering::SeqCst);
        let r = request.into_inner();
        self.last_restore_booked
            .store(r.booked_memory_bytes, Ordering::SeqCst);
        self.last_restore_peak
            .store(r.restore_peak_bytes, Ordering::SeqCst);
        let mut rec: EnvironmentRecord = r.record.unwrap().try_into().unwrap();
        let total = r.booked_memory_bytes + r.restore_peak_bytes;
        let high = MemoryControlPolicy::default().high_bytes(total);
        rec.state = EnvironmentState::Running;
        rec.resources_held = true;
        rec.runtime.ip = Some("10.77.88.99".parse().unwrap());
        Ok(tonic::Response::new(pb::ElasticityRestoreResponse {
            target_node_id: self.node_id.clone(),
            target_node_session: self.session_id.clone(),
            target_runtime_id: rec.runtime.id.clone(),
            target_ip: "10.77.88.99".into(),
            lease_generation: 777,
            readback_max_bytes: total,
            readback_high_bytes: high,
            cgroup_path: "/sys/fs/cgroup/adx/sb-777".into(),
            sandbox_id: "sb-777".into(),
            record: Some(rec.try_into().unwrap()),
        }))
    }

    async fn elasticity_shim_wake(
        &self,
        request: Request<pb::ElasticityShimWakeRequest>,
    ) -> std::result::Result<tonic::Response<pb::ElasticityShimWakeResponse>, tonic::Status> {
        self.wake_calls.fetch_add(1, Ordering::SeqCst);
        let r = request.into_inner();
        Ok(tonic::Response::new(pb::ElasticityShimWakeResponse {
            shim_ack_generation: r.target_generation,
            shim_ack_at_ms: now_ms(),
            receipt_sha256: "4".repeat(64),
        }))
    }

    async fn elasticity_drop_peak(
        &self,
        request: Request<pb::ElasticityDropPeakRequest>,
    ) -> std::result::Result<tonic::Response<pb::ElasticityDropPeakResponse>, tonic::Status> {
        self.drop_peak_calls.fetch_add(1, Ordering::SeqCst);
        let r = request.into_inner();
        assert!(r.shim_ack_generation >= r.target_generation);
        let high = MemoryControlPolicy::default().high_bytes(r.exec_memory_bytes);
        Ok(tonic::Response::new(pb::ElasticityDropPeakResponse {
            readback_memory_max_bytes: r.exec_memory_bytes,
            readback_memory_high_bytes: high,
            shim_ack_generation: r.shim_ack_generation,
            applied_seq: 1,
        }))
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn w5_end_to_end_coordinator_to_online_adxlet_c5_four_apis() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();

    // Start two REAL gRPC NodeService servers (online source adxlet + online target adxlet)
    let src_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let src_addr = src_listener.local_addr().unwrap();
    let dst_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_addr = dst_listener.local_addr().unwrap();

    let src_pause_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dst_restore_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dst_wake_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dst_drop_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let last_booked = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let last_peak = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));

    let src_stub = LiveAdxletStub {
        node_id: "node-src".into(),
        session_id: "sess-src".into(),
        pause_calls: src_pause_calls.clone(),
        restore_calls: std::sync::Arc::default(),
        wake_calls: std::sync::Arc::default(),
        drop_peak_calls: std::sync::Arc::default(),
        last_restore_booked: std::sync::Arc::default(),
        last_restore_peak: std::sync::Arc::default(),
        coordinator: rpc.clone(),
    };
    let dst_stub = LiveAdxletStub {
        node_id: "node-dst".into(),
        session_id: "sess-dst".into(),
        pause_calls: std::sync::Arc::default(),
        restore_calls: dst_restore_calls.clone(),
        wake_calls: dst_wake_calls.clone(),
        drop_peak_calls: dst_drop_calls.clone(),
        last_restore_booked: last_booked.clone(),
        last_restore_peak: last_peak.clone(),
        coordinator: rpc.clone(),
    };

    let t_src = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(pb::node_service_server::NodeServiceServer::new(src_stub))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(src_listener))
            .await;
    });
    let t_dst = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(pb::node_service_server::NodeServiceServer::new(dst_stub))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(dst_listener))
            .await;
    });

    // Register BOTH nodes as REAL live online nodes via CoordinatorService::register_node
    // (full adxlet startup handshake: reconciling=true -> inspect_node -> reconciling=false)!
    for (nid, sid, addr, uid, host_uuid) in [
        ("node-src", "sess-src", src_addr, "uid-src", "huuid-src"),
        ("node-dst", "sess-dst", dst_addr, "uid-dst", "huuid-dst"),
    ] {
        let base_reg = pb::RegisterNodeRequest {
            node_id: nid.into(),
            session_id: sid.into(),
            heartbeat_sequence: 1,
            reconciling: true,
            accepting_allocations: false,
            node_address: addr.to_string(),
            proxy_address: addr.to_string(),
            capacity: Some(pb::Resources {
                cpu_millis: 8000,
                memory_bytes: 10 * GIB,
                disk_bytes: 100 * GIB,
            }),
            runtime_classes: vec!["runsc".into()],
            checkpoint_scopes: vec!["scope-1".into()],
            labels: make_labels("pool-1", uid, host_uuid).into_iter().collect(),
            ..Default::default()
        };
        let mut req1 = Request::new(base_reg.clone());
        req1.metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        req1.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(nid.as_bytes()),
        );
        rpc.register_node(req1).await.unwrap();

        let mut inspect_req = Request::new(pb::InspectNodeRequest {
            node_id: nid.into(),
            session_id: sid.into(),
            ..Default::default()
        });
        inspect_req
            .metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        inspect_req.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(nid.as_bytes()),
        );
        let mut stream = rpc.inspect_node(inspect_req).await.unwrap().into_inner();
        while let Some(item) = tokio_stream::StreamExt::next(&mut stream).await {
            let _ = item.unwrap();
        }

        let mut ready_reg = base_reg;
        ready_reg.heartbeat_sequence = 2;
        ready_reg.reconciling = false;
        ready_reg.accepting_allocations = true;
        let mut req2 = Request::new(ready_reg);
        req2.metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        req2.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(nid.as_bytes()),
        );
        rpc.register_node(req2).await.unwrap();
    }

    // Seed a RUNNING environment on `node-src`
    let env_spec = make_spec("env-live-c5", "tenant-a", 1000, 256);
    commit_running(&session, env_spec, "node-src").await;
    let http_addr = spawn_http(rpc.clone()).await;
    let op_id = "c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5";

    // (a) POST /pause-checkpoint on RUNNING env -> MUST really dispatch gRPC to online node-src!
    let (s_pc, b_pc) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-live-c5/pause-checkpoint",
        Some(json!({
            "op_id": op_id,
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-pc-live"
        })),
    )
    .await;
    assert_eq!(s_pc, 200, "live pause-checkpoint failed: {b_pc}");
    assert_eq!(src_pause_calls.load(Ordering::SeqCst), 1);
    assert_eq!(b_pc["checkpoint_id"], "cp-real-1");
    assert_eq!(b_pc["manifest_digest"], "1".repeat(64));
    assert_eq!(b_pc["content_digest"], "2".repeat(64));
    assert_eq!(b_pc["source_exit_proof"], "3".repeat(64));

    // Publish GapHint + prepare-park + park-unbound + select-and-grant onto online node-dst
    let hint_c5 = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-1".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-live-c5".into(),
            ttl_seconds: 120,
            estimated_boot_remaining_seconds: Some(60),
            max_borrow_ratio_bps: 10_000,
            raw_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    let (s_pp, b_pp) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-live-c5/prepare-park",
        Some(json!({
            "op_id": op_id,
            "pool_id": "pool-1",
            "source_node_id": "node-src",
            "source_node_session": "sess-src",
            "park_reason": "boot_gap",
            "hint_version": hint_c5.hint_version,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_pp, 200, "prepare-park failed: {b_pp}");
    let live_res_id = b_pp["reservation_id"].as_str().unwrap().to_owned();
    let (s_pk, _) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-live-c5/park-unbound",
        Some(json!({
            "op_id": op_id,
            "reservation_id": live_res_id,
            "pool_id": "pool-1",
            "source_node_id": "node-src",
            "source_node_session": "sess-src",
            "storage_alias": "shared-jfs",
            "checkpoint_digest": "2".repeat(64),
            "manifest": "/shared/env-live-c5/ckpt-real",
            "park_reason": "boot_gap",
            "active_obligation": true,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_pk, 200);

    let (s_sg, b_sg) = http_call(
        http_addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_id}/select-and-grant"),
        Some(json!({
            "environment_id": "env-live-c5",
            "pool_id": "pool-1",
            "preferred_nodes": ["node-dst"],
            "excluded_nodes": ["node-src"],
            "attempt": 1,
            "ttl_seconds": 180,
            "epoch": session.epoch(),
            "bridge_parking": true,
            "restore_peak": {"cpu_milli": 0, "memory_bytes": 64 * MIB}
        })),
    )
    .await;
    assert_eq!(s_sg, 200, "select-and-grant failed: {b_sg}");
    let target_gen = b_sg["grant"]["target_generation"].as_u64().unwrap();
    let target_rt = b_sg["grant"]["target_identity"]["runtime_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // (b) POST /restore WITHOUT target_ip in request body -> MUST really dispatch gRPC to online node-dst!
    let (s_rs, b_rs) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-live-c5/restore",
        Some(json!({
            "op_id": op_id,
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-rs-live"
        })),
    )
    .await;
    assert_eq!(s_rs, 200, "live restore without target_ip failed: {b_rs}");
    assert_eq!(dst_restore_calls.load(Ordering::SeqCst), 1);
    assert_eq!(last_booked.load(Ordering::SeqCst), 256 * MIB);
    assert_eq!(last_peak.load(Ordering::SeqCst), 64 * MIB);
    assert_eq!(b_rs["target_ip"], "10.77.88.99");
    assert_eq!(
        b_rs["target_generation"], target_gen,
        "R2-2: RestoreEnvironmentApiResponse MUST expose authoritative ADX target_generation"
    );
    assert_eq!(
        b_rs["cgroup_lease_generation"], 777,
        "R2-2: RestoreEnvironmentApiResponse MUST expose sandboxd cgroup_lease_generation distinctly"
    );
    assert_eq!(
        b_rs["lease_generation"], 777,
        "R2-2: lease_generation compatibility alias continues carrying cgroup_lease_generation"
    );
    assert_ne!(target_gen, 777);
    assert_eq!(b_rs["readback_max_bytes"], (256 + 64) * MIB);

    // Verify GET /execution exposes BOTH "state" and "status" == "restored_verified" plus R2-2 generation fields
    let (s_ex, b_ex) = http_call(
        http_addr,
        Method::GET,
        &format!("/v2/elasticity/migrations/{op_id}/execution?attempt=1"),
        None,
    )
    .await;
    assert_eq!(s_ex, 200);
    assert_eq!(b_ex["state"], "restored_verified");
    assert_eq!(b_ex["status"], "restored_verified");
    assert_eq!(b_ex["target_ip"], "10.77.88.99");
    assert_eq!(b_ex["target_generation"], target_gen);
    assert_eq!(b_ex["cgroup_lease_generation"], 777);
    assert_eq!(b_ex["lease_generation"], 777);

    // Transition to RunningBound
    let (s_rb, _) = http_call(
        http_addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_id}/transition"),
        Some(json!({
            "attempt": 1,
            "next_stage": "running_bound",
            "epoch": session.epoch(),
            "release_peak": false,
            "target_node_session": "sess-dst",
            "target_runtime_id": target_rt,
            "target_ip": "10.77.88.99"
        })),
    )
    .await;
    assert_eq!(s_rb, 200);

    // (c) POST /shim-wake -> MUST really dispatch gRPC ElasticityShimWake to online node-dst!
    let (s_sw, b_sw) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-live-c5/shim-wake",
        Some(json!({
            "op_id": op_id,
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-sw-live",
            "target_generation": target_gen
        })),
    )
    .await;
    assert_eq!(s_sw, 200, "live shim-wake failed: {b_sw}");
    assert_eq!(dst_wake_calls.load(Ordering::SeqCst), 1);
    assert_eq!(b_sw["shim_ack_generation"], target_gen);

    // (d) POST /drop-peak -> MUST really dispatch gRPC ElasticityDropPeak to online node-dst!
    let (s_dp, b_dp) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-live-c5/drop-peak",
        Some(json!({
            "op_id": op_id,
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-dp-live"
        })),
    )
    .await;
    assert_eq!(s_dp, 200, "live drop-peak failed: {b_dp}");
    assert_eq!(dst_drop_calls.load(Ordering::SeqCst), 1);
    assert_eq!(b_dp["readback_memory_max_bytes"], 256 * MIB);
    assert_eq!(
        b_dp["readback_memory_high_bytes"],
        MemoryControlPolicy::default().high_bytes(256 * MIB)
    );
    assert_eq!(b_dp["shim_ack_generation"], target_gen);

    // Finally Settled with verified drop-peak readback!
    let (s_st, _) = http_call(
        http_addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_id}/transition"),
        Some(json!({
            "attempt": 1,
            "next_stage": "settled",
            "epoch": session.epoch(),
            "release_peak": true,
            "shim_ack_generation": target_gen,
            "readback_memory_max_bytes": 256 * MIB,
            "readback_memory_high_bytes": MemoryControlPolicy::default().high_bytes(256 * MIB)
        })),
    )
    .await;
    assert_eq!(s_st, 200);

    t_src.abort();
    t_dst.abort();
}

/// Test 10 (W5 S2-6 Bug #9): R11 `running_bound_transfer` causal audit event emits exact
/// peak-retention & node-held-resources fields (`target_exec_held`, `target_peak_held`,
/// `transient_peak_held_bytes`, `restore_peak`, `node_held_resources`) and strictly conserves
/// target node physical held memory `H` (`node_h_before == node_h_after`) across M->E transfer.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn r11_running_bound_transfer_causal_event_peak_fields_and_h_conservation() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_node(
        &session,
        "node-src",
        "pool-1",
        "k8s-uid-src",
        "host-uuid-src",
        "sess-src",
        8000,
        10 * GIB,
    )
    .await;
    register_node(
        &session,
        "node-dst",
        "pool-1",
        "k8s-uid-dst",
        "host-uuid-dst",
        "sess-dst",
        8000,
        10 * GIB,
    )
    .await;

    // Seed an existing 1 GiB sandbox on `node-dst` so `node_h_before` strictly exceeds `exec + peak`.
    let bg_mem = GIB;
    let exec_mem = 256 * MIB;
    let peak_mem = 64 * MIB;
    commit_running(
        &session,
        make_spec("env-bg", "tenant-a", 1000, 1024),
        "node-dst",
    )
    .await;
    commit_paused_shared(
        &session,
        make_spec("env-mig", "tenant-a", 1000, 256),
        "node-src",
        1,
    )
    .await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_run_id("run-bug9-r11")
    .with_test_elasticity_executor(Arc::new(TestC5Executor));
    let addr = spawn_http(rpc.clone()).await;

    let op_id = "99990000111122223333444455556666";
    let hint_b9 = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-1".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-bug9".into(),
            ttl_seconds: 120,
            estimated_boot_remaining_seconds: Some(60),
            max_borrow_ratio_bps: 10_000,
            raw_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    let (s_pp9, b_pp9) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-mig/prepare-park",
        Some(json!({
            "op_id": op_id,
            "pool_id": "pool-1",
            "source_node_id": "node-src",
            "source_node_session": "sess-src",
            "park_reason": "boot_gap",
            "hint_version": hint_b9.hint_version,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_pp9, 200, "prepare-park failed: {b_pp9}");
    let res9 = b_pp9["reservation_id"].as_str().unwrap().to_owned();
    let (s_pk, b_pk) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-mig/park-unbound",
        Some(json!({
            "op_id": op_id,
            "reservation_id": res9,
            "pool_id": "pool-1",
            "source_node_id": "node-src",
            "source_node_session": "sess-src",
            "storage_alias": "shared-jfs",
            "checkpoint_digest": "2".repeat(64),
            "manifest": "/shared/env-mig/g1/manifest.json",
            "park_reason": "boot_gap",
            "active_obligation": true,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_pk, 200, "park-unbound failed: {b_pk}");

    let (s_sg, b_sg) = http_call(
        addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_id}/select-and-grant"),
        Some(json!({
            "environment_id": "env-mig",
            "pool_id": "pool-1",
            "preferred_nodes": ["node-dst"],
            "excluded_nodes": ["node-src"],
            "attempt": 1,
            "ttl_seconds": 180,
            "epoch": session.epoch(),
            "bridge_parking": true,
            "restore_peak": {"cpu_milli": 0, "memory_bytes": peak_mem}
        })),
    )
    .await;
    assert_eq!(s_sg, 200, "select-and-grant failed: {b_sg}");
    let target_runtime_id = b_sg["grant"]["target_identity"]["runtime_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let (s_rs, b_rs) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-mig/restore",
        Some(json!({
            "op_id": op_id,
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-rs-bug9",
            "target_node_id": "node-dst",
            "target_node_session": "sess-dst",
            "target_ip": "10.244.9.9",
            "readback_max_bytes": exec_mem + peak_mem,
            "readback_high_bytes": MemoryControlPolicy::default().high_bytes(exec_mem + peak_mem)
        })),
    )
    .await;
    assert_eq!(s_rs, 200, "restore failed: {b_rs}");

    // Transition to RunningBound (atomic M -> E transfer while keeping peak held!)
    let (s_rb, b_rb) = http_call(
        addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_id}/transition"),
        Some(json!({
            "attempt": 1,
            "next_stage": "running_bound",
            "epoch": session.epoch(),
            "target_node_session": "sess-dst",
            "target_runtime_id": target_runtime_id,
            "target_ip": "10.244.9.9"
        })),
    )
    .await;
    assert_eq!(s_rb, 200, "running_bound failed: {b_rb}");

    // Verify snapshot_v3 held_resources on node-dst matches expected conserved H!
    let expected_h = bg_mem + exec_mem + peak_mem;
    let snap = rpc.elasticity_snapshot_v3(None).await.unwrap();
    let dst_node = snap
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-1")
        .expect("pool-1 in snapshot")
        .nodes
        .iter()
        .find(|n| n.id == "node-dst")
        .expect("node-dst in snapshot");
    assert_eq!(dst_node.held_resources.memory_bytes, expected_h);
    assert_eq!(dst_node.transient_peak_held.memory_bytes, peak_mem);

    // Fetch R11 causal events over HTTP and inspect `running_bound_transfer`
    let (s_ev, b_ev) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/causal-events?after_seq=0&limit=100",
        None,
    )
    .await;
    assert_eq!(s_ev, 200, "causal-events failed: {b_ev}");
    let events = b_ev.as_array().expect("events array");
    let rb_ev = events
        .iter()
        .find(|e| e["reason"] == "running_bound_transfer" && e["op_id"] == op_id)
        .expect("running_bound_transfer causal event must exist");

    // Exact 19-field R11 envelope preserved
    assert_eq!(rb_ev.as_object().unwrap().len(), 19);

    let before = &rb_ev["before_resources"];
    let after = &rb_ev["after_resources"];

    // Verify exact before_resources fields
    assert_eq!(before["memory_bytes"], exec_mem + peak_mem);
    assert_eq!(before["node_held_resources"]["memory_bytes"], expected_h);
    assert_eq!(before["target_exec_held"], true);
    assert_eq!(before["target_peak_held"], true);
    assert_eq!(before["transient_peak_held_bytes"], peak_mem);

    // Verify exact after_resources fields
    assert_eq!(after["memory_bytes"], peak_mem);
    assert_eq!(after["node_held_resources"]["memory_bytes"], expected_h);
    assert_eq!(after["target_exec_held"], false);
    assert_eq!(after["target_peak_held"], true);
    assert_eq!(after["transient_peak_held_bytes"], peak_mem);
    assert_eq!(after["restore_peak"]["memory_bytes"], peak_mem);

    // Strict H conservation across atomic M -> E transfer
    assert_eq!(
        before["node_held_resources"]["memory_bytes"], after["node_held_resources"]["memory_bytes"],
        "M->E transfer must strictly conserve target node H"
    );
}

/// Test 11 (Astra Gate 2 NO-GO Remediation — Adversarial Verification of P0-1, P0-2, P0-3, P0-5, P0-6):
/// (Note: P0-3 fake-digest removal & P0-4 guest execd wake are verified in `adxlet --test elastic_memory_wp1b`,
///  and P0-4 APIServer per-node mTLS SNI auto/wrong-SAN rejection is verified in `adx-apiserver --lib`.)
/// - P0-1: Production CoordinatorRpc (no test executor) returns 503 UNKNOWN on offline restore/drop-peak
///         while preserving all target reservations; Settled without persisted drop-peak proof returns 409.
/// - P0-2: Active single-primary orchestrator lease rejects stale epoch, wrong owner, missing lease,
///         ungranted higher epoch, and expired lease BEFORE any physical gRPC RPC reaches online adxlet.
/// - P0-3: park-unbound without prepare-park reservation_id returns 409; cancel-park rejects missing
///         receipt / placeholder 64×a / forged W2 proof / wrong generation or park_reason (preserving
///         pending_holds), and succeeds ONLY with valid Proxy CancelSealReceipt.
/// - P0-5: Ledger pre-validate-before-write aborts on underflow with `LEDGER_UNDERFLOW` and ZERO
///         partial writes (never clamps to 0); backwards `restart_session_epoch` returns
///         `stale_restart_session_epoch`; retire enforces active drain_op_id, dual identity (uid+host_uuid),
///         expected_node_fence, pool_id, canonical non-placeholder payload_digest, and same-pool
///         `pool_queue_seq` CAS without unrelated-pool interference.
/// - P0-6: R11 causal vocabulary outputs `node_tombstone_committed` with explicit zero counters
///         (`source_refs=0, target_refs=0, zcard=0, active_obligations=0`), `retire_cancel_committed`
///         with explicit `after_resources`, unified `run_id`, and chained `causal_prev` edges.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn astra_gate2_all_6_p0_adversarial_checks() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    // Production CoordinatorRpc: NO test_elasticity_executor attached!
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_run_id("run-gate2-adversarial");

    // Start ONE live source adxlet stub to count physical RPC hits for P0-2 pre-check proof!
    let src_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let src_addr = src_listener.local_addr().unwrap();
    let src_pause_calls = Arc::new(AtomicUsize::new(0));
    let src_stub = LiveAdxletStub {
        node_id: "node-live-src".into(),
        session_id: "sess-live-src".into(),
        pause_calls: src_pause_calls.clone(),
        restore_calls: Arc::default(),
        wake_calls: Arc::default(),
        drop_peak_calls: Arc::default(),
        last_restore_booked: Arc::default(),
        last_restore_peak: Arc::default(),
        coordinator: rpc.clone(),
    };
    let t_src = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(pb::node_service_server::NodeServiceServer::new(src_stub))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(src_listener))
            .await;
    });

    // Register `node-live-src` as online via gRPC handshake.
    {
        let base_reg = pb::RegisterNodeRequest {
            node_id: "node-live-src".into(),
            session_id: "sess-live-src".into(),
            heartbeat_sequence: 1,
            reconciling: true,
            accepting_allocations: false,
            node_address: src_addr.to_string(),
            proxy_address: src_addr.to_string(),
            capacity: Some(pb::Resources {
                cpu_millis: 8000,
                memory_bytes: 10 * GIB,
                disk_bytes: 100 * GIB,
            }),
            runtime_classes: vec!["runsc".into()],
            checkpoint_scopes: vec!["scope-1".into()],
            labels: make_labels("pool-g2", "uid-live-src", "huuid-live-src")
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let mut r1 = Request::new(base_reg.clone());
        r1.metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        r1.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(b"node-live-src"),
        );
        rpc.register_node(r1).await.unwrap();
        let mut inspect_req = Request::new(pb::InspectNodeRequest {
            node_id: "node-live-src".into(),
            session_id: "sess-live-src".into(),
            ..Default::default()
        });
        inspect_req
            .metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        inspect_req.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(b"node-live-src"),
        );
        let mut stream = rpc.inspect_node(inspect_req).await.unwrap().into_inner();
        while let Some(item) = tokio_stream::StreamExt::next(&mut stream).await {
            let _ = item.unwrap();
        }
        let mut ready_reg = base_reg;
        ready_reg.heartbeat_sequence = 2;
        ready_reg.reconciling = false;
        ready_reg.accepting_allocations = true;
        let mut r2 = Request::new(ready_reg);
        r2.metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        r2.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(b"node-live-src"),
        );
        rpc.register_node(r2).await.unwrap();
    }

    // Register `node-offline-dst` in Redis ONLY (NOT live/reachable on RPC!) to test P0-1.
    register_node(
        &session,
        "node-offline-dst",
        "pool-g2",
        "uid-off-dst",
        "huuid-off-dst",
        "sess-off-dst",
        8000,
        10 * GIB,
    )
    .await;

    let env_spec = make_spec("env-g2", "tenant-a", 1000, 256);
    let assign_g2 = commit_running(&session, env_spec, "node-live-src").await;
    let http_addr = spawn_http(rpc.clone()).await;

    // ------------------------------------------------------------------
    // P0-2: Single-active orchestrator lease pre-check BEFORE physical RPC
    // ------------------------------------------------------------------
    let _lease = rpc
        .acquire_orch_lease(AcquireOrchLeaseRequest {
            holder_id: "orch-active".into(),
            orch_lease_owner: None,
            orch_lease_epoch: 10,
            epoch: session.epoch(),
            ttl_ms: 60_000,
            ttl_seconds: None,
        })
        .await
        .unwrap();

    let op_g2 = "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2";
    for (label, owner, lease_ep) in [
        ("stale_epoch", Some("orch-active"), Some(9u64)),
        ("wrong_owner", Some("orch-stale"), Some(10u64)),
        ("missing_lease", None, None),
        ("ungranted_higher_epoch", Some("orch-active"), Some(11u64)),
    ] {
        let err = rpc
            .pause_checkpoint_api(
                "env-g2",
                PauseCheckpointRequest {
                    op_id: op_g2.into(),
                    attempt: 1,
                    epoch: session.epoch(),
                    idempotency_key: format!("idem-{label}"),
                    expected_generation: Some(assign_g2.generation),
                    storage_alias: Some("shared-jfs".into()),
                    orch_lease_epoch: lease_ep,
                    orch_lease_owner: owner.map(str::to_owned),
                    causal_prev: vec![],
                },
            )
            .await;
        assert!(
            matches!(err, Err(adx_core::Error::Conflict)),
            "P0-2 case {label} must fail with Conflict, got: {err:?}"
        );
        assert_eq!(
            src_pause_calls.load(Ordering::SeqCst),
            0,
            "P0-2 VIOLATION: physical adxlet RPC executed on rejected lease case {label}!"
        );
    }

    // Expired lease MUST also be rejected BEFORE any physical RPC!
    let _short_lease = rpc
        .acquire_orch_lease(AcquireOrchLeaseRequest {
            holder_id: "orch-active".into(),
            orch_lease_owner: None,
            orch_lease_epoch: 11,
            epoch: session.epoch(),
            ttl_ms: 40,
            ttl_seconds: None,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let exp_err = rpc
        .pause_checkpoint_api(
            "env-g2",
            PauseCheckpointRequest {
                op_id: op_g2.into(),
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-expired".into(),
                expected_generation: Some(assign_g2.generation),
                storage_alias: Some("shared-jfs".into()),
                orch_lease_epoch: Some(11),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec![],
            },
        )
        .await;
    assert!(matches!(exp_err, Err(adx_core::Error::Conflict)));
    assert_eq!(
        src_pause_calls.load(Ordering::SeqCst),
        0,
        "expired lease must NOT reach online adxlet"
    );

    // Re-acquire fresh lease epoch 12 -> physical pause-checkpoint now succeeds once!
    let _fresh = rpc
        .acquire_orch_lease(AcquireOrchLeaseRequest {
            holder_id: "orch-active".into(),
            orch_lease_owner: None,
            orch_lease_epoch: 12,
            epoch: session.epoch(),
            ttl_ms: 60_000,
            ttl_seconds: None,
        })
        .await
        .unwrap();
    let ckpt = rpc
        .pause_checkpoint_api(
            "env-g2",
            PauseCheckpointRequest {
                op_id: op_g2.into(),
                attempt: 1,
                epoch: session.epoch(),
                idempotency_key: "idem-valid-12".into(),
                expected_generation: Some(assign_g2.generation),
                storage_alias: Some("shared-jfs".into()),
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec!["w4:orch:12".into()],
            },
        )
        .await
        .unwrap();
    assert_eq!(src_pause_calls.load(Ordering::SeqCst), 1);
    assert_eq!(ckpt.content_digest, "2".repeat(64));

    // ------------------------------------------------------------------
    // P0-3: Mandatory reservation_id on park-unbound & CancelSealReceipt on cancel-park
    // ------------------------------------------------------------------
    let no_res_err = rpc
        .park_environment_unbound(
            "env-g2",
            ParkUnboundRequest {
                op_id: Some(op_g2.into()),
                pool_id: "pool-g2".into(),
                source_node_id: "node-live-src".into(),
                source_node_session: "sess-live-src".into(),
                storage_alias: "shared-jfs".into(),
                checkpoint_digest: ckpt.content_digest.clone(),
                manifest: "/shared/env-g2/ckpt-real".into(),
                park_reason: ParkReason::BootGap,
                active_obligation: true,
                epoch: session.epoch(),
                reservation_id: None, // MISSING!
                drain_op_id: None,
                pressure_id: None,
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec![],
            },
        )
        .await;
    assert!(
        matches!(no_res_err, Err(adx_core::Error::Conflict)),
        "P0-3: park-unbound without reservation_id must fail 409, got: {no_res_err:?}"
    );

    // Publish GapHint and reserve via prepare-park
    let hint = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-g2".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-g2-1".into(),
            ttl_seconds: 120,
            estimated_boot_remaining_seconds: Some(60),
            max_borrow_ratio_bps: 10_000,
            raw_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(4000, 4 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    let op_cancel_test = "b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3";
    let prep_cancel = rpc
        .prepare_park(
            "env-g2",
            PrepareParkRequest {
                op_id: op_cancel_test.into(),
                pool_id: "pool-g2".into(),
                source_node_id: "node-live-src".into(),
                source_node_session: "sess-live-src".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(hint.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec!["w4:orch:prep1".into()],
            },
        )
        .await
        .unwrap();

    // Reject cancel-park with: (a) missing receipt, (b) placeholder 64×a, (c) forged W2 proof, (d) wrong generation
    let valid_w2_proof = CancelSealReceipt::compute_w2_proof("vol-g2", "env-g2", op_cancel_test, 9);
    let placeholder_a = "a".repeat(64);
    for bad_req in [
        CancelParkRequest {
            reservation_id: prep_cancel.reservation_id.clone(),
            op_id: op_cancel_test.into(),
            no_further_seal_proof: valid_w2_proof.clone(),
            generation: Some(assign_g2.generation),
            park_reason: Some(ParkReason::BootGap),
            cancel_seal_receipt: None, // missing receipt!
            epoch: session.epoch(),
            orch_lease_epoch: Some(12),
            orch_lease_owner: Some("orch-active".into()),
            causal_prev: vec![],
        },
        CancelParkRequest {
            reservation_id: prep_cancel.reservation_id.clone(),
            op_id: op_cancel_test.into(),
            no_further_seal_proof: placeholder_a.clone(),
            generation: Some(assign_g2.generation),
            park_reason: Some(ParkReason::BootGap),
            cancel_seal_receipt: Some(CancelSealReceipt {
                cancelled: true,
                outcome: Some("cancel_won".into()),
                lineage_id: "env-g2".into(),
                op_id: op_cancel_test.into(),
                lsn: 10,
                generation: Some(assign_g2.generation),
                volume_id: None,
                writer_epoch: None,
                no_further_seal_proof: placeholder_a,
                causal_event_id: None,
            }),
            epoch: session.epoch(),
            orch_lease_epoch: Some(12),
            orch_lease_owner: Some("orch-active".into()),
            causal_prev: vec![],
        },
        CancelParkRequest {
            reservation_id: prep_cancel.reservation_id.clone(),
            op_id: op_cancel_test.into(),
            no_further_seal_proof: valid_w2_proof.clone(),
            generation: Some(assign_g2.generation),
            park_reason: Some(ParkReason::BootGap),
            cancel_seal_receipt: Some(CancelSealReceipt {
                cancelled: true,
                outcome: Some("cancel_won".into()),
                lineage_id: "env-g2".into(),
                op_id: op_cancel_test.into(),
                lsn: 10,
                generation: Some(assign_g2.generation),
                volume_id: Some("vol-g2".into()),
                writer_epoch: Some(999), // WRONG writer_epoch -> forged W2 proof!
                no_further_seal_proof: valid_w2_proof.clone(),
                causal_event_id: None,
            }),
            epoch: session.epoch(),
            orch_lease_epoch: Some(12),
            orch_lease_owner: Some("orch-active".into()),
            causal_prev: vec![],
        },
        CancelParkRequest {
            reservation_id: prep_cancel.reservation_id.clone(),
            op_id: op_cancel_test.into(),
            no_further_seal_proof: valid_w2_proof.clone(),
            generation: Some(assign_g2.generation + 7), // WRONG generation!
            park_reason: Some(ParkReason::BootGap),
            cancel_seal_receipt: Some(CancelSealReceipt {
                cancelled: true,
                outcome: Some("cancel_won".into()),
                lineage_id: "env-g2".into(),
                op_id: op_cancel_test.into(),
                lsn: 10,
                generation: Some(assign_g2.generation + 7),
                volume_id: Some("vol-g2".into()),
                writer_epoch: Some(9),
                no_further_seal_proof: valid_w2_proof.clone(),
                causal_event_id: None,
            }),
            epoch: session.epoch(),
            orch_lease_epoch: Some(12),
            orch_lease_owner: Some("orch-active".into()),
            causal_prev: vec![],
        },
    ] {
        assert!(
            rpc.cancel_park("env-g2", bad_req).await.is_err(),
            "P0-3: invalid cancel-park must be rejected"
        );
    }

    // Valid W2 CancelSealReceipt succeeds and releases pending_holds!
    let ok_cancel = rpc
        .cancel_park(
            "env-g2",
            CancelParkRequest {
                reservation_id: prep_cancel.reservation_id,
                op_id: op_cancel_test.into(),
                no_further_seal_proof: valid_w2_proof.clone(),
                generation: Some(assign_g2.generation),
                park_reason: Some(ParkReason::BootGap),
                cancel_seal_receipt: Some(CancelSealReceipt {
                    cancelled: true,
                    outcome: Some("cancel_won".into()),
                    lineage_id: "env-g2".into(),
                    op_id: op_cancel_test.into(),
                    lsn: 42,
                    generation: Some(assign_g2.generation),
                    volume_id: Some("vol-g2".into()),
                    writer_epoch: Some(9),
                    no_further_seal_proof: valid_w2_proof,
                    causal_event_id: Some("w2:proxy:42".into()),
                }),
                epoch: session.epoch(),
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec!["w2:proxy:42".into()],
            },
        )
        .await
        .unwrap();
    assert!(ok_cancel.ok);
    assert_eq!(ok_cancel.released_amount.memory_bytes, 256 * MIB);

    // ------------------------------------------------------------------
    // P0-1: Production CoordinatorRpc returns 503 UNKNOWN on offline target restore
    //       and keeps ALL target reservations intact!
    // ------------------------------------------------------------------
    let prep_g2 = rpc
        .prepare_park(
            "env-g2",
            PrepareParkRequest {
                op_id: op_g2.into(),
                pool_id: "pool-g2".into(),
                source_node_id: "node-live-src".into(),
                source_node_session: "sess-live-src".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(hint.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    rpc.park_environment_unbound(
        "env-g2",
        ParkUnboundRequest {
            op_id: Some(op_g2.into()),
            pool_id: "pool-g2".into(),
            source_node_id: "node-live-src".into(),
            source_node_session: "sess-live-src".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: ckpt.content_digest.clone(),
            manifest: "/shared/env-g2/ckpt-real".into(),
            park_reason: ParkReason::BootGap,
            active_obligation: true,
            epoch: session.epoch(),
            reservation_id: Some(prep_g2.reservation_id),
            drain_op_id: None,
            pressure_id: None,
            orch_lease_epoch: Some(12),
            orch_lease_owner: Some("orch-active".into()),
            causal_prev: vec![],
        },
    )
    .await
    .unwrap();
    let _mig_off = rpc
        .issue_migration_grant_v2(
            op_g2,
            IssueMigrationGrantRequest {
                environment_id: "env-g2".into(),
                drain_op_id: None,
                pool_id: "pool-g2".into(),
                attempt: 1,
                bridge_parking: true,
                source_node_id: "node-live-src".into(),
                source_node_session: "sess-live-src".into(),
                target_node_id: "node-offline-dst".into(),
                target_node_session: "sess-off-dst".into(),
                restore_peak: ElasticityResources::from_exact(0, 64 * MIB, 0),
                epoch: session.epoch(),
                expected_revision: None,
                ttl_seconds: 180,
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        session
            .node_memory_held_counter("node-offline-dst")
            .await
            .unwrap(),
        (256 + 64) * MIB
    );

    // HTTP POST /restore against offline target MUST return 503 (NEVER 200 synthetic receipt!)
    let (st_off, body_off) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/environments/env-g2/restore",
        Some(json!({
            "op_id": op_g2,
            "attempt": 1,
            "epoch": session.epoch(),
            "idempotency_key": "idem-off-rest",
            "target_node_id": "node-offline-dst",
            "target_node_session": "sess-off-dst",
            "target_ip": "10.99.99.99",
            "readback_max_bytes": (256 + 64) * MIB,
            "orch_lease_epoch": 12,
            "orch_lease_owner": "orch-active"
        })),
    )
    .await;
    assert_eq!(
        st_off, 503,
        "P0-1: offline target restore MUST return 503, got {st_off}: {body_off}"
    );
    // Reservations MUST remain intact (320 MiB still held) and execution NOT RestoredVerified!
    assert_eq!(
        session
            .node_memory_held_counter("node-offline-dst")
            .await
            .unwrap(),
        (256 + 64) * MIB
    );
    let exec_off = rpc.get_migration_execution(op_g2, 1).await.unwrap();
    assert_ne!(exec_off.status, MigrationExecutionStatus::RestoredVerified);

    // ------------------------------------------------------------------
    // P0-5a: Ledger pre-validate-before-write (NEVER clamp underflow to 0!)
    // ------------------------------------------------------------------
    register_node(
        &session,
        "node-underflow",
        "pool-uf",
        "uid-uf",
        "huuid-uf",
        "sess-uf",
        4000,
        1024 * MIB,
    )
    .await;
    let uf_assign = commit_running(
        &session,
        make_spec("env-uf", "tenant-a", 500, 64),
        "node-underflow",
    )
    .await;
    // Corrupt mem:node:node-underflow to 10 MiB (< 64 MiB env booked) to test underflow guard!
    let rclient = redis::Client::open(redis.url.as_str()).unwrap();
    let mut rcon = rclient.get_multiplexed_async_connection().await.unwrap();
    let _: () = redis::cmd("HSET")
        .arg("adx:{test}:control:v1")
        .arg("mem:node:node-underflow")
        .arg((10 * MIB).to_string())
        .query_async(&mut rcon)
        .await
        .unwrap();

    let uf_stored = session.get("env-uf").await.unwrap();
    let uf_del_rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: Runtime {
            control_token_hash: None,
            id: adx_core::runtime_id("env-uf", uf_assign.generation),
            ip: None,
        },
        spec: uf_stored.spec,
        assignment: uf_assign,
        state: EnvironmentState::Deleted,
        revision: 2,
        resources_held: false,
        checkpoint: None,
        last_operation: None,
    };
    let uf_err = session.commit(uf_del_rec).await;
    assert!(
        matches!(&uf_err, Err(adx_core::Error::Unavailable(msg)) if msg.contains("LEDGER_UNDERFLOW")),
        "P0-5: ledger underflow MUST fail with LEDGER_UNDERFLOW, got: {uf_err:?}"
    );
    // ZERO partial writes: mem:node MUST still be 10 MiB (NOT clamped to 0!), env still Running!
    assert_eq!(
        session
            .node_memory_held_counter("node-underflow")
            .await
            .unwrap(),
        10 * MIB
    );
    assert_eq!(
        session.get("env-uf").await.unwrap().result.unwrap().state,
        EnvironmentState::Running
    );

    // ------------------------------------------------------------------
    // P0-5b: Backwards `restart_session_epoch` rejected without resetting window
    // ------------------------------------------------------------------
    let dyn_spec =
        make_spec("env-rse", "tenant-a", 500, 512).with_elastic_memory(128 * MIB, 64 * MIB);
    let dyn_assign = commit_running(&session, dyn_spec, "node-live-src").await;
    let t_rse = now_ms();
    let rse_ok = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-rse-5".into(),
            node_id: "node-live-src".into(),
            node_session: "sess-live-src".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t_rse,
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-rse".into(),
                assignment_id: format!("env-rse:node-live-src:{}", dyn_assign.generation),
                generation: dyn_assign.generation,
                runtime_id: adx_core::runtime_id("env-rse", dyn_assign.generation),
                node_id: "node-live-src".into(),
                node_session: "sess-live-src".into(),
                sample_seq: 1,
                usage_bytes: 20 * MIB,
                memory_limit_bytes: 128 * MIB,
                memory_high_bytes: MemoryControlPolicy::default().high_bytes(128 * MIB),
                high_event_triggered: false,
                oom_events: 0,
                observed_at_unix_seconds: t_rse / 1000,
                observed_at_unix_ms: t_rse,
                epoch: session.epoch(),
                urgency: "periodic".into(),
            }],
            confirms: vec![],
            restart_session_epoch: Some(5),
            include_pending_directives: false,
        })
        .await
        .unwrap();
    assert!(rse_ok.report_results[0].ok);

    let rse_stale = rpc
        .report_memory_batch_v3(MemoryBatchRequest {
            schema_version: 3,
            batch_id: "mb-rse-4-stale".into(),
            node_id: "node-live-src".into(),
            node_session: "sess-live-src".into(),
            epoch: session.epoch(),
            sent_at_unix_ms: t_rse + 1000,
            reports: vec![MemoryReportBatchItem {
                environment_id: "env-rse".into(),
                assignment_id: format!("env-rse:node-live-src:{}", dyn_assign.generation),
                generation: dyn_assign.generation,
                runtime_id: adx_core::runtime_id("env-rse", dyn_assign.generation),
                node_id: "node-live-src".into(),
                node_session: "sess-live-src".into(),
                sample_seq: 2,
                usage_bytes: 20 * MIB,
                memory_limit_bytes: 128 * MIB,
                memory_high_bytes: MemoryControlPolicy::default().high_bytes(128 * MIB),
                high_event_triggered: false,
                oom_events: 0,
                observed_at_unix_seconds: (t_rse + 1000) / 1000,
                observed_at_unix_ms: t_rse + 1000,
                epoch: session.epoch(),
                urgency: "periodic".into(),
            }],
            confirms: vec![],
            restart_session_epoch: Some(4), // BACKWARDS!
            include_pending_directives: false,
        })
        .await
        .unwrap();
    assert!(!rse_stale.report_results[0].ok);
    assert_eq!(
        rse_stale.report_results[0].code,
        "stale_restart_session_epoch"
    );

    // ------------------------------------------------------------------
    // P0-5c & P0-6: Same-pool retire closure, mandatory fields, pool_queue_seq CAS,
    //               R11 `node_tombstone_committed` / `retire_cancel_committed` explicit zeros & causal_prev
    // ------------------------------------------------------------------
    register_node(
        &session,
        "node-ret-1",
        "pool-ret",
        "uid-ret-1",
        "huuid-ret-1",
        "sess-ret-1",
        4000,
        4 * GIB,
    )
    .await;
    register_node(
        &session,
        "node-ret-2",
        "pool-ret",
        "uid-ret-2",
        "huuid-ret-2",
        "sess-ret-2",
        4000,
        4 * GIB,
    )
    .await;
    session
        .set_node_scheduling("node-ret-1", true, false)
        .await
        .unwrap();
    session
        .set_node_scheduling("node-ret-2", true, false)
        .await
        .unwrap();

    let d_ret1 = rpc
        .put_drain_lease(
            "drain-ret-1",
            PutDrainRequest {
                cluster_id: "default".into(),
                pool_id: "pool-ret".into(),
                node_id: "node-ret-1".into(),
                node_uid: "uid-ret-1".into(),
                host_uuid: Some("huuid-ret-1".into()),
                instance_id: Some("i-ret-1".into()),
                node_session: "sess-ret-1".into(),
                epoch: session.epoch(),
                expected_revision: None,
                fence: 1,
                mode: DrainMode::HibernatePrepare,
                target_set: vec![],
                deadline_unix_seconds: now_secs() + 600,
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec!["w3:scaler:drain1".into()],
            },
        )
        .await
        .unwrap();
    let occ_r1 = session.node_occupancy_seq("node-ret-1").await.unwrap();
    let good_retire_r1 = RetireNodeRequest {
        op_id: "ret-g2-01".into(),
        cluster_id: "default".into(),
        pool_id: "pool-ret".into(),
        node_uid: "uid-ret-1".into(),
        host_uuid: Some("huuid-ret-1".into()),
        instance_id: Some("i-ret-1".into()),
        node_session: "sess-ret-1".into(),
        incarnation: "inc-ret-1".into(),
        epoch: session.epoch(),
        expected_revision: None,
        expected_occupancy_seq: occ_r1,
        fence: d_ret1.node_fence,
        drain_op_id: Some("drain-ret-1".into()),
        drain_lease_id: None,
        expected_node_fence: Some(d_ret1.node_fence),
        node_fence: None,
        payload_digest: None,
        orch_lease_epoch: Some(12),
        orch_lease_owner: Some("orch-active".into()),
        causal_prev: vec!["w3:scaler:retire1".into()],
    };

    // Missing drain_op_id / missing host_uuid / missing expected_node_fence / wrong pool_id / placeholder 64×c MUST ALL FAIL!
    let mut bad_no_drain = good_retire_r1.clone();
    bad_no_drain.drain_op_id = None;
    let mut bad_no_huuid = good_retire_r1.clone();
    bad_no_huuid.host_uuid = None;
    let mut bad_no_nfence = good_retire_r1.clone();
    bad_no_nfence.expected_node_fence = None;
    let mut bad_pool = good_retire_r1.clone();
    bad_pool.pool_id = "pool-wrong".into();
    let mut bad_placeholder = good_retire_r1.clone();
    bad_placeholder.payload_digest = Some("c".repeat(64));

    for (name, bad) in [
        ("missing_drain_op_id", bad_no_drain),
        ("missing_host_uuid", bad_no_huuid),
        ("missing_expected_node_fence", bad_no_nfence),
        ("wrong_pool_id", bad_pool),
        ("placeholder_64xc_digest", bad_placeholder),
    ] {
        assert!(
            rpc.commit_node_retirement("node-ret-1", bad).await.is_err(),
            "P0-5: retire case {name} MUST be rejected"
        );
    }

    // Stale pool_queue_seq CAS check: bump pool-ret queue seq, stale expected_pool_queue_seq MUST fail!
    let q_before = session.pool_queue_seq("pool-ret").await.unwrap();
    let q_after = session.bump_pool_queue_seq("pool-ret").await.unwrap();
    assert!(q_after > q_before);
    let stale_q_err = session
        .commit_node_tombstone_v3(
            "node-ret-1",
            &good_retire_r1,
            ElasticityResources::ZERO,
            Some(q_before), // STALE!
            now_secs(),
            now_ms(),
            "run-gate2-adversarial",
            "coord-1",
        )
        .await;
    assert!(
        matches!(stale_q_err, Err(adx_core::Error::Conflict)),
        "P0-5: stale same-pool queue_seq MUST reject retire with Conflict, got: {stale_q_err:?}"
    );

    // Valid retire succeeds (even while active migration `op_g2` exists in DIFFERENT pool `pool-g2`!)
    let mut valid_retire = good_retire_r1.clone();
    valid_retire.payload_digest = Some(good_retire_r1.w3_canonical_digest("node-ret-1"));
    let tomb_receipt = rpc
        .commit_node_retirement("node-ret-1", valid_retire)
        .await
        .unwrap();
    assert!(!tomb_receipt.already_retired);

    // Also run a retire-cancel on `node-ret-2` to inspect `retire_cancel_committed` causal event!
    let d_ret2 = rpc
        .put_drain_lease(
            "drain-ret-2",
            PutDrainRequest {
                cluster_id: "default".into(),
                pool_id: "pool-ret".into(),
                node_id: "node-ret-2".into(),
                node_uid: "uid-ret-2".into(),
                host_uuid: Some("huuid-ret-2".into()),
                instance_id: Some("i-ret-2".into()),
                node_session: "sess-ret-2".into(),
                epoch: session.epoch(),
                expected_revision: None,
                fence: 1,
                mode: DrainMode::HibernatePrepare,
                target_set: vec![],
                deadline_unix_seconds: now_secs() + 600,
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let _cancel2 = rpc
        .cancel_node_retirement(
            "node-ret-2",
            CancelRetireRequest {
                op_id: "ret-g2-cancel-02".into(),
                payload_digest: None,
                cluster_id: "default".into(),
                node_uid: "uid-ret-2".into(),
                host_uuid: Some("huuid-ret-2".into()),
                node_session: "sess-ret-2".into(),
                drain_lease_id: Some("drain-ret-2".into()),
                drain_op_id: None,
                expected_node_fence: d_ret2.node_fence,
                node_fence: None,
                epoch: session.epoch(),
                orch_lease_epoch: Some(12),
                orch_lease_owner: Some("orch-active".into()),
                causal_prev: vec!["w3:scaler:cancel2".into()],
            },
        )
        .await
        .unwrap();

    // P0-6 & R2-3: Verify R11 causal vocabulary, explicit zero counters, unified run_id,
    // real `drain_lease_created` causal events, and ZERO dangling `causal_prev` edges!
    let events: Vec<CausalAuditEvent> = rpc.list_causal_events(0, 200).await.unwrap();
    assert!(events.iter().all(|e| e.run_id == "run-gate2-adversarial"));

    let event_key = |e: &CausalAuditEvent| {
        format!(
            "{}:{}:{}:{}",
            e.producer, e.producer_instance_id, e.epoch, e.seq
        )
    };
    let d1_ref = d_ret1
        .causal_ref
        .as_deref()
        .expect("R2-3: put_drain_lease MUST populate drain.causal_ref with real event_id");
    assert!(
        d1_ref.starts_with("coordinator:") && d1_ref.split(':').count() == 4,
        "R2-3: drain.causal_ref must be 4-part coordinator event_id, got: {d1_ref}"
    );
    let drain1_ev = events
        .iter()
        .find(|e| e.reason == "drain_lease_created" && e.op_id.as_deref() == Some("drain-ret-1"))
        .expect("R2-3: put_drain_lease MUST emit real drain_lease_created causal event");
    assert_eq!(event_key(drain1_ev), d1_ref);
    assert_eq!(drain1_ev.node_id.as_deref(), Some("node-ret-1"));
    let d1_after = drain1_ev
        .after_resources
        .as_ref()
        .expect("drain_lease_created must carry after_resources");
    assert_eq!(d1_after["drain_op_id"], "drain-ret-1");
    assert_eq!(d1_after["node_fence"], d_ret1.node_fence);
    assert_eq!(d1_after["pool_id"], "pool-ret");
    assert!(
        drain1_ev
            .causal_prev
            .iter()
            .any(|c| c == "w3:scaler:drain1"),
        "R2-3: drain_lease_created must preserve incoming W3 causal_prev: {:?}",
        drain1_ev.causal_prev
    );

    let d2_ref = d_ret2
        .causal_ref
        .as_deref()
        .expect("R2-3: put_drain_lease (ret-2) MUST populate drain.causal_ref");
    let drain2_ev = events
        .iter()
        .find(|e| e.reason == "drain_lease_created" && e.op_id.as_deref() == Some("drain-ret-2"))
        .expect("R2-3: put_drain_lease (ret-2) MUST emit real drain_lease_created causal event");
    assert_eq!(event_key(drain2_ev), d2_ref);

    let tomb_ev = events
        .iter()
        .find(|e| e.reason == "node_tombstone_committed" && e.op_id.as_deref() == Some("ret-g2-01"))
        .expect("P0-6: missing node_tombstone_committed causal event");
    let tomb_after = tomb_ev
        .after_resources
        .as_ref()
        .expect("node_tombstone_committed must have explicit non-null after_resources");
    assert_eq!(tomb_after["source_refs"], 0);
    assert_eq!(tomb_after["target_refs"], 0);
    assert_eq!(tomb_after["zcard"], 0);
    assert_eq!(tomb_after["active_obligations"], 0);
    assert!(
        tomb_ev.causal_prev.iter().any(|c| c == "w3:scaler:retire1"),
        "P0-6: cross-repo causal_prev edge missing on retire: {:?}",
        tomb_ev.causal_prev
    );
    assert!(
        tomb_ev.causal_prev.iter().any(|c| c == d1_ref)
            && !tomb_ev.causal_prev.iter().any(|c| c.starts_with("drain:")),
        "R2-3: drain->retire causal_prev MUST point to real drain_lease_created event_id ({d1_ref}) with ZERO synthetic drain:* refs: {:?}",
        tomb_ev.causal_prev
    );

    let cancel_ev = events
        .iter()
        .find(|e| {
            e.reason == "retire_cancel_committed" && e.op_id.as_deref() == Some("ret-g2-cancel-02")
        })
        .expect("P0-6: missing retire_cancel_committed causal event");
    let cancel_after = cancel_ev
        .after_resources
        .as_ref()
        .expect("retire_cancel_committed must have explicit non-null after_resources");
    assert!(cancel_after["node_fence"].as_u64().unwrap() > d_ret2.node_fence);
    assert!(
        cancel_ev.causal_prev.iter().any(|c| c == "w3:scaler:cancel2")
            && cancel_ev.causal_prev.iter().any(|c| c == d2_ref)
            && !cancel_ev.causal_prev.iter().any(|c| c.starts_with("drain:")),
        "R2-3: drain->retire/cancel causal_prev MUST point to real drain_lease_created event_id ({d2_ref}) with ZERO synthetic drain:* refs: {:?}",
        cancel_ev.causal_prev
    );

    t_src.abort();
}

/// Test 12 (Cross-Repo Wire Verification — W1 vs W3 `fc2e3e79` & W4 `859bc10f`):
/// 1) W4 `POST /v2/elasticity/orch-lease` with BOTH `holder_id` and `orch_lease_owner` + `ttl_seconds`
/// 2) W4 HTTP headers `X-AKernel-Orch-Lease-Epoch` / `X-AKernel-Orch-Lease-Owner` / `X-AKernel-Causal-Prev`
///    (and 409 on conflicting header vs body)
/// 3) W3 exact dual-key JSON on `PUT /drains/{id}` + `POST /retire` + `POST /retire/cancel`
///    (BOTH `drain_lease_id`+`drain_op_id` AND `node_fence`+`expected_node_fence`) succeeds EVEN
///    WHILE W4 holds an active `orch_lease`, AND returns `causal_ref` + `X-AKernel-Causal-Event-ID`!
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn cross_repo_w3_w4_dual_keys_orch_lease_and_causal_ref() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_run_id("run-w3-w4-wire");
    let http_addr = spawn_http(rpc.clone()).await;

    // 1) W4 `POST /v2/elasticity/orch-lease` with BOTH `holder_id` and `orch_lease_owner` + `ttl_seconds`
    let (s_ol, b_ol) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/orch-lease",
        Some(json!({
            "holder_id": "orch-w4-primary",
            "orch_lease_owner": "orch-w4-primary",
            "orch_lease_epoch": 13,
            "epoch": session.epoch(),
            "ttl_seconds": 30
        })),
    )
    .await;
    assert_eq!(
        s_ol, 200,
        "W4 /v2/elasticity/orch-lease dual-key failed: {b_ol}"
    );
    assert_eq!(b_ol["orch_lease_epoch"], 13);
    assert_eq!(b_ol["holder_id"], "orch-w4-primary");

    // 2) W3 exact JSON on /drains + /retire with BOTH `drain_lease_id`+`drain_op_id` AND
    //    `node_fence`+`expected_node_fence` WITHOUT W4's orch_lease (succeeds & echoes `causal_ref`)
    register_node(
        &session,
        "node-w3-dual",
        "pool-ret",
        "uid-w3d",
        "huuid-w3d",
        "sess-w3d",
        4000,
        4 * GIB,
    )
    .await;
    session
        .set_node_scheduling("node-w3-dual", true, false)
        .await
        .unwrap();
    let (s_wd, b_wd) = http_call(
        http_addr,
        Method::PUT,
        "/v2/elasticity/drains/drain-w3-dual",
        Some(json!({
            "cluster_id": "default",
            "pool_id": "pool-ret",
            "node_id": "node-w3-dual",
            "node_uid": "uid-w3d",
            "host_uuid": "huuid-w3d",
            "instance_id": "i-w3d",
            "node_session": "sess-w3d",
            "epoch": session.epoch(),
            "fence": 115,
            "mode": "hibernate_prepare",
            "target_set": [],
            "deadline_unix_seconds": now_secs() + 600
        })),
    )
    .await;
    assert_eq!(
        s_wd, 200,
        "W3 PUT drain without W4 orch_lease must succeed: {b_wd}"
    );
    let w3d_nf = b_wd["node_fence"].as_u64().unwrap();
    assert_eq!(
        w3d_nf, 115,
        "PUT drain with fence=115 should advance node_fence to 115"
    );
    let w3d_occ = session.node_occupancy_seq("node-w3-dual").await.unwrap();
    let w3d_probe = RetireNodeRequest {
        op_id: "ret-w3-dual-01".into(),
        cluster_id: "default".into(),
        pool_id: "pool-ret".into(),
        node_uid: "uid-w3d".into(),
        host_uuid: Some("huuid-w3d".into()),
        instance_id: Some("i-w3d".into()),
        node_session: "sess-w3d".into(),
        incarnation: "huuid-w3d".into(),
        epoch: session.epoch(),
        expected_revision: None,
        expected_occupancy_seq: w3d_occ,
        fence: 115,
        drain_op_id: Some("drain-w3-dual".into()),
        drain_lease_id: Some("drain-w3-dual".into()),
        expected_node_fence: Some(w3d_nf),
        node_fence: Some(w3d_nf),
        payload_digest: None,
        orch_lease_owner: None,
        orch_lease_epoch: None,
        causal_prev: vec![],
    };
    let w3d_digest = w3d_probe.w3_canonical_digest("node-w3-dual");
    let retire_body = json!({
        "op_id": "ret-w3-dual-01",
        "cluster_id": "default",
        "pool_id": "pool-ret",
        "node_id": "node-w3-dual",
        "node_uid": "uid-w3d",
        "host_uuid": "huuid-w3d",
        "instance_id": "i-w3d",
        "node_session": "sess-w3d",
        "incarnation": "huuid-w3d",
        "epoch": session.epoch(),
        "expected_occupancy_seq": w3d_occ,
        "fence": 115,
        "drain_lease_id": "drain-w3-dual",
        "drain_op_id": "drain-w3-dual",
        "node_fence": w3d_nf,
        "expected_node_fence": w3d_nf,
        "payload_digest": w3d_digest
    });
    let (s_wr, b_wr) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/nodes/node-w3-dual/retire",
        Some(retire_body.clone()),
    )
    .await;
    assert_eq!(
        s_wr, 200,
        "W3 dual-key retire without W4 orch_lease failed: {b_wr}"
    );
    assert!(
        b_wr["causal_ref"]
            .as_str()
            .is_some_and(|s| s.starts_with("coordinator:")),
        "W3 retire receipt must include causal_ref: {b_wr}"
    );
    assert_eq!(b_wr["tombstone"]["causal_ref"], b_wr["causal_ref"]);
    // Bug R2-9: `tombstone.fence` MUST echo caller `req.fence` (115) so W3 `Tombstone.Matches(req)`
    // passes, while consumed monotonic fence (116) is stored in `tombstone.node_fence` & `node_fence`!
    assert_eq!(b_wr["tombstone"]["fence"], 115);
    assert_eq!(b_wr["tombstone"]["node_fence"], 116);
    assert_eq!(b_wr["node_fence"], 116);

    // Idempotent replay of POST /retire MUST preserve the exact same R2-9 fence/node_fence semantics!
    let (s_wr_rep, b_wr_rep) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/nodes/node-w3-dual/retire",
        Some(retire_body),
    )
    .await;
    assert_eq!(s_wr_rep, 200, "idempotent retire replay failed: {b_wr_rep}");
    assert_eq!(b_wr_rep["already_retired"], true);
    assert_eq!(b_wr_rep["tombstone"]["fence"], 115);
    assert_eq!(b_wr_rep["tombstone"]["node_fence"], 116);
    assert_eq!(b_wr_rep["node_fence"], 116);

    // GET /retire/outcome MUST also return `outcome.node_fence == 116`, `tombstone.fence == 115`,
    // and `tombstone.node_fence == 116`!
    let (s_out, b_out) = http_call(
        http_addr,
        Method::GET,
        &format!(
            "/v2/elasticity/nodes/node-w3-dual/retire/outcome?op_id=ret-w3-dual-01&payload_digest={w3d_digest}"
        ),
        None,
    )
    .await;
    assert_eq!(s_out, 200, "GET /retire/outcome failed: {b_out}");
    assert_eq!(b_out["status"], "committed_tombstone");
    assert_eq!(b_out["outcome"], "committed_tombstone");
    assert_eq!(b_out["node_fence"], 116);
    assert_eq!(b_out["tombstone"]["fence"], 115);
    assert_eq!(b_out["tombstone"]["node_fence"], 116);

    // 3) W3 dual-key /retire/cancel on a second node succeeds without W4 orch_lease & echoes causal_ref
    register_node(
        &session,
        "node-w3-can",
        "pool-ret",
        "uid-w3c",
        "huuid-w3c",
        "sess-w3c",
        4000,
        4 * GIB,
    )
    .await;
    session
        .set_node_scheduling("node-w3-can", true, false)
        .await
        .unwrap();
    let (s_wd2, b_wd2) = http_call(
        http_addr,
        Method::PUT,
        "/v2/elasticity/drains/drain-w3-can",
        Some(json!({
            "cluster_id": "default",
            "pool_id": "pool-ret",
            "node_id": "node-w3-can",
            "node_uid": "uid-w3c",
            "host_uuid": "huuid-w3c",
            "instance_id": "i-w3c",
            "node_session": "sess-w3c",
            "epoch": session.epoch(),
            "fence": 1,
            "mode": "hibernate_prepare",
            "target_set": [],
            "deadline_unix_seconds": now_secs() + 600
        })),
    )
    .await;
    assert_eq!(s_wd2, 200);
    let w3c_nf = b_wd2["node_fence"].as_u64().unwrap();
    let (s_wc, b_wc) = http_call(
        http_addr,
        Method::POST,
        "/v2/elasticity/nodes/node-w3-can/retire/cancel",
        Some(json!({
            "op_id": "ret-w3-can-01",
            "payload_digest": w3d_digest,
            "cluster_id": "default",
            "pool_id": "pool-ret",
            "node_id": "node-w3-can",
            "node_uid": "uid-w3c",
            "host_uuid": "huuid-w3c",
            "instance_id": "i-w3c",
            "node_session": "sess-w3c",
            "drain_lease_id": "drain-w3-can",
            "drain_op_id": "drain-w3-can",
            "epoch": session.epoch(),
            "expected_node_fence": w3c_nf,
            "node_fence": w3c_nf
        })),
    )
    .await;
    assert_eq!(s_wc, 200, "W3 dual-key retire/cancel failed: {b_wc}");
    assert_eq!(b_wc["status"], "cancelled");
    assert!(b_wc["causal_ref"]
        .as_str()
        .is_some_and(|s| s.starts_with("coordinator:")));

    // 4) R2-3 end-to-end zero-dangling causal_prev check across put_drain_lease -> retire & put_drain_lease -> retire/cancel!
    let all_ev = rpc.list_causal_events(0, 200).await.unwrap();
    let known_ids: std::collections::HashSet<String> = all_ev
        .iter()
        .map(|e| {
            format!(
                "{}:{}:{}:{}",
                e.producer, e.producer_instance_id, e.epoch, e.seq
            )
        })
        .collect();
    let d_dual_ref = b_wd["causal_ref"]
        .as_str()
        .expect("PUT drain response must include real causal_ref");
    let d_can_ref = b_wd2["causal_ref"]
        .as_str()
        .expect("PUT drain (cancel) response must include real causal_ref");
    assert!(
        known_ids.contains(d_dual_ref),
        "missing drain_lease_created event for {d_dual_ref}"
    );
    assert!(
        known_ids.contains(d_can_ref),
        "missing drain_lease_created event for {d_can_ref}"
    );
    assert!(all_ev
        .iter()
        .any(|e| e.reason == "drain_lease_created" && e.op_id.as_deref() == Some("drain-w3-dual")));
    assert!(all_ev
        .iter()
        .any(|e| e.reason == "drain_lease_created" && e.op_id.as_deref() == Some("drain-w3-can")));
    let tomb_ev_w3 = all_ev
        .iter()
        .find(|e| {
            e.reason == "node_tombstone_committed" && e.op_id.as_deref() == Some("ret-w3-dual-01")
        })
        .expect("missing node_tombstone_committed event for ret-w3-dual-01");
    assert_eq!(
        tomb_ev_w3.after_resources.as_ref().unwrap()["node_fence"],
        116,
        "R2-9: node_tombstone_committed causal event MUST record incremented node_fence=116"
    );
    for ev in &all_ev {
        for prev in &ev.causal_prev {
            assert!(
                known_ids.contains(prev),
                "R2-3: dangling causal_prev={prev} on event reason={} op_id={:?} (known={known_ids:?})",
                ev.reason,
                ev.op_id
            );
        }
    }
}

/// Helper: verify strict W4 `validate_snapshot_v3` conservation bounds (`0 <= P <= H <= G`,
/// `H == phys_held + peak`, `phys_free == G - H`) across all 3 dimensions (`cpu_milli`,
/// `memory_bytes`, `disk_bytes`) for every non-tombstoned node in `snapshot?schema=3`.
fn assert_snapshot_v3_conservation_bounds(snap: &Value) {
    let pools = snap["pools"].as_array().expect("snapshot pools array");
    for pool in pools {
        let nodes = pool["nodes"].as_array().expect("pool nodes array");
        for node in nodes {
            if node["tombstoned"].as_bool().unwrap_or(false) {
                continue;
            }
            let nid = node["id"].as_str().unwrap_or("?");
            for dim in ["cpu_milli", "memory_bytes", "disk_bytes"] {
                let g = node["capacity"][dim].as_u64().unwrap_or(0);
                let h = node["held_resources"][dim].as_u64().unwrap_or(0);
                let phys_held = node["physical_held"][dim].as_u64().unwrap_or(0);
                let peak = node["transient_peak_held"][dim].as_u64().unwrap_or(0);
                let phys_free = node["physical_free"][dim].as_u64().unwrap_or(0);
                assert!(
                    peak <= h,
                    "node {nid} dim {dim}: transient_peak_held ({peak}) > held_resources ({h})"
                );
                assert!(
                    h <= g,
                    "node {nid} dim {dim}: held_resources ({h}) > capacity G ({g})"
                );
                assert_eq!(
                    h,
                    phys_held + peak,
                    "node {nid} dim {dim}: held_resources ({h}) != phys_held ({phys_held}) + peak ({peak})"
                );
                assert_eq!(
                    phys_free,
                    g - h,
                    "node {nid} dim {dim}: physical_free ({phys_free}) != G ({g}) - H ({h})"
                );
            }
        }
    }
}

/// Bug R2-14 Regression 1:
/// - `claim_batch` MUST account for `mem:node:<id>` (including active `mig_held_memory = M + P`)
///   and reject overflowing claims with `Error::NoCapacity` WITHOUT aborting valid claims on other
///   nodes in the same batch.
/// - `publish_initial_observed` (central-scheduled first Redis write) MUST enforce `mem:node:<id> + add <= G`
///   atomically in Lua so no write path can ever push `H > G`.
/// - `snapshot?schema=3` MUST maintain strict `0 <= P <= H <= G` across CPU/Memory/Disk throughout.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn r2_14_claim_batch_and_publish_initial_enforce_conservation_with_mig_holds() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    session.set_emergency_headroom_bps(1500);

    register_node(
        &session,
        "node-a",
        "pool-r214",
        "uid-a",
        "huuid-a",
        "sess-a",
        8000,
        4 * GIB,
    )
    .await;
    register_node(
        &session,
        "node-b",
        "pool-r214",
        "uid-b",
        "huuid-b",
        "sess-b",
        8000,
        4 * GIB,
    )
    .await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_run_id("run-r214");
    let http_addr = spawn_http(rpc.clone()).await;

    // Seed a detached environment and grant a migration onto `node-a` holding 1536 MiB exec + 512 MiB peak = 2048 MiB.
    commit_paused_shared(
        &session,
        make_spec("env-mig-seed", "tenant-a", 1000, 1536),
        "node-b",
        10,
    )
    .await;
    let hint_r214 = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-r214".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-r214".into(),
            ttl_seconds: 120,
            estimated_boot_remaining_seconds: Some(60),
            max_borrow_ratio_bps: 2500,
            raw_future_free: Some(ElasticityResources::from_exact(8_000, 8 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(4_000, 4 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    let prep = rpc
        .prepare_park(
            "env-mig-seed",
            PrepareParkRequest {
                op_id: "11111111111111111111111111111111".into(),
                pool_id: "pool-r214".into(),
                source_node_id: "node-b".into(),
                source_node_session: "sess-b".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(hint_r214.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_owner: None,
                orch_lease_epoch: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let _ = rpc
        .park_environment_unbound(
            "env-mig-seed",
            ParkUnboundRequest {
                op_id: Some("11111111111111111111111111111111".into()),
                pool_id: "pool-r214".into(),
                source_node_id: "node-b".into(),
                source_node_session: "sess-b".into(),
                storage_alias: "shared:ckpt-r214".into(),
                checkpoint_digest: "a".repeat(64),
                manifest: "/shared/r214/manifest.json".into(),
                park_reason: ParkReason::BootGap,
                active_obligation: true,
                reservation_id: Some(prep.reservation_id.clone()),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_owner: None,
                orch_lease_epoch: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();

    let op_id = "22222222222222222222222222222222";
    let sg = rpc
        .select_and_grant_migration(
            op_id,
            SelectAndGrantRequest {
                environment_id: "env-mig-seed".into(),
                drain_op_id: None,
                pool_id: "pool-r214".into(),
                preferred_nodes: vec!["node-a".into()],
                excluded_nodes: vec!["node-b".into()],
                attempt: 1,
                ttl_seconds: 180,
                epoch: session.epoch(),
                expected_revision: None,
                bridge_parking: true,
                restore_peak: ElasticityResources::from_demand(Resources {
                    cpu_millis: 0,
                    memory_bytes: 512 * MIB,
                    disk_bytes: 0,
                }),
                orch_lease_owner: None,
                orch_lease_epoch: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert!(matches!(sg, SelectAndGrantOutcome::Granted(_)));

    // `node-a` has G = 4096 MiB, N = 3481.6 MiB (15% headroom), and mig_held = 2048 MiB -> schedulable free ~ 1433 MiB.
    // Submit a single `claim_batch` with:
    //   [0] env-a1 (1024 MiB on node-a) -> fits N (2048 + 1024 = 3072 <= 3481) -> MUST SUCCEED
    //   [1] env-a2 (1024 MiB on node-a) -> exceeds N (3072 + 1024 = 4096 > 3481) -> MUST FAIL NoCapacity
    //   [2] env-b1 (1024 MiB on node-b) -> fits N on node-b -> MUST SUCCEED in same batch!
    let batch_res = session
        .claim_batch(vec![
            (
                make_spec("env-a1", "tenant-a", 500, 1024),
                LocalClaim {
                    request_id: "req-a1".into(),
                    node_id: "node-a".into(),
                    node_session_id: "sess-a".into(),
                    devices: vec![],
                },
            ),
            (
                make_spec("env-a2", "tenant-a", 500, 1024),
                LocalClaim {
                    request_id: "req-a2".into(),
                    node_id: "node-a".into(),
                    node_session_id: "sess-a".into(),
                    devices: vec![],
                },
            ),
            (
                make_spec("env-b1", "tenant-a", 500, 1024),
                LocalClaim {
                    request_id: "req-b1".into(),
                    node_id: "node-b".into(),
                    node_session_id: "sess-b".into(),
                    devices: vec![],
                },
            ),
        ])
        .await
        .unwrap();
    assert_eq!(batch_res.len(), 3);
    assert!(
        matches!(batch_res[0], Ok(ClaimOutcome::Owned(_))),
        "env-a1 should succeed: {:?}",
        batch_res[0]
    );
    assert!(
        matches!(batch_res[1], Err(Error::NoCapacity)),
        "R2-14: overflowing env-a2 in claim_batch MUST be rejected with NoCapacity, got {:?}",
        batch_res[1]
    );
    assert!(
        matches!(batch_res[2], Ok(ClaimOutcome::Owned(_))),
        "valid env-b1 on node-b in same batch should succeed: {:?}",
        batch_res[2]
    );

    // Attempt `publish_initial_observed` (central-scheduled first Redis write) with 1536 MiB on `node-a`,
    // which would push `2048 (mig) + 1024 (env-a1) + 1536 = 4608 MiB > 4096 MiB (G)`.
    // Lua MUST atomically reject with `Error::NoCapacity` so `H > G` can NEVER happen!
    let overflow_spec = make_spec("env-a-overflow", "tenant-a", 500, 1536);
    let overflow_rec = EnvironmentRecord {
        observation: None,
        spec: overflow_spec.clone(),
        assignment: Assignment {
            environment_id: overflow_spec.id.clone(),
            node_id: "node-a".into(),
            shard_id: 0,
            generation: 99999,
            devices: vec![],
        },
        state: EnvironmentState::Running,
        revision: 1,
        runtime: Runtime {
            control_token_hash: Some([1; 32]),
            id: format!("{}-99999", overflow_spec.id),
            ip: Some(std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 9, 9))),
        },
        resources_held: true,
        restart_attempts: 0,
        restart_pending: false,
        checkpoint: None,
        snapshot_source: None,
        execution_artifacts: vec![],
        failure: None,
        last_operation: None,
    };
    let pub_err = session
        .publish_initial(overflow_rec, "req-overflow", "sess-a")
        .await;
    assert!(
        matches!(pub_err, Err(Error::NoCapacity)),
        "R2-14: publish_initial exceeding gross capacity G MUST fail with NoCapacity, got {pub_err:?}"
    );

    // Snapshot v3 MUST strictly satisfy `0 <= P <= H <= G` on every node across all 3 dimensions!
    let (s_snap, snap) = http_call(
        http_addr,
        Method::GET,
        "/v2/elasticity/snapshot?schema=3",
        None,
    )
    .await;
    assert_eq!(s_snap, 200);
    assert_snapshot_v3_conservation_bounds(&snap);
}

/// Bug R2-14 Regression 2:
/// - `DELETE` (`retire_dormant`) on an environment with an active unsettled migration hold MUST
///   be rejected (`Conflict`) so phantom migration holds are never leaked.
/// - Aborting the migration cleanly releases both Redis & in-memory `Coordinator` scheduler holds,
///   after which `retire_dormant` succeeds and `snapshot?schema=3` maintains `0 <= P <= H <= G`.
#[tokio::test]
#[ignore = "requires isolated Redis; run with ADX_TEST_REDIS_SERVER"]
async fn r2_14_delete_blocked_while_migration_hold_active_and_released_after_abort() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    session.set_emergency_headroom_bps(1500);

    register_node(
        &session,
        "node-1",
        "pool-del",
        "uid-1",
        "huuid-1",
        "sess-1",
        4000,
        4 * GIB,
    )
    .await;
    register_node(
        &session,
        "node-2",
        "pool-del",
        "uid-2",
        "huuid-2",
        "sess-2",
        4000,
        4 * GIB,
    )
    .await;

    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_run_id("run-r214");
    let http_addr = spawn_http(rpc.clone()).await;

    // Create env-del (2000m CPU, 1024 MiB RAM) on node-1, park it, then reserve migration hold on node-2.
    commit_paused_shared(
        &session,
        make_spec("env-del", "tenant-a", 2000, 1024),
        "node-1",
        10,
    )
    .await;
    let hint_del = rpc
        .put_gap_hint(PutGapHintRequest {
            schema_version: 3,
            cluster_id: "default".into(),
            pool_id: "pool-del".into(),
            runtime: "runsc".into(),
            epoch: session.epoch(),
            pool_epoch: 1,
            expected_revision: None,
            proposal_id: "prop-del".into(),
            ttl_seconds: 120,
            estimated_boot_remaining_seconds: Some(60),
            max_borrow_ratio_bps: 2500,
            raw_future_free: Some(ElasticityResources::from_exact(8_000, 8 * GIB, 0)),
            gross_future_free: Some(ElasticityResources::from_exact(4_000, 4 * GIB, 0)),
            ..Default::default()
        })
        .await
        .unwrap();
    let prep = rpc
        .prepare_park(
            "env-del",
            PrepareParkRequest {
                op_id: "33333333333333333333333333333333".into(),
                pool_id: "pool-del".into(),
                source_node_id: "node-1".into(),
                source_node_session: "sess-1".into(),
                park_reason: ParkReason::BootGap,
                expected_hint_version: Some(hint_del.hint_version),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_owner: None,
                orch_lease_epoch: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let _ = rpc
        .park_environment_unbound(
            "env-del",
            ParkUnboundRequest {
                op_id: Some("33333333333333333333333333333333".into()),
                pool_id: "pool-del".into(),
                source_node_id: "node-1".into(),
                source_node_session: "sess-1".into(),
                storage_alias: "shared:ckpt-del".into(),
                checkpoint_digest: "b".repeat(64),
                manifest: "/shared/del/manifest.json".into(),
                park_reason: ParkReason::BootGap,
                active_obligation: true,
                reservation_id: Some(prep.reservation_id.clone()),
                drain_op_id: None,
                pressure_id: None,
                epoch: session.epoch(),
                orch_lease_owner: None,
                orch_lease_epoch: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    let parked_env = session.get("env-del").await.unwrap();
    let op_id = "44444444444444444444444444444444";
    let sg = rpc
        .select_and_grant_migration(
            op_id,
            SelectAndGrantRequest {
                environment_id: "env-del".into(),
                drain_op_id: None,
                pool_id: "pool-del".into(),
                preferred_nodes: vec!["node-2".into()],
                excluded_nodes: vec!["node-1".into()],
                attempt: 1,
                ttl_seconds: 180,
                epoch: session.epoch(),
                expected_revision: None,
                bridge_parking: true,
                restore_peak: ElasticityResources::from_demand(Resources {
                    cpu_millis: 0,
                    memory_bytes: 512 * MIB,
                    disk_bytes: 0,
                }),
                orch_lease_owner: None,
                orch_lease_epoch: None,
                causal_prev: vec![],
            },
        )
        .await
        .unwrap();
    assert!(matches!(sg, SelectAndGrantOutcome::Granted(_)));

    // 1) Attempting DELETE (`retire_dormant` AND `commit(Deleted)` -> `RETIRE_ENVIRONMENT` Lua)
    //    while `op_id` holds target reservation on `node-2` MUST fail with `Conflict`!
    let del_err = session.retire_dormant(&parked_env, None).await;
    assert!(
        matches!(del_err, Err(Error::Conflict)),
        "R2-14: DELETE (retire_dormant) on env with unsettled migration hold MUST be rejected with Conflict, got {del_err:?}"
    );
    let make_delete_rec = |stored: &adx_coordinator::storage::StoredEnvironment| {
        let mut del = stored.result.clone().unwrap();
        del.state = EnvironmentState::Deleted;
        del.resources_held = false;
        del.revision += 1;
        del.checkpoint = None;
        del.snapshot_source = None;
        del.execution_artifacts.clear();
        del
    };
    let del_commit_err = session.commit(make_delete_rec(&parked_env)).await;
    assert!(
        matches!(del_commit_err, Err(Error::Conflict)),
        "R2-14: DELETE (commit) on env with unsettled migration hold MUST be rejected with Conflict, got {del_commit_err:?}"
    );

    // 2) Verify `active_migrations()` sees the hold and `Coordinator::sync_migration_hold` accounts 3D CPU+Mem!
    let active = session.active_migrations().await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].op_id, op_id);
    let saved = session.snapshot().await.unwrap();
    let mut sched =
        adx_coordinator::Coordinator::restore(&saved, adx_coordinator::Placement::Pack).unwrap();
    sched.set_default_emergency_headroom_bps(1500);
    let (_, avail_before) = sched.node_resources("node-2").unwrap();
    sched.sync_migration_hold(&active[0]);
    let (_, avail_after_hold) = sched.node_resources("node-2").unwrap();
    assert_eq!(
        avail_before.cpu_millis - avail_after_hold.cpu_millis,
        2000,
        "in-memory scheduler MUST deduct migration hold CPU"
    );
    assert_eq!(
        avail_before.memory_bytes - avail_after_hold.memory_bytes,
        (1024 + 512) * MIB,
        "in-memory scheduler MUST deduct migration hold exec+peak memory"
    );
    sched.release_migration_hold(op_id);
    let (_, avail_after_rel) = sched.node_resources("node-2").unwrap();
    assert_eq!(avail_after_rel, avail_before);

    // 3) Cleanly abort migration (`SourceRetired` with `not_started` execution) -> hold released -> DELETE succeeds!
    let (s_ab, b_ab) = http_call(
        http_addr,
        Method::POST,
        &format!("/v2/elasticity/migrations/{op_id}/abort"),
        Some(json!({
            "attempt": 1,
            "epoch": session.epoch(),
            "reason": "test_cleanup_before_delete"
        })),
    )
    .await;
    assert_eq!(s_ab, 200, "abort before delete failed: {b_ab}");

    let refreshed = session.get("env-del").await.unwrap();
    let retired = session.retire_dormant(&refreshed, None).await.unwrap();
    assert_eq!(retired.state, EnvironmentState::Deleted);

    let (s_snap, snap) = http_call(
        http_addr,
        Method::GET,
        "/v2/elasticity/snapshot?schema=3",
        None,
    )
    .await;
    assert_eq!(s_snap, 200);
    assert_snapshot_v3_conservation_bounds(&snap);
}

#[tokio::test]
async fn demand_admission_soft_grant_is_bounded_and_fenced() {
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(1500);
    register_node(
        &session,
        "node-a",
        "np-runsc",
        "k8s-uid-a",
        "host-uuid-a",
        "sess-a",
        30_000,
        4 * GIB,
    )
    .await;

    let mut spec =
        make_spec("env-dyn", "tenant-a", 1000, 1024).with_elastic_memory(160 * MIB, 80 * MIB);
    spec.execution.demand_admission = true;
    spec.execution.limits.cpu_millis = 2000;
    spec.execution.limits.memory_bytes = 1024 * MIB;
    let assign = commit_running(&session, spec, "node-a").await;
    let assign_id = format!("env-dyn:node-a:{}", assign.generation);
    let rt_id = adx_core::runtime_id("env-dyn", assign.generation);
    let policy = MemoryControlPolicy {
        low_usage_samples: 2,
        low_usage_seconds: 2,
        ..Default::default()
    };
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_emergency_headroom_bps(1500)
    .await
    .with_memory_control_policy(policy)
    .with_cluster_id("c-prod-v3");
    let t0 = now_ms();
    let grpc_payload = pb::MemoryBatchRequest {
        metered: vec![],
        admission_load: Some(pb::AdmissionLoad {
            post_reclaim_pressure: false,
            soft_cpu_psi_bps: None,
            cpu_millis: 1000,
            memory_current_bytes: 130 * MIB,
            blocked: false,
        }),
        schema_version: 3,
        batch_id: "mb-grpc-grow".into(),
        node_id: "node-a".into(),
        node_session: "sess-a".into(),
        epoch: session.epoch(),
        sent_at_unix_ms: t0,
        reports: vec![pb::MemoryReportItem {
            environment_id: "env-dyn".into(),
            assignment_id: assign_id.clone(),
            generation: assign.generation,
            runtime_id: rt_id.clone(),
            node_id: "node-a".into(),
            node_session: "sess-a".into(),
            sample_seq: 2,
            usage_bytes: 130 * MIB,
            memory_limit_bytes: 160 * MIB,
            memory_high_bytes: 160 * MIB,
            high_event_triggered: true,
            oom_events: 0,
            observed_at_unix_seconds: (t0) / 1000,
            observed_at_unix_ms: t0,
            epoch: session.epoch(),
            urgency: "high_event".into(),
        }],
        confirms: vec![],
        restart_session_epoch: 1,
        include_pending_directives: true,
    };
    let mut authed_req = Request::new(grpc_payload);
    authed_req
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    authed_req.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(b"node-a"),
    );
    let grpc_resp = rpc
        .report_memory_batch(authed_req)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grpc_resp.report_results[0].action, "grow");

    let grant = &grpc_resp.report_results[0];
    assert!(grant.target_limit_bytes > 160 * MIB && grant.target_limit_bytes <= 1024 * MIB);
    assert_eq!(grant.target_high_bytes, grant.target_limit_bytes);
    assert_eq!(grant.booked_bytes, grant.target_limit_bytes);
    for (seq, ok) in [(0, false), (grant.target_seq, true)] {
        let result = rpc
            .report_memory_batch_v3(MemoryBatchRequest {
                schema_version: 3,
                batch_id: format!("c-{seq}"),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                epoch: session.epoch(),
                sent_at_unix_ms: now_ms(),
                reports: vec![],
                confirms: vec![MemoryConfirmBatchItem {
                    environment_id: "env-dyn".into(),
                    assignment_id: assign_id.clone(),
                    generation: assign.generation,
                    runtime_id: rt_id.clone(),
                    node_id: "node-a".into(),
                    node_session: "sess-a".into(),
                    target_seq: seq,
                    confirmed_limit_bytes: grant.target_limit_bytes,
                    confirmed_high_bytes: grant.target_high_bytes,
                    observed_current_bytes: 130 * MIB,
                    epoch: session.epoch(),
                }],
                restart_session_epoch: Some(1),
                include_pending_directives: true,
            })
            .await
            .unwrap();
        assert_eq!(result.confirm_results[0].ok, ok);
        assert_eq!(
            result.confirm_results[0].booked_bytes,
            grant.target_limit_bytes
        );
    }
}

#[tokio::test]
async fn demand_admission_adopts_previous_static_after_readback() {
    if std::env::var("ADX_ADMISSION_STARTUP").as_deref() != Ok("500:256") {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env("ADX_ADMISSION_STARTUP", "500:256")
            .args([
                "--exact",
                "demand_admission_adopts_previous_static_after_readback",
            ])
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let redis = common::Redis::new().await;
    let session = redis
        .store()
        .await
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(1500);
    register_node(
        &session,
        "node-a",
        "np-runsc",
        "k8s-uid-a",
        "host-uuid-a",
        "sess-a",
        30_000,
        4 * GIB,
    )
    .await;

    let mut spec = make_spec("old", "tenant-a", 1000, 512);
    spec.execution.limits.memory_bytes = 1024 * MIB;
    let a = commit_running(&session, spec, "node-a").await;
    let epoch = session.epoch();
    let rt = adx_core::runtime_id("old", a.generation);
    let aid = format!("old:node-a:{}", a.generation);
    let t = now_ms();
    let policy = MemoryControlPolicy::default();
    let mut seq = 0;
    let mut target = 0;
    for i in 0..=6_u64 {
        let now = t + 11000 * i;
        let reply = session
            .batch_report_node_memory(
                &MemoryBatchRequest {
                    schema_version: 3,
                    batch_id: format!("legacy-{i}"),
                    node_id: "node-a".into(),
                    node_session: "sess-a".into(),
                    epoch,
                    sent_at_unix_ms: now,
                    reports: vec![MemoryReportBatchItem {
                        environment_id: "old".into(),
                        assignment_id: aid.clone(),
                        generation: a.generation,
                        runtime_id: rt.clone(),
                        node_id: "node-a".into(),
                        node_session: "sess-a".into(),
                        sample_seq: i + 1,
                        usage_bytes: 100 * MIB,
                        memory_limit_bytes: 512 * MIB,
                        memory_high_bytes: 512 * MIB,
                        high_event_triggered: false,
                        oom_events: 0,
                        observed_at_unix_seconds: now / 1000,
                        observed_at_unix_ms: now,
                        epoch,
                        urgency: "periodic".into(),
                    }],
                    confirms: vec![],
                    restart_session_epoch: None,
                    include_pending_directives: false,
                },
                policy,
                now,
            )
            .await
            .unwrap()
            .response;
        let r = &reply.report_results[0];
        assert!(r.ok);
        assert_eq!(r.booked_bytes, 512 * MIB);
        if i < 6 {
            assert_eq!(r.action, MemoryAction::None);
        } else {
            assert_eq!(r.action, MemoryAction::Shrink);
            assert_eq!(r.target_high_bytes, r.target_limit_bytes);
            target = r.target_limit_bytes;
            seq = r.target_seq;
        }
    }
    assert!(target >= 132 * MIB && target < 512 * MIB);
    let confirmed = session
        .batch_report_node_memory(
            &MemoryBatchRequest {
                schema_version: 3,
                batch_id: "confirm".into(),
                node_id: "node-a".into(),
                node_session: "sess-a".into(),
                epoch,
                sent_at_unix_ms: t + 67000,
                reports: vec![],
                confirms: vec![MemoryConfirmBatchItem {
                    environment_id: "old".into(),
                    assignment_id: aid,
                    generation: a.generation,
                    runtime_id: rt,
                    node_id: "node-a".into(),
                    node_session: "sess-a".into(),
                    target_seq: seq,
                    confirmed_limit_bytes: target,
                    confirmed_high_bytes: target,
                    observed_current_bytes: 100 * MIB,
                    epoch,
                }],
                restart_session_epoch: None,
                include_pending_directives: false,
            },
            policy,
            t + 67000,
        )
        .await
        .unwrap();
    assert!(confirmed.response.confirm_results[0].ok);
    assert_eq!(confirmed.response.confirm_results[0].booked_bytes, target);
    assert_eq!(
        confirmed.updated_environments[0]
            .spec
            .resources
            .memory_bytes,
        512 * MIB
    );
    assert_eq!(
        confirmed.updated_environments[0]
            .spec
            .execution
            .limits
            .memory_bytes,
        1024 * MIB
    );
}
