//! P0 elasticity adversarial acceptance tests:
//! 1. Two-phase `park-unbound` on READY node + `bridge_debt` full-cycle zeroing + B1 conservation
//! 2. `select-and-grant` on `DetachedStorage` after source `NodeTombstone` + Best-Fit + 409 `no_capacity` wake queue
//! 3. Concurrent `select-and-grant` contention for a single slot (strictly 1 winner, 0 oversell)
//! 4. `rebind-target` fault tolerance (strict 409 on non-`target_revoked` / stale epoch / wrong attempt; monotonic attempt & generation)
//! 5. `park-unbound` vs `EnsureRunning` (`request_resume`) concurrent CAS race with zero corruption
//! 6. `GET /v2/elasticity/events` SSE delivery (~20ms coalescing) + stalled-client backpressure never blocks `State`
//! 7. `StoredMemory` crash-safe grow/shrink conservation + 15% `emergency_headroom` isolation + scaling-controller net-capacity contract
//! 8. `reject_local_resume` unblocked from hardcoded 30s (default 2s, configurable) + orchestrator takeover protection
#[allow(dead_code)]
mod common;
#[path = "support/recovery_profile.rs"]
mod recovery_profile;

use adx_coordinator::{
    autoscaling,
    elasticity::{
        is_sha256_hex, normalize_sha256_hex, ElasticityResources, LogicalOwner, MigrationStage,
        MigrationTransitionRequest, ParkReason, ParkUnboundRequest, PutGapHintRequest,
        RetireNodeRequest, DEFAULT_EMERGENCY_HEADROOM_BPS,
    },
    rpc::CoordinatorRpc,
    storage::{MemoryControlPolicy, NodeSession, Session},
    Node, Placement,
};
use adx_core::{
    Assignment, CheckpointArtifact, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error,
    Resources, RestorePoint, Runtime,
};
use adx_protocol::auth::{Peers, Principal};
use adx_transport::rpc::RpcClient;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request as HttpRequest};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;

const MIB: u64 = 1_048_576;
static NEXT_GEN: AtomicUsize = AtomicUsize::new(100);

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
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
            memory_bytes: memory_mib * MIB,
            disk_bytes: 100 * MIB,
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
            "memory_bytes": memory_mib * MIB,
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
            format!("127.0.0.1:{}", 20000 + (id.len() as u16)),
            format!("127.0.0.1:{}", 21000 + (id.len() as u16)),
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

async fn seed_running_env_spec(
    session: &Session,
    spec: EnvironmentSpec,
    node_id: &str,
) -> Assignment {
    let env_id = spec.id.clone();
    let generation = NEXT_GEN.fetch_add(1, Ordering::Relaxed) as u64;
    let assignment = Assignment {
        environment_id: env_id.clone(),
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
            id: adx_core::runtime_id(&env_id, generation),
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

async fn seed_paused_shared_env_spec(
    session: &Session,
    spec: EnvironmentSpec,
    node_id: &str,
) -> Assignment {
    let env_id = spec.id.clone();
    let assignment = seed_running_env_spec(session, spec, node_id).await;
    let stored = session.get(&env_id).await.unwrap();
    let runtime_id = adx_core::runtime_id(&env_id, assignment.generation);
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
                location: format!("/shared/{env_id}/manifest.json"),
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

fn assert_b1_conservation(pool: &adx_coordinator::elasticity::PoolElasticitySnapshot) {
    let la = &pool.logical_active;
    assert_eq!(
        la.normal.cpu_milli + la.drain.cpu_milli + la.future.cpu_milli + la.parked_active.cpu_milli,
        la.total.cpu_milli,
        "B1 CPU conservation violated: {la:?}"
    );
    assert_eq!(
        la.normal.memory_bytes
            + la.drain.memory_bytes
            + la.future.memory_bytes
            + la.parked_active.memory_bytes,
        la.total.memory_bytes,
        "B1 memory conservation violated: {la:?}"
    );
}

/// Test 1 + 5: `park-unbound` on normal READY node, `bridge_debt` full-cycle zeroing + B1 conservation,
/// AND `select-and-grant` succeeding even after the historical source node has been TOMBSTONED!
#[tokio::test]
async fn park_unbound_tombstoned_source_select_and_grant_and_bridge_debt_b1_conservation() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    // Source node (normal READY, NOT paused!), plus two candidate READY nodes with different free mem
    register_active_node(
        &session,
        "node-src",
        "pool-1",
        "10101010-1111-1111-1111-111111111111",
        "sess-src",
        4000,
        256,
    )
    .await;
    register_active_node(
        &session,
        "node-big",
        "pool-1",
        "20202020-2222-2222-2222-222222222222",
        "sess-big",
        4000,
        512,
    )
    .await;
    register_active_node(
        &session,
        "node-tight",
        "pool-1",
        "30303030-3333-3333-3333-333333333333",
        "sess-tight",
        4000,
        128,
    )
    .await;

    let env_spec = make_spec("env-boot-gap", "tenant-a", 500, 60);
    let assign = seed_paused_shared_env_spec(&session, env_spec, "node-src").await;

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

    // 1) POST /v2/elasticity/environments/env-boot-gap/park-unbound on normal READY node-src
    let park_req = json!({
        "pool_id": "pool-1",
        "source_node_id": "node-src",
        "source_node_session": "sess-src",
        "storage_alias": "shared-jfs",
        "checkpoint_digest": "sha256:ckpt-boot-gap-001",
        "manifest": "/shared/env-boot-gap/manifest.json",
        "park_reason": "boot_gap",
        "active_obligation": true,
        "epoch": session.epoch()
    });
    let (s_park, b_park) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-boot-gap/park-unbound",
        Some(park_req),
    )
    .await;
    assert_eq!(s_park, 200, "park-unbound failed: {b_park}");
    assert_eq!(b_park["ok"], true);
    assert_eq!(b_park["environment_id"], "env-boot-gap");
    assert_eq!(b_park["park_reason"], "boot_gap");
    assert_eq!(b_park["generation_floor"], assign.generation);
    assert_eq!(b_park["bridge_debt_added"]["cpu_milli"], 500);
    assert_eq!(b_park["bridge_debt_added"]["memory_bytes"], 60 * MIB);
    let occ_after_park = b_park["occupancy_seq"].as_u64().unwrap();
    assert!(occ_after_park > 0);
    println!("SAMPLE_PARK_UNBOUND={b_park}");

    // Snapshot immediately shows ParkedActive + bridge_debt == 500m / 60MiB + B1 conservation!
    let snap_parked = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool = snap_parked
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-1")
        .unwrap();
    assert_b1_conservation(pool);
    assert_eq!(
        pool.environment_owners.get("env-boot-gap"),
        Some(&LogicalOwner::ParkedActive)
    );
    assert_eq!(pool.bridge_debt.cpu_milli, 500);
    assert_eq!(pool.bridge_debt.memory_bytes, 60 * MIB);
    assert_eq!(pool.logical_active.total.cpu_milli, 500);

    // 2) Pause and TOMBSTONE the historical source node `node-src` completely!
    session
        .set_node_scheduling("node-src", true, false)
        .await
        .unwrap();
    let occ_for_retire = session.node_occupancy_seq("node-src").await.unwrap();
    rpc.commit_node_retirement(
        "node-src",
        RetireNodeRequest {
            op_id: "retire-src-1".into(),
            cluster_id: "c1".into(),
            pool_id: "pool-1".into(),
            node_uid: "uid-src".into(),
            instance_id: Some("ecs-src".into()),
            node_session: "sess-src".into(),
            incarnation: "inc-src-1".into(),
            epoch: session.epoch(),
            expected_revision: None,
            expected_occupancy_seq: occ_for_retire,
            fence: 1,
        },
    )
    .await
    .unwrap();

    // 3) POST /v2/elasticity/migrations/op-early-1/select-and-grant AFTER source Tombstone!
    // Must pick `node-tight` (Best-Fit: 128MiB - 76MiB = 52MiB < 512MiB - 76MiB = 436MiB)!
    let select_req = json!({
        "environment_id": "env-boot-gap",
        "pool_id": "pool-1",
        "preferred_nodes": [],
        "excluded_nodes": [],
        "attempt": 1,
        "ttl_seconds": 180,
        "epoch": session.epoch(),
        "bridge_parking": true,
        "restore_peak": {"cpu_milli": 0, "memory_bytes": 16 * MIB}
    });
    let (s_sel, b_sel) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-early-1/select-and-grant",
        Some(select_req),
    )
    .await;
    assert_eq!(s_sel, 200, "select-and-grant after tombstone failed: {b_sel}");
    assert_eq!(b_sel["grant"]["source_identity"]["node_id"], "node-src");
    assert_eq!(b_sel["grant"]["target_identity"]["node_id"], "node-tight");
    assert!(b_sel["grant"]["target_generation"].as_u64().unwrap() > assign.generation);
    assert_eq!(b_sel["migration"]["op_id"], "op-early-1");
    assert_eq!(b_sel["grant"]["source_revoked"], true);
    // Strict W2 adx-response-proxy migration_v2.go contract: both checkpoint_digest and
    // source_retired_proof MUST be 64-character lowercase hex SHA-256!
    let ckpt_digest = b_sel["grant"]["checkpoint_digest"].as_str().unwrap();
    let retired_proof = b_sel["grant"]["source_retired_proof"].as_str().unwrap();
    assert!(
        is_sha256_hex(ckpt_digest),
        "checkpoint_digest must be 64-hex SHA-256, got: {ckpt_digest}"
    );
    assert!(
        is_sha256_hex(retired_proof),
        "source_retired_proof must be 64-hex SHA-256, got: {retired_proof}"
    );
    assert_eq!(
        retired_proof,
        normalize_sha256_hex("detached:/shared/env-boot-gap/manifest.json")
    );
    println!("SAMPLE_SELECT_AND_GRANT={b_sel}");

    // Snapshot during SourceRetired/Restoring: B1 conserved, NOT ambiguous despite tombstoned source!
    let snap_sel = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool = snap_sel
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-1")
        .unwrap();
    assert!(!pool.ambiguous, "detached select-and-grant must not be ambiguous");
    assert_b1_conservation(pool);
    assert_eq!(
        pool.environment_owners.get("env-boot-gap"),
        Some(&LogicalOwner::ParkedActive)
    );
    assert_eq!(pool.bridge_debt.cpu_milli, 500);
    assert_eq!(pool.bridge_debt.memory_bytes, 60 * MIB);

    // 4) Walk Restoring -> RunningBound -> Settled and verify bridge_debt returns cleanly to 0 + B1!
    for stage in [
        MigrationStage::Restoring,
        MigrationStage::RunningBound,
        MigrationStage::Settled,
    ] {
        rpc.transition_migration(
            "op-early-1",
            MigrationTransitionRequest {
                attempt: 1,
                next_stage: stage,
                epoch: session.epoch(),
                expected_revision: None,
                checkpoint_digest: None,
                source_retired_proof: None,
                evidence: None,
                release_peak: matches!(
                    stage,
                    MigrationStage::RunningBound | MigrationStage::Settled
                ),
            },
        )
        .await
        .unwrap();
        let snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
        let pool = snap.pools.iter().find(|p| p.pool_id == "pool-1").unwrap();
        assert_b1_conservation(pool);
        assert_eq!(pool.logical_active.total.cpu_milli, 500);
        assert_eq!(pool.logical_active.total.memory_bytes, 60 * MIB);
    }

    let snap_final = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool_final = snap_final
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-1")
        .unwrap();
    assert_b1_conservation(pool_final);
    assert_eq!(pool_final.bridge_debt.cpu_milli, 0);
    assert_eq!(pool_final.bridge_debt.memory_bytes, 0);
    assert_eq!(
        pool_final.environment_owners.get("env-boot-gap"),
        Some(&LogicalOwner::Normal)
    );
    assert_eq!(pool_final.logical_active.normal.cpu_milli, 500);
    assert_eq!(pool_final.logical_active.parked_active.cpu_milli, 0);
}

/// Test 2: Two concurrent `select-and-grant` calls racing for ONE remaining slot:
/// strictly 1 winner (HTTP 200) and 1 loser (HTTP 409 `no_capacity` + `queued_wake: true` in Q)!
#[tokio::test]
async fn concurrent_select_and_grant_single_slot_only_one_wins_and_loser_queues_wake() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    // Only ONE target READY node with capacity for exactly ONE 64MiB + 16MiB restore (96MiB total)
    register_active_node(
        &session,
        "node-src",
        "pool-race",
        "40404040-1111-1111-1111-111111111111",
        "sess-src",
        4000,
        256,
    )
    .await;
    register_active_node(
        &session,
        "node-one-slot",
        "pool-race",
        "40404040-2222-2222-2222-222222222222",
        "sess-slot",
        1000,
        96,
    )
    .await;

    seed_paused_shared_env_spec(&session, make_spec("env-r1", "tenant-a", 500, 64), "node-src")
        .await;
    seed_paused_shared_env_spec(&session, make_spec("env-r2", "tenant-a", 500, 64), "node-src")
        .await;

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

    // Park both unbound and pause node-src so only node-one-slot is READY
    for env_id in ["env-r1", "env-r2"] {
        rpc.park_environment_unbound(
            env_id,
            ParkUnboundRequest {
                pool_id: "pool-race".into(),
                source_node_id: "node-src".into(),
                source_node_session: "sess-src".into(),
                storage_alias: "shared-jfs".into(),
                checkpoint_digest: format!("sha256:{env_id}"),
                manifest: format!("/shared/{env_id}/manifest.json"),
                park_reason: ParkReason::BootGap,
                active_obligation: true,
                epoch: session.epoch(),
            },
        )
        .await
        .unwrap();
    }
    session
        .set_node_scheduling("node-src", true, false)
        .await
        .unwrap();

    // Race two concurrent HTTP select-and-grant requests!
    let req1 = json!({
        "environment_id": "env-r1",
        "pool_id": "pool-race",
        "preferred_nodes": [],
        "excluded_nodes": [],
        "attempt": 1,
        "ttl_seconds": 180,
        "epoch": session.epoch(),
        "bridge_parking": true,
        "restore_peak": {"cpu_milli": 0, "memory_bytes": 16 * MIB}
    });
    let req2 = json!({
        "environment_id": "env-r2",
        "pool_id": "pool-race",
        "preferred_nodes": [],
        "excluded_nodes": [],
        "attempt": 1,
        "ttl_seconds": 180,
        "epoch": session.epoch(),
        "bridge_parking": true,
        "restore_peak": {"cpu_milli": 0, "memory_bytes": 16 * MIB}
    });

    let ((s1, b1), (s2, b2)) = tokio::join!(
        http_call(
            addr,
            Method::POST,
            "/v2/elasticity/migrations/op-race-1/select-and-grant",
            Some(req1),
        ),
        http_call(
            addr,
            Method::POST,
            "/v2/elasticity/migrations/op-race-2/select-and-grant",
            Some(req2),
        ),
    );

    let statuses = [s1, s2];
    assert_eq!(
        statuses.iter().filter(|&&s| s == 200).count(),
        1,
        "expected exactly 1 winner: s1={s1} ({b1}), s2={s2} ({b2})"
    );
    assert_eq!(
        statuses.iter().filter(|&&s| s == 409).count(),
        1,
        "expected exactly 1 no_capacity 409: s1={s1} ({b1}), s2={s2} ({b2})"
    );
    let (loser_env, loser_body) = if s1 == 409 {
        ("env-r1", b1)
    } else {
        ("env-r2", b2)
    };
    assert_eq!(loser_body["ok"], false);
    assert_eq!(loser_body["code"], "no_capacity");
    assert_eq!(loser_body["queued_wake"], true);
    assert!(loser_body["durable_revision"].as_u64().unwrap() > 0);

    // Loser must have durable ResumeIntent visible in Snapshot Q (`kind="wake"`) and remain ParkedActive!
    let snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool = snap
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-race")
        .unwrap();
    assert_b1_conservation(pool);
    assert!(
        pool.pending
            .iter()
            .any(|p| p.environment_id == loser_env && p.kind == "wake" && p.exempt_pending_grace),
        "loser must be queued as wake in Q: {:?}",
        pool.pending
    );
    assert_eq!(
        pool.environment_owners.get(loser_env),
        Some(&LogicalOwner::ParkedActive)
    );
}

/// Test 3: `rebind-target` rejects non-`target_revoked`, stale epoch, and wrong `expected_attempt`
/// with HTTP 409, and atomically rebinds a `Parked + target_revoked` migration onto a new READY node.
#[tokio::test]
async fn rebind_target_rejects_invalid_states_and_rebinds_revoked_target() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_active_node(
        &session,
        "node-src",
        "pool-rebind",
        "50505050-1111-1111-1111-111111111111",
        "sess-src",
        4000,
        256,
    )
    .await;
    register_active_node(
        &session,
        "node-dst-1",
        "pool-rebind",
        "50505050-2222-2222-2222-222222222222",
        "sess-dst-1",
        4000,
        256,
    )
    .await;
    register_active_node(
        &session,
        "node-dst-2",
        "pool-rebind",
        "50505050-3333-3333-3333-333333333333",
        "sess-dst-2",
        4000,
        256,
    )
    .await;

    seed_paused_shared_env_spec(
        &session,
        make_spec("env-rebind", "tenant-a", 500, 64),
        "node-src",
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
    .unwrap();
    let addr = spawn_http(rpc.clone()).await;

    rpc.park_environment_unbound(
        "env-rebind",
        ParkUnboundRequest {
            pool_id: "pool-rebind".into(),
            source_node_id: "node-src".into(),
            source_node_session: "sess-src".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: "sha256:rebind-1".into(),
            manifest: "/shared/env-rebind/manifest.json".into(),
            park_reason: ParkReason::BootGap,
            active_obligation: true,
            epoch: session.epoch(),
        },
    )
    .await
    .unwrap();

    // Initial select-and-grant preferring node-dst-1
    let (s_init, b_init) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-rebind-1/select-and-grant",
        Some(json!({
            "environment_id": "env-rebind",
            "pool_id": "pool-rebind",
            "preferred_nodes": ["node-dst-1"],
            "excluded_nodes": ["node-src"],
            "attempt": 1,
            "ttl_seconds": 180,
            "epoch": session.epoch(),
            "bridge_parking": true,
            "restore_peak": {"cpu_milli": 0, "memory_bytes": 16 * MIB}
        })),
    )
    .await;
    assert_eq!(s_init, 200, "initial select failed: {b_init}");
    let gen1 = b_init["grant"]["target_generation"].as_u64().unwrap();
    assert_eq!(b_init["grant"]["target_identity"]["node_id"], "node-dst-1");

    // 1) Rebind BEFORE Parked/target_revoked -> MUST return 409!
    let (s_early, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-rebind-1/rebind-target",
        Some(json!({
            "expected_attempt": 1,
            "epoch": session.epoch(),
            "pool_id": "pool-rebind",
            "preferred_nodes": ["node-dst-2"],
            "excluded_nodes": ["node-src", "node-dst-1"]
        })),
    )
    .await;
    assert_eq!(s_early, 409, "rebind on non-Parked/non-revoked must return 409");

    // Move to Restoring -> Parked (with evidence -> sets target_revoked = true)
    rpc.transition_migration(
        "op-rebind-1",
        MigrationTransitionRequest {
            attempt: 1,
            next_stage: MigrationStage::Restoring,
            epoch: session.epoch(),
            expected_revision: None,
            checkpoint_digest: None,
            source_retired_proof: None,
            evidence: None,
            release_peak: false,
        },
    )
    .await
    .unwrap();
    let parked = rpc
        .transition_migration(
            "op-rebind-1",
            MigrationTransitionRequest {
                attempt: 1,
                next_stage: MigrationStage::Parked,
                epoch: session.epoch(),
                expected_revision: None,
                checkpoint_digest: None,
                source_retired_proof: None,
                evidence: Some("target_node_crash".into()),
                release_peak: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(parked.stage, MigrationStage::Parked);
    assert!(parked.grant.target_revoked);

    // 2) Rebind with STALE epoch -> MUST return 409!
    let (s_epoch, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-rebind-1/rebind-target",
        Some(json!({
            "expected_attempt": 1,
            "epoch": session.epoch() + 99,
            "pool_id": "pool-rebind",
            "preferred_nodes": ["node-dst-2"],
            "excluded_nodes": ["node-src", "node-dst-1"]
        })),
    )
    .await;
    assert_eq!(s_epoch, 409, "stale epoch must return 409");

    // 3) Rebind with WRONG expected_attempt -> MUST return 409!
    let (s_att, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-rebind-1/rebind-target",
        Some(json!({
            "expected_attempt": 2,
            "epoch": session.epoch(),
            "pool_id": "pool-rebind",
            "preferred_nodes": ["node-dst-2"],
            "excluded_nodes": ["node-src", "node-dst-1"]
        })),
    )
    .await;
    assert_eq!(s_att, 409, "wrong expected_attempt must return 409");

    // 4) Valid rebind onto node-dst-2 -> 200 OK, attempt = 2, target_generation > gen1!
    let (s_ok, b_ok) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-rebind-1/rebind-target",
        Some(json!({
            "expected_attempt": 1,
            "epoch": session.epoch(),
            "pool_id": "pool-rebind",
            "preferred_nodes": ["node-dst-2"],
            "excluded_nodes": ["node-src", "node-dst-1"]
        })),
    )
    .await;
    assert_eq!(s_ok, 200, "valid rebind failed: {b_ok}");
    assert_eq!(b_ok["migration"]["attempt"], 2);
    assert_eq!(b_ok["grant"]["attempt"], 2);
    assert_eq!(b_ok["grant"]["target_identity"]["node_id"], "node-dst-2");
    assert_eq!(b_ok["grant"]["target_revoked"], false);
    assert!(b_ok["grant"]["target_generation"].as_u64().unwrap() > gen1);
    let rebind_ckpt = b_ok["grant"]["checkpoint_digest"].as_str().unwrap();
    let rebind_proof = b_ok["grant"]["source_retired_proof"].as_str().unwrap();
    assert!(
        is_sha256_hex(rebind_ckpt),
        "rebind checkpoint_digest must be 64-hex SHA-256, got: {rebind_ckpt}"
    );
    assert!(
        is_sha256_hex(rebind_proof),
        "rebind source_retired_proof must be 64-hex SHA-256, got: {rebind_proof}"
    );

    // Verify new target reservation is reflected in snapshot
    let snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let dst2 = snap
        .pools
        .iter()
        .flat_map(|p| p.nodes.iter())
        .find(|n| n.id == "node-dst-2")
        .unwrap();
    assert_eq!(dst2.target_refs, 1);
    assert_eq!(dst2.transient_peak_held.memory_bytes, 16 * MIB);
}

/// Test 4: `park-unbound` vs `EnsureRunning` (`request_resume`) concurrent CAS race:
/// zero state corruption, single linearizable winner, and valid persisted environment.
#[tokio::test]
async fn park_unbound_vs_ensure_running_concurrent_cas_race_zero_corruption() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_active_node(
        &session,
        "node-ready",
        "pool-1",
        "60606060-1111-1111-1111-111111111111",
        "sess-ready",
        4000,
        256,
    )
    .await;

    for i in 0..8 {
        let env_id = format!("env-cas-{i}");
        seed_paused_shared_env_spec(&session, make_spec(&env_id, "tenant-a", 500, 64), "node-ready")
            .await;

        let s1 = session.clone();
        let s2 = session.clone();
        let now = now_unix_secs();
        let req = ParkUnboundRequest {
            pool_id: "pool-1".into(),
            source_node_id: "node-ready".into(),
            source_node_session: "sess-ready".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: format!("sha256:cas-{i}"),
            manifest: format!("/shared/{env_id}/manifest.json"),
            park_reason: ParkReason::Pressure,
            active_obligation: true,
            epoch: session.epoch(),
        };

        let (r_park, r_resume) = tokio::join!(
            s1.park_environment_unbound(&env_id, &req, now),
            s2.request_resume(&env_id, now),
        );

        // `request_resume` can succeed either before or after `park_environment_unbound`;
        // if `request_resume` won first, `park_environment_unbound` MUST cleanly yield Conflict!
        assert!(
            r_resume.is_ok(),
            "resume should always succeed cleanly: {r_resume:?}"
        );
        let stored = session.get(&env_id).await.unwrap();
        assert!(stored.resume.is_some());
        if r_park.is_ok() {
            assert!(stored.detached_storage.is_some());
            assert_eq!(
                stored.detached_storage.as_ref().unwrap().park_reason,
                Some(ParkReason::Pressure)
            );
        } else {
            assert!(matches!(r_park, Err(Error::Conflict)));
            assert!(stored.detached_storage.is_none());
        }
    }
}

/// Test 5: `GET /v2/elasticity/events?cluster=c1` SSE pushes debounced events
/// AND stalled/backpressured SSE clients NEVER block Coordinator `State` lock!
#[tokio::test]
async fn sse_elasticity_events_push_and_backpressure_never_blocks_state() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_active_node(
        &session,
        "node-sse",
        "pool-sse",
        "70707070-1111-1111-1111-111111111111",
        "sess-sse",
        4000,
        256,
    )
    .await;
    seed_paused_shared_env_spec(
        &session,
        make_spec("env-sse", "tenant-a", 500, 64),
        "node-sse",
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
    .unwrap();
    let addr = spawn_http(rpc.clone()).await;

    // Connect an active SSE reader AND a stalled/backpressured SSE client that NEVER reads!
    let stalled_stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut stalled_sender, stalled_conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stalled_stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = stalled_conn.await;
    });
    let _stalled_resp = stalled_sender
        .send_request(
            HttpRequest::builder()
                .method(Method::GET)
                .uri("/v2/elasticity/events?cluster=c1")
                .header("host", "localhost")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();

    // Active SSE reader
    let sse_stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (mut sse_sender, sse_conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(sse_stream))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = sse_conn.await;
    });
    let sse_resp = sse_sender
        .send_request(
            HttpRequest::builder()
                .method(Method::GET)
                .uri("/v2/elasticity/events?cluster=c1")
                .header("host", "localhost")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 200);
    assert_eq!(
        sse_resp.headers()[hyper::header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut body = sse_resp.into_body();
    // Initial comment flushes immediately
    let first = tokio::time::timeout(Duration::from_secs(1), body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        std::str::from_utf8(first.data_ref().unwrap())
            .unwrap()
            .contains(": connected")
    );

    // Trigger park-unbound -> SSE must emit `capacity_freed` event promptly!
    rpc.park_environment_unbound(
        "env-sse",
        ParkUnboundRequest {
            pool_id: "pool-sse".into(),
            source_node_id: "node-sse".into(),
            source_node_session: "sess-sse".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: "sha256:sse-1".into(),
            manifest: "/shared/env-sse/manifest.json".into(),
            park_reason: ParkReason::BootGap,
            active_obligation: true,
            epoch: session.epoch(),
        },
    )
    .await
    .unwrap();

    let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(frame.data_ref().unwrap()).unwrap();
    assert!(text.contains("event: elasticity"), "unexpected SSE: {text}");
    let data_line = text
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .expect("missing SSE data line");
    let event_json: Value = serde_json::from_str(data_line).unwrap();
    assert_eq!(event_json["epoch"], session.epoch());
    assert_eq!(event_json["event_type"], "capacity_freed");
    assert_eq!(event_json["pool_id"], "pool-sse");
    assert_eq!(event_json["node_id"], "node-sse");
    assert!(event_json["durable_revision"].as_u64().unwrap() > 0);
    println!("SAMPLE_SSE_EVENT={event_json}");

    // Stress 120 rapid gap-hint updates while stalled client never drains -> snapshot & State must stay fast!
    for i in 0..120u64 {
        rpc.put_gap_hint(PutGapHintRequest {
            cluster_id: "c1".into(),
            pool_id: "pool-sse".into(),
            epoch: session.epoch(),
            ttl_seconds: 60,
            future_free: ElasticityResources::from_exact(1000, (128 + i) * MIB, 0),
            max_borrow_ratio_bps: 2500,
            newly_ready_nodes: vec![],
        })
        .await
        .unwrap();
    }
    let snap = tokio::time::timeout(
        Duration::from_secs(2),
        rpc.elasticity_snapshot(Some("c1")),
    )
    .await
    .expect("stalled SSE client must never block State lock")
    .unwrap();
    assert!(snap.complete);
}

/// Test 6: `StoredMemory` crash-safe grow/shrink conservation, 15% `emergency_headroom` isolation,
/// `pressure_park_needed` admission closure, and `scaling-controller` net-capacity contract!
#[tokio::test]
async fn stored_memory_crash_conservation_emergency_headroom_and_scaling_contract() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS);

    // 1000 MiB physical node -> 15% emergency headroom = 150 MiB, net schedulable = 850 MiB!
    register_active_node(
        &session,
        "node-mem",
        "pool-mem",
        "80808080-1111-1111-1111-111111111111",
        "sess-mem",
        8000,
        1000,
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
    .with_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS)
    .await
    .with_memory_control_policy(MemoryControlPolicy {
        low_usage_samples: 3,
        low_usage_seconds: 4,
        ..Default::default()
    });
    // 1) Cross-repo contract (scaling-controller P0-W3): empty node reports net schedulable capacity
    //    (850 MiB = 1000 MiB - 15% headroom) and physical_free == capacity (`Capacity - Free == 0`)!
    let empty_snap = rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let empty_node = empty_snap
        .pools
        .iter()
        .flat_map(|p| p.nodes.iter())
        .find(|n| n.id == "node-mem")
        .unwrap();
    assert_eq!(empty_node.capacity.memory_bytes, 850 * MIB);
    assert_eq!(empty_node.physical_free.memory_bytes, 850 * MIB);
    assert_eq!(
        empty_node.capacity.memory_bytes - empty_node.physical_free.memory_bytes,
        0,
        "empty node must satisfy Capacity - Free == 0 for scaling-controller"
    );

    // 2) Verify `ResourceLedger` emergency_headroom isolation: new admission CANNOT consume 15% headroom!
    {
        let mut ledger = adx_core::ResourceLedger::new(Resources {
            cpu_millis: 8000,
            memory_bytes: 1000 * MIB,
            disk_bytes: 0,
        });
        ledger.set_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS);
        assert_eq!(ledger.available().memory_bytes, 850 * MIB);
        ledger
            .reserve(
                "env-existing",
                Resources {
                    cpu_millis: 1000,
                    memory_bytes: 800 * MIB,
                    disk_bytes: 0,
                },
            )
            .unwrap();
        // New CreateEnvironment asking for 100 MiB (800 + 100 = 900 > 850 schedulable) MUST be rejected!
        assert_eq!(
            ledger.reserve(
                "env-new-rejected",
                Resources {
                    cpu_millis: 1000,
                    memory_bytes: 100 * MIB,
                    disk_bytes: 0,
                },
            ),
            Err(Error::NoCapacity)
        );
        // Existing running sandbox bursting into emergency_headroom (800 -> 950 <= 1000 physical) SUCCEEDS!
        ledger
            .replace(
                "env-existing",
                Resources {
                    cpu_millis: 1000,
                    memory_bytes: 950 * MIB,
                    disk_bytes: 0,
                },
                true,
            )
            .unwrap();
        assert_eq!(ledger.available().memory_bytes, 0);
    }

    // 3) Seed a static filler sandbox (786 MiB) + an elastic sandbox (birth 64 MiB, floor 32 MiB, ceiling 256 MiB)
    //    Total booked = 850 MiB (fills 100% of schedulable capacity; 150 MiB emergency headroom untouched!)
    let static_spec = make_spec("env-static", "tenant-a", 1000, 786);
    assert!(!static_spec.is_elastic_memory());
    assert_eq!(static_spec.birth_memory_bytes(), 786 * MIB);
    seed_running_env_spec(&session, static_spec, "node-mem").await;

    let elastic_spec =
        make_spec("env-elastic", "tenant-a", 1000, 256).with_elastic_memory(64 * MIB, 32 * MIB);
    assert!(elastic_spec.is_elastic_memory());
    seed_running_env_spec(&session, elastic_spec, "node-mem").await;

    // Reload rpc so in-memory cache reflects both seeded envs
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
    .with_memory_control_policy(MemoryControlPolicy {
        low_usage_samples: 3,
        low_usage_seconds: 4,
        ..Default::default()
    });
    let addr = spawn_http(rpc.clone()).await;

    // 4) Running elastic sandbox spikes to usage = 50 MiB (>= 65% of 64 MiB = 41.6 MiB):
    //    Must burst 2x (64 -> 128 MiB) using the 150 MiB emergency headroom!
    let t0 = now_unix_secs();
    let (s_grow, b_grow) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-elastic/memory",
        Some(json!({
            "node_id": "node-mem",
            "node_session": "sess-mem",
            "usage_bytes": 50 * MIB,
            "memory_limit_bytes": 64 * MIB,
            "memory_high_bytes": (64 * MIB * 850) / 1000,
            "high_event_triggered": false,
            "oom_events": 0,
            "observed_at_unix_seconds": t0,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_grow, 200, "grow report failed: {b_grow}");
    assert_eq!(b_grow["ok"], true);
    assert_eq!(b_grow["action"], "grow");
    assert_eq!(b_grow["booked_bytes"], 128 * MIB);
    assert_eq!(b_grow["target_limit_bytes"], 128 * MIB);
    println!("SAMPLE_MEMORY_GROW={b_grow}");

    // Crash-safety check BEFORE /memory/confirm: simulate Coordinator restart!
    // Pessimistic conservation MUST keep `booked_bytes == 128 MiB` (max(64, 128)) after restart!
    let restarted_session = store
        .begin(1)
        .await
        .unwrap()
        .with_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS);
    let restarted_rpc = CoordinatorRpc::new(
        restarted_session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_emergency_headroom_bps(DEFAULT_EMERGENCY_HEADROOM_BPS)
    .await
    .with_memory_control_policy(MemoryControlPolicy {
        low_usage_samples: 3,
        low_usage_seconds: 4,
        ..Default::default()
    });
    let snap_after_crash = restarted_rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool_crash = snap_after_crash
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-mem")
        .unwrap();
    assert_b1_conservation(pool_crash);
    // 786 MiB static + 128 MiB pessimistic booked = 914 MiB held (into headroom)!
    assert_eq!(pool_crash.logical_active.total.memory_bytes, (786 + 128) * MIB);
    let node_crash = pool_crash.nodes.iter().find(|n| n.id == "node-mem").unwrap();
    assert_eq!(node_crash.physical_held.memory_bytes, (786 + 128) * MIB);
    // Clamped >= 0 and Capacity.Fits(Free + TransientPeakHeld)!
    assert_eq!(node_crash.physical_free.memory_bytes, 0);
    assert_eq!(node_crash.steady_free.memory_bytes, 0);
    assert!(node_crash.capacity.fits(
        node_crash
            .physical_free
            .checked_add(node_crash.transient_peak_held)
            .unwrap()
    ));

    let addr2 = spawn_http(restarted_rpc.clone()).await;

    // Confirm the grow readback at 128 MiB
    let (s_cg, b_cg) = http_call(
        addr2,
        Method::POST,
        "/v2/elasticity/environments/env-elastic/memory/confirm",
        Some(json!({
            "node_id": "node-mem",
            "node_session": "sess-mem",
            "confirmed_limit_bytes": 128 * MIB,
            "confirmed_high_bytes": (128 * MIB * 850) / 1000,
            "epoch": restarted_session.epoch()
        })),
    )
    .await;
    assert_eq!(s_cg, 200, "confirm grow failed: {b_cg}");
    assert_eq!(b_cg["booked_bytes"], 128 * MIB);

    // 5) Spike again (128 -> 256 MiB): 786 + 256 = 1042 > 1000 MiB physical (even headroom exhausted!):
    //    MUST mark node accepting_allocations = false and return `action: "pressure_park_needed"`!
    let (s_pp, b_pp) = http_call(
        addr2,
        Method::POST,
        "/v2/elasticity/environments/env-elastic/memory",
        Some(json!({
            "node_id": "node-mem",
            "node_session": "sess-mem",
            "usage_bytes": 100 * MIB,
            "memory_limit_bytes": 128 * MIB,
            "memory_high_bytes": (128 * MIB * 850) / 1000,
            "high_event_triggered": true,
            "oom_events": 0,
            "observed_at_unix_seconds": t0 + 2,
            "epoch": restarted_session.epoch()
        })),
    )
    .await;
    assert_eq!(s_pp, 200, "pressure report failed: {b_pp}");
    assert_eq!(b_pp["action"], "pressure_park_needed");
    assert_eq!(b_pp["node_accepting_allocations"], false);
    assert_eq!(b_pp["booked_bytes"], 128 * MIB, "must not oversell");

    // 6) Consecutive low-watermark observations (usage = 20 MiB < 30% of 128 MiB = 38.4 MiB):
    //    Issues shrink target = ceil_MiB(20/0.50) = 40 MiB, while pessimistically retaining
    //    `booked_bytes == 128 MiB` until `/memory/confirm`!
    let mut shrink_body = Value::Null;
    for step in 0..3u64 {
        let (st, body) = http_call(
            addr2,
            Method::POST,
            "/v2/elasticity/environments/env-elastic/memory",
            Some(json!({
                "node_id": "node-mem",
                "node_session": "sess-mem",
                "usage_bytes": 20 * MIB,
                "memory_limit_bytes": 128 * MIB,
                "memory_high_bytes": (128 * MIB * 850) / 1000,
                "high_event_triggered": false,
                "oom_events": 0,
                "observed_at_unix_seconds": t0 + 10 + step * 3,
                "epoch": restarted_session.epoch()
            })),
        )
        .await;
        assert_eq!(st, 200);
        shrink_body = body;
    }
    assert_eq!(shrink_body["action"], "shrink");
    assert_eq!(shrink_body["target_limit_bytes"], 40 * MIB);
    // CRITICAL pessimistic conservation: unconfirmed shrink MUST NOT release slot yet!
    assert_eq!(
        shrink_body["booked_bytes"],
        128 * MIB,
        "unconfirmed shrink must retain old booked_bytes"
    );

    // Confirm shrink readback at 40 MiB -> releases 88 MiB, clears pressure block!
    let (s_cs, b_cs) = http_call(
        addr2,
        Method::POST,
        "/v2/elasticity/environments/env-elastic/memory/confirm",
        Some(json!({
            "node_id": "node-mem",
            "node_session": "sess-mem",
            "confirmed_limit_bytes": 40 * MIB,
            "confirmed_high_bytes": (40 * MIB * 850) / 1000,
            "epoch": restarted_session.epoch()
        })),
    )
    .await;
    assert_eq!(s_cs, 200, "confirm shrink failed: {b_cs}");
    assert_eq!(b_cs["booked_bytes"], 40 * MIB);
    println!("SAMPLE_MEMORY_CONFIRM={b_cs}");

    // Snapshot now reflects 786 + 40 = 826 MiB held, 24 MiB physical_free!
    let snap_shrunk = restarted_rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool_shrunk = snap_shrunk
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-mem")
        .unwrap();
    assert_b1_conservation(pool_shrunk);
    let node_shrunk = pool_shrunk
        .nodes
        .iter()
        .find(|n| n.id == "node-mem")
        .unwrap();
    assert_eq!(node_shrunk.physical_held.memory_bytes, (786 + 40) * MIB);
    assert_eq!(node_shrunk.physical_free.memory_bytes, 24 * MIB);

    // 7) Verify `ParkedActive` retains `max(last_booked_bytes, floor_memory_bytes)` and B1 holds!
    let stored_elastic = restarted_session.get("env-elastic").await.unwrap();
    let runtime_id = stored_elastic.result.as_ref().unwrap().runtime.id.clone();
    let mut paused_spec = stored_elastic.spec.clone();
    let profile = recovery_profile::qualify(&mut paused_spec);
    let paused_rec = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        runtime: Runtime {
            id: runtime_id.clone(),
            ip: None,
        },
        spec: paused_spec,
        assignment: stored_elastic.assignment.clone(),
        state: EnvironmentState::Paused,
        revision: 2,
        resources_held: false,
        checkpoint: Some(RestorePoint {
            id: "cp-env-elastic".into(),
            source_runtime_id: runtime_id,
            origin: None,
            artifact: CheckpointArtifact {
                storage: "shared-jfs".into(),
                scope: "scope-1".into(),
                location: "/shared/env-elastic/manifest.json".into(),
                size_bytes: 65_536,
            },
            expires_at_unix_seconds: Some(now_unix_secs() + 3600),
            recovery_profile: profile,
        }),
        last_operation: None,
    };
    restarted_session.commit(paused_rec).await.unwrap();
    let park_elastic = restarted_rpc
        .park_environment_unbound(
            "env-elastic",
            ParkUnboundRequest {
                pool_id: "pool-mem".into(),
                source_node_id: "node-mem".into(),
                source_node_session: "sess-mem".into(),
                storage_alias: "shared-jfs".into(),
                checkpoint_digest: "sha256:elastic-park".into(),
                manifest: "/shared/env-elastic/manifest.json".into(),
                park_reason: ParkReason::BootGap,
                active_obligation: true,
                epoch: restarted_session.epoch(),
            },
        )
        .await
        .unwrap();
    // last_booked = 40 MiB >= floor = 32 MiB -> ParkedActive & bridge_debt use 40 MiB (not ceiling 256 MiB!)
    assert_eq!(park_elastic.bridge_debt_added.memory_bytes, 40 * MIB);
    let snap_parked_elastic = restarted_rpc.elasticity_snapshot(Some("c1")).await.unwrap();
    let pool_pe = snap_parked_elastic
        .pools
        .iter()
        .find(|p| p.pool_id == "pool-mem")
        .unwrap();
    assert_b1_conservation(pool_pe);
    assert_eq!(pool_pe.logical_active.parked_active.memory_bytes, 40 * MIB);
    assert_eq!(pool_pe.logical_active.normal.memory_bytes, 786 * MIB);
    assert_eq!(pool_pe.logical_active.total.memory_bytes, (786 + 40) * MIB);
    assert_eq!(pool_pe.bridge_debt.memory_bytes, 40 * MIB);
}

/// Test 7: `reject_local_resume` unblocked from hardcoded 30s (defaults to 2s, configurable)
/// AND `resume_pending` skips `detached_storage(active_obligation=true)` so orchestrator owns wake!
#[tokio::test]
async fn reject_local_resume_configurable_backoff_and_detached_active_obligation_guard() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_active_node(
        &session,
        "node-res",
        "pool-res",
        "90909090-1111-1111-1111-111111111111",
        "sess-res",
        4000,
        256,
    )
    .await;
    let assign = seed_paused_shared_env_spec(
        &session,
        make_spec("env-res-backoff", "tenant-a", 500, 64),
        "node-res",
    )
    .await;
    let now = now_unix_secs();
    let demanded = session.request_resume("env-res-backoff", now).await.unwrap();
    let op_id = demanded.resume.as_ref().unwrap().operation_id.clone();

    // Default backoff is 2s (NOT hardcoded 30s!)
    assert_eq!(session.local_resume_retry_backoff_seconds(), 2);
    let rejected = session
        .reject_local_resume(&assign, &op_id, now)
        .await
        .unwrap();
    assert_eq!(
        rejected.resume.as_ref().unwrap().retry_after_unix_seconds,
        now + 2,
        "default reject_local_resume backoff must be 2s instead of hardcoded 30s"
    );

    // Configurable backoff (e.g., 1s)
    let assign2 = seed_paused_shared_env_spec(
        &session,
        make_spec("env-res-custom", "tenant-a", 500, 64),
        "node-res",
    )
    .await;
    session.set_local_resume_retry_backoff_seconds(1);
    let demanded2 = session.request_resume("env-res-custom", now).await.unwrap();
    let op_id2 = demanded2.resume.as_ref().unwrap().operation_id.clone();
    let rejected2 = session
        .reject_local_resume(&assign2, &op_id2, now)
        .await
        .unwrap();
    assert_eq!(
        rejected2.resume.as_ref().unwrap().retry_after_unix_seconds,
        now + 1
    );

    // Orchestrator takeover guard: detached active_obligation env with ResumeIntent
    // must NOT be hijacked by `resume_pending()`.
    seed_paused_shared_env_spec(
        &session,
        make_spec("env-orch-owned", "tenant-a", 500, 64),
        "node-res",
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
    .unwrap();
    rpc.park_environment_unbound(
        "env-orch-owned",
        ParkUnboundRequest {
            pool_id: "pool-res".into(),
            source_node_id: "node-res".into(),
            source_node_session: "sess-res".into(),
            storage_alias: "shared-jfs".into(),
            checkpoint_digest: "sha256:orch-1".into(),
            manifest: "/shared/env-orch-owned/manifest.json".into(),
            park_reason: ParkReason::BootGap,
            active_obligation: true,
            epoch: session.epoch(),
        },
    )
    .await
    .unwrap();
    // Simulate wake intent queued by select-and-grant NoCapacity
    let woken = session.request_resume("env-orch-owned", now).await.unwrap();
    assert!(woken.detached_storage.as_ref().unwrap().active_obligation);
    assert!(woken.resume.is_some());
    assert_eq!(
        rpc.resume_pending().await.unwrap(),
        0,
        "resume_pending must not hijack orchestrator-managed detached active_obligation env"
    );
}

/// Test 8: `GET /v2/elasticity/snapshot` exposes `pool.environments` (and `pool.active_migrations`)
/// aligned with W2 `elastic_orchestrator.py::_extract_candidates_by_node` while keeping full
/// backward compatibility with W3 `scaling-controller` (`json.Unmarshal`), and preserves exact
/// 64-hex `checkpoint_digest` + 64-hex `source_retired_proof` end-to-end.
#[tokio::test]
async fn snapshot_pool_environments_and_exact_64hex_digest_contract() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();

    register_active_node(
        &session,
        "node-1",
        "pool-w2",
        "aaaaaaaa-1111-1111-1111-111111111111",
        "sess-1",
        4000,
        512,
    )
    .await;
    register_active_node(
        &session,
        "node-2",
        "pool-w2",
        "bbbbbbbb-2222-2222-2222-222222222222",
        "sess-2",
        4000,
        512,
    )
    .await;

    // Seed one live running env (migratable candidate) and one paused shared env (for park-unbound).
    let run_assign =
        seed_running_env_spec(&session, make_spec("env-live", "tenant-w2", 500, 64), "node-1")
            .await;
    seed_paused_shared_env_spec(
        &session,
        make_spec("env-park", "tenant-w2", 500, 64),
        "node-1",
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
    .unwrap();
    let addr = spawn_http(rpc.clone()).await;

    // 1) Snapshot exposes `pool.environments` with all W2 `_extract_candidates_by_node` fields
    let (st, snap_json) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/snapshot?cluster=c1",
        None,
    )
    .await;
    assert_eq!(st, 200);
    let pool = snap_json["pools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["pool_id"] == "pool-w2")
        .expect("pool-w2 missing");
    let envs = pool["environments"]
        .as_array()
        .expect("pool.environments must be present");
    let live_env = envs
        .iter()
        .find(|e| e["environment_id"] == "env-live")
        .expect("env-live missing in pool.environments");
    assert_eq!(live_env["tenant_id"], "tenant-w2");
    assert_eq!(live_env["node_id"], "node-1");
    assert_eq!(live_env["node_session"], "sess-1");
    assert_eq!(live_env["generation"], run_assign.generation);
    assert_eq!(live_env["state"], "running");
    assert_eq!(live_env["held"]["cpu_milli"], 500);
    assert_eq!(live_env["held"]["memory_bytes"], 64 * MIB);
    assert_eq!(live_env["held_resources"]["cpu_milli"], 500);
    assert_eq!(live_env["held_resources"]["memory_bytes"], 64 * MIB);
    assert_eq!(live_env["migratable"], true);
    assert_eq!(live_env["detached"], false);
    println!("SAMPLE_POOL_ENVIRONMENT={live_env}");

    // 2) Exact 64-hex checkpoint_digest passed to park-unbound is preserved verbatim in select-and-grant
    let exact_hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let (s_park, _) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/environments/env-park/park-unbound",
        Some(json!({
            "pool_id": "pool-w2",
            "source_node_id": "node-1",
            "source_node_session": "sess-1",
            "storage_alias": "shared-jfs",
            "checkpoint_digest": exact_hex,
            "manifest": "/shared/env-park/manifest.json",
            "park_reason": "boot_gap",
            "active_obligation": true,
            "epoch": session.epoch()
        })),
    )
    .await;
    assert_eq!(s_park, 200);

    let (s_sel, b_sel) = http_call(
        addr,
        Method::POST,
        "/v2/elasticity/migrations/op-w2-hex/select-and-grant",
        Some(json!({
            "environment_id": "env-park",
            "pool_id": "pool-w2",
            "preferred_nodes": ["node-2"],
            "excluded_nodes": ["node-1"],
            "attempt": 1,
            "ttl_seconds": 180,
            "epoch": session.epoch(),
            "bridge_parking": true,
            "restore_peak": {"cpu_milli": 0, "memory_bytes": 16 * MIB}
        })),
    )
    .await;
    assert_eq!(s_sel, 200, "select-and-grant failed: {b_sel}");
    assert_eq!(b_sel["grant"]["checkpoint_digest"], exact_hex);
    let proof = b_sel["grant"]["source_retired_proof"].as_str().unwrap();
    assert!(is_sha256_hex(proof));
    assert_eq!(
        proof,
        normalize_sha256_hex("detached:/shared/env-park/manifest.json")
    );

    // 3) Snapshot now reflects `env-park` as detached (`node_id == ""`, `migratable == false`)
    //    AND exposes the non-terminal migration in `pool.active_migrations` for W2 crash recovery!
    let (st2, snap2) = http_call(
        addr,
        Method::GET,
        "/v2/elasticity/snapshot?cluster=c1",
        None,
    )
    .await;
    assert_eq!(st2, 200);
    let pool2 = snap2["pools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["pool_id"] == "pool-w2")
        .unwrap();
    let parked_env = pool2["environments"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["environment_id"] == "env-park")
        .unwrap();
    assert_eq!(parked_env["node_id"], "");
    assert_eq!(parked_env["migratable"], false);
    assert_eq!(parked_env["detached"], true);
    assert_eq!(parked_env["active_obligation"], true);
    assert_eq!(parked_env["park_reason"], "boot_gap");
    assert!(pool2["active_migrations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["op_id"] == "op-w2-hex"));
}
