use super::*;
use crate::rpc::node_failure_tests::redis_proxy::Proxy;
use pb::coordinator_service_server::CoordinatorService;

const HOLDS: &str = "adx:{test}:control:v1:input-holds";

async fn seed_holds(c: &mut MultiplexedConnection, node: &str, n: usize) {
    let mut put = redis::cmd("HSET");
    put.arg(HOLDS);
    for i in 0..n {
        let id = format!("e-{i}");
        let assignment = adx_core::Assignment {
            environment_id: id.clone(),
            node_id: node.into(),
            generation: 1,
            shard_id: 0,
            devices: vec![],
        };
        let hold = serde_json::json!({"assignment":assignment,"artifacts":[artifact(&id)]});
        put.arg(format!("{node}:{id}:1")).arg(hold.to_string());
    }
    assert_eq!(put.query_async::<usize>(c).await.unwrap(), n);
}

async fn referenced(session: &Session, id: &str) -> bool {
    session
        .artifact_reference_status(&artifact(id), None)
        .await
        .unwrap()
        .referenced
}

async fn seed_live_artifacts(session: &Session, n: usize) {
    for i in 0..n {
        let id = format!("a-{i:03}");
        publish_snapshot(session, &id).await;
        seed_artifact(session, &artifact(&id)).await;
    }
}

async fn prepare_last_hold(
    session: &Session,
    service: &CoordinatorRpc,
    live: usize,
    sequence: u64,
) {
    seed_live_artifacts(session, live).await;
    shared_owner(session, "z-held").await;
    session.invalidate_node("node", "boot").await.unwrap();
    let stored = session.get("z-held").await.unwrap();
    drop_shared_owner(session, stored.result.unwrap()).await;
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 0);
    assert!(referenced(session, "z-held").await);
    register(session, "new", sequence).await;
}
async fn hold_proxy() -> (
    cancellation_test_redis::Redis,
    Proxy,
    Session,
    MultiplexedConnection,
) {
    let redis = cancellation_test_redis::Redis::new().await;
    let proxy = Proxy::new(&redis.url).await;
    let store = crate::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(10))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let c = connection(&redis).await;
    register(&session, "boot", 1).await;
    (redis, proxy, session, c)
}

fn heartbeat(boot: &str, sequence: u64) -> Request<pb::RegisterNodeRequest> {
    let mut report = report("node");
    report.session_id = boot.into();
    report.heartbeat_sequence = sequence;
    let mut req = tonic::Request::new(report);
    req.metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    req.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(b"node"),
    );
    req
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_priority_release_of_last_execution_hold() {
    let (_redis, session) = fixture().await;
    let (service, removed) = gc_service(&session).await;
    prepare_last_hold(&session, &service, 40, 1).await;
    session
        .release_execution_holds("node", "new")
        .await
        .unwrap();
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 1);
    assert_eq!(removed.count(), 1);
    assert!(!session
        .shared_artifacts()
        .await
        .unwrap()
        .contains(&artifact("z-held")));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_unknown_hold_release_requeues_after_inventory_recovery() {
    let (_redis, proxy, session, mut c) = hold_proxy().await;
    let (service, _) = gc_service(&session).await;
    prepare_last_hold(&session, &service, 96, 1).await;
    proxy.hold_matching_response(b"cjson.decode(value).assignment.node_id");
    let task = tokio::spawn({
        let session = session.clone();
        async move { session.release_execution_holds("node", "new").await }
    });
    tokio::time::timeout(Duration::from_secs(5), proxy.gate.reached.notified())
        .await
        .unwrap();
    let n: usize = redis::cmd("HLEN")
        .arg(HOLDS)
        .query_async(&mut c)
        .await
        .unwrap();
    task.abort();
    let _ = task.await;
    proxy.release();
    assert_eq!(n, 0);
    assert!(!session.inspection_ready().await);
    drop(service.0.recovered_state().await.unwrap());
    assert!(!referenced(&session, "z-held").await);
    assert_eq!(service.collect_artifact_batch(false).await.unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_handover_finishes_interrupted_hold_release() {
    let (redis, session) = fixture().await;
    let (service, removed) = gc_service(&session).await;
    prepare_last_hold(&session, &service, 0, 2).await;
    // Model a primary dying after the routable registration commit, before hold removal.
    drop(service);
    drop(session);
    let next = redis.store().await.begin(1).await.unwrap();
    let rpc = with_reclaimer(&next, removed).await;
    let mut completed = 0;
    for seq in 2..=12 {
        rpc.register_node(heartbeat("new", seq)).await.unwrap();
        completed += rpc.collect_shared_artifacts().await.unwrap();
    }
    assert!(!referenced(&next, "z-held").await);
    assert_eq!(completed, 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_followup_heartbeat_without_holds_skips_inventory_lock() {
    let (_redis, session) = fixture().await;
    let svc = rpc(&session).await;
    register_live(&svc).await;
    let _guard = session.lock_inventory_for_test().await;
    tokio::time::timeout(
        Duration::from_secs(1),
        svc.register_node(heartbeat("boot", 2)),
    )
    .await
    .expect("healthy heartbeat waited for the inventory")
    .unwrap();
    assert_eq!(svc.0.state.lock().await.live["node"].sequence, 2);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_followup_hold_release_survives_cancellation_outside_state() {
    let (_redis, proxy, session, mut c) = hold_proxy().await;

    seed_holds(&mut c, "node", 1).await;
    let svc = rpc(&session).await;
    register_live(&svc).await;
    {
        let mut state = svc.0.state.lock().await;
        let report = &mut state.live.get_mut("node").unwrap().report;
        report.reconciling = true;
        report.accepting_allocations = false;
    }
    let req = heartbeat("boot", 2);
    proxy.hold_matching_response(b"cjson.decode(value).assignment.node_id");
    let task = tokio::spawn({
        let svc = svc.clone();
        async move { svc.register_node(req).await }
    });
    let reached = tokio::time::timeout(Duration::from_secs(5), proxy.gate.reached.notified())
        .await
        .is_ok();

    let blocked = tokio::time::timeout(Duration::from_millis(150), svc.0.state.lock())
        .await
        .is_err();

    task.abort();
    let _ = task.await;
    proxy.release();
    assert!(reached);
    assert!(!blocked);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            assert!(
                session.inspection_ready().await,
                "cancelled heartbeat forced recovery"
            );
            if !referenced(&session, "e-0").await {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_holds_page_only_touches_reconciled_node() {
    let (redis, session) = fixture().await;
    let mut c = connection(&redis).await;

    seed_holds(&mut c, "node", 129).await;
    seed_holds(&mut c, "other", 1).await;
    session.refresh_inspection_inventory().await.unwrap();
    assert!(session.has_execution_holds("node"));
    redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async::<String>(&mut c)
        .await
        .unwrap();
    assert!(session
        .release_execution_hold_page("node", "boot")
        .await
        .unwrap());
    assert_eq!(
        redis::cmd("HLEN")
            .arg(HOLDS)
            .query_async::<usize>(&mut c)
            .await
            .unwrap(),
        2
    );
    assert!(session.has_execution_holds("node"));
    assert!(!session
        .release_execution_hold_page("node", "boot")
        .await
        .unwrap());
    assert!(!session.has_execution_holds("node"));
    assert!(session.has_execution_holds("other"));
    let stats: redis::InfoDict = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut c)
        .await
        .unwrap();
    assert!(stats.get::<String>("cmdstat_hgetall").is_none());
    let retained = session.execution_holds().await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].assignment.node_id, "other");
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_combined_overlapping_heartbeats_release_each_page_once() {
    let (_redis, proxy, session, mut c) = hold_proxy().await;
    seed_holds(&mut c, "node", 129).await;
    let svc = rpc(&session).await;
    register_live(&svc).await;
    let needle = b"redis.call('HDEL',KEYS[2],unpack(ARGV,5))";
    proxy.hold_matching_response(needle);
    let task = tokio::spawn({
        let svc = svc.clone();
        async move { svc.register_node(heartbeat("boot", 2)).await }
    });
    tokio::time::timeout(Duration::from_secs(3), proxy.gate.reached.notified())
        .await
        .unwrap();
    task.abort();
    let _ = task.await;
    let concurrent = tokio::time::timeout(Duration::from_secs(1), async {
        for seq in 3..=9 {
            svc.register_node(heartbeat("boot", seq)).await.unwrap();
        }
    })
    .await;
    proxy.release();
    concurrent.expect("a heartbeat queued behind an issued hold deletion");
    tokio::time::timeout(Duration::from_secs(3), async {
        while session.has_execution_holds("node") {
            svc.register_node(heartbeat("boot", 10)).await.unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let pages = proxy
        .gate
        .mutations
        .lock()
        .unwrap()
        .iter()
        .filter(|cmd| cmd[1].windows(needle.len()).any(|part| part == needle))
        .map(|cmd| cmd[9..].to_vec())
        .collect::<Vec<_>>();
    let lengths = pages.iter().map(Vec::len).collect::<Vec<_>>();
    let distinct = pages.iter().flatten().collect::<BTreeSet<_>>().len();
    println!("maintenance_combined_heartbeats pages={lengths:?} distinct={distinct}");
    assert_eq!(lengths, [128, 1]);
    assert_eq!(distinct, 129);
    assert!(session.inspection_ready().await);
    assert!(session.execution_holds().await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn snapshot_retirement_retries_blocked_history_without_redeleting_artifacts() -> Result<()> {
    use redis::AsyncCommands;
    let (redis, session) = fixture().await;
    let mut conn = connection(&redis).await;
    // seed_holds protects artifact e-0, even though the old snapshot is already Deleted.
    seed_holds(&mut conn, "node", 1).await;
    publish_snapshot(&session, "e-0").await;
    let mut old = session.delete_snapshot("e-0", "tenant").await?;
    old.deleted(old.revision)?;
    let raw = serde_json::to_string(&old).unwrap();
    conn.hset::<_, _, _, ()>("adx:{test}:control:v1:snapshots", &old.id, raw)
        .await
        .unwrap();

    let (worker, backend) = gc_service(&session).await;
    worker.collect_snapshots().await?;
    assert_eq!(session.get_snapshot(&old.id).await?, old);
    assert!(session.inspection_inventory().await?.0.is_empty());
    session.release_execution_holds("node", "boot").await?;
    worker.collect_snapshots().await?;
    assert_eq!(session.get_snapshot(&old.id).await, Err(Error::NotFound));
    worker.collect_snapshots().await?;
    assert_eq!(backend.count(), 0);
    Ok(())
}

async fn paused_expiry_claim_during_redis_wait(replace_session: bool) {
    let (_redis, proxy, session, mut direct) = hold_proxy().await;
    let mut record = shared_owner(&session, "expiry-claim").await;
    record.state = EnvironmentState::Paused;
    record.resources_held = false;
    record.runtime.ip = None;
    record.revision += 1;
    record.execution_artifacts.clear();
    record.checkpoint = Some(adx_core::RestorePoint {
        id: "expiring".into(),
        artifact: artifact("expiry-claim"),
        source_runtime_id: record.runtime.id.clone(),
        recovery_profile: Default::default(),
        expires_at_unix_seconds: Some(1),
        origin: None,
    });
    session.commit(record.clone()).await.unwrap();
    let svc = rpc(&session).await;
    register_live(&svc).await;
    let mut request = Request::new(pb::CommitEnvironmentRequest {
        record: Some(record.clone().try_into().unwrap()),
        node_session_id: "boot".into(),
        ..Default::default()
    });
    *request.metadata_mut() = heartbeat("boot", 2).metadata().clone();
    proxy.hold_matching_command(b"environment:expiry-claim");
    let reached = proxy.gate.reached.notified();
    tokio::pin!(reached);
    reached.as_mut().enable();
    let task = tokio::spawn({
        let svc = svc.clone();
        async move { svc.claim_pause_expiry(request).await }
    });
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap();
    if replace_session {
        let _: usize = redis::cmd("HSET")
            .arg("adx:{test}:control:v1")
            .arg("node-session:node")
            .arg("replacement")
            .query_async(&mut direct)
            .await
            .unwrap();
        proxy.release();
        assert!(
            task.await.unwrap().is_err(),
            "a replaced session claimed pause expiry"
        );
        assert!(session
            .get("expiry-claim")
            .await
            .unwrap()
            .expiring_checkpoint
            .is_none());
    } else {
        // The gate proves A is waiting on Redis. An unrelated consumer must
        // still acquire State while A is stopped, before its gate is released.
        let progress = tokio::time::timeout(Duration::from_millis(200), svc.0.state.lock())
            .await
            .map(|state| state.healthy());
        proxy.release();
        task.await.unwrap().unwrap();
        assert!(
            progress.unwrap().is_ok(),
            "pause expiry retained global State during Redis IO"
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn pause_expiry_redis_wait_does_not_hold_state() {
    paused_expiry_claim_during_redis_wait(false).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn pause_expiry_cas_rejects_a_replaced_node_session() {
    paused_expiry_claim_during_redis_wait(true).await;
}
