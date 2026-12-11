use super::*;
use adx_coordinator::storage::{BusinessCounters, RedisStore};

const COUNTER_TIMEOUT: Duration = Duration::from_secs(5);

// These are state/convergence tests, with synchronous AOF enabled. Allow fsync
// on a shared CI filesystem without turning its latency into a storage failure.
async fn counter_store(rig: &common::Redis) -> RedisStore {
    RedisStore::connect(&rig.url, "test", COUNTER_TIMEOUT)
        .await
        .unwrap()
}

async fn counter_seed_connection(rig: &common::Redis) -> redis::aio::MultiplexedConnection {
    // The 1000-object seed transactions also fsync. Use the store's bounded
    // budget instead of the driver's 500 ms default for these durable writes.
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let config = redis::AsyncConnectionConfig::new().set_response_timeout(Some(COUNTER_TIMEOUT));
    client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .unwrap()
}

async fn business_fields(rig: &common::Redis) -> Vec<String> {
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    redis::cmd("HKEYS")
        .arg("adx:{test}:control:v1:business")
        .query_async(&mut connection)
        .await
        .unwrap()
}

async fn create(
    session: &adx_coordinator::storage::Session,
    id: &str,
    generation: u64,
) -> EnvironmentRecord {
    let assignment = Assignment {
        environment_id: id.into(),
        node_id: "node".into(),
        shard_id: 0,
        generation,
        devices: vec![],
    };
    session.reserve(spec(id), assignment.clone()).await.unwrap();
    let record = running(spec(id), assignment);
    session.commit(record.clone()).await.unwrap();
    record
}

fn deletion(mut record: EnvironmentRecord) -> EnvironmentRecord {
    record.state = EnvironmentState::Deleted;
    record.resources_held = false;
    record.runtime.ip = None;
    record.revision += 1;
    record
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn retired_counter_storage_is_bounded_by_live_objects_and_fixed_buckets() {
    let rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    for index in 0..512 {
        let record = create(&session, &format!("churn-{index}"), index + 1).await;
        session.commit(deletion(record)).await.unwrap();
    }
    assert!(session.snapshot().await.unwrap().environments.is_empty());
    assert_eq!(
        session.business_counters().await.unwrap().creations,
        [512, 0, 0]
    );
    let fields = business_fields(&rig).await;
    assert!(
        fields.len() <= 64,
        "historical counters grew to {} fields",
        fields.len()
    );
    assert!(fields.iter().all(|field| field.starts_with("retired:")));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn concurrent_retirement_and_delete_replay_preserve_counts_across_redis_restart() {
    let mut rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    let mut records = Vec::new();
    for index in 0..96 {
        records.push(create(&session, &format!("parallel-{index}"), index + 1).await);
    }
    for chunk in records.chunks(16) {
        let jobs = chunk.iter().map(|record| {
            let session = session.clone();
            let deleted = deletion(record.clone());
            async move {
                session.commit(deleted.clone()).await.unwrap();
                session.commit(deleted).await.unwrap();
            }
        });
        futures_util::future::join_all(jobs).await;
    }
    let expected = session.business_counters().await.unwrap();
    assert_eq!(expected.creations, [96, 0, 0]);
    assert!(business_fields(&rig).await.len() <= 64);
    rig.crash();
    rig.start().await;
    let restarted = counter_store(&rig).await.begin(1).await.unwrap();
    assert_eq!(restarted.business_counters().await.unwrap(), expected);
    assert!(restarted.snapshot().await.unwrap().environments.is_empty());
    assert!(business_fields(&rig).await.len() <= 64);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn node_retirement_facts_survive_restart_and_merge_once_per_generation() {
    let mut rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    let deleted = deletion(create(&session, "reused", 1).await);
    session
        .commit_releasing(deleted.clone(), "boot", &[])
        .await
        .unwrap();
    session
        .commit_releasing(deleted.clone(), "boot", &[])
        .await
        .unwrap();
    let next = create(&session, "reused", 2).await;
    assert!(session
        .commit_releasing(deleted, "boot", &[])
        .await
        .is_err());
    session
        .commit_releasing(deletion(next), "boot", &[])
        .await
        .unwrap();
    let pending = business_fields(&rig).await;
    assert_eq!(pending.len(), 2);
    assert!(pending
        .iter()
        .all(|field| field.starts_with("retired-pending:")));
    let expected = session.business_counters().await.unwrap();
    assert_eq!(expected.creations, [2, 0, 0]);

    rig.crash();
    rig.start().await;
    let restarted = counter_store(&rig).await.begin(1).await.unwrap();
    assert_eq!(restarted.business_counters().await.unwrap(), expected);
    assert!(session.compact_pending_retirement(0).await.is_err());
    let mut cursor = 0;
    loop {
        (cursor, _) = restarted.compact_pending_retirement(cursor).await.unwrap();
        if cursor == 0 {
            break;
        }
    }
    assert_eq!(restarted.business_counters().await.unwrap(), expected);
    assert!(restarted.snapshot().await.unwrap().environments.is_empty());
    assert!(business_fields(&rig)
        .await
        .iter()
        .all(|field| field.starts_with("retired:")));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn lifecycle_cache_cas_mismatch_reloads_exact_counter_bytes() {
    let rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    let record = create(&session, "changed-counter", 1).await;
    let raw_counters = BusinessCounters {
        creations: [5, 0, 0],
        ..Default::default()
    };
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1:business")
        .arg("environment:changed-counter")
        .arg(serde_json::to_string(&raw_counters).unwrap())
        .query_async::<()>(&mut connection)
        .await
        .unwrap();

    let deleted = deletion(record);
    session
        .commit_releasing(deleted.clone(), "boot", &[])
        .await
        .unwrap();
    session
        .commit_releasing(deleted, "boot", &[])
        .await
        .unwrap();
    assert_eq!(
        session.business_counters().await.unwrap().creations,
        [5, 0, 0]
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn recreated_name_counts_each_generation_once_and_fences_old_deletion() {
    let rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    let mut previous: Option<EnvironmentRecord> = None;
    for generation in 1..=32 {
        let record = create(&session, "reused", generation).await;
        if let Some(old) = previous.as_ref() {
            assert!(session.commit(old.clone()).await.is_err());
        }
        let deleted = deletion(record);
        session.commit(deleted.clone()).await.unwrap();
        session.commit(deleted.clone()).await.unwrap();
        previous = Some(deleted);
        assert_eq!(
            session.business_counters().await.unwrap().creations,
            [generation, 0, 0]
        );
        assert!(business_fields(&rig)
            .await
            .iter()
            .all(|field| field.starts_with("retired:")));
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn startup_compacts_orphaned_history_without_losing_live_or_node_facts() {
    let rig = common::Redis::new().await;
    let store = counter_store(&rig).await;
    let session = store.begin(1).await.unwrap();
    register(&session, "node").await;
    create(&session, "live", 1).await;
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    for index in 0..192 {
        let (field, value) = if index % 2 == 0 {
            (
                format!("environment:old-{index}"),
                BusinessCounters {
                    creations: [1, 2, 3],
                    ..Default::default()
                },
            )
        } else {
            (
                format!("node:old-{index}"),
                BusinessCounters {
                    worker_incidents: 1,
                    ..Default::default()
                },
            )
        };
        redis::cmd("HSET")
            .arg("adx:{test}:control:v1:business")
            .arg(field)
            .arg(serde_json::to_string(&value).unwrap())
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
    }
    let expected = session.business_counters().await.unwrap();
    let restarted = store.begin(1).await.unwrap();
    assert_eq!(restarted.business_counters().await.unwrap(), expected);
    assert_eq!(expected.creations, [97, 192, 288]);
    assert_eq!(expected.worker_incidents, 96);
    assert_eq!(
        restarted.get("live").await.unwrap().result.unwrap().state,
        EnvironmentState::Running,
        "startup compaction must retain the live lifecycle record"
    );
    let fields = business_fields(&rig).await;
    assert!(fields.len() <= 65);
    assert_eq!(
        fields
            .iter()
            .filter(|field| field.starts_with("environment:"))
            .count(),
        1
    );
    assert!(fields
        .iter()
        .all(|field| field == "environment:live" || field.starts_with("retired:")));
    let again = store.begin(1).await.unwrap();
    assert_eq!(again.business_counters().await.unwrap(), expected);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn node_incident_replay_uses_bounded_retired_buckets() {
    let rig = common::Redis::new().await;
    let store = counter_store(&rig).await;
    let session = store.begin(1).await.unwrap();
    for index in 0..96 {
        let id = format!("node-{index}");
        session
            .register_session(
                node(&id),
                "node:9000".into(),
                "node:9001".into(),
                Some(adx_coordinator::storage::NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        session.invalidate_node(&id, "boot").await.unwrap();
        session.invalidate_node(&id, "boot").await.unwrap();
    }
    assert_eq!(
        session.business_counters().await.unwrap().worker_incidents,
        96
    );
    assert!(business_fields(&rig).await.len() <= 64);
    assert!(business_fields(&rig)
        .await
        .iter()
        .all(|field| field.starts_with("retired:")));
    assert_eq!(
        store
            .begin(1)
            .await
            .unwrap()
            .business_counters()
            .await
            .unwrap()
            .worker_incidents,
        96
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn retirement_keeps_u64_precision_and_overflow_leaves_lifecycle_unchanged() {
    let rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    let first = create(&session, "large-count", 1).await;
    session.commit(deletion(first)).await.unwrap();
    let fields = business_fields(&rig).await;
    assert_eq!(fields.len(), 1);
    let mut connection = redis::Client::open(rig.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let seeded = BusinessCounters {
        creations: [u64::MAX - 1, 0, 0],
        ..Default::default()
    };
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1:business")
        .arg(&fields[0])
        .arg(serde_json::to_string(&seeded).unwrap())
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let second = create(&session, "large-count", 2).await;
    session.commit(deletion(second)).await.unwrap();
    assert_eq!(
        session.business_counters().await.unwrap().creations,
        [u64::MAX, 0, 0]
    );
    let third = create(&session, "large-count", 3).await;
    assert_eq!(
        session.commit(deletion(third.clone())).await,
        Err(Error::Conflict)
    );
    assert_eq!(
        session.get("large-count").await.unwrap().result,
        Some(third)
    );
    let raw: String = redis::cmd("HGET")
        .arg("adx:{test}:control:v1:business")
        .arg(&fields[0])
        .query_async(&mut connection)
        .await
        .unwrap();
    let retained: BusinessCounters = serde_json::from_str(&raw).unwrap();
    assert_eq!(retained.creations, [u64::MAX, 0, 0]);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn corrupt_history_does_not_block_startup_or_discard_repairable_facts() {
    let rig = common::Redis::new().await;
    let store = counter_store(&rig).await;
    let session = store.begin(1).await.unwrap();
    register(&session, "node").await;
    create(&session, "live", 1).await;
    super::observability::business_header(
        &rig,
        Some(|header| header["observability"]["started_at_unix_millis"] = 0.into()),
    )
    .await;
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let historical = BusinessCounters {
        creations: [2, 0, 0],
        ..Default::default()
    };
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1:business")
        .arg("environment:corrupt")
        .arg("invalid historical record")
        .arg("environment:healthy")
        .arg(serde_json::to_string(&historical).unwrap())
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let recovered = store.begin(1).await.unwrap();
    assert_eq!(
        recovered.get("live").await.unwrap().result.unwrap().state,
        EnvironmentState::Running
    );
    assert!(recovered.business_counters().await.is_err());
    assert_eq!(
        super::observability::business_header(&rig, None).await["observability"]
            ["started_at_unix_millis"],
        0
    );
    let fields = business_fields(&rig).await;
    assert!(fields.iter().any(|field| field == "environment:corrupt"));
    assert!(!fields.iter().any(|field| field == "environment:healthy"));
    let rpc = adx_coordinator::rpc::CoordinatorRpc::new(
        recovered.clone(),
        Placement::Pack,
        adx_protocol::auth::Peers::network(),
        adx_transport::rpc::RpcClient::network(adx_protocol::auth::Principal::Coordinator),
        std::time::Duration::from_secs(2),
    )
    .await
    .expect("observation corruption must not block RPC service startup");
    assert!(matches!(rpc.metrics().await, Err(Error::Unavailable(_))));
    // A bad observability field must not prevent new lifecycle commits.
    create(&recovered, "after-recovery", 2).await;
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1:business")
        .arg("environment:corrupt")
        .arg(serde_json::to_string(&historical).unwrap())
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let mut refreshed = None;
    for _ in 0..40 {
        if let Ok(metrics) = rpc.metrics().await {
            refreshed = Some(metrics);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let metrics = refreshed.expect("statistics did not refresh after history repair");
    assert!(metrics.contains("adx_observability_history_known 1\n"));
    assert!(metrics.contains("adx_environment_owned_creation_results_total{outcome=\"success\"} 6"));
    let repaired = store.begin(1).await.unwrap();
    assert_eq!(
        repaired.business_counters().await.unwrap().creations,
        [6, 0, 0]
    );
    assert!(!business_fields(&rig)
        .await
        .iter()
        .any(|field| field == "environment:corrupt"));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn configured_operation_budget_outlives_driver_default_and_remains_bounded() {
    let rig = common::Redis::new().await;
    let client = redis::Client::open(rig.url.as_str()).unwrap();
    let control_config = redis::AsyncConnectionConfig::new()
        .set_response_timeout(Some(std::time::Duration::from_secs(3)));
    let mut control = client
        .get_multiplexed_async_connection_with_config(&control_config)
        .await
        .unwrap();
    let long = RedisStore::connect(&rig.url, "test", std::time::Duration::from_secs(3))
        .await
        .unwrap();
    let session = long.begin(1).await.unwrap();
    register(&session, "node").await;
    // Keep the short budget below the pause while allowing shared CI AOF latency.
    let short = RedisStore::connect(&rig.url, "test", std::time::Duration::from_millis(500))
        .await
        .unwrap();
    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(800)
        .arg("ALL")
        .query_async::<()>(&mut control)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    assert!(
        session.snapshot().await.is_ok(),
        "configured budget was truncated by the driver's default"
    );
    assert!(started.elapsed() >= std::time::Duration::from_millis(600));
    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(1500)
        .arg("ALL")
        .query_async::<()>(&mut control)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    assert!(matches!(short.begin(1).await, Err(Error::Unavailable(_))));
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    // Wait for Redis to resume before testing replacement of the timed-out connection.
    let pong = redis::cmd("PING")
        .query_async::<String>(&mut control)
        .await
        .expect("Redis did not resume after CLIENT PAUSE");
    assert_eq!(pong, "PONG");
    short
        .begin(1)
        .await
        .expect("Redis connection did not recover");
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn rpc_startup_keeps_epoch_fencing_fatal() {
    let rig = common::Redis::new().await;
    let store = counter_store(&rig).await;
    let stale = store.begin(1).await.unwrap();
    store.begin(1).await.unwrap();
    let result = adx_coordinator::rpc::CoordinatorRpc::new(
        stale,
        Placement::Pack,
        adx_protocol::auth::Peers::network(),
        adx_transport::rpc::RpcClient::network(adx_protocol::auth::Principal::Coordinator),
        std::time::Duration::from_secs(2),
    )
    .await;
    assert!(matches!(result, Err(Error::Conflict)));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn summary_reads_are_fixed_and_reconciliation_repairs_missed_notifications() {
    let mut rig = common::Redis::new().await;
    let store = counter_store(&rig).await;
    let session = store.begin(1).await.unwrap();
    register(&session, "node").await;
    let record = create(&session, "live", 1).await;
    let mut connection = counter_seed_connection(&rig).await;
    // Inject 100k durable active facts, simulating a recovered large journal.
    let value = serde_json::to_string(&BusinessCounters {
        creations: [1, 0, 0],
        ..Default::default()
    })
    .unwrap();
    let template = serde_json::to_value(session.get("live").await.unwrap()).unwrap();
    let populate = std::time::Instant::now();
    for chunk in 0..100 {
        let mut pipe = redis::pipe();
        pipe.atomic();
        for i in chunk * 1000..(chunk + 1) * 1000 {
            let id = format!("scale-{i}");
            let mut environment = template.clone();
            environment["spec"]["id"] = id.clone().into();
            environment["assignment"]["environment_id"] = id.clone().into();
            environment["result"]["spec"]["id"] = id.clone().into();
            environment["result"]["assignment"]["environment_id"] = id.clone().into();
            environment["result"]["runtime"]["id"] = adx_core::runtime_id(&id, 1).into();
            if !environment["volume_execution"].is_null() {
                environment["volume_execution"]["runtime_id"] = adx_core::runtime_id(&id, 1).into();
            }
            pipe.cmd("HSET")
                .arg("adx:{test}:control:v1")
                .arg(format!("environment:{id}"))
                .arg(environment.to_string())
                .ignore();
            pipe.cmd("HSET")
                .arg("adx:{test}:control:v1:business")
                .arg(format!("environment:scale-{i}"))
                .arg(&value)
                .ignore();
        }
        pipe.query_async::<()>(&mut connection).await.unwrap();
    }
    eprintln!(
        "counter_summary redis_populate_100k_ms={}",
        populate.elapsed().as_millis()
    );
    let start = std::time::Instant::now();
    let expected = session.reconcile_business_counters().await.unwrap();
    eprintln!(
        "counter_summary reconcile_100k_ms={}",
        start.elapsed().as_millis()
    );
    assert_eq!(expected.creations, [100001, 0, 0]);
    redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let start = std::time::Instant::now();
    for _ in 0..16 {
        assert_eq!(session.business_counters().await.unwrap(), expected);
    }
    eprintln!(
        "counter_summary summary_16_reads_us={}",
        start.elapsed().as_micros()
    );
    let stats: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(!stats.contains("cmdstat_hvals:"));
    assert!(!stats.contains("cmdstat_hscan:"));
    assert!(stats.contains("cmdstat_hgetall:calls=16,"));
    eprintln!("counter_summary summary_read_stats={stats}");
    // Duplicate commits, pending retirement and folding cannot change totals.
    session.commit(record.clone()).await.unwrap();
    session
        .commit_releasing(deletion(record), "boot", &[])
        .await
        .unwrap();
    redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let (_, pending) = session.compact_pending_retirement(0).await.unwrap();
    assert_eq!(pending, 1);
    assert_eq!(session.business_counters().await.unwrap(), expected);
    // Corrupt only the summary: explicit authoritative reconciliation repairs it
    // without depending on any broadcast subscriber or notification history.
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1:business:summary")
        .arg("0")
        .arg("0")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        session.reconcile_business_counters().await.unwrap(),
        expected
    );
    drop(connection);
    rig.crash();
    rig.start().await;
    let restarted = counter_store(&rig).await.begin(1).await.unwrap();
    assert_eq!(restarted.business_counters().await.unwrap(), expected);
    assert_eq!(
        restarted.snapshot().await.unwrap().environments.len(),
        100000
    );
    assert_eq!(
        restarted.reconcile_business_counters().await.unwrap(),
        expected
    );
}

// Kept identical in the base/head comparison checkout.
#[tokio::test]
#[ignore = "requires dedicated real Redis; cumulative counter read benchmark"]
async fn measure_counter_summary_and_pending_index_read_volume() {
    let rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    let mut connection = counter_seed_connection(&rig).await;
    let value = serde_json::to_string(&BusinessCounters {
        creations: [1, 0, 0],
        ..Default::default()
    })
    .unwrap();
    for chunk in 0..100 {
        let mut pipe = redis::pipe();
        pipe.atomic();
        for i in chunk * 1000..(chunk + 1) * 1000 {
            pipe.cmd("HSET")
                .arg("adx:{test}:control:v1:business")
                .arg(format!("environment:read-{i}"))
                .arg(&value)
                .ignore();
        }
        pipe.query_async::<()>(&mut connection).await.unwrap();
    }
    assert_eq!(
        session.business_counters().await.unwrap().creations,
        [100000, 0, 0]
    );
    redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let mut times = Vec::new();
    for _ in 0..8 {
        let start = std::time::Instant::now();
        assert_eq!(
            session.business_counters().await.unwrap().creations,
            [100000, 0, 0]
        );
        times.push(start.elapsed().as_micros());
    }
    times.sort();
    let stats: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut connection)
        .await
        .unwrap();
    eprintln!(
        "counter_reads redis_reads=8 records=100000 read_p50_us={} read_p95_us={} stats={stats}",
        times[3], times[6]
    );
    redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let mut cursor = 0;
    let mut pages = 0;
    let mut entries = 0;
    loop {
        let (next, count) = session.compact_pending_retirement(cursor).await.unwrap();
        cursor = next;
        pages += 1;
        entries += count;
        if cursor == 0 {
            break;
        }
    }
    assert_eq!(entries, 0);
    let stats: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut connection)
        .await
        .unwrap();
    eprintln!("counter_reads pending_empty_active=100000 pages={pages} returned_entries={entries} elapsed_us={} stats={stats}",start.elapsed().as_micros());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn reconciliation_progresses_while_lifecycle_commits_continue() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let rig = common::Redis::new().await;
    let session = counter_store(&rig).await.begin(1).await.unwrap();
    register(&session, "node").await;
    let mut live = create(&session, "live", 1).await;
    let mut admin = counter_seed_connection(&rig).await;
    let business = "adx:{test}:control:v1:business";
    let value = serde_json::to_string(&BusinessCounters {
        creations: [1, 0, 0],
        ..Default::default()
    })
    .unwrap();
    for chunk in 0..100 {
        let mut pipe = redis::pipe();
        pipe.atomic();
        for i in chunk * 1000..(chunk + 1) * 1000 {
            pipe.cmd("HSET")
                .arg(business)
                .arg(format!("environment:scale-{i}"))
                .arg(&value)
                .ignore();
        }
        pipe.query_async::<()>(&mut admin).await.unwrap();
    }
    assert_eq!(
        session
            .reconcile_business_counters()
            .await
            .unwrap()
            .creations[0],
        100001
    );
    redis::cmd("HSET")
        .arg(format!("{business}:summary"))
        .arg("0")
        .arg("0")
        .query_async::<()>(&mut admin)
        .await
        .unwrap();
    redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async::<()>(&mut admin)
        .await
        .unwrap();
    let running = Arc::new(AtomicBool::new(true));
    let flag = running.clone();
    let writer = session.clone();
    let commits = tokio::spawn(async move {
        let mut clock = tokio::time::interval(Duration::from_millis(20));
        clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut writes = 0;
        let mut creations = 0;
        let mut latencies = Vec::new();
        while flag.load(Ordering::Relaxed) {
            clock.tick().await;
            live.revision += 1;
            let started = std::time::Instant::now();
            writer.commit(live.clone()).await.unwrap();
            latencies.push(started.elapsed().as_micros());
            writes += 1;
            if writes % 8 == 0 {
                creations += 1;
                let record = create(&writer, &format!("churn-{creations}"), creations + 1).await;
                // A replay and retirement are not another creation.
                writer.commit(record.clone()).await.unwrap();
                writer
                    .commit_releasing(deletion(record), "boot", &[])
                    .await
                    .unwrap();
                writer.compact_pending_retirement(0).await.unwrap();
            }
        }
        latencies.sort_unstable();
        let p95 = latencies[(latencies.len() * 95).div_ceil(100) - 1];
        let p50 = latencies[latencies.len() / 2];
        (writes, creations, p50, p95)
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let start = std::time::Instant::now();
    let repaired = session.reconcile_business_counters().await;
    let elapsed_ms = start.elapsed().as_millis();
    running.store(false, Ordering::Relaxed);
    let (writes, creations, commit_p50_us, commit_p95_us) = commits.await.unwrap();
    let stats: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut admin)
        .await
        .unwrap();
    let scan_stats = stats
        .lines()
        .find(|line| line.starts_with("cmdstat_hscan:"))
        .unwrap();
    let scans: usize = scan_stats
        .split("calls=")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    eprintln!("counter_reconciliation elapsed_ms={elapsed_ms} commits={writes} creations={creations} scans={scans} commit_p50_us={commit_p50_us} commit_p95_us={commit_p95_us} result={repaired:?}");
    assert!(writes > 0);
    repaired.unwrap();
    // A fixed number of passes, not up to 32 rescans of 100k facts.
    assert!(scans <= 600, "{scan_stats}");
    let current = session.business_counters().await.unwrap();
    assert_eq!(current.creations[0], 100001 + creations);
    let authoritative = session.reconcile_business_counters().await.unwrap();
    assert_eq!(current, authoritative);
    assert_eq!(session.compact_pending_retirement(0).await.unwrap().1, 0);
}
