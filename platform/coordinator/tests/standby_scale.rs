//! Real Redis cost and takeover entry point for scale-plan task 11.
#[allow(dead_code)] // This target uses a subset of the shared Redis fixture helpers.
mod common;
#[path = "common/redis_proxy.rs"]
#[allow(dead_code)] // Cost measurement needs only the proxy's monitoring mode.
mod redis_proxy;
use adx_coordinator::{
    lease::CoordinatorLease,
    readiness::Readiness,
    standby::Standby,
    storage::{BusinessCounters, RedisStore, Session, StoredEnvironment},
    Coordinator, Node, Placement,
};
use adx_core::{Assignment, EnvironmentSpec, Resources};
use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

const KEY: &str = "adx:{test}:control:v1";

#[path = "support/standby_process.rs"]
mod process;

fn node_count(count: usize) -> usize {
    (count / 100).clamp(1, 1000)
}
fn node_id(index: usize) -> String {
    format!("node-{index:04}")
}

async fn seed(redis: &common::Redis, count: usize) -> RedisStore {
    let store = redis.store_with_timeout(Duration::from_secs(60)).await;
    let session = store.begin(1).await.unwrap();
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"scale-000000", "tenant_id":"tenant", "image":"image", "runtime_class":"runc",
        "resources":{"cpu_millis":1,"memory_bytes":128,"disk_bytes":0}, "priority":0
    }))
    .unwrap();
    for index in 0..node_count(count) {
        session
            .register(
                Node {
                    id: node_id(index),
                    capacity: Resources {
                        cpu_millis: count as u64 + 1,
                        memory_bytes: count as u64 * 128 + 128,
                        disk_bytes: 0,
                    },
                    available: true,
                    runtime_classes: vec!["runc".into()],
                    labels: Default::default(),
                    devices: vec![],
                },
                "127.0.0.1:9000".into(),
                "127.0.0.1:9001".into(),
            )
            .await
            .unwrap();
    }
    let template = StoredEnvironment {
        spec,
        assignment: Assignment {
            environment_id: "scale-000000".into(),
            node_id: node_id(0),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        },
        result: None,
        invalidated: false,
        recovery: None,
        creation_generation: 1,
        creation: None,
        last_interruption: None,
        volume_execution: None,
        resume: None,
        failed_since_unix_seconds: None,
    };
    let mut template = template;
    template.result = Some(adx_core::EnvironmentRecord {
        spec: template.spec.clone(),
        assignment: template.assignment.clone(),
        state: adx_core::EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "scale-000000-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
    });
    // Environment 1 produced the snapshot. Only Environment 0 restores it.
    // Maintenance reconciles Restore references against the actual owner.
    let mut source = template.spec.clone();
    source.id = "scale-000001".into();
    let artifact = adx_core::snapshots::Snapshot::new_with_kind(
        adx_core::snapshots::SnapshotKind::Golden,
        "standby-artifact".into(),
        vec![],
        source,
        node_id(1 % node_count(count)),
        "scale-000001-1".into(),
        adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "standby-artifact".into(),
            size_bytes: 64,
        },
    )
    .unwrap();
    let plain = serde_json::to_string(&template).unwrap();
    template.spec.snapshot_id = Some(artifact.id.clone());
    let record = template.result.as_mut().unwrap();
    record.spec = template.spec.clone();
    record.snapshot_source = Some(adx_core::RestorePoint {
        supports_source_ip_control: false,
        mode: adx_core::checkpoint::CaptureMode::Full,
        recovery_profile: Default::default(),
        origin: Some(artifact.origin().unwrap()),
        id: artifact.id.clone(),
        artifact: artifact.artifact.clone(),
        expires_at_unix_seconds: None,
        source_runtime_id: artifact.source_runtime_id.clone(),
    });
    let restored = serde_json::to_string(&template).unwrap();
    session.publish_snapshot(artifact).await.unwrap();
    session
        .acquire_snapshot(
            "standby-artifact",
            "tenant",
            adx_core::snapshots::Reference::Restore {
                environment_id: "scale-000000".into(),
            },
        )
        .await
        .unwrap();
    let mut connection = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let fact = serde_json::to_string(&BusinessCounters {
        creations: [1, 0, 0],
        ..Default::default()
    })
    .unwrap();
    for batch in (0..count).step_by(500) {
        let mut pipe = redis::pipe();
        pipe.atomic();
        for index in batch..(batch + 500).min(count) {
            let id = format!("scale-{index:06}");
            pipe.cmd("HSET")
                .arg(KEY)
                .arg(format!("environment:{id}"))
                .arg(if index == 0 {
                    restored.clone()
                } else {
                    plain
                        .replace("scale-000000", &id)
                        .replace("node-0000", &node_id(index % node_count(count)))
                })
                .ignore();
            pipe.cmd("HSET")
                .arg(format!("{KEY}:business"))
                .arg(format!("environment:{id}"))
                .arg(&fact)
                .ignore();
        }
        pipe.query_async::<()>(&mut connection).await.unwrap();
    }
    assert_eq!(
        store.read_snapshot().await.unwrap().environments.len(),
        count
    );
    session.reconcile_business_counters().await.unwrap();
    store
}

async fn members(session: &Session, nodes: usize) -> usize {
    let mut count = 0;
    for index in 0..nodes {
        let mut after = None;
        loop {
            let page = session
                .node_member_page(&node_id(index), after.as_deref(), 256)
                .await
                .unwrap();
            if page.is_empty() {
                break;
            }
            count += page.len();
            after = page.last().cloned();
        }
    }
    count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires dedicated real Redis; task 09/11 scale acceptance"]
async fn standby_100k_read_cost_and_authoritative_takeover() {
    let _ = adx_observability::init();
    let redis = common::Redis::new().await;
    let store = seed(&redis, 100_000).await;
    for replicas in [1, 3] {
        let proxy = redis_proxy::Proxy::all_connections(&redis.url).await;
        let mut standbys = Vec::new();
        for _ in 0..replicas {
            let store = RedisStore::connect(&proxy.url, "test", Duration::from_secs(60))
                .await
                .unwrap();
            let standby = Standby::new(store);
            assert!(standby.refresh().await);
            standbys.push(standby);
        }
        for mode in ["legacy_full", "light"] {
            let bytes = proxy.gate.response_bytes.load(Ordering::Relaxed);
            let commands = proxy.gate.commands.lock().unwrap().len();
            let start = Instant::now();
            for _ in 0..3 {
                for standby in &standbys {
                    let success = if mode == "legacy_full" {
                        standby.refresh().await
                    } else {
                        standby.check().await
                    };
                    assert!(success);
                }
            }
            let observed = proxy.gate.commands.lock().unwrap()[commands..].to_vec();
            let full_reads = observed
                .iter()
                .filter(|c| c.as_slice() == b"HGETALL")
                .count();
            let output = proxy.gate.response_bytes.load(Ordering::Relaxed) - bytes;
            eprintln!("standby_cost records=100000 replicas={replicas} cycles=3 mode={mode} commands={} full_reads={full_reads} response_bytes={output} elapsed_us={}",observed.len(),start.elapsed().as_micros());
            if mode == "light" {
                assert_eq!(full_reads, 0);
                assert!(output < 20_000);
            } else {
                assert_eq!(full_reads, 3 * replicas);
            }
        }
        // Exercise the real role loop with production defaults. Measure steady
        // state only after every startup full validation has completed.
        let leases: Vec<_> = (0..replicas)
            .map(|_| CoordinatorLease::new(&proxy.url, "test", Duration::from_secs(60)).unwrap())
            .collect();
        assert!(leases[0]
            .acquire("held-primary", Duration::from_secs(60))
            .await
            .unwrap());
        let readiness: Vec<_> = (0..replicas).map(|_| Readiness::new()).collect();
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let holders: Vec<_> = (0..replicas)
            .map(|index| format!("standby-{index}"))
            .collect();
        let runs =
            futures_util::future::join_all(standbys.iter().enumerate().map(|(index, standby)| {
                let mut stop = stop_rx.clone();
                standby.run_until_promotion(
                    &leases[index],
                    &holders[index],
                    Duration::from_secs(15),
                    adx_coordinator::standby::DEFAULT_FULL_PERIOD,
                    &readiness[index],
                    async move {
                        let _ = stop.changed().await;
                    },
                )
            }));
        let observe = async {
            tokio::time::timeout(Duration::from_secs(90), async {
                while readiness.iter().any(|value| !value.get().ready()) {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap();
            let bytes = proxy.gate.response_bytes.load(Ordering::Relaxed);
            let commands = proxy.gate.commands.lock().unwrap().len();
            let started = Instant::now();
            tokio::time::sleep(Duration::from_secs(11)).await;
            let observed = proxy.gate.commands.lock().unwrap()[commands..].to_vec();
            let full_reads = observed
                .iter()
                .filter(|c| c.as_slice() == b"HGETALL")
                .count();
            let header_reads = observed.iter().filter(|c| c.as_slice() == b"HGET").count();
            let output = proxy.gate.response_bytes.load(Ordering::Relaxed) - bytes;
            eprintln!("standby_default_schedule replicas={replicas} window_us={} commands={} full_reads={full_reads} header_reads={header_reads} response_bytes={output} check_seconds=5 full_seconds=600",started.elapsed().as_micros(),observed.len());
            assert_eq!(full_reads, 0);
            assert!(header_reads >= 2 * replicas);
            stop_tx.send(true).unwrap();
        };
        let (results, ()) = tokio::join!(runs, observe);
        assert!(results
            .into_iter()
            .all(|result| matches!(result, Ok(false))));
        assert!(leases[0].release("held-primary").await.unwrap());
    }
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(10)).unwrap();
    let start = Instant::now();
    assert!(lease
        .acquire("successor", Duration::from_secs(60))
        .await
        .unwrap());
    eprintln!(
        "standby_takeover acquire_us={}",
        start.elapsed().as_micros()
    );
    let start = Instant::now();
    let session = store.begin_leased(1, "test", "successor").await.unwrap();
    eprintln!(
        "standby_takeover begin_including_authoritative_reads_and_membership_us={}",
        start.elapsed().as_micros()
    );
    assert!(lease
        .renew("successor", session.epoch(), Duration::from_secs(60))
        .await
        .unwrap());
    let start = Instant::now();
    let saved = session.snapshot().await.unwrap();
    eprintln!(
        "standby_takeover session_snapshot_us={}",
        start.elapsed().as_micros()
    );
    assert_eq!(saved.environments.len(), 100_000);
    let start = Instant::now();
    let _coordinator = Coordinator::restore(&saved, Placement::Pack).unwrap();
    session.refresh_inspection_inventory().await.unwrap();
    eprintln!(
        "standby_takeover scheduler_and_artifact_indexes_us={}",
        start.elapsed().as_micros()
    );
    assert_eq!(members(&session, 1000).await, 100_000);
    let (artifacts, _) = session.inspection_inventory().await.unwrap();
    assert_eq!(artifacts.len(), 1);
    assert!(artifacts[0]
        .references
        .contains(&adx_core::snapshots::Reference::Restore {
            environment_id: "scale-000000".into()
        }));
    assert_eq!(
        session.business_counters().await.unwrap().creations,
        [100_000, 0, 0]
    );
    let readiness = Readiness::new();
    assert!(!readiness.get().ready());
    readiness.promote();
    assert!(readiness.get().ready());
}
