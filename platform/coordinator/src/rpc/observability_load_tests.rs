//! Metrics scraping and lifecycle admission under a saturation workload.
//! Readers wait after each response, so their offered rate varies with cost.
//! Use `observability_latency_tests` for fixed-cadence lifecycle latency comparisons.
use super::*;

pub(super) fn environment(index: usize) -> StoredEnvironment {
    let id = format!("bench-{index:06}");
    serde_json::from_value(serde_json::json!({
        "spec":{"id":id,"tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
        "assignment":{"environment_id":id,"node_id":format!("node-{}",index%1000),"shard_id":0,"generation":1,"devices":[]},
        "creation_generation":1,"result":null
    })).unwrap()
}
pub(super) fn rss_kib() -> Option<usize> {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(output.stdout).ok()?.trim().parse().ok()
}
fn percentile(mut times: Vec<u128>, percent: usize) -> u128 {
    times.sort();
    times[(times.len() - 1) * percent / 100]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redis; metrics saturation benchmark"]
async fn metrics_scraping_under_lifecycle_load() {
    let redis = cancellation_test_redis::Redis::new().await;
    let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(10))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let rss_before = rss_kib();
    let start = std::time::Instant::now();
    for i in 0..100_000 {
        rpc.0
            .lifecycle
            .environments
            .insert(format!("bench-{i:06}"), environment(i));
    }
    eprintln!(
        "observability_load population_ms={} rss_before_kib={rss_before:?} rss_after_kib={:?}",
        start.elapsed().as_millis(),
        rss_kib()
    );
    session
        .register(
            Node {
                id: "node".into(),
                capacity: adx_core::Resources {
                    cpu_millis: 1000000,
                    memory_bytes: 1000000,
                    disk_bytes: 0,
                },
                available: true,
                labels: Default::default(),
                devices: vec![],
                runtime_classes: vec!["runsc".into()],
            },
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
        )
        .await
        .unwrap();
    let gap = std::env::var("ADX_OBSERVABILITY_LOAD_SCRAPE_GAP_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let spacing = std::env::var("ADX_OBSERVABILITY_LOAD_ADMISSION_SPACING_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    eprintln!("observability_load scrape_gap_ms={gap} admission_spacing_ms={spacing}");
    for readers in [0, 1, 8] {
        let before = rpc.0.lifecycle.environments.snapshot_calls();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut tasks = Vec::new();
        for _ in 0..readers {
            let rpc = rpc.clone();
            let stop = stop.clone();
            tasks.push(tokio::spawn(async move {
                let mut samples = Vec::new();
                let mut size = 0;
                while !stop.load(Ordering::Relaxed) || samples.len() < 3 {
                    let start = std::time::Instant::now();
                    let text = rpc.metrics().await.unwrap();
                    size = text.len();
                    samples.push(start.elapsed().as_micros());
                    tokio::time::sleep(Duration::from_millis(gap)).await;
                }
                (samples, size)
            }));
        }
        let mut create_times = Vec::new();
        let mut resume_times = Vec::new();
        for i in 0..30 {
            let id = format!("admitted-{readers}-{i}");
            let mut spec = environment(i).spec;
            spec.id = id.clone();
            let assignment = adx_core::Assignment {
                environment_id: id.clone(),
                node_id: "node".into(),
                shard_id: 0,
                generation: session.next_generation().unwrap(),
                devices: vec![],
            };
            let start = std::time::Instant::now();
            session
                .reserve(spec.clone(), assignment.clone())
                .await
                .unwrap();
            let runtime_id = adx_core::runtime_id(&id, assignment.generation);
            let record = EnvironmentRecord {
                spec,
                assignment,
                state: EnvironmentState::Running,
                revision: 1,
                runtime: adx_core::Runtime {
                    control_auth: Default::default(),
                    control_token_hash: Some([1; 32]),
                    id: runtime_id,
                    ip: Some("10.0.0.2".parse().unwrap()),
                },
                resources_held: true,
                observation: None,
                checkpoint: None,
                last_operation: None,
                restart_attempts: 0,
                restart_pending: false,
                failure: None,
                snapshot_source: None,
                execution_artifacts: vec![],
            };
            session.commit(record).await.unwrap();
            let stored = session.get(&id).await.unwrap();
            rpc.0.lifecycle.environments.insert(id.clone(), stored);
            create_times.push(start.elapsed().as_micros());
            let start = std::time::Instant::now();
            let stored = session.request_resume(&id, 1).await.unwrap();
            rpc.0.lifecycle.environments.insert(id.clone(), stored);
            resume_times.push(start.elapsed().as_micros());
            if spacing != 0 {
                tokio::time::sleep(Duration::from_millis(spacing)).await;
            }
        }
        stop.store(true, Ordering::Relaxed);
        let mut scrapes = Vec::new();
        let mut size = 0;
        for task in tasks {
            let (times, bytes) = task.await.unwrap();
            scrapes.extend(times);
            size = bytes;
        }
        let scans = rpc.0.lifecycle.environments.snapshot_calls() - before;
        let count = scrapes.len();
        eprintln!("observability_load readers={readers} create_p50_us={} create_p95_us={} resume_admission_p50_us={} resume_admission_p95_us={} scrapes={count} catalog_snapshots={scans} response_bytes={size} scrape_p50_us={} scrape_p95_us={}",
            percentile(create_times.clone(),50),percentile(create_times,95),percentile(resume_times.clone(),50),percentile(resume_times,95),
            if count==0 {0} else {percentile(scrapes.clone(),50)},if count==0 {0} else {percentile(scrapes,95)});
    }
    let start = std::time::Instant::now();
    let text = rpc.environment_metrics().await.unwrap();
    eprintln!(
        "observability_load detail_bytes={} detail_elapsed_us={}",
        text.len(),
        start.elapsed().as_micros()
    );
}
