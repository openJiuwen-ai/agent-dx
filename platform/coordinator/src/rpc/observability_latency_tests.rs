//! Fixed-cadence metrics scrapes with stage timings for lifecycle admission.
use super::*;
use serde::Serialize;
use std::time::Instant;

#[derive(Serialize)]
struct Scrape {
    scheduled_ms: u128,
    started_ms: u128,
    duration_ns: u128,
    bytes: usize,
}

async fn collect<F, Fut>(
    start: tokio::time::Instant,
    end: tokio::time::Instant,
    period: Duration,
    mut scrape: F,
) -> Vec<Scrape>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = usize>,
{
    let mut timer = tokio::time::interval_at(start, period);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut samples = Vec::new();
    loop {
        let scheduled = timer.tick().await;
        if scheduled >= end {
            return samples;
        }
        let entered = tokio::time::Instant::now();
        let bytes = scrape().await;
        samples.push(Scrape {
            scheduled_ms: scheduled.duration_since(start).as_millis(),
            started_ms: entered.duration_since(start).as_millis(),
            duration_ns: entered.elapsed().as_nanos(),
            bytes,
        });
    }
}

#[tokio::test(start_paused = true)]
async fn scrape_starts_follow_the_clock_instead_of_response_completion() {
    let start = tokio::time::Instant::now();
    let samples = collect(
        start,
        start + Duration::from_millis(400),
        Duration::from_millis(100),
        || async {
            tokio::time::sleep(Duration::from_millis(40)).await;
            1
        },
    )
    .await;
    assert_eq!(
        samples.iter().map(|s| s.started_ms).collect::<Vec<_>>(),
        [0, 100, 200, 300]
    );
}

#[derive(Serialize)]
struct Admission {
    index: usize,
    offset_ms: u128,
    late_ns: u128,
    ping_ns: u128,
    control_read_ns: u128,
    reserve_ns: u128,
    commit_ns: u128,
    get_ns: u128,
    publish_create_ns: u128,
    resume_ns: u128,
    publish_resume_ns: u128,
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}
fn quantiles(values: impl Iterator<Item = u128>) -> serde_json::Value {
    let mut values: Vec<_> = values.collect();
    values.sort_unstable();
    let at = |p: usize| values[(values.len() * p).div_ceil(100).saturating_sub(1)];
    serde_json::json!({"p50_ns":at(50),"p95_ns":at(95),"max_ns":values.last(),"samples":values.len()})
}
fn cpu_stat() -> Option<BTreeMap<String, u64>> {
    Some(
        std::fs::read_to_string("/sys/fs/cgroup/cpu.stat")
            .or_else(|_| std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.stat"))
            .ok()?
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                Some((fields.next()?.into(), fields.next()?.parse().ok()?))
            })
            .collect(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redis; fixed-cadence latency benchmark"]
async fn measure_lifecycle_admission_with_fixed_cadence_scrapes() {
    let readers = number("ADX_OBSERVABILITY_LATENCY_READERS", 0);
    let heat_ms = number("ADX_OBSERVABILITY_LATENCY_CPU_MS", 0);
    let background_cpu = number("ADX_OBSERVABILITY_LATENCY_BACKGROUND_CPU", 0) != 0;
    let warmup = number("ADX_OBSERVABILITY_LATENCY_WARMUP", 100);
    let count = number("ADX_OBSERVABILITY_LATENCY_SAMPLES", 200);
    let cadence = Duration::from_millis(number("ADX_OBSERVABILITY_LATENCY_ADMISSION_MS", 20));
    let scrape_period = Duration::from_millis(number("ADX_OBSERVABILITY_LATENCY_SCRAPE_MS", 1000));
    let fsync = std::env::var("ADX_OBSERVABILITY_LATENCY_FSYNC").unwrap_or("always".into());
    assert!(count > 0 && readers <= 8 && ["always", "everysec", "no"].contains(&fsync.as_str()));
    let redis = cancellation_test_redis::Redis::new().await;
    let client = redis::Client::open(redis.url.as_str()).unwrap();
    let mut admin = client.get_multiplexed_async_connection().await.unwrap();
    redis::cmd("CONFIG")
        .arg("SET")
        .arg("appendfsync")
        .arg(&fsync)
        .query_async::<()>(&mut admin)
        .await
        .unwrap();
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
    for i in 0..100000 {
        rpc.0.lifecycle.environments.insert(
            format!("bench-{i:06}"),
            super::observability_load_tests::environment(i),
        );
    }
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
    let mut records = Vec::new();
    for i in 0..warmup + count {
        let id = format!("latency-{i:06}");
        let mut spec = super::observability_load_tests::environment(i as usize).spec;
        spec.id = id.clone();
        let generation = session.next_generation().unwrap();
        records.push(EnvironmentRecord {
            spec,
            assignment: adx_core::Assignment {
                environment_id: id.clone(),
                node_id: "node".into(),
                shard_id: 0,
                generation,
                devices: vec![],
            },
            state: EnvironmentState::Running,
            revision: 1,
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                control_token_hash: Some([1; 32]),
                id: adx_core::runtime_id(&id, generation),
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
        });
    }
    let scans_before = rpc.0.lifecycle.environments.snapshot_calls();
    let cpu_before = cpu_stat();
    // Optional shared wall-clock start lets independent base/head processes
    // experience the same host load. Convert once, then use a monotonic clock.
    let delay = std::env::var("ADX_OBSERVABILITY_LATENCY_START_UNIX_MS").map_or(
        Duration::from_millis(100),
        |value| {
            let target: u128 = value.parse().unwrap();
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis();
            assert!(target > now, "shared benchmark start elapsed during setup");
            Duration::from_millis(u64::try_from(target - now).unwrap())
        },
    );
    let start = tokio::time::Instant::now() + delay;
    let end = start + cadence * u32::try_from(warmup + count).unwrap();
    // A matching CPU-only background in both revisions separates low-load host
    // scheduling effects from time spent in the observation publication path.
    let background = background_cpu.then(|| {
        tokio::task::spawn_blocking(move || {
            let mut value = 1u64;
            while tokio::time::Instant::now() < end {
                for _ in 0..1024 {
                    value =
                        std::hint::black_box(value.wrapping_mul(1664525).wrapping_add(1013904223));
                }
            }
            std::hint::black_box(value);
        })
    });
    let mut tasks = Vec::new();
    for _ in 0..readers {
        let rpc = rpc.clone();
        tasks.push(tokio::spawn(collect(
            start + Duration::from_millis(100),
            end,
            scrape_period,
            move || {
                let rpc = rpc.clone();
                async move {
                    if heat_ms == 0 {
                        rpc.metrics().await.unwrap().len()
                    } else {
                        tokio::task::spawn_blocking(move || {
                            let until = Instant::now() + Duration::from_millis(heat_ms);
                            let mut value = 1u64;
                            while Instant::now() < until {
                                for _ in 0..1024 {
                                    value = std::hint::black_box(
                                        value.wrapping_mul(1664525).wrapping_add(1013904223),
                                    );
                                }
                            }
                            std::hint::black_box(value);
                        })
                        .await
                        .unwrap();
                        0
                    }
                }
            },
        )));
    }
    let mut rows = Vec::new();
    for (index, record) in records.into_iter().enumerate() {
        let target = start + cadence * u32::try_from(index).unwrap();
        tokio::time::sleep_until(target).await;
        let late_ns = tokio::time::Instant::now()
            .saturating_duration_since(target)
            .as_nanos();
        let offset_ms = tokio::time::Instant::now()
            .duration_since(start)
            .as_millis();
        let id = record.spec.id.clone();
        let stage = Instant::now();
        redis::cmd("PING")
            .query_async::<String>(&mut admin)
            .await
            .unwrap();
        let ping_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        session.revision().await.unwrap();
        let control_read_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        session
            .reserve(record.spec.clone(), record.assignment.clone())
            .await
            .unwrap();
        let reserve_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        session.commit(record).await.unwrap();
        let commit_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        let stored = session.get(&id).await.unwrap();
        let get_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        rpc.0.lifecycle.environments.insert(id.clone(), stored);
        let publish_create_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        let stored = session.request_resume(&id, 1).await.unwrap();
        let resume_ns = stage.elapsed().as_nanos();
        let stage = Instant::now();
        rpc.0.lifecycle.environments.insert(id, stored);
        let publish_resume_ns = stage.elapsed().as_nanos();
        if index >= warmup as usize {
            rows.push(Admission {
                index,
                offset_ms,
                late_ns,
                ping_ns,
                control_read_ns,
                reserve_ns,
                commit_ns,
                get_ns,
                publish_create_ns,
                resume_ns,
                publish_resume_ns,
            });
        }
    }
    let mut scrapes = Vec::new();
    for task in tasks {
        scrapes.extend(task.await.unwrap());
    }
    if let Some(background) = background {
        background.await.unwrap();
    }
    let commandstats: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut admin)
        .await
        .unwrap();
    let cpu_after = cpu_stat();
    let summary = serde_json::json!({"readers":readers,"cpu_heat_ms":heat_ms,"background_cpu":background_cpu,"fsync":fsync,"warmup":warmup,"samples":count,"admission_ms":cadence.as_millis(),"scrape_ms":scrape_period.as_millis(),
        "ping":quantiles(rows.iter().map(|r|r.ping_ns)),"control_read":quantiles(rows.iter().map(|r|r.control_read_ns)),
        "reserve":quantiles(rows.iter().map(|r|r.reserve_ns)),"commit":quantiles(rows.iter().map(|r|r.commit_ns)),"get":quantiles(rows.iter().map(|r|r.get_ns)),
        "publish_create":quantiles(rows.iter().map(|r|r.publish_create_ns)),"resume":quantiles(rows.iter().map(|r|r.resume_ns)),"publish_resume":quantiles(rows.iter().map(|r|r.publish_resume_ns)),
        "create_total":quantiles(rows.iter().map(|r|r.reserve_ns+r.commit_ns+r.get_ns+r.publish_create_ns)),
        "resume_total":quantiles(rows.iter().map(|r|r.resume_ns+r.publish_resume_ns)),"arrival_late":quantiles(rows.iter().map(|r|r.late_ns)),
        "catalog_snapshots":rpc.0.lifecycle.environments.snapshot_calls()-scans_before,"cpu_before":cpu_before,"cpu_after":cpu_after});
    let evidence = serde_json::json!({"summary":summary,"admissions":rows,"scrapes":scrapes,"commandstats":commandstats});
    if let Ok(path) = std::env::var("ADX_OBSERVABILITY_LATENCY_OUTPUT") {
        std::fs::write(path, serde_json::to_vec_pretty(&evidence).unwrap()).unwrap();
    }
    eprintln!("observability_latency {summary}");
    assert_eq!(rows.len(), count as usize);
}
