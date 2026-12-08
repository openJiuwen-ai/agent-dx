//! Repeatable contention probe, not a real runtime/cluster capacity test.
use super::*;
use crate::common::traffic::{ByteCounters, TrafficMeter};
use std::sync::Barrier;
use std::time::Instant;

fn route(id: usize, generation: usize) -> RouteInfo {
    serde_json::from_value(serde_json::json!({
        "instanceID": format!("instance-{id}"),
        "environmentID": format!("execution-{generation}"),
        "environmentIP": "127.0.0.1",
        "nodeProxyAddress": "127.0.0.1:8443"
    }))
    .unwrap()
}
fn cache(generation: usize) -> RouteCache {
    let cache = RouteCache::default();
    for id in 0..100_000 {
        cache.put(route(id, generation));
    }
    cache
}
fn report(name: &str, samples: &mut [u128]) {
    samples.sort_unstable();
    println!(
        "SCALE10 {name} count={} p95_us={:.3} p99_us={:.3} max_us={:.3}",
        samples.len(),
        samples[samples.len() * 95 / 100] as f64 / 1000.0,
        samples[samples.len() * 99 / 100] as f64 / 1000.0,
        samples[samples.len() - 1] as f64 / 1000.0
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual combined 100k-route/20k-connection contention probe"]
async fn scale_data_plane_contention() {
    let store = Arc::new(RouteStore::new());
    store.replace(cache(0));
    let meter = Arc::new(TrafficMeter::default());
    let connections: Vec<_> = (0..20_000)
        .map(|_| {
            let counters = ByteCounters::default();
            let guard = meter.register(counters.clone());
            counters.up.store(17, Ordering::Relaxed);
            (counters, guard)
        })
        .collect();
    let barrier = Arc::new(Barrier::new(6));
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|index| {
            let (store, meter, barrier, done) =
                (store.clone(), meter.clone(), barrier.clone(), done.clone());
            std::thread::spawn(move || {
                let mut requests = Vec::new();
                let mut scrapes = Vec::new();
                barrier.wait();
                while !done.load(Ordering::Relaxed) || requests.len() < 1000 {
                    let start = Instant::now();
                    let (route, revision) = store
                        .get_with_revision(&format!("instance-{index}"))
                        .unwrap();
                    assert!(revision > 0);
                    assert_eq!(route.instance_id, format!("instance-{index}"));
                    requests.push(start.elapsed().as_nanos());
                    let start = Instant::now();
                    let _ = meter.snapshot();
                    scrapes.push(start.elapsed().as_nanos());
                    // Fixed offered load keeps sample storage bounded across versions.
                    std::thread::sleep(std::time::Duration::from_micros(100));
                }
                (requests, scrapes)
            })
        })
        .collect();
    let churn = {
        let (store, meter, barrier, done) =
            (store.clone(), meter.clone(), barrier.clone(), done.clone());
        std::thread::spawn(move || {
            let mut open = Vec::new();
            let mut close = Vec::new();
            let mut updates = Vec::new();
            barrier.wait();
            let mut i = 0;
            while !done.load(Ordering::Relaxed) || i < 1000 {
                let start = Instant::now();
                let guard = meter.register(ByteCounters::default());
                open.push(start.elapsed().as_nanos());
                let start = Instant::now();
                drop(guard);
                close.push(start.elapsed().as_nanos());
                if i % 100 == 0 {
                    let start = Instant::now();
                    store.put(route(99_999, 10 + i));
                    updates.push(start.elapsed().as_nanos());
                }
                i += 1;
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            store.put(route(99_999, usize::MAX));
            (open, close, updates)
        })
    };
    println!("SCALE10 workload routes=100000 active_connections=20000 readers=4 churn_threads=1 replacements=3 runtime_threads=2 offered_pause_us=100");
    barrier.wait();
    let started = Instant::now();
    for generation in 1..=3 {
        let fresh = cache(generation);
        let now = Instant::now();
        store.replace(fresh);
        println!(
            "SCALE10 replacement={generation} duration_ms={:.3}",
            now.elapsed().as_secs_f64() * 1000.0
        );
    }
    done.store(true, Ordering::Relaxed);
    let (mut requests, mut scrapes) = (Vec::new(), Vec::new());
    for reader in readers {
        let (r, s) = reader.join().unwrap();
        requests.extend(r);
        scrapes.extend(s);
    }
    let (mut open, mut close, mut updates) = churn.join().unwrap();
    assert_eq!(
        store.get("instance-99999").unwrap().environment_id,
        format!("execution-{}", usize::MAX)
    );
    assert_eq!(store.len(), 100_000);
    for id in 0..99_999 {
        assert_eq!(store.get(&format!("instance-{id}")).unwrap(), route(id, 3));
    }
    drop(connections);
    assert_eq!(meter.snapshot(), (340_000, 0));
    report("admission", &mut requests);
    report("scrape", &mut scrapes);
    report("register", &mut open);
    report("close", &mut close);
    report("increment", &mut updates);
    println!("SCALE10 duration_s={:.3}", started.elapsed().as_secs_f64());
}
