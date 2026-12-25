//! Run with --release --ignored --nocapture; timing is evidence, not a flaky CI threshold.
use adx_coordinator::{Coordinator, Node, Placement, SchedulerConfig, SchedulingStats};
use adx_core::{EnvironmentSpec, Resources};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
fn node(i: usize, cpu_millis: u64) -> Node {
    Node {
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        id: format!("n{i:03}"),
        capacity: Resources {
            cpu_millis,
            memory_bytes: 1000,
            disk_bytes: 0,
        },
        available: true,
        labels: Default::default(),
        devices: vec![],
    }
}
fn request(i: usize, heterogeneous: bool) -> EnvironmentSpec {
    EnvironmentSpec {
        access: None,
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        id: format!("i{i}"),
        tenant_id: if heterogeneous {
            format!("t{}", i % 4)
        } else {
            "t".into()
        },
        image: "i".into(),
        runtime_class: "r".into(),
        priority: 0,
        resources: Resources {
            cpu_millis: if heterogeneous { 1 + (i % 3) as u64 } else { 1 },
            memory_bytes: 1,
            disk_bytes: 0,
        },
        scheduling: Default::default(),
        execution: Default::default(),
    }
}
fn run(cache: usize, heterogeneous: bool) -> (Duration, SchedulingStats, Vec<String>) {
    let config = SchedulerConfig {
        candidate_cache_entries: cache,
        max_duration: Duration::from_secs(60),
        ..Default::default()
    };
    let mut m = Coordinator::with_config(1, Placement::Spread, config).unwrap();
    for i in 0..128 {
        m.register(node(i, 1000)).unwrap();
    }
    let mut inflight = VecDeque::new();
    let mut results = vec![];
    let started = Instant::now();
    for i in 0..4096 {
        if inflight.len() == 256 {
            m.release(&inflight.pop_front().unwrap()).unwrap();
        }
        if heterogeneous && i % 16 == 0 {
            m.register(node((i / 16) % 128, 800 + (i % 201) as u64))
                .unwrap();
        }
        let r = request(i, heterogeneous);
        m.submit(r).unwrap();
        let a = m.schedule(0).unwrap().unwrap();
        results.push(a.node_id.clone());
        inflight.push_back(a);
    }
    (started.elapsed(), m.stats(0).unwrap(), results)
}
#[test]
#[ignore = "local release performance evidence"]
fn scheduler_fixed_inflight_benchmark() {
    for mixed in [false, true] {
        for cache in [0, 32] {
            run(cache, mixed);
        }
        let mut reference = vec![];
        let mut optimized = vec![];
        for round in 0..7 {
            let (slow, fast) = if round % 2 == 0 {
                (run(0, mixed), run(32, mixed))
            } else {
                let fast = run(32, mixed);
                (run(0, mixed), fast)
            };
            assert_eq!(slow.2, fast.2, "placement parity");
            assert!(
                fast.1.candidate_evaluations < slow.1.candidate_evaluations / 4,
                "candidate work regression"
            );
            println!("mixed={mixed} round={round} uncached_us={} cached_us={} uncached_candidates={} cached_candidates={} cache_hits={} rebuilds={}",slow.0.as_micros(),fast.0.as_micros(),slow.1.candidate_evaluations,fast.1.candidate_evaluations,fast.1.cache_hits,fast.1.journal_rebuilds);
            reference.push(slow.0.as_micros());
            optimized.push(fast.0.as_micros());
        }
        reference.sort();
        optimized.sort();
        println!(
            "MEDIAN mixed={mixed} uncached_us={} cached_us={} speedup={:.2}",
            reference[3],
            optimized[3],
            reference[3] as f64 / optimized[3] as f64
        );
    }
}

// Use the same release binary and alternate run order. Count distinct placements
// separately from timing: the scheduler cannot observe actual registry traffic.
#[test]
#[ignore = "local release image affinity comparison"]
fn image_affinity_benchmark() {
    use std::collections::BTreeSet;
    const REQUESTS: usize = 4096;
    for (placement, nodes, images, tenants, window) in [
        (Placement::Spread, 128, 1, 1, 256),
        (Placement::Pack, 128, 16, 4, 256),
        (Placement::Spread, 1024, 8, 64, 2048),
        (Placement::Spread, 1024, 1, 1, 4096),
        (Placement::Pack, 128, 128, 4, 256),
    ] {
        for round in 0..=7 {
            for enabled in [round % 2 == 0, round % 2 != 0] {
                let mut m = Coordinator::with_config(
                    1,
                    placement,
                    SchedulerConfig {
                        image_affinity: enabled,
                        ..Default::default()
                    },
                )
                .unwrap();
                for i in 0..nodes {
                    m.register(node(i, 1000)).unwrap();
                }
                let mut inflight = VecDeque::new();
                let mut latencies = Vec::with_capacity(REQUESTS);
                let mut results = Vec::with_capacity(REQUESTS);
                let start = Instant::now();
                for i in 0..REQUESTS {
                    let begin = Instant::now();
                    if inflight.len() == window {
                        m.release(&inflight.pop_front().unwrap()).unwrap();
                    }
                    let mut spec = request(i, false);
                    spec.tenant_id = format!("t{}", i % tenants);
                    let image = (i / tenants) % images;
                    spec.image = format!("registry.example.com/project/image-{image}:v1");
                    spec.resources.cpu_millis = 10;
                    m.submit(spec).unwrap();
                    let a = m.schedule(0).unwrap().unwrap();
                    results.push((image, a.node_id.clone()));
                    inflight.push_back(a);
                    latencies.push(begin.elapsed().as_nanos());
                }
                let elapsed = start.elapsed();
                let stats = m.stats(0).unwrap();
                let pairs = results.into_iter().collect::<BTreeSet<_>>().len();
                latencies.sort_unstable();
                println!("image_affinity mode={placement:?} nodes={nodes} images={images} tenants={tenants} window={window} round={round} enabled={enabled} total_us={} p50_ns={} p99_ns={} pairs={pairs} evaluations={} hits={}", elapsed.as_micros(), latencies[REQUESTS / 2], latencies[REQUESTS * 99 / 100],stats.candidate_evaluations,stats.cache_hits);
            }
        }
    }
}

#[test]
#[ignore = "local release candidate cache comparison"]
fn node_policy_benchmark() {
    use adx_core::scheduling::*;
    const REQUESTS: usize = 1024;
    for case in ["plain", "labels", "access", "disk", "node", "device"] {
        for round in 0..=7 {
            let mut m = Coordinator::new(1, Placement::Spread).unwrap();
            for i in 0..256 {
                let mut n = node(i, 1000);
                n.capacity.disk_bytes = 1000;
                n.labels.insert("pool".into(), (i % 2).to_string());
                if i % 2 == 0 {
                    n.labels
                        .insert(NODE_INLINE_ACCESS_LABEL.into(), "v1:runsc".into());
                }
                if case == "device" {
                    n.devices.push(Device {
                        id: 0,
                        kind: DeviceKind::Gpu,
                        model: "A".into(),
                        healthy: true,
                    });
                }
                m.register(n).unwrap();
            }
            let mut pending = VecDeque::new();
            let mut latencies = Vec::with_capacity(REQUESTS);
            let start = Instant::now();
            for i in 0..REQUESTS {
                let begin = Instant::now();
                if pending.len() == 128 {
                    m.release(&pending.pop_front().unwrap()).unwrap();
                }
                let mut r = request(i, false);
                r.runtime_class = "runsc".into();
                match case {
                    "labels" => {
                        r.scheduling.labels.insert("job".into(), i.to_string());
                    }
                    "access" => r.access = Some(Default::default()),
                    "disk" => r.resources.disk_bytes = 1 + (i % 2) as u64,
                    "node" => r.scheduling.required_node.push(LabelSelector {
                        match_labels: [("pool".into(), (i % 2).to_string())].into(),
                        ..Default::default()
                    }),
                    "device" => r.scheduling.devices.push(DeviceRequest {
                        kind: DeviceKind::Gpu,
                        model: Some("A".into()),
                        count: 1,
                    }),
                    _ => {}
                }
                m.submit(r).unwrap();
                pending.push_back(m.schedule(0).unwrap().unwrap());
                latencies.push(begin.elapsed().as_nanos());
            }
            let elapsed = start.elapsed();
            latencies.sort_unstable();
            let stats = m.stats(0).unwrap();
            println!(
                "policy={case} round={round} total_us={} p99_ns={} evaluations={} hits={}",
                elapsed.as_micros(),
                latencies[REQUESTS * 99 / 100],
                stats.candidate_evaluations,
                stats.cache_hits
            );
        }
    }
}

// Keep setup outside the timed loop. Restore the same reservations on both
// versions, then continuously replace them at a fixed population.
#[test]
#[ignore = "release comparison of hot images at scale"]
fn hot_image_benchmark() {
    use adx_core::Assignment;
    use std::hash::{DefaultHasher, Hash, Hasher};
    const REQUESTS: usize = 2048;
    for (nodes, active, images, enabled) in [
        (1024, 4096, 1, true),
        (4096, 32768, 1, true),
        (10000, 100000, 1, true),
        (10000, 100000, 1, false),
        (4096, 32768, 8, true),
        (4096, 32768, 128, true),
    ] {
        let mut m = Coordinator::with_config(
            1,
            Placement::Spread,
            SchedulerConfig {
                image_affinity: enabled,
                max_duration: Duration::MAX,
                ..Default::default()
            },
        )
        .unwrap();
        for i in 0..nodes {
            m.register(node(i, 1000)).unwrap();
        }
        let spec = |i| {
            let mut r = request(i, false);
            r.image = format!("registry.example.com/workload/image-{}:latest", i % images);
            r
        };
        let mut held = VecDeque::new();
        let setup = Instant::now();
        for i in 0..active {
            let r = spec(i);
            let a = Assignment {
                environment_id: r.id.clone(),
                node_id: format!("n{:03}", i % (nodes / 2)),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            };
            m.restore_assignment(&r, &a).unwrap();
            held.push_back(a);
        }
        let setup_ms = setup.elapsed().as_millis();
        for round in 0..=5 {
            let before = m.stats(0).unwrap();
            let mut times = Vec::with_capacity(REQUESTS);
            let mut placements = DefaultHasher::new();
            let start = Instant::now();
            for i in 0..REQUESTS {
                let t = Instant::now();
                m.release(&held.pop_front().unwrap()).unwrap();
                m.submit(spec(active + round * REQUESTS + i)).unwrap();
                let a = m.schedule(0).unwrap().unwrap();
                a.node_id.hash(&mut placements);
                held.push_back(a);
                times.push(t.elapsed().as_nanos());
            }
            let elapsed = start.elapsed();
            let stats = m.stats(0).unwrap();
            times.sort_unstable();
            println!("hot nodes={nodes} active={active} images={images} enabled={enabled} round={round} setup_ms={setup_ms} total_us={} p50_ns={} p99_ns={} evaluations={} hits={} placements={:016x}", elapsed.as_micros(), times[REQUESTS / 2], times[REQUESTS * 99 / 100],stats.candidate_evaluations-before.candidate_evaluations,stats.cache_hits-before.cache_hits,placements.finish());
        }
    }
}
