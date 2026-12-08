#[test]
fn scrapes_read_published_totals_without_sampling_active_connections() {
    let meter = Arc::new(TrafficMeter::default());
    let counters = ByteCounters::default();
    let guard = meter.register(counters.clone());
    counters.up.store(17, Ordering::Relaxed);
    // No background sampler exists in this synchronous fixture. Scraping must
    // not walk the live registry; close publishes the unsampled final delta.
    assert_eq!(meter.snapshot(), (0, 0));
    drop(guard);
    assert_eq!(meter.snapshot(), (17, 0));
}

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn active_and_completed_bytes_are_monotonic() {
    let meter = Arc::new(TrafficMeter::default());
    let (client, mut peer) = tokio::io::duplex(32);
    let mut client = MeteredIo::new(client, &meter);
    client.write_all(b"request").await.unwrap();
    let mut bytes = [0; 7];
    peer.read_exact(&mut bytes).await.unwrap();
    peer.write_all(b"reply").await.unwrap();
    client.read_exact(&mut bytes[..5]).await.unwrap();
    for _ in 0..SHARDS {
        meter.sample_batch();
    }
    assert_eq!(meter.snapshot(), (5, 7));
    drop(client);
    assert_eq!(meter.snapshot(), (5, 7));
    let counters = ByteCounters::default();
    let guard = meter.register(counters.clone());
    counters.up.store(11, Ordering::Relaxed);
    counters.down.store(13, Ordering::Relaxed);
    for _ in 0..SHARDS {
        meter.sample_batch();
    }
    assert_eq!(meter.snapshot(), (16, 20));
    drop(guard);
    assert_eq!(meter.snapshot(), (16, 20));
}

#[test]
fn scrape_racing_connection_close_never_double_counts_or_loses_bytes() {
    let meter = Arc::new(TrafficMeter::default());
    let writer = meter.clone();
    let task = std::thread::spawn(move || {
        for _ in 0..1000 {
            let counters = ByteCounters::default();
            let guard = writer.register(counters.clone());
            counters.up.store(17, Ordering::Relaxed);
            counters.down.store(19, Ordering::Relaxed);
            drop(guard);
        }
    });
    let mut last = (0, 0);
    while !task.is_finished() {
        meter.sample_batch();
        let now = meter.snapshot();
        assert!(now.0 >= last.0 && now.1 >= last.1);
        assert!(now.0 <= 17_000 && now.1 <= 19_000);
        last = now;
    }
    task.join().unwrap();
    assert_eq!(meter.snapshot(), (17_000, 19_000));
}

// Manual A/B probe: same loopback proxy and payload for both modes. The plain
// mode is test-only; production always reports traffic. Run in release profile
// with ADX_TRAFFIC_BENCH_MODE=plain|metered and /usr/bin/time for process CPU.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release-profile throughput/latency comparison"]
async fn loopback_traffic_overhead() {
    use std::time::Instant;
    use tokio::net::{TcpListener, TcpStream};
    let metered = std::env::var("ADX_TRAFFIC_BENCH_MODE").unwrap() == "metered";
    let meter = Arc::new(TrafficMeter::default());
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let echo = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            tokio::spawn(async move {
                let (mut read, mut write) = stream.into_split();
                tokio::io::copy(&mut read, &mut write).await.unwrap();
            });
        }
    });
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let registry = meter.clone();
    let forward = tokio::spawn(async move {
        loop {
            let (stream, _) = proxy.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            let registry = registry.clone();
            tokio::spawn(async move {
                let mut upstream = TcpStream::connect(backend_addr).await.unwrap();
                upstream.set_nodelay(true).unwrap();
                if metered {
                    let mut stream = MeteredIo::new(stream, &registry);
                    tokio::io::copy_bidirectional(&mut stream, &mut upstream)
                        .await
                        .unwrap();
                } else {
                    let mut stream = stream;
                    tokio::io::copy_bidirectional(&mut stream, &mut upstream)
                        .await
                        .unwrap();
                }
            });
        }
    });
    // Keep realistic scrape activity concurrent with forwarding.
    let scrape = tokio::spawn(async move {
        loop {
            let _ = meter.snapshot();
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    });
    let started = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        tasks.push(tokio::spawn(async move {
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            client.set_nodelay(true).unwrap();
            let body = vec![0x5a; 64 * 1024];
            let mut reply = vec![0; body.len()];
            for _ in 0..512 {
                client.write_all(&body).await.unwrap();
                client.read_exact(&mut reply).await.unwrap();
                assert_eq!(reply, body);
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let throughput = 512.0 / started.elapsed().as_secs_f64(); // both directions, MiB/s
    let mut times = Vec::new();
    let mut client = TcpStream::connect(proxy_addr).await.unwrap();
    client.set_nodelay(true).unwrap();
    for _ in 0..2000 {
        let now = Instant::now();
        client.write_all(&[0x5a; 1024]).await.unwrap();
        client.read_exact(&mut [0; 1024]).await.unwrap();
        times.push(now.elapsed().as_nanos());
    }
    times.sort_unstable();
    println!(
        "TRAFFIC_BENCH mode={} throughput_mib_s={:.2} p50_us={:.2} p95_us={:.2} p99_us={:.2}",
        if metered { "metered" } else { "plain" },
        throughput,
        times[1000] as f64 / 1000.0,
        times[1900] as f64 / 1000.0,
        times[1980] as f64 / 1000.0
    );
    forward.abort();
    echo.abort();
    scrape.abort();
}

#[test]
fn sampling_is_bounded_and_closing_a_sampled_connection_merges_only_the_delta() {
    let meter = Arc::new(TrafficMeter::default());
    let connections: Vec<_> = (0..SHARDS * (SAMPLE_BATCH + 2))
        .map(|_| {
            let counters = ByteCounters::default();
            let guard = meter.register(counters.clone());
            counters.up.store(7, Ordering::Relaxed);
            (counters, guard)
        })
        .collect();
    for _ in 0..SHARDS {
        assert_eq!(meter.sample_batch(), SAMPLE_BATCH);
    }
    assert_eq!(meter.snapshot().0, (SHARDS * SAMPLE_BATCH * 7) as u64);
    for (counters, _) in &connections {
        counters.up.store(11, Ordering::Relaxed);
    }
    drop(connections);
    assert_eq!(
        meter.snapshot(),
        ((SHARDS * (SAMPLE_BATCH + 2) * 11) as u64, 0)
    );
    assert_eq!(meter.active_connections(), 0);
    for _ in 0..SHARDS {
        assert_eq!(meter.sample_batch(), 0);
    }
    assert!(meter.sampled_at_ms() > 0);
}

#[tokio::test(start_paused = true)]
async fn background_sampler_reports_open_connections_without_scrape_work() {
    let meter = Arc::new(TrafficMeter::default());
    let counters = ByteCounters::default();
    let guard = meter.register(counters.clone());
    counters.up.store(31, Ordering::Relaxed);
    tokio::task::yield_now().await;
    for _ in 0..=SHARDS {
        tokio::time::advance(SAMPLE_INTERVAL).await;
        tokio::task::yield_now().await;
    }
    assert_eq!(meter.snapshot(), (31, 0));
    assert!(meter.sampled_at_ms() > 0);
    assert_eq!(meter.active_connections(), 1);
    drop(guard);
    assert_eq!(meter.snapshot(), (31, 0));
}

// This measures the complete batch call, including lock wait and bookkeeping;
// therefore its maximum is an upper bound on the registry lock hold duration.
#[test]
#[ignore = "manual 100k-connection sampling budget and lock-duration probe"]
fn traffic_sampling_lock_bound() {
    let meter = Arc::new(TrafficMeter::default());
    let connections: Vec<_> = (0..100_000)
        .map(|_| {
            let counters = ByteCounters::default();
            let guard = meter.register(counters.clone());
            counters.up.store(17, Ordering::Relaxed);
            guard
        })
        .collect();
    let barrier = Arc::new(std::sync::Barrier::new(6));
    let stop = Arc::new(AtomicBool::new(false));
    let scrapers: Vec<_> = (0..4)
        .map(|_| {
            let (meter, barrier, stop) = (meter.clone(), barrier.clone(), stop.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let mut last = 0;
                while !stop.load(Ordering::Relaxed) {
                    let current = meter.snapshot().0;
                    assert!(current >= last);
                    last = current;
                    std::thread::yield_now();
                }
            })
        })
        .collect();
    let churn = {
        let (meter, barrier, stop) = (meter.clone(), barrier.clone(), stop.clone());
        std::thread::spawn(move || {
            barrier.wait();
            while !stop.load(Ordering::Relaxed) {
                drop(meter.register(ByteCounters::default()));
                std::thread::yield_now();
            }
        })
    };
    barrier.wait();
    let mut durations = Vec::new();
    let mut examined = 0;
    for _ in 0..SHARDS * 32 {
        let now = std::time::Instant::now();
        let batch = meter.sample_batch();
        durations.push(now.elapsed().as_nanos());
        assert!(batch <= SAMPLE_BATCH);
        examined += batch;
    }
    stop.store(true, Ordering::Relaxed);
    for scraper in scrapers {
        scraper.join().unwrap();
    }
    churn.join().unwrap();
    durations.sort_unstable();
    println!("SCALE10 sampling connections=100000 scrapers=4 churn_threads=1 batches={} examined={} budget={} batch_p99_us={:.3} lock_hold_upper_bound_us={:.3}", durations.len(), examined, SAMPLE_BATCH, durations[durations.len()*99/100] as f64/1000.0, durations[durations.len()-1] as f64/1000.0);
    drop(connections);
    assert_eq!(meter.snapshot(), (1_700_000, 0));
}

fn registrations_in_shard(
    meter: &Arc<TrafficMeter>,
    shard: usize,
    count: usize,
) -> Vec<Registration> {
    let mut registrations = Vec::new();
    while registrations.len() < count {
        let registration = meter.register(ByteCounters::default());
        if registration.shard == shard {
            registrations.push(registration);
        }
    }
    registrations
}

fn sample_each_shard(meter: &TrafficMeter) {
    for _ in 0..SHARDS {
        assert!(meter.sample_batch() <= SAMPLE_BATCH);
    }
}

#[test]
fn sampling_sweep_revisits_open_connection_under_constant_churn() {
    let meter = Arc::new(TrafficMeter::default());
    let counters = ByteCounters::default();
    let oldest = meter.register(counters.clone());
    let mut newer = registrations_in_shard(&meter, oldest.shard, SAMPLE_BATCH + 1);
    counters.up.store(1, Ordering::Relaxed);
    sample_each_shard(&meter);
    assert_eq!(meter.snapshot(), (1, 0));

    for expected in 2..=5 {
        counters.up.store(expected, Ordering::Relaxed);
        for _ in 0..2 {
            drop(newer);
            newer = registrations_in_shard(&meter, oldest.shard, SAMPLE_BATCH + 1);
            assert_eq!(meter.active_connections(), (SAMPLE_BATCH + 2) as u64);
            sample_each_shard(&meter);
        }
        assert_eq!(
            meter.snapshot(),
            (expected, 0),
            "the old connection stays open"
        );
        assert!(meter.completed_sweep_ms[oldest.shard].load(Ordering::Relaxed) > 0);
    }
    drop(newer);
    drop(oldest);
    assert_eq!(meter.snapshot(), (5, 0));
}

#[test]
fn sampling_sweep_finishes_after_boundary_connection_closes() {
    let meter = Arc::new(TrafficMeter::default());
    let counters = ByteCounters::default();
    let oldest = meter.register(counters.clone());
    let mut newer = registrations_in_shard(&meter, oldest.shard, SAMPLE_BATCH);
    counters.up.store(1, Ordering::Relaxed);
    sample_each_shard(&meter);
    drop(newer.pop().unwrap()); // Remove the unvisited end of this sweep.
    let next = registrations_in_shard(&meter, oldest.shard, 1);
    next[0].counters.up.store(7, Ordering::Relaxed);
    counters.up.store(11, Ordering::Relaxed);

    sample_each_shard(&meter);
    assert_eq!(meter.snapshot(), (1, 0), "new IDs belong to the next sweep");
    assert!(meter.completed_sweep_ms[oldest.shard].load(Ordering::Relaxed) > 0);
    for _ in 0..2 {
        sample_each_shard(&meter);
    }
    assert_eq!(meter.snapshot(), (18, 0));
    drop((oldest, newer, next));
    assert_eq!(meter.snapshot(), (18, 0));
    sample_each_shard(&meter);
    assert_eq!(meter.active_connections(), 0);
    assert!(meter.sampled_at_ms() > 0);
}
