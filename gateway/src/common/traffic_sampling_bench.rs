//! Controlled, optimized loopback comparison. Only test builds can disable
//! registration or sampling; the production MeteredIo byte path is unchanged.
use super::*;
use serde_json::json;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::Instant;

#[derive(Default)]
struct Lifecycle {
    register_ns: Mutex<Vec<u64>>,
    unregister_ns: Mutex<Vec<u64>>,
    expected_up: AtomicU64,
    expected_down: AtomicU64,
    completed: AtomicU64,
}

#[derive(Clone, Copy)]
struct Window {
    start: Instant,
    end: Instant,
}
impl Window {
    fn contains(&self, start: Instant, end: Instant) -> bool {
        start >= self.start && end <= self.end
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap()
}
fn distribution(mut values: Vec<u64>) -> serde_json::Value {
    assert!(!values.is_empty(), "measurement must contain samples");
    values.sort_unstable();
    json!({
        "count": values.len(),
        "p50_us": values[values.len()/2] as f64 / 1000.0,
        "p95_us": values[values.len()*95/100] as f64 / 1000.0,
        "p99_us": values[values.len()*99/100] as f64 / 1000.0,
        "max_us": values[values.len()-1] as f64 / 1000.0,
    })
}
fn process_cpu_seconds() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage receives a valid, writable rusage allocation. Its
    // initialized contents are read only after the syscall succeeds.
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    assert_eq!(status, 0);
    // SAFETY: the successful getrusage call initialized the entire rusage.
    let usage = unsafe { usage.assume_init() };
    usage.ru_utime.tv_sec as f64
        + usage.ru_utime.tv_usec as f64 / 1_000_000.0
        + usage.ru_stime.tv_sec as f64
        + usage.ru_stime.tv_usec as f64 / 1_000_000.0
}
async fn exchange(client: &mut TcpStream, payload: &[u8], reply: &mut [u8]) {
    client.write_all(payload).await.unwrap();
    client.read_exact(reply).await.unwrap();
    assert_eq!(reply, payload);
}
async fn close(client: &mut TcpStream) {
    client.shutdown().await.unwrap();
    assert_eq!(client.read(&mut [0; 1]).await.unwrap(), 0);
}

// Run one mode per process. The runner alternates all six mode orderings,
// keeps the binary/parameters fixed, and captures process resource usage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual sampler-only A/B comparison with simultaneous traffic and connection churn"]
async fn traffic_sampler_ab() {
    let mode = std::env::var("ADX_SAMPLER_BENCH_MODE").unwrap();
    let benchmark_mode = match mode.as_str() {
        "counters" => BenchmarkMode::CountersOnly,
        "registered" => BenchmarkMode::Registered,
        "sampled" => BenchmarkMode::Sampled,
        other => panic!("unknown benchmark mode {other}"),
    };
    let background: usize = std::env::var("ADX_SAMPLER_BENCH_BACKGROUND")
        .unwrap()
        .parse()
        .unwrap();
    let seconds: u64 = std::env::var("ADX_SAMPLER_BENCH_SECONDS")
        .unwrap_or_else(|_| "8".into())
        .parse()
        .unwrap();
    assert!(seconds >= 4);
    let interval_ms: u64 = std::env::var("ADX_SAMPLER_BENCH_INTERVAL_MS")
        .map(|value| value.parse().unwrap())
        .unwrap_or(u64::try_from(SAMPLE_INTERVAL.as_millis()).unwrap());
    assert!(interval_ms > 0);
    let meter = Arc::new(TrafficMeter {
        benchmark_mode,
        benchmark_interval: Some(Duration::from_millis(interval_ms)),
        ..Default::default()
    });
    // These are real registry entries and atomics, not open sockets. Their
    // initial bytes also prove that the enabled sampler actually makes progress.
    let background_guards: Vec<_> = (0..background)
        .map(|_| {
            let counters = ByteCounters::default();
            let guard = meter.register(counters.clone());
            counters.up.store(1, Ordering::Relaxed);
            guard
        })
        .collect();
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                stream = backend.accept() => {
                    let (stream, _) = stream.unwrap();
                    stream.set_nodelay(true).unwrap();
                    connections.spawn(async move {
                        let (mut read, mut write) = stream.into_split();
                        tokio::io::copy(&mut read, &mut write).await.unwrap();
                        write.shutdown().await.unwrap();
                    });
                }
                Some(result) = connections.join_next() => { result.unwrap(); }
            }
        }
    });
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    let window = Window {
        start: Instant::now() + Duration::from_secs(2),
        end: Instant::now() + Duration::from_secs(2 + seconds),
    };
    let lifecycle = Arc::new(Lifecycle::default());
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel();
    let forwarding = {
        let meter = meter.clone();
        let lifecycle = lifecycle.clone();
        tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    stream = proxy.accept() => {
                        let (stream, _) = stream.unwrap();
                        stream.set_nodelay(true).unwrap();
                        let meter = meter.clone();
                        let lifecycle = lifecycle.clone();
                        connections.spawn(async move {
                            let mut upstream = TcpStream::connect(backend_addr).await.unwrap();
                            upstream.set_nodelay(true).unwrap();
                            let started = Instant::now();
                            let mut stream = MeteredIo::new(stream, &meter);
                            let finished = Instant::now();
                            if window.contains(started, finished) {
                                lifecycle.register_ns.lock().unwrap().push(nanos(finished-started));
                            }
                            let (up, down) = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await.unwrap();
                            // Account even when sampling is disabled: all three
                            // arms must execute the exact same connection byte path.
                            assert_eq!(stream.registration.counters.snapshot(), (up, down));
                            let started = Instant::now();
                            drop(stream);
                            let finished = Instant::now();
                            if window.contains(started, finished) {
                                lifecycle.unregister_ns.lock().unwrap().push(nanos(finished-started));
                            }
                            lifecycle.expected_up.fetch_add(up, Ordering::Relaxed);
                            lifecycle.expected_down.fetch_add(down, Ordering::Relaxed);
                            lifecycle.completed.fetch_add(1, Ordering::Relaxed);
                        });
                    }
                    Some(result) = connections.join_next() => { result.unwrap(); }
                    _ = &mut stop_rx => { break; }
                }
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        })
    };
    let mut scrapers = Vec::new();
    for _ in 0..4 {
        let meter = meter.clone();
        scrapers.push(tokio::spawn(async move {
            while Instant::now() < window.end {
                std::hint::black_box(meter.snapshot());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }));
    }
    let mut bulk = Vec::new();
    for _ in 0..4 {
        bulk.push(tokio::spawn(async move {
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            client.set_nodelay(true).unwrap();
            let payload = vec![0x5a; 64 * 1024];
            let mut reply = vec![0; payload.len()];
            let mut bytes = 0_u64;
            while Instant::now() < window.end {
                let start = Instant::now();
                exchange(&mut client, &payload, &mut reply).await;
                if window.contains(start, Instant::now()) {
                    bytes += (payload.len() * 2) as u64;
                }
            }
            close(&mut client).await;
            bytes
        }));
    }
    let mut latency = Vec::new();
    for _ in 0..2 {
        latency.push(tokio::spawn(async move {
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            client.set_nodelay(true).unwrap();
            let mut samples = Vec::new();
            while Instant::now() < window.end {
                let start = Instant::now();
                exchange(&mut client, &[0x42; 1024], &mut [0; 1024]).await;
                let end = Instant::now();
                if window.contains(start, end) {
                    samples.push(nanos(end - start));
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            close(&mut client).await;
            samples
        }));
    }
    let mut churn = Vec::new();
    for _ in 0..2 {
        churn.push(tokio::spawn(async move {
            let (mut connects, mut first_replies, mut closes) =
                (Vec::new(), Vec::new(), Vec::new());
            let mut completed = 0_u64;
            while Instant::now() < window.end {
                let start = Instant::now();
                let mut client = TcpStream::connect(proxy_addr).await.unwrap();
                client.set_nodelay(true).unwrap();
                let connected = Instant::now();
                exchange(&mut client, &[0x33; 64], &mut [0; 64]).await;
                let replied = Instant::now();
                close(&mut client).await;
                let closed = Instant::now();
                if window.contains(start, closed) {
                    connects.push(nanos(connected - start));
                    first_replies.push(nanos(replied - start));
                    closes.push(nanos(closed - replied));
                }
                completed += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            (connects, first_replies, closes, completed)
        }));
    }
    tokio::time::sleep_until(window.start).await;
    let cpu_start = process_cpu_seconds();
    let cpu_wall_start = Instant::now();
    let batches_start = meter.next_shard.load(Ordering::Relaxed);
    tokio::time::sleep_until(window.end).await;
    let cpu_seconds = process_cpu_seconds() - cpu_start;
    let cpu_wall_seconds = cpu_wall_start.elapsed().as_secs_f64();
    let sampled_batches = meter.next_shard.load(Ordering::Relaxed) - batches_start;
    let mut bulk_bytes = 0;
    for task in bulk {
        bulk_bytes += task.await.unwrap();
    }
    let mut rtt = Vec::new();
    for task in latency {
        rtt.extend(task.await.unwrap());
    }
    let (mut connect, mut first_reply, mut shutdown) = (Vec::new(), Vec::new(), Vec::new());
    let mut completed = 6;
    for task in churn {
        let (a, b, c, n) = task.await.unwrap();
        connect.extend(a);
        first_reply.extend(b);
        shutdown.extend(c);
        completed += n;
    }
    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), forwarding)
        .await
        .unwrap()
        .unwrap();
    for scraper in scrapers {
        scraper.await.unwrap();
    }
    backend_task.abort();
    let _ = backend_task.await;
    assert_eq!(lifecycle.completed.load(Ordering::Relaxed), completed);
    if benchmark_mode == BenchmarkMode::Sampled {
        assert!(sampled_batches > 0);
    } else {
        assert_eq!(sampled_batches, 0);
    }
    drop(background_guards);
    assert_eq!(meter.active_connections(), 0);
    if benchmark_mode != BenchmarkMode::CountersOnly {
        assert_eq!(
            meter.snapshot(),
            (
                background as u64 + lifecycle.expected_up.load(Ordering::Relaxed),
                lifecycle.expected_down.load(Ordering::Relaxed),
            )
        );
    }
    let seconds = window.end.duration_since(window.start).as_secs_f64();
    println!(
        "SAMPLER_AB {}",
        json!({
            "mode":mode, "sample_interval_ms":interval_ms, "background_records":background, "runtime_threads":4,
            "bulk_connections":4, "latency_connections":2, "churn_clients":2,
            "scrapers":4, "scrape_interval_ms":100, "churn_pause_ms":10, "warmup_seconds":2,
            "window_seconds":seconds, "cpu_window_seconds":cpu_wall_seconds,
            "bulk_bytes":bulk_bytes, "throughput_mib_s":bulk_bytes as f64/1048576.0/seconds,
            "cpu_seconds":cpu_seconds, "cpu_seconds_per_gib":cpu_seconds/(bulk_bytes as f64/1073741824.0),
            "sampled_batches":sampled_batches, "connections_completed":completed,
            "rtt":distribution(rtt), "tcp_connect":distribution(connect),
            "connect_first_reply":distribution(first_reply), "shutdown_eof":distribution(shutdown),
            "register":distribution(std::mem::take(&mut *lifecycle.register_ns.lock().unwrap())),
            "unregister":distribution(std::mem::take(&mut *lifecycle.unregister_ns.lock().unwrap())),
        })
    );
}
