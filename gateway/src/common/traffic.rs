//! Per-connection byte counters. Forwarding only updates connection atomics;
//! a bounded sampler and connection close each merge previously unseen bytes.
use std::collections::BTreeMap;
use std::io::{self, IoSlice};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const SHARDS: usize = 16;
const SAMPLE_BATCH: usize = 256;
const SAMPLE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

#[derive(Clone, Default)]
pub(crate) struct ByteCounters {
    pub up: Arc<AtomicU64>,
    pub down: Arc<AtomicU64>,
}
impl ByteCounters {
    fn snapshot(&self) -> (u64, u64) {
        (
            self.up.load(Ordering::Relaxed),
            self.down.load(Ordering::Relaxed),
        )
    }
}
struct ActiveConnection {
    counters: ByteCounters,
    sampled: (u64, u64),
}
impl ActiveConnection {
    fn delta(&mut self) -> (u64, u64) {
        let current = self.counters.snapshot();
        let delta = (
            current.0.saturating_sub(self.sampled.0),
            current.1.saturating_sub(self.sampled.1),
        );
        self.sampled = current;
        delta
    }
}
#[derive(Default)]
struct Shard {
    active: BTreeMap<u64, ActiveConnection>,
    cursor: Option<u64>,
    sweep_end: Option<u64>,
}
#[cfg(test)]
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum BenchmarkMode {
    CountersOnly,
    Registered,
    #[default]
    Sampled,
}

#[derive(Default)]
pub(crate) struct TrafficMeter {
    #[cfg(test)]
    benchmark_mode: BenchmarkMode,
    #[cfg(test)]
    benchmark_interval: Option<std::time::Duration>,
    shards: [Mutex<Shard>; SHARDS],
    completed_sweep_ms: [AtomicU64; SHARDS],
    next_id: AtomicU64,
    next_shard: AtomicUsize,
    sampler_started: AtomicBool,
    up: AtomicU64,
    down: AtomicU64,
    active: AtomicU64,
}
impl TrafficMeter {
    pub fn register(self: &Arc<Self>, counters: ByteCounters) -> Registration {
        // Test-only control: use the identical MeteredIo byte-update path while
        // measuring the registry and sampler as separate costs.
        #[cfg(test)]
        if self.benchmark_mode == BenchmarkMode::CountersOnly {
            return Registration {
                owner: self.clone(),
                key: 0,
                shard: 0,
                counters,
            };
        }
        self.start_sampler();
        // Unlike pointer-derived shard numbers, consecutive IDs distribute
        // registrations even when allocators align every counter identically.
        let key = self
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("traffic registration identity exhausted");
        let shard = usize::try_from(key % SHARDS as u64).expect("traffic shard index fits usize");
        self.shards[shard]
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .insert(
                key,
                ActiveConnection {
                    counters: counters.clone(),
                    sampled: (0, 0),
                },
            );
        self.active.fetch_add(1, Ordering::Relaxed);
        Registration {
            owner: self.clone(),
            key,
            shard,
            counters,
        }
    }
    fn start_sampler(self: &Arc<Self>) {
        #[cfg(test)]
        if self.benchmark_mode != BenchmarkMode::Sampled {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.sampler_started.swap(true, Ordering::Relaxed) {
            return;
        }
        let interval = SAMPLE_INTERVAL;
        #[cfg(test)]
        let interval = self.benchmark_interval.unwrap_or(interval);
        let weak = Arc::downgrade(self);
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let Some(meter) = weak.upgrade() else { return };
                meter.sample_batch();
            }
        });
    }
    fn add(&self, delta: (u64, u64)) {
        // Saturation retains the old counter contract at u64 exhaustion.
        let _ = self
            .up
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(delta.0))
            });
        let _ = self
            .down
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(delta.1))
            });
    }
    fn sample_batch(&self) -> usize {
        let index = self.next_shard.fetch_add(1, Ordering::Relaxed) % SHARDS;
        let mut shard = self.shards[index].lock().unwrap_or_else(|e| e.into_inner());
        // Freeze each shard's sweep boundary so registration churn cannot
        // keep extending the current sweep past older live connections.
        if shard.sweep_end.is_none() {
            shard.sweep_end = shard.active.last_key_value().map(|(&key, _)| key);
        }
        let start = shard.cursor.map_or(Unbounded, Excluded);
        let end = shard.sweep_end.map_or(Unbounded, Included);
        let mut count = 0;
        let mut last = None;
        let mut delta = (0_u64, 0_u64);
        for (&key, connection) in shard.active.range_mut((start, end)).take(SAMPLE_BATCH) {
            let bytes = connection.delta();
            delta.0 = delta.0.saturating_add(bytes.0);
            delta.1 = delta.1.saturating_add(bytes.1);
            last = Some(key);
            count += 1;
        }
        // A short (including empty) batch also finishes a sweep whose final
        // registration was closed before the sampler could visit it.
        let done = count < SAMPLE_BATCH || last == shard.sweep_end;
        shard.cursor = if done { None } else { last };
        if done {
            shard.sweep_end = None;
        }
        // Merge under the same shard lock as close, so an observed delta has
        // exactly one owner even when a connection closes during a scrape.
        self.add(delta);
        if done {
            self.completed_sweep_ms[index].store(unix_timestamp_ms(), Ordering::Relaxed);
        }
        count
    }
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.up.load(Ordering::Relaxed),
            self.down.load(Ordering::Relaxed),
        )
    }
    pub fn active_connections(&self) -> u64 {
        self.active.load(Ordering::Relaxed)
    }
    /// Oldest completed shard sweep, zero until every shard has been visited.
    pub fn sampled_at_ms(&self) -> u64 {
        self.completed_sweep_ms
            .iter()
            .map(|time| time.load(Ordering::Relaxed))
            .min()
            .unwrap_or(0)
    }
}
fn unix_timestamp_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}
pub(crate) struct Registration {
    owner: Arc<TrafficMeter>,
    key: u64,
    shard: usize,
    counters: ByteCounters,
}
impl Drop for Registration {
    fn drop(&mut self) {
        #[cfg(test)]
        if self.owner.benchmark_mode == BenchmarkMode::CountersOnly {
            return;
        }
        let mut shard = self.owner.shards[self.shard]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(mut connection) = shard.active.remove(&self.key) {
            self.owner.add(connection.delta());
            self.owner.active.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

pub(crate) struct MeteredIo<T> {
    inner: T,
    registration: Registration,
    read: u64,
    written: u64,
    connection: Option<Arc<super::transfer::ConnectionProgress>>,
}
impl<T> MeteredIo<T> {
    pub fn new(inner: T, meter: &Arc<TrafficMeter>) -> Self {
        Self {
            inner,
            registration: meter.register(ByteCounters::default()),
            read: 0,
            written: 0,
            connection: None,
        }
    }
    pub fn with_connection(
        inner: T,
        meter: &Arc<TrafficMeter>,
        connection: Arc<super::transfer::ConnectionProgress>,
    ) -> Self {
        let mut io = Self::new(inner, meter);
        io.connection = Some(connection);
        io
    }
    fn written(&mut self, result: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if let Some(connection) = &self.connection {
            connection
                .write_wait
                .observe(result.is_pending(), || connection.now_ms());
        }
        if let Poll::Ready(Ok(n)) = result {
            self.written = self.written.saturating_add(n as u64);
            if let Some(connection) = &self.connection {
                connection.written.store(self.written, Ordering::Relaxed);
            }
            // One writer owns this direction. A relaxed store avoids a global
            // or per-connection read-modify-write on the forwarding path.
            self.registration
                .counters
                .down
                .store(self.written, Ordering::Relaxed);
        }
        result
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for MeteredIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = result {
            self.read = self
                .read
                .saturating_add((buf.filled().len() - before) as u64);
            self.registration
                .counters
                .up
                .store(self.read, Ordering::Relaxed);
        }
        result
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for MeteredIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.written(result)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.written(result)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[path = "traffic_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "traffic_sampling_bench.rs"]
mod sampling_bench;
