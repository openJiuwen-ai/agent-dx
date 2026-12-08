//! Bounded receive/apply tasks for a single Environment Directory subscription.
use super::*;
use adx_transport::weighted_queue::{self, Delivery, Limits, Permit, Sender, Usage, Weight};
use futures_util::{Stream, StreamExt};
use prost::Message;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Mutex as StdMutex, OnceLock,
    },
};
use tokio::task::JoinSet;

const LIMITS: Limits = Limits {
    updates: 4096,
    bytes: 16 * 1024 * 1024,
    frames: 512,
    max_frame_bytes: 64 * 1024 * 1024,
};
const BATCH_UPDATES: usize = 512;
const BATCH_BYTES: usize = 1024 * 1024;
const BATCH_FRAMES: usize = 512;

// Keep ownership protected across async cancellation and abandoned blocking
// results. Only consume the payload where its processing has no intervening await.
struct ReceivePayload<T: Send + 'static> {
    value: Option<T>,
    runtime: tokio::runtime::Handle,
    #[cfg(test)]
    released: Option<receive_tests::ReleaseSender>,
}

impl<T: Send + 'static> ReceivePayload<T> {
    fn new(value: T) -> Self {
        Self {
            value: Some(value),
            runtime: tokio::runtime::Handle::current(),
            #[cfg(test)]
            released: None,
        }
    }

    fn into_inner(mut self) -> T {
        // The value is present until this consuming method or Drop takes it.
        self.value.take().expect("receive payload is owned")
    }
}

impl<T: Send + 'static> std::ops::Deref for ReceivePayload<T> {
    type Target = T;

    fn deref(&self) -> &T {
        // into_inner consumes self, so borrowed payloads always retain a value.
        self.value
            .as_ref()
            .expect("borrowed receive payload is owned")
    }
}

impl<T: Send + 'static> std::ops::DerefMut for ReceivePayload<T> {
    fn deref_mut(&mut self) -> &mut T {
        // into_inner consumes self, so borrowed payloads always retain a value.
        self.value
            .as_mut()
            .expect("borrowed receive payload is owned")
    }
}

impl<T: Send + 'static> Drop for ReceivePayload<T> {
    fn drop(&mut self) {
        let Some(value) = self.value.take() else {
            return;
        };
        #[cfg(test)]
        let released = self.released.take();
        let release = move || {
            drop(value);
            #[cfg(test)]
            if let Some(released) = released {
                let _ = released.send(receive_tests::thread_observation());
            }
        };
        let _cleanup = self.runtime.spawn_blocking(release);
    }
}

fn completed_weight(frame: &pb::EnvironmentDirectoryFrame, _metrics: &DirectoryMetrics) -> Weight {
    let weight = Weight {
        updates: frame.upserts.len() + frame.deleted.len(),
        bytes: frame.encoded_len(),
    };
    #[cfg(test)]
    if let Some(measured) = _metrics.receive_probe.lock().unwrap().measured.take() {
        let _ = measured.send((weight, receive_tests::thread_observation()));
    }
    weight
}

struct QueuedFrame {
    frame: ReceivePayload<pb::EnvironmentDirectoryFrame>,
    weight: Weight,
    _pending: PendingFrame,
}

struct PendingFrame {
    id: u64,
    metrics: Arc<DirectoryMetrics>,
}
impl Drop for PendingFrame {
    fn drop(&mut self) {
        self.metrics
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

#[derive(Default)]
pub(super) struct DirectoryMetrics {
    initial_sync_complete: AtomicBool,
    sessions: AtomicU64,
    received_frames: AtomicU64,
    received_updates: AtomicU64,
    received_bytes: AtomicU64,
    applied_frames: AtomicU64,
    applied_updates: AtomicU64,
    applied_bytes: AtomicU64,
    batches: AtomicU64,
    oversized_batches: AtomicU64,
    failed_sessions: AtomicU64,
    overlong_batches: AtomicU64,
    fallback_outcomes: [AtomicU64; 4],
    desynchronized_since: StdMutex<Option<Instant>>,
    desynchronized_nanoseconds: AtomicU64,
    pending: StdMutex<BTreeMap<u64, Instant>>,
    queue: StdMutex<Option<(u64, Sender<QueuedFrame>)>>,
    wait: StageTiming,
    prepare: StageTiming,
    lock_wait: StageTiming,
    apply: StageTiming,
    dispose: StageTiming,
    #[cfg(test)]
    receive_probe: StdMutex<receive_tests::Probe>,
}

#[derive(Default)]
struct StageTiming {
    count: AtomicU64,
    nanoseconds: AtomicU64,
    buckets: [AtomicU64; 16],
}
const STAGE_BOUNDS_NS: [u64; 15] = [
    10_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
];
struct StageObservation<'a> {
    timer: &'a StageTiming,
    started: Instant,
}
impl Drop for StageObservation<'_> {
    fn drop(&mut self) {
        self.timer.observe(self.started.elapsed());
    }
}
impl StageTiming {
    fn start(&self) -> StageObservation<'_> {
        StageObservation {
            timer: self,
            started: Instant::now(),
        }
    }
    fn observe(&self, elapsed: Duration) {
        let nanoseconds = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.nanoseconds.fetch_add(nanoseconds, Ordering::Relaxed);
        let bucket = STAGE_BOUNDS_NS.partition_point(|bound| *bound < nanoseconds);
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }
    fn render(&self, output: &mut String, stage: &str) {
        output.push_str(&format!("adx_api_directory_stage_seconds_count{{stage=\"{stage}\"}} {}\nadx_api_directory_stage_seconds_sum{{stage=\"{stage}\"}} {}\n", self.count.load(Ordering::Relaxed), self.nanoseconds.load(Ordering::Relaxed) as f64 / 1e9));
        let mut cumulative = 0;
        for (index, bucket) in self.buckets.iter().enumerate() {
            cumulative += bucket.load(Ordering::Relaxed);
            let bound = STAGE_BOUNDS_NS.get(index).map_or_else(
                || "+Inf".to_owned(),
                |value| (*value as f64 / 1e9).to_string(),
            );
            output.push_str(&format!("adx_api_directory_stage_seconds_bucket{{stage=\"{stage}\",le=\"{bound}\"}} {cumulative}\n"));
        }
    }
}

pub(super) struct Fallback<'a> {
    metrics: &'a DirectoryMetrics,
    outcome: usize,
}
impl Fallback<'_> {
    pub(super) fn finish<T>(&mut self, result: &Result<T, Status>) {
        self.outcome = match result {
            Ok(_) => 0,
            Err(error) if error.code() == Code::NotFound => 1,
            Err(_) => 2,
        };
    }
}
impl Drop for Fallback<'_> {
    fn drop(&mut self) {
        self.metrics.fallback_outcomes[self.outcome].fetch_add(1, Ordering::Relaxed);
    }
}

impl DirectoryMetrics {
    pub(super) fn fallback(&self) -> Fallback<'_> {
        Fallback {
            metrics: self,
            outcome: 3,
        }
    }
    pub(super) fn desynchronized(&self) {
        self.desynchronized_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(Instant::now);
    }
    pub(super) fn initial_sync_complete(&self) -> bool {
        self.initial_sync_complete.load(Ordering::Acquire)
    }

    pub(super) fn synchronized(&self) {
        self.initial_sync_complete.store(true, Ordering::Release);
        if let Some(start) = self
            .desynchronized_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            self.desynchronized_nanoseconds.fetch_add(
                u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
    }

    fn queue_usage(&self) -> Usage {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map_or_else(Usage::default, |(_, sender)| sender.usage())
    }
    #[cfg(test)]
    fn pending_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
    pub(super) fn render(&self) -> String {
        let usage = self.queue_usage();
        let oldest = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .next()
            .map_or(0.0, |at| at.elapsed().as_secs_f64());
        let unsynchronized = self
            .desynchronized_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .map(|start| start.elapsed().as_secs_f64());
        let total_unsynchronized = self.desynchronized_nanoseconds.load(Ordering::Relaxed) as f64
            / 1e9
            + unsynchronized.unwrap_or_default();
        let mut output = format!("# TYPE adx_api_directory_pending_updates gauge\nadx_api_directory_pending_updates {}\n# TYPE adx_api_directory_pending_bytes gauge\nadx_api_directory_pending_bytes {}\n# TYPE adx_api_directory_pending_frames gauge\nadx_api_directory_pending_frames {}\n# TYPE adx_api_directory_oldest_received_seconds gauge\nadx_api_directory_oldest_received_seconds {}\n", usage.updates, usage.bytes, usage.frames, oldest);
        output.push_str(&format!("# TYPE adx_api_directory_unsynchronized gauge\nadx_api_directory_unsynchronized {}\n# TYPE adx_api_directory_unsynchronized_seconds_total counter\nadx_api_directory_unsynchronized_seconds_total {total_unsynchronized}\n", u8::from(unsynchronized.is_some())));
        for (outcome, count) in ["hit", "not_found", "error", "cancelled"]
            .into_iter()
            .zip(&self.fallback_outcomes)
        {
            output.push_str(&format!(
                "adx_api_directory_unsynchronized_fallbacks_total{{outcome=\"{outcome}\"}} {}\n",
                count.load(Ordering::Relaxed)
            ));
        }
        for (name, counter) in [
            ("sessions", &self.sessions),
            ("received_frames", &self.received_frames),
            ("received_updates", &self.received_updates),
            ("received_bytes", &self.received_bytes),
            ("applied_frames", &self.applied_frames),
            ("applied_updates", &self.applied_updates),
            ("applied_bytes", &self.applied_bytes),
            ("batches", &self.batches),
            ("oversized_batches", &self.oversized_batches),
            ("failed_sessions", &self.failed_sessions),
            ("overlong_batches", &self.overlong_batches),
        ] {
            output.push_str(&format!("# TYPE adx_api_directory_{name}_total counter\nadx_api_directory_{name}_total {}\n", counter.load(Ordering::Relaxed)));
        }
        for (name, timer) in [
            ("admission", &self.wait),
            ("prepare", &self.prepare),
            ("write_lock_wait", &self.lock_wait),
            ("apply", &self.apply),
            ("dispose", &self.dispose),
        ] {
            timer.render(&mut output, name);
        }
        output
    }
}

/// Drop invalidates reads synchronously, even if its parent future is cancelled
/// while a task is waiting for the directory lock. JoinSet aborts both tasks.
struct SubscriptionGuard {
    generation: u64,
    live: Arc<AtomicBool>,
    metrics: Arc<DirectoryMetrics>,
    tasks: JoinSet<Result<(), Status>>,
}
impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        self.live.store(false, Ordering::Release);
        let queue = self
            .metrics
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((generation, sender)) = queue.as_ref() {
            if *generation == self.generation {
                self.metrics.desynchronized();
                sender.close();
            }
        }
    }
}

pub(super) async fn run<S>(
    directory: Arc<DirectoryLock>,
    stream: S,
    metrics: Arc<DirectoryMetrics>,
    lock_timing: bool,
    handoff_timing: bool,
) -> (Result<(), Status>, Option<Instant>)
where
    S: Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send + 'static,
{
    let live = Arc::new(AtomicBool::new(true));
    let generation = {
        let (mut directory, handoff) = match directory.acquire_write(handoff_timing).await {
            Ok(value) => value,
            Err(error) => return (Err(error), None),
        };
        let generation = directory.begin_subscription(live.clone());
        let retired = directory.take_retired();
        let finished = Instant::now();
        drop(directory);
        let released = Instant::now();
        drop(retired);
        if let Some(handoff) = handoff {
            handoff.report("watch_begin", "write", finished, finished, released);
        }
        generation
    };
    let (sender, receiver) = weighted_queue::channel(LIMITS);
    *metrics
        .queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((generation, sender.clone()));
    metrics.desynchronized();
    metrics.sessions.fetch_add(1, Ordering::Relaxed);
    let synchronized = Arc::new(OnceLock::new());
    let mut guard = SubscriptionGuard {
        generation,
        live,
        metrics: metrics.clone(),
        tasks: JoinSet::new(),
    };
    guard.tasks.spawn(receive(stream, sender, metrics.clone()));
    guard.tasks.spawn(apply(
        directory.clone(),
        generation,
        receiver,
        synchronized.clone(),
        metrics.clone(),
        lock_timing,
        handoff_timing,
    ));
    let result = match guard.tasks.join_next().await {
        Some(Ok(result)) => result,
        Some(Err(_)) => Err(Status::unavailable(
            "environment directory task exited unexpectedly",
        )),
        None => Err(Status::unavailable("environment directory tasks closed")),
    };
    guard.live.store(false, Ordering::Release);
    metrics.desynchronized();
    guard.tasks.abort_all();
    // Never await another task while holding the directory write lock.
    while guard.tasks.join_next().await.is_some() {}
    {
        let (mut directory, handoff) = match directory.acquire_write(handoff_timing).await {
            Ok(value) => value,
            Err(error) => return (Err(error), synchronized.get().copied()),
        };
        directory.finish_subscription(generation);
        let retired = directory.take_retired();
        let finished = Instant::now();
        drop(directory);
        let released = Instant::now();
        drop(retired);
        if let Some(handoff) = handoff {
            handoff.report("watch_finish", "write", finished, finished, released);
        }
    }
    metrics.failed_sessions.fetch_add(1, Ordering::Relaxed);
    (result, synchronized.get().copied())
}

async fn receive<S>(
    stream: S,
    sender: Sender<QueuedFrame>,
    metrics: Arc<DirectoryMetrics>,
) -> Result<(), Status>
where
    S: Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send,
{
    futures_util::pin_mut!(stream);
    while let Some(frame) = stream.next().await {
        let frame = frame.map_err(directory_stream_error)?;
        let weight = Weight {
            updates: frame.upserts.len().saturating_add(frame.deleted.len()),
            bytes: frame.encoded_len(),
        };
        let id = metrics.received_frames.fetch_add(1, Ordering::Relaxed);
        metrics
            .received_updates
            .fetch_add(weight.updates as u64, Ordering::Relaxed);
        metrics
            .received_bytes
            .fetch_add(weight.bytes as u64, Ordering::Relaxed);
        metrics
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, Instant::now());
        let exclusive = frame.reset || frame.batch.is_some();
        let queued = QueuedFrame {
            frame: ReceivePayload::new(frame),
            weight,
            _pending: PendingFrame {
                id,
                metrics: metrics.clone(),
            },
        };
        let admission = metrics.wait.start();
        let result = if exclusive {
            sender.send_exclusive(queued, weight).await
        } else {
            sender.send(queued, weight).await
        };
        drop(admission);
        result.map_err(|error| match error {
            weighted_queue::SendError::Closed(_) => {
                Status::unavailable("environment directory apply queue closed")
            }
            weighted_queue::SendError::TooLarge(_) => {
                Status::resource_exhausted("environment directory frame exceeds 64 MiB")
            }
        })?;
    }
    Err(Status::unavailable("environment directory closed"))
}

fn directory_stream_error(error: Status) -> Status {
    // Tonic 0.12 uses OutOfRange for its decoder's hard limit as well as
    // protocol gaps; the known size category terminates this subscription and
    // makes the outer watcher retry with backoff instead of immediately.
    if error.code() == Code::OutOfRange
        && error.message().contains("decoded message length too large")
    {
        Status::resource_exhausted("environment directory frame exceeds 64 MiB")
    } else {
        error
    }
}

// A large frame is never split into visible partial updates. Snapshot capture
// uses bounded read sections; complete tree building and all per-frame
// work happen outside the global lock. Conflicts back off before recapturing.
const SNAPSHOT_ATTEMPTS: usize = 16;

struct SnapshotRetryBudget {
    remaining: usize,
}
impl SnapshotRetryBudget {
    fn new() -> Self {
        Self {
            remaining: SNAPSHOT_ATTEMPTS,
        }
    }

    fn claim(&mut self) -> Result<(), Status> {
        self.remaining = self.remaining.checked_sub(1).ok_or_else(|| {
            Status::unavailable("environment directory snapshot conflicts exhausted retry budget")
        })?;
        Ok(())
    }
}

// A cancelled async apply task cannot cancel an already running blocking job.
// Keep its queue reservation until that job has finished disposing its objects.
struct SnapshotLease {
    _permits: Vec<Permit>,
    _pending: Vec<PendingFrame>,
}

async fn snapshot_blocking<T: Send + 'static>(
    lease: Option<Arc<SnapshotLease>>,
    operation: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(move || {
        let _lease = lease;
        operation()
    })
    .await
    .map_err(snapshot_task_error)
}

fn snapshot_task_error(_: tokio::task::JoinError) -> Status {
    Status::unavailable("environment directory snapshot task failed")
}

async fn prepare_snapshot(
    directory: &DirectoryLock,
    generation: u64,
    frames: Arc<[PreparedDirectoryFrame]>,
    budget: &mut SnapshotRetryBudget,
    lease: Option<Arc<SnapshotLease>>,
) -> Result<crate::environment_directory::FrameSnapshot, Status> {
    loop {
        budget.claim()?;
        let mut snapshot = {
            let (guard, _) = directory.acquire_read(false).await?;
            guard.frame_snapshot(generation)?
        };
        loop {
            let chunk = {
                let (guard, _) = directory.acquire_read(false).await?;
                guard.frame_snapshot_chunk(&snapshot)?
            };
            let Some(chunk) = chunk else {
                break;
            };
            if snapshot.extend(chunk) {
                return snapshot_blocking(lease.clone(), move || snapshot.prepare(&frames)).await?;
            }
            tokio::task::yield_now().await;
        }
        snapshot_blocking(lease.clone(), move || drop(snapshot)).await?;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The non-batched watcher shares the same large-frame publication contract.
pub(super) async fn apply_large_frame(
    directory: &DirectoryLock,
    frame: pb::EnvironmentDirectoryFrame,
) -> Result<(), Status> {
    let generation = {
        let (guard, _) = directory.acquire_read(false).await?;
        guard.subscription_generation()
    };
    let prepared = snapshot_blocking(None, move || PreparedDirectoryFrame::new(frame)).await?;
    let frames: Arc<[PreparedDirectoryFrame]> = vec![prepared].into();
    let mut budget = SnapshotRetryBudget::new();
    loop {
        let mut snapshot =
            prepare_snapshot(directory, generation, frames.clone(), &mut budget, None).await?;
        let published = {
            let (mut guard, _) = directory.acquire_write(false).await?;
            guard.publish_frame_snapshot(&mut snapshot, generation)?
        };
        snapshot_blocking(None, move || drop(snapshot)).await?;
        if published {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

pub(super) fn requires_snapshot(frame: &pb::EnvironmentDirectoryFrame) -> bool {
    !frame.reset
        && (frame.upserts.len().saturating_add(frame.deleted.len()) > BATCH_UPDATES
            || frame.encoded_len() > BATCH_BYTES)
}

async fn apply(
    directory: Arc<DirectoryLock>,
    generation: u64,
    mut receiver: weighted_queue::Receiver<QueuedFrame>,
    synchronized: Arc<OnceLock<Instant>>,
    metrics: Arc<DirectoryMetrics>,
    lock_timing: bool,
    handoff_timing: bool,
) -> Result<(), Status> {
    let mut next: Option<Delivery<QueuedFrame>> = None;
    let mut cursor = None;
    let mut assembly = ReceivePayload::new(adx_protocol::directory::Assembly::default());
    #[cfg(test)]
    {
        assembly.released = metrics
            .receive_probe
            .lock()
            .unwrap()
            .assembly_release
            .take();
    }
    loop {
        let first = match next.take() {
            Some(first) => first,
            None => receiver
                .recv()
                .await
                .ok_or_else(|| Status::unavailable("environment directory receive queue closed"))?,
        };
        let (mut queued, permit) = first.into_parts();
        let multipart = queued.frame.batch.is_some() || assembly.is_pending();
        if multipart {
            let frame = queued.frame;
            let assembly_metrics = metrics.clone();
            let (next_assembly, complete) = snapshot_blocking(None, move || {
                let complete = assembly.push(frame.into_inner()).map(|frame| {
                    frame.map(|frame| {
                        // END yields a logical batch that can exceed 64 MiB.
                        // Measure it before returning to the async executor.
                        let weight = completed_weight(&frame, &assembly_metrics);
                        (ReceivePayload::new(frame), weight)
                    })
                });
                (assembly, complete)
            })
            .await?;
            assembly = next_assembly;
            let Some((frame, weight)) = complete? else {
                // Assembly owns one temporary batch; release each wire-frame
                // permit so a transfer larger than the queue can make progress.
                continue;
            };
            queued.weight = weight;
            queued.frame = frame;
        }
        let mut weight = queued.weight;
        let reset = queued.frame.reset;
        let mut batch = vec![(queued, permit)];
        if !reset && !multipart {
            while batch.len() < BATCH_FRAMES {
                let Ok(candidate) = receiver.try_recv() else {
                    break;
                };
                let extra = candidate.value().weight;
                if candidate.value().frame.reset
                    || candidate.value().frame.batch.is_some()
                    || weight.updates.saturating_add(extra.updates) > BATCH_UPDATES
                    || weight.bytes.saturating_add(extra.bytes) > BATCH_BYTES
                {
                    next = Some(candidate);
                    break;
                }
                weight.updates += extra.updates;
                weight.bytes += extra.bytes;
                batch.push(candidate.into_parts());
            }
        }
        let count = batch.len();
        let oversized = weight.updates > BATCH_UPDATES || weight.bytes > BATCH_BYTES;
        let prepared_at = Instant::now();
        let mut prepared = Vec::with_capacity(count);
        // Keep both the permits and their pending-age records through apply and
        // destruction of replaced directory objects.
        let mut permits: Vec<Permit> = Vec::with_capacity(count);
        let mut pending = Vec::with_capacity(count);
        let mut end = cursor;
        let mut lease = None;
        let preparation = async {
            for (queued, permit) in batch {
                permits.push(permit);
                pending.push(queued._pending);
                let frame = if oversized {
                    // An oversized delta is a singleton admission. Its body
                    // preparation shares the same lease as later tree work.
                    lease = Some(Arc::new(SnapshotLease {
                        _permits: std::mem::take(&mut permits),
                        _pending: std::mem::take(&mut pending),
                    }));
                    snapshot_blocking(lease.clone(), move || {
                        PreparedDirectoryFrame::new(queued.frame.into_inner())
                    })
                    .await?
                } else {
                    PreparedDirectoryFrame::new(queued.frame.into_inner())
                };
                end = Some(frame.validate_after(end)?);
                prepared.push(frame);
            }
            Ok::<_, Status>(())
        }
        .await;
        metrics.prepare.observe(prepared_at.elapsed());
        preparation?;
        let shared_prepared = if oversized && !reset {
            Some(Arc::<[PreparedDirectoryFrame]>::from(std::mem::take(
                &mut prepared,
            )))
        } else {
            None
        };
        let mut retry_budget = SnapshotRetryBudget::new();
        let requested = Instant::now();
        let sample_handoff = handoff_timing && count_for_sampling(&metrics) & 63 == 63;
        let (result, retired, held, release_started, release_finished, handoff, acquired) = loop {
            let mut snapshot = if let Some(frames) = &shared_prepared {
                let preparing = metrics.prepare.start();
                let snapshot = prepare_snapshot(
                    &directory,
                    generation,
                    frames.clone(),
                    &mut retry_budget,
                    lease.clone(),
                )
                .await?;
                drop(preparing);
                Some(snapshot)
            } else {
                None
            };
            let attempt = {
                let waiting = metrics.lock_wait.start();
                let (mut directory, handoff) = directory.acquire_write(sample_handoff).await?;
                let acquired = Instant::now();
                drop(waiting);
                if !directory.is_subscription(generation) {
                    return Err(Status::cancelled(
                        "environment directory subscription replaced",
                    ));
                }
                let mut current = directory.cursor();
                for frame in &prepared {
                    current = Some(frame.validate_after(current)?);
                }
                let published = match &mut snapshot {
                    Some(snapshot) => directory.publish_frame_snapshot(snapshot, generation)?,
                    None => true,
                };
                if published {
                    let result = if snapshot.is_some() {
                        Ok(())
                    } else {
                        std::mem::take(&mut prepared)
                            .into_iter()
                            .try_for_each(|frame| directory.update_prepared(frame))
                    };
                    let retired = directory.take_retired();
                    let held = acquired.elapsed();
                    let release_started = handoff.as_ref().map(|_| Instant::now());
                    drop(directory);
                    let release_finished = handoff.as_ref().map(|_| Instant::now());
                    Some((
                        result,
                        retired,
                        held,
                        release_started,
                        release_finished,
                        handoff,
                        acquired,
                    ))
                } else {
                    None
                }
            };
            // Candidates own all replaced trees and must die after unlock.
            let disposal = metrics.dispose.start();
            if let Some(snapshot) = snapshot {
                snapshot_blocking(lease.clone(), move || drop(snapshot)).await?;
            }
            drop(disposal);
            if let Some(attempt) = attempt {
                break attempt;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        let dispose_at = Instant::now();
        if oversized {
            snapshot_blocking(lease.clone(), move || drop(retired)).await?;
        } else {
            drop(retired);
        }
        metrics.dispose.observe(dispose_at.elapsed());
        metrics.apply.observe(held);
        if let (Some(handoff), Some(started), Some(released)) =
            (handoff, release_started, release_finished)
        {
            handoff.report("watch_batch", "write", started, started, released);
        }
        result?;
        metrics
            .applied_frames
            .fetch_add(count as u64, Ordering::Relaxed);
        metrics
            .applied_updates
            .fetch_add(weight.updates as u64, Ordering::Relaxed);
        metrics
            .applied_bytes
            .fetch_add(weight.bytes as u64, Ordering::Relaxed);
        metrics.batches.fetch_add(1, Ordering::Relaxed);
        metrics.overlong_batches.fetch_add(
            u64::from(held > Duration::from_millis(1)),
            Ordering::Relaxed,
        );
        metrics
            .oversized_batches
            .fetch_add(u64::from(oversized), Ordering::Relaxed);
        if (lock_timing && count_for_sampling(&metrics) & 63 == 0) || oversized {
            adx_observability::info!(
                target: "adx_environment_directory_lock",
                event = "apiserver_environment_directory_batch",
                generation, lock_backend = directory.backend(), frames = count, updates = weight.updates, bytes = weight.bytes,
                reset, oversized, lock_wait_us = acquired.duration_since(requested).as_secs_f64() * 1e6,
                lock_hold_us = held.as_secs_f64() * 1e6,
                "API Server environment directory batch applied"
            );
        }
        if reset {
            // Cancellation and a newer subscription may overtake lock-external
            // disposal. Serialize this metric update with subscription closure.
            let queue = metrics
                .queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if queue
                .as_ref()
                .is_some_and(|(current, sender)| *current == generation && !sender.is_closed())
            {
                let _ = synchronized.set(Instant::now());
                metrics.synchronized();
            }
        }
        cursor = end;
        if shared_prepared.is_some() {
            snapshot_blocking(lease.clone(), move || drop(shared_prepared)).await?;
        }
        drop(pending);
        drop(permits);
        drop(lease);
        tokio::task::yield_now().await;
    }
}

fn count_for_sampling(metrics: &DirectoryMetrics) -> u64 {
    metrics.batches.load(Ordering::Relaxed)
}

#[cfg(test)]
#[path = "environment_watch_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "environment_receive_tests.rs"]
pub(super) mod receive_tests;
