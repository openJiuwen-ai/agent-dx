use super::{pb, DirectoryHistoryMemorySnapshot, EnvironmentSubscription, View};
use adx_protocol::directory::{self, MAX_FRAME_BYTES};
use futures_util::{stream, Stream};
use prost::Message;
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::{watch, Mutex, Notify, OnceCell};
use tonic::Status;

const MAX_HISTORY_BYTES: usize = 32 * 1024 * 1024;
const MAX_HISTORY_UPDATES: usize = 8192;
const MAX_HISTORY_FRAMES: usize = 4096;

// Shared by the raw history frame and the chunked frame batch. Arc determines
// the final owner even when a subscription is cancelled or outlives its cache.
struct Payload<T: Default + Send + 'static> {
    value: T,
    runtime: tokio::runtime::Handle,
    #[cfg(test)]
    released: Option<tokio::sync::oneshot::Sender<(std::thread::ThreadId, String)>>,
}

impl<T: Default + Send + 'static> Payload<T> {
    fn shared(value: T) -> Arc<Self> {
        Arc::new(Self {
            value,
            runtime: tokio::runtime::Handle::current(),
            #[cfg(test)]
            released: None,
        })
    }
}

impl<T: Default + Send + 'static> std::ops::Deref for Payload<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T: Default + Send + 'static> Drop for Payload<T> {
    fn drop(&mut self) {
        let value = std::mem::take(&mut self.value);
        #[cfg(test)]
        let released = self.released.take();
        let release = move || {
            drop(value);
            #[cfg(test)]
            if let Some(released) = released {
                let thread = std::thread::current();
                let _ = released.send((thread.id(), thread.name().unwrap_or("").to_owned()));
            }
        };
        // Capture the originating runtime so cancellation need not enter a
        // runtime context just to release the final shared reference.
        let _cleanup = self.runtime.spawn_blocking(release);
    }
}

type Frames = Arc<Payload<Vec<pb::EnvironmentDirectoryFrame>>>;
pub type EnvironmentStream =
    Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;

pub(super) struct Entry {
    frame: Arc<Payload<pb::EnvironmentDirectoryFrame>>,
    chunks: OnceCell<Result<Frames, Status>>,
    updates: usize,
    bytes: usize,
}

impl Entry {
    async fn frames(self: &Arc<Self>) -> Result<Frames, Status> {
        self.chunks
            .get_or_init(|| async {
                let frame = self.frame.clone();
                tokio::task::spawn_blocking(move || {
                    directory::split((**frame).clone()).map(Payload::shared)
                })
                .await
                .map_err(|_| Status::unavailable("directory chunk construction failed"))?
                .map_err(Status::from)
            })
            .await
            .clone()
    }
}

pub(super) type RetiredHistory = VecDeque<Arc<Entry>>;

/// One lease per snapshot build or returned Environment stream, including an unpolled stream.
/// Drop is constant work: no lock acquisition, task spawn, or bulk frame drop.
pub(super) struct Subscription {
    active: Arc<AtomicUsize>,
}
impl Subscription {
    pub(super) fn register(active: Arc<AtomicUsize>) -> Result<Self, Box<Status>> {
        active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                count.checked_add(1)
            })
            .map_err(|_| {
                Box::new(Status::resource_exhausted(
                    "environment subscriber capacity exceeded",
                ))
            })?;
        Ok(Self { active })
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        // Each successfully registered non-Clone lease decrements exactly once.
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Default)]
pub(super) struct History {
    entries: VecDeque<Arc<Entry>>,
    next: u64,
    bytes: usize,
    updates: usize,
}

impl History {
    pub(super) fn take_retained(&mut self) -> RetiredHistory {
        self.bytes = 0;
        self.updates = 0;
        // Keep next monotonic. New connections start from a current full reset;
        // this operation is allowed only when no live stream owns a cursor.
        std::mem::take(&mut self.entries)
    }
    pub(super) fn memory_snapshot(&self) -> DirectoryHistoryMemorySnapshot {
        DirectoryHistoryMemorySnapshot {
            retained_encoded_bytes: self.bytes,
            retained_frames: self.entries.len(),
            retained_updates: self.updates,
            encoded_bytes_budget: MAX_HISTORY_BYTES,
            updates_budget: MAX_HISTORY_UPDATES,
            frames_budget: MAX_HISTORY_FRAMES,
            frame_encoded_bytes_limit: MAX_FRAME_BYTES,
        }
    }

    #[cfg(test)]
    pub(super) fn publish(&mut self, frame: pb::EnvironmentDirectoryFrame) {
        let bytes = frame.encoded_len();
        self.publish_prepared(frame, bytes);
    }

    pub(super) fn publish_prepared(
        &mut self,
        frame: pb::EnvironmentDirectoryFrame,
        bytes: usize,
    ) -> RetiredHistory {
        let mut retired = VecDeque::new();
        let entry = Arc::new(Entry {
            bytes,
            updates: frame.upserts.len() + frame.deleted.len(),
            frame: Payload::shared(frame),
            chunks: OnceCell::new(),
        });
        self.updates += entry.updates;
        self.bytes += entry.bytes;
        self.entries.push_back(entry);
        self.next += 1;
        // Retain one complete batch, even when it exceeds the soft budget.
        // Never evict part of a revision. Subscribers share the chunk cache.
        while self.entries.len() > 1
            && (self.bytes > MAX_HISTORY_BYTES
                || self.updates > MAX_HISTORY_UPDATES
                || self.entries.len() > MAX_HISTORY_FRAMES)
        {
            if let Some(entry) = self.entries.pop_front() {
                self.bytes -= entry.bytes;
                self.updates -= entry.updates;
                retired.push_back(entry);
            }
        }
        retired
    }

    pub(super) fn cursor(&self) -> u64 {
        self.next
    }

    fn read(&self, cursor: u64) -> Result<Option<Arc<Entry>>, Box<Status>> {
        if cursor == self.next {
            return Ok(None);
        }
        let oldest = self.next - self.entries.len() as u64;
        let offset = cursor
            .checked_sub(oldest)
            .and_then(|offset| usize::try_from(offset).ok());
        offset
            .and_then(|offset| self.entries.get(offset))
            .cloned()
            .map(Some)
            .ok_or_else(|| {
                Box::new(Status::out_of_range(
                    "environment history lost; resubscribe for full snapshot",
                ))
            })
    }
}

pub(super) async fn measure(
    frame: pb::EnvironmentDirectoryFrame,
) -> adx_core::Result<(pb::EnvironmentDirectoryFrame, usize)> {
    tokio::task::spawn_blocking(move || {
        let bytes = frame.encoded_len();
        (frame, bytes)
    })
    .await
    .map_err(|_| adx_core::Error::Unavailable("directory frame preparation failed".into()))
}

pub(super) struct Snapshot {
    frames: Frames,
    cursor: u64,
    revision: u64,
}

/// Serialize builders only. Clone the persistent tree root under the View
/// lock, then traverse a fixed version on the blocking pool. Publishers only
/// copy paths changed by their updates; writes cannot starve snapshot capture.
pub(super) async fn snapshot(
    view: &Arc<Mutex<View>>,
    cache: &Mutex<Option<Arc<Snapshot>>>,
    epoch: u64,
    publication: &Mutex<()>,
) -> Result<(Arc<Snapshot>, Subscription), Status> {
    let mut cached = cache.lock().await;
    let EnvironmentSubscription {
        revision,
        cursor,
        records,
        lease: subscription,
    } = {
        // Capture the root/cursor and register its lease under the same lock.
        // Idle maintenance cannot clear history needed by an in-flight build.
        let _publication = publication.lock().await;
        let view = view.lock().await;
        let captured = view.environment_subscription().map_err(|error| *error)?;
        if let Some(snapshot) = &*cached {
            if snapshot.revision == captured.revision && snapshot.cursor == captured.cursor {
                return Ok((snapshot.clone(), captured.lease));
            }
        }
        captured
    };
    let frames = tokio::task::spawn_blocking(move || {
        directory::split(pb::EnvironmentDirectoryFrame {
            epoch,
            revision,
            reset: true,
            upserts: records
                .values()
                .map(|record| record.as_ref().clone())
                .collect(),
            ..Default::default()
        })
        .map(Payload::shared)
    })
    .await
    .map_err(|_| Status::unavailable("directory snapshot construction failed"))??;
    let snapshot = Arc::new(Snapshot {
        frames,
        cursor,
        revision,
    });
    let retired = cached.replace(snapshot.clone());
    drop(cached);
    drop(retired);
    Ok((snapshot, subscription))
}

pub(super) fn subscriber(
    view: Arc<Mutex<View>>,
    changed: Arc<Notify>,
    snapshot: Arc<Snapshot>,
    closing: watch::Receiver<bool>,
    subscription: Subscription,
) -> EnvironmentStream {
    // Only the current shared batch and one emitted frame are retained per
    // subscriber. Tonic polling provides backpressure, without private history.
    Box::pin(stream::unfold(
        Some((
            view,
            changed,
            Some(snapshot.frames.clone()),
            0,
            snapshot.cursor,
            closing,
            subscription,
        )),
        |state| async move {
            let (view, changed, mut frames, mut index, mut cursor, mut closing, subscription) =
                state?;
            loop {
                if *closing.borrow() {
                    return None;
                }
                if let Some(frame) = frames.as_ref().and_then(|frames| frames.get(index)) {
                    let frame = frame.clone();
                    index += 1;
                    return Some((
                        Ok(frame),
                        Some((view, changed, frames, index, cursor, closing, subscription)),
                    ));
                }
                // Release a completed snapshot before waiting for another update.
                frames = None;
                let ready = changed.notified();
                tokio::pin!(ready);
                ready.as_mut().enable();
                let next = view.lock().await.environment_history.read(cursor);
                match next {
                    Ok(Some(entry)) => match entry.frames().await {
                        Ok(next) => {
                            frames = Some(next);
                            index = 0;
                            cursor += 1;
                        }
                        Err(error) => return Some((Err(error), None)),
                    },
                    Err(error) => return Some((Err(*error), None)),
                    Ok(None) => tokio::select! {
                        _ = closing.wait_for(|value| *value) => return None,
                        _ = ready => {},
                    },
                }
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn assert_observed_budget(history: &History) {
        let observed = history.memory_snapshot();
        assert_eq!(observed.retained_frames, history.entries.len());
        assert_eq!(observed.retained_encoded_bytes, history.bytes);
        assert_eq!(observed.retained_updates, history.updates);
        assert_eq!(observed.encoded_bytes_budget, MAX_HISTORY_BYTES);
        assert_eq!(observed.updates_budget, MAX_HISTORY_UPDATES);
        assert_eq!(observed.frames_budget, MAX_HISTORY_FRAMES);
        assert_eq!(observed.frame_encoded_bytes_limit, MAX_FRAME_BYTES);
        assert!(observed.retained_frames <= observed.frames_budget);
        assert!(
            observed.retained_encoded_bytes <= observed.encoded_bytes_budget
                || observed.retained_frames == 1
        );
        assert!(
            observed.retained_updates <= observed.updates_budget || observed.retained_frames == 1
        );
        let cursor = history.cursor();
        assert_eq!(history.memory_snapshot(), observed);
        assert_eq!(history.cursor(), cursor);
    }

    #[tokio::test]
    async fn memory_snapshot_reports_each_history_budget_and_singleton_exception() {
        let mut history = History::default();
        for _ in 0..MAX_HISTORY_FRAMES + 4 {
            history.publish(pb::EnvironmentDirectoryFrame::default());
            assert_observed_budget(&history);
        }
        assert_eq!(
            history.memory_snapshot().retained_frames,
            MAX_HISTORY_FRAMES
        );
        history.publish(pb::EnvironmentDirectoryFrame {
            deleted: vec!["id".into(); MAX_HISTORY_UPDATES + 1],
            ..Default::default()
        });
        assert_observed_budget(&history);
        assert_eq!(history.memory_snapshot().retained_frames, 1);
        assert_eq!(
            history.memory_snapshot().retained_updates,
            MAX_HISTORY_UPDATES + 1
        );
        history.publish(pb::EnvironmentDirectoryFrame::default());
        assert_eq!(history.memory_snapshot().retained_updates, 0);
        for _ in 0..20 {
            history.publish(pb::EnvironmentDirectoryFrame {
                deleted: vec!["x".repeat(2 * 1024 * 1024)],
                ..Default::default()
            });
            assert_observed_budget(&history);
        }
        history.publish(pb::EnvironmentDirectoryFrame {
            deleted: vec!["x".repeat(MAX_HISTORY_BYTES + 1)],
            ..Default::default()
        });
        assert_observed_budget(&history);
        assert_eq!(history.memory_snapshot().retained_frames, 1);
        assert!(history.memory_snapshot().retained_encoded_bytes > MAX_HISTORY_BYTES);
        history.publish(pb::EnvironmentDirectoryFrame::default());
        assert_observed_budget(&history);
        assert_eq!(history.memory_snapshot().retained_encoded_bytes, 0);
    }

    #[tokio::test]
    async fn history_keeps_small_frames_and_detects_a_weighted_gap() {
        let mut history = History::default();
        for _ in 0..100 {
            history.publish(pb::EnvironmentDirectoryFrame::default());
        }
        assert!(history.read(0).unwrap().is_some());
        history.publish(pb::EnvironmentDirectoryFrame {
            deleted: vec!["id".into(); MAX_HISTORY_UPDATES + 1],
            ..Default::default()
        });
        assert!(matches!(history.read(99), Err(error) if error.code() == tonic::Code::OutOfRange));
        assert!(history.read(100).unwrap().is_some());
        assert!(history.read(history.cursor()).unwrap().is_none());
        history.publish(pb::EnvironmentDirectoryFrame::default());
        assert!(history.read(100).is_err());
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::super::PublicationState;
    use super::*;
    use futures_util::StreamExt;
    use std::collections::BTreeMap;

    pub(super) fn view(count: usize) -> Arc<Mutex<View>> {
        Arc::new(Mutex::new(View {
            revision: Some(1),
            state: PublicationState::Ready,
            nodes: BTreeMap::new(),
            sources: BTreeMap::new(),
            node_members: BTreeMap::new(),
            node_member_visits: 0,
            routes: BTreeMap::new(),
            environments: (0..count)
                .map(|id| {
                    (
                        format!("{id:06}"),
                        Arc::new(pb::PublishedEnvironment {
                            node_address: format!("{id:06}{}", "x".repeat(700)),
                            ..Default::default()
                        }),
                    )
                })
                .collect(),
            environment_history: History::default(),
            environment_subscribers: Arc::new(AtomicUsize::new(0)),
        }))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_100k_snapshots_share_build_and_replay_update_then_delete() {
        let view = view(100_000);
        let cache = Mutex::new(None);
        let publication = Mutex::new(());
        let started = std::time::Instant::now();
        let (a, b, c) = tokio::join!(
            snapshot(&view, &cache, 7, &publication),
            snapshot(&view, &cache, 7, &publication),
            snapshot(&view, &cache, 7, &publication)
        );
        let ((a, sa), (b, sb), (c, sc)) = (a.unwrap(), b.unwrap(), c.unwrap());
        assert!(Arc::ptr_eq(&a, &b) && Arc::ptr_eq(&a, &c));
        eprintln!("directory coordinator records=100000 subscribers=3 snapshot_builds=1 capture_and_build_ms={:.3} frames={}", started.elapsed().as_secs_f64()*1000.0, a.frames.len());
        let closing = watch::channel(false);
        let changed = Arc::new(Notify::new());
        let mut streams = [(a, sa), (b, sb), (c, sc)].map(|(snapshot, lease)| {
            subscriber(
                view.clone(),
                changed.clone(),
                snapshot,
                closing.1.clone(),
                lease,
            )
        });
        let mut assemblies = std::array::from_fn::<_, 3, _>(|_| directory::Assembly::default());
        for (stream, assembly) in streams.iter_mut().zip(&mut assemblies) {
            assert!(assembly
                .push(stream.next().await.unwrap().unwrap())
                .unwrap()
                .is_none());
        }
        {
            let mut view = view.lock().await;
            view.environments.remove("000000");
            view.revision = Some(3);
            view.environment_history
                .publish(pb::EnvironmentDirectoryFrame {
                    epoch: 7,
                    revision: 2,
                    base_revision: 1,
                    upserts: vec![pb::PublishedEnvironment {
                        node_address: "updated".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                });
            view.environment_history
                .publish(pb::EnvironmentDirectoryFrame {
                    epoch: 7,
                    revision: 3,
                    base_revision: 2,
                    deleted: vec!["000000".into()],
                    ..Default::default()
                });
        }
        for (stream, assembly) in streams.iter_mut().zip(&mut assemblies) {
            let full = loop {
                if let Some(full) = assembly
                    .push(stream.next().await.unwrap().unwrap())
                    .unwrap()
                {
                    break full;
                }
            };
            assert_eq!(full.upserts.len(), 100_000);
            assert_eq!(full.revision, 1);
            let update = stream.next().await.unwrap().unwrap();
            assert_eq!((update.base_revision, update.revision), (1, 2));
            let delete = stream.next().await.unwrap().unwrap();
            assert_eq!((delete.base_revision, delete.revision), (2, 3));
            assert_eq!(delete.deleted, ["000000"]);
        }
        closing.0.send_replace(true);
        for stream in &mut streams {
            assert!(stream.next().await.is_none());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshot_pins_one_version_during_continuous_publication() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let view = view(10_000);
        view.lock().await.environments.insert(
            "000000".into(),
            Arc::new(pb::PublishedEnvironment {
                node_address: "1".into(),
                ..Default::default()
            }),
        );
        let publication = Arc::new(Mutex::new(()));
        let running = Arc::new(AtomicBool::new(true));
        let writer = tokio::spawn({
            let view = view.clone();
            let publication = publication.clone();
            let running = running.clone();
            async move {
                let mut revision = 1;
                while running.load(Ordering::Acquire) {
                    {
                        let _publication = publication.lock().await;
                        let mut view = view.lock().await;
                        revision += 1;
                        view.environments.insert(
                            "000000".into(),
                            Arc::new(pb::PublishedEnvironment {
                                node_address: revision.to_string(),
                                ..Default::default()
                            }),
                        );
                        view.revision = Some(revision);
                    }
                    tokio::task::yield_now().await;
                }
                revision
            }
        });
        let cache = Mutex::new(None);
        let (snapshot, _lease) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            snapshot(&view, &cache, 7, &publication),
        )
        .await
        .unwrap()
        .unwrap();
        let first = &snapshot.frames[1].upserts[0];
        assert_eq!(first.node_address, snapshot.revision.to_string());
        assert_eq!(
            snapshot
                .frames
                .iter()
                .map(|frame| frame.upserts.len())
                .sum::<usize>(),
            10_000
        );
        running.store(false, Ordering::Release);
        assert!(writer.await.unwrap() > 1);
    }

    #[tokio::test]
    async fn slow_snapshot_reports_history_gap_then_resubscribes_at_current_version() {
        let view = view(1);
        let cache = Mutex::new(None);
        let publication = Mutex::new(());
        let (snapshot, lease) = snapshot(&view, &cache, 7, &publication).await.unwrap();
        let closing = watch::channel(false);
        let mut stream = subscriber(
            view.clone(),
            Arc::new(Notify::new()),
            snapshot.clone(),
            closing.1,
            lease,
        );
        assert!(stream.next().await.unwrap().is_ok());
        {
            let mut view = view.lock().await;
            for revision in 2..=(MAX_HISTORY_FRAMES as u64 + 3) {
                view.environment_history
                    .publish(pb::EnvironmentDirectoryFrame {
                        epoch: 7,
                        base_revision: revision - 1,
                        revision,
                        ..Default::default()
                    });
                view.revision = Some(revision);
            }
        }
        for _ in 1..snapshot.frames.len() {
            assert!(stream.next().await.unwrap().is_ok());
        }
        assert_eq!(
            stream.next().await.unwrap().unwrap_err().code(),
            tonic::Code::OutOfRange
        );
        let (next, _lease) = super::snapshot(&view, &cache, 7, &publication)
            .await
            .unwrap();
        assert_eq!(next.revision, MAX_HISTORY_FRAMES as u64 + 3);
    }
}

#[cfg(test)]
#[path = "directory_retirement_tests.rs"]
mod retirement_tests;

#[cfg(test)]
mod idle_tests {
    use super::super::PublicationState;
    use super::*;
    use futures_util::StreamExt;
    use std::{collections::BTreeMap, sync::Weak, time::Duration};

    async fn next_frame(
        stream: &mut EnvironmentStream,
    ) -> Option<Result<pb::EnvironmentDirectoryFrame, Status>> {
        let mut assembly = directory::Assembly::default();
        loop {
            match assembly.push(match stream.next().await? {
                Ok(frame) => frame,
                Err(error) => return Some(Err(error)),
            }) {
                Ok(Some(frame)) => return Some(Ok(frame)),
                Ok(None) => {}
                Err(error) => return Some(Err(error.into())),
            }
        }
    }
    fn publish(view: &mut View, frame: pb::EnvironmentDirectoryFrame) -> RetiredHistory {
        let bytes = frame.encoded_len();
        view.publish_environment_history(frame, bytes)
    }
    fn capture(view: &View) -> (Arc<Snapshot>, Subscription) {
        let EnvironmentSubscription {
            revision,
            cursor,
            records,
            lease,
        } = view.environment_subscription().expect("ready view");
        let frames = directory::split(pb::EnvironmentDirectoryFrame {
            epoch: 1,
            revision,
            reset: true,
            upserts: records
                .values()
                .map(|record| record.as_ref().clone())
                .collect(),
            ..Default::default()
        })
        .unwrap();
        (
            Arc::new(Snapshot {
                revision,
                cursor,
                frames: Payload::shared(frames),
            }),
            lease,
        )
    }

    #[derive(Clone)]
    struct Context {
        view: Arc<Mutex<View>>,
        changed: Arc<Notify>,
        closing: watch::Sender<bool>,
    }
    impl Context {
        fn new() -> Self {
            Self {
                view: Arc::new(Mutex::new(View {
                    revision: Some(1),
                    state: PublicationState::Ready,
                    nodes: BTreeMap::new(),
                    sources: BTreeMap::new(),
                    node_members: BTreeMap::new(),
                    node_member_visits: 0,
                    routes: BTreeMap::new(),
                    environments: im::OrdMap::new(),
                    environment_history: History::default(),
                    environment_subscribers: Arc::new(AtomicUsize::new(0)),
                })),
                changed: Arc::new(Notify::new()),
                closing: watch::channel(false).0,
            }
        }
        async fn open(&self) -> EnvironmentStream {
            let (full, lease) = snapshot(&self.view, &Mutex::new(None), 1, &Mutex::new(()))
                .await
                .expect("ready view");
            subscriber(
                self.view.clone(),
                self.changed.clone(),
                full,
                self.closing.subscribe(),
                lease,
            )
        }
        async fn publish(
            &self,
            revision: u64,
        ) -> Option<Weak<Payload<pb::EnvironmentDirectoryFrame>>> {
            let mut view = self.view.lock().await;
            view.revision = Some(revision);
            let retired = publish(
                &mut view,
                pb::EnvironmentDirectoryFrame {
                    epoch: 1,
                    revision,
                    base_revision: revision - 1,
                    deleted: vec![format!("deleted-{revision}")],
                    ..Default::default()
                },
            );
            let weak = view
                .environment_history
                .entries
                .back()
                .map(|entry| Arc::downgrade(&entry.frame));
            drop(view);
            drop(retired);
            self.changed.notify_waiters();
            weak
        }
        async fn active(&self) -> usize {
            self.view
                .lock()
                .await
                .environment_subscribers
                .load(Ordering::Acquire)
        }
        async fn maintain(&self) {
            super::super::retire_idle_environment_history(&self.view).await;
        }
        async fn frames(&self) -> usize {
            self.view
                .lock()
                .await
                .environment_history
                .memory_snapshot()
                .retained_frames
        }
    }
    #[tokio::test]
    async fn cached_snapshot_reconnects_after_same_revision_republication() {
        let context = Context::new();
        let cache = Mutex::new(None);
        let publication = Mutex::new(());
        let first = snapshot(&context.view, &cache, 1, &publication)
            .await
            .unwrap();
        drop(first);
        let retired = {
            let mut view = context.view.lock().await;
            publish(
                &mut view,
                pb::EnvironmentDirectoryFrame {
                    epoch: 1,
                    revision: 1,
                    reset: true,
                    ..Default::default()
                },
            )
        };
        drop(retired);
        let (full, lease) = snapshot(&context.view, &cache, 1, &publication)
            .await
            .unwrap();
        let mut stream = subscriber(
            context.view.clone(),
            context.changed.clone(),
            full,
            context.closing.subscribe(),
            lease,
        );
        assert_eq!(next_frame(&mut stream).await.unwrap().unwrap().revision, 1);
        context.publish(2).await;
        let delta = next_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(delta.revision, 2);
        assert_eq!(delta.deleted, ["deleted-2"]);
    }

    #[tokio::test]
    async fn production_publish_without_subscribers_discards_history_but_keeps_cursor() {
        let context = Context::new();
        context.publish(2).await;
        context.publish(3).await;
        let view = context.view.lock().await;
        assert_eq!(view.environment_history.cursor(), 2);
        assert_eq!(
            view.environment_history.memory_snapshot().retained_frames,
            0,
            "old unconditional production publication retains an unconsumable payload"
        );
        assert_eq!(
            view.environment_history
                .memory_snapshot()
                .retained_encoded_bytes,
            0
        );
        assert_eq!(
            view.environment_history.memory_snapshot().retained_updates,
            0
        );
    }
    #[tokio::test]
    async fn unpolled_stream_owns_cursor_and_last_drop_quiet_maintenance_releases_frame() {
        let context = Context::new();
        let mut stream = context.open().await;
        assert_eq!(
            context.active().await,
            1,
            "registration precedes first poll"
        );
        let weak = context.publish(2).await.expect("live cursor retains delta");
        assert_eq!(context.frames().await, 1);
        assert!(
            next_frame(&mut stream)
                .await
                .expect("full")
                .expect("valid full")
                .reset
        );
        assert_eq!(
            next_frame(&mut stream)
                .await
                .expect("delta")
                .expect("valid delta")
                .revision,
            2
        );
        drop(stream);
        assert_eq!(context.active().await, 0);
        assert!(
            weak.upgrade().is_some(),
            "Drop itself performs no bulk reclamation"
        );
        context.maintain().await;
        assert!(
            weak.upgrade().is_none(),
            "maintenance releases the final history owner"
        );
        assert_eq!(context.frames().await, 0);
    }
    #[tokio::test]
    async fn cancelling_unpolled_stream_releases_its_single_lease() {
        let context = Context::new();
        let stream = context.open().await;
        let weak = context.publish(2).await.expect("delta");
        drop(stream);
        assert_eq!(context.active().await, 0);
        context.maintain().await;
        assert!(weak.upgrade().is_none());
    }
    #[tokio::test]
    async fn two_streams_keep_slow_consumers_history_after_fast_stream_closes() {
        let context = Context::new();
        let mut fast = context.open().await;
        let mut slow = context.open().await;
        assert_eq!(context.active().await, 2);
        assert!(
            next_frame(&mut fast)
                .await
                .expect("full")
                .expect("frame")
                .reset
        );
        context.publish(2).await;
        assert_eq!(
            next_frame(&mut fast)
                .await
                .expect("delta")
                .expect("frame")
                .revision,
            2
        );
        drop(fast);
        assert_eq!(context.active().await, 1);
        context.maintain().await;
        assert_eq!(context.frames().await, 1);
        assert!(
            next_frame(&mut slow)
                .await
                .expect("full")
                .expect("frame")
                .reset
        );
        assert_eq!(
            next_frame(&mut slow)
                .await
                .expect("delta")
                .expect("frame")
                .revision,
            2
        );
        drop(slow);
        context.maintain().await;
        assert_eq!(context.frames().await, 0);
    }
    #[tokio::test]
    async fn full_cursor_and_registration_are_atomic_against_a_publisher() {
        let context = Context::new();
        let view = context.view.lock().await;
        let (full, lease) = capture(&view);
        assert_eq!(view.environment_subscribers.load(Ordering::Acquire), 1);
        let producer = tokio::spawn({
            let context = context.clone();
            async move {
                context.publish(2).await;
            }
        });
        tokio::task::yield_now().await;
        assert!(
            !producer.is_finished(),
            "publisher waits for the same View lock"
        );
        let mut stream = subscriber(
            context.view.clone(),
            context.changed.clone(),
            full,
            context.closing.subscribe(),
            lease,
        );
        drop(view);
        producer.await.expect("publisher");
        assert_eq!(
            next_frame(&mut stream)
                .await
                .expect("full")
                .expect("frame")
                .revision,
            1
        );
        assert_eq!(
            next_frame(&mut stream)
                .await
                .expect("delta")
                .expect("frame")
                .revision,
            2
        );
    }
    #[tokio::test]
    async fn contended_last_drop_cannot_clear_a_new_subscribers_updates() {
        let context = Context::new();
        let old = context.open().await;
        context.publish(2).await;
        let view = context.view.lock().await;
        drop(old);
        assert_eq!(view.environment_subscribers.load(Ordering::Acquire), 0);
        let cleanup = tokio::spawn({
            let context = context.clone();
            async move {
                context.maintain().await;
            }
        });
        tokio::task::yield_now().await;
        assert!(!cleanup.is_finished());
        let (full, lease) = capture(&view);
        let mut new = subscriber(
            context.view.clone(),
            context.changed.clone(),
            full,
            context.closing.subscribe(),
            lease,
        );
        drop(view);
        cleanup.await.expect("maintenance");
        assert_eq!(context.active().await, 1);
        assert_eq!(
            context.frames().await,
            1,
            "zero must be rechecked under lock"
        );
        context.publish(3).await;
        assert_eq!(
            next_frame(&mut new)
                .await
                .expect("full")
                .expect("frame")
                .revision,
            2
        );
        assert_eq!(
            next_frame(&mut new)
                .await
                .expect("delta")
                .expect("frame")
                .revision,
            3
        );
        drop(new);
        context.maintain().await;
        assert_eq!(context.frames().await, 0);
    }
    #[tokio::test]
    async fn poll_cancellation_does_not_unregister_a_still_owned_stream_but_close_does() {
        let context = Context::new();
        let mut stream = context.open().await;
        next_frame(&mut stream)
            .await
            .expect("initial frame")
            .expect("full");
        assert!(
            tokio::time::timeout(Duration::from_millis(5), next_frame(&mut stream))
                .await
                .is_err()
        );
        assert_eq!(
            context.active().await,
            1,
            "cancelling next() does not drop the stream"
        );
        context.closing.send_replace(true);
        assert!(next_frame(&mut stream).await.is_none());
        assert_eq!(context.active().await, 0);
    }
    #[tokio::test]
    async fn active_slow_stream_keeps_gap_contract_and_reconnect_starts_from_current_full() {
        let context = Context::new();
        let mut stream = context.open().await;
        for revision in 2..=(MAX_HISTORY_FRAMES as u64 + 2) {
            context.publish(revision).await;
        }
        assert_eq!(context.frames().await, MAX_HISTORY_FRAMES);
        assert!(
            next_frame(&mut stream)
                .await
                .expect("initial")
                .expect("frame")
                .reset
        );
        assert_eq!(
            next_frame(&mut stream)
                .await
                .expect("gap")
                .expect_err("gap status")
                .code(),
            tonic::Code::OutOfRange
        );
        assert_eq!(context.active().await, 0);
        context.maintain().await;
        assert_eq!(context.frames().await, 0);
        let mut new = context.open().await;
        let full = next_frame(&mut new)
            .await
            .expect("new full")
            .expect("frame");
        assert!(full.reset);
        assert_eq!(full.revision, MAX_HISTORY_FRAMES as u64 + 2);
        assert!(full.upserts.is_empty());
    }
    #[tokio::test]
    async fn reconnect_after_idle_retirement_returns_current_visible_records_not_deleted_history() {
        let context = Context::new();
        let published = |id: &str| pb::PublishedEnvironment {
            record: Some(pb::EnvironmentRecord {
                spec: Some(pb::EnvironmentSpec {
                    id: id.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        {
            let mut view = context.view.lock().await;
            view.environments
                .insert("visible".into(), Arc::new(published("visible")));
            view.environments
                .insert("gone".into(), Arc::new(published("gone")));
        }
        let mut old = context.open().await;
        assert_eq!(
            next_frame(&mut old)
                .await
                .expect("old full")
                .expect("frame")
                .upserts
                .len(),
            2
        );
        drop(old);
        {
            let mut view = context.view.lock().await;
            view.environments.remove("gone");
            view.revision = Some(2);
            let retired = publish(
                &mut view,
                pb::EnvironmentDirectoryFrame {
                    epoch: 1,
                    revision: 2,
                    base_revision: 1,
                    deleted: vec!["gone".into()],
                    ..Default::default()
                },
            );
            drop(view);
            drop(retired);
        }
        assert_eq!(context.frames().await, 0);
        let mut new = context.open().await;
        let full = next_frame(&mut new)
            .await
            .expect("current full")
            .expect("frame");
        assert!(full.reset);
        assert_eq!(full.revision, 2);
        assert_eq!(full.upserts.len(), 1);
        assert_eq!(
            full.upserts[0]
                .record
                .as_ref()
                .expect("record")
                .spec
                .as_ref()
                .expect("spec")
                .id,
            "visible"
        );
        assert!(
            full.deleted.is_empty(),
            "new connection resets from current View, not an old cursor"
        );
    }
    #[tokio::test]
    async fn oversized_frame_errors_and_failed_initial_subscription_do_not_leak_leases() {
        let context = Context::new();
        let mut stream = context.open().await;
        next_frame(&mut stream)
            .await
            .expect("initial")
            .expect("frame");
        {
            let mut view = context.view.lock().await;
            let retired = publish(
                &mut view,
                pb::EnvironmentDirectoryFrame {
                    deleted: vec!["x".repeat(MAX_FRAME_BYTES + 1)],
                    ..Default::default()
                },
            );
            drop(view);
            drop(retired);
        }
        context.changed.notify_waiters();
        assert_eq!(
            next_frame(&mut stream)
                .await
                .expect("error")
                .expect_err("hard frame bound")
                .code(),
            tonic::Code::ResourceExhausted
        );
        assert_eq!(context.active().await, 0);
        {
            let mut view = context.view.lock().await;
            view.environments.insert(
                "oversized".into(),
                Arc::new(pb::PublishedEnvironment {
                    record: Some(pb::EnvironmentRecord {
                        spec: Some(pb::EnvironmentSpec {
                            env: [("BLOB".into(), "x".repeat(MAX_FRAME_BYTES + 1))]
                                .into_iter()
                                .collect(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            );
            drop(view);
            let error = snapshot(&context.view, &Mutex::new(None), 1, &Mutex::new(()))
                .await
                .err()
                .expect("initial full frame too large");
            assert_eq!(error.code(), tonic::Code::ResourceExhausted);
            assert_eq!(context.active().await, 0);
        }
    }
}
