use super::{pb, DirectoryHistoryMemorySnapshot, View};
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
use tokio::sync::{watch, Mutex, Notify};
use tonic::Status;

pub(super) const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_HISTORY_BYTES: usize = 32 * 1024 * 1024;
const MAX_HISTORY_UPDATES: usize = 8192;
const MAX_HISTORY_FRAMES: usize = 4096;

pub type EnvironmentStream =
    Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;

struct Entry {
    frame: Option<Arc<pb::EnvironmentDirectoryFrame>>,
    updates: usize,
    bytes: usize,
}

/// Detached payloads must be dropped after releasing the View mutex.
pub(super) struct RetiredHistory {
    entries: VecDeque<Entry>,
}
impl Drop for RetiredHistory {
    fn drop(&mut self) {
        self.entries.clear();
    }
}

/// One lease per returned Environment stream, including an unpolled stream.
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
    entries: VecDeque<Entry>,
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
        RetiredHistory {
            entries: std::mem::take(&mut self.entries),
        }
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

    pub(super) fn publish(&mut self, frame: pb::EnvironmentDirectoryFrame) {
        let bytes = frame.encoded_len();
        let entry = if bytes > MAX_FRAME_BYTES {
            // Keep a cursor for the rejected frame so a reader cannot skip it.
            Entry {
                frame: None,
                updates: 0,
                bytes: 0,
            }
        } else {
            Entry {
                updates: frame.upserts.len() + frame.deleted.len(),
                frame: Some(Arc::new(frame)),
                bytes,
            }
        };
        self.updates += entry.updates;
        self.bytes += entry.bytes;
        self.entries.push_back(entry);
        self.next += 1;
        // Retain an oversized singleton within the hard limit. Empty frames
        // still account for a cursor and memory in the frame-count limit.
        while self.entries.len() > 1
            && (self.bytes > MAX_HISTORY_BYTES
                || self.updates > MAX_HISTORY_UPDATES
                || self.entries.len() > MAX_HISTORY_FRAMES)
        {
            if let Some(entry) = self.entries.pop_front() {
                self.bytes -= entry.bytes;
                self.updates -= entry.updates;
            }
        }
    }

    pub(super) fn cursor(&self) -> u64 {
        self.next
    }

    fn read(&self, cursor: u64) -> Result<Option<Arc<pb::EnvironmentDirectoryFrame>>, Box<Status>> {
        if cursor == self.next {
            return Ok(None);
        }
        let oldest = self.next - self.entries.len() as u64;
        let offset = cursor
            .checked_sub(oldest)
            .and_then(|offset| usize::try_from(offset).ok());
        let entry = offset
            .and_then(|offset| self.entries.get(offset))
            .ok_or_else(|| {
                Status::out_of_range("environment history lost; resubscribe for full snapshot")
            })?;
        entry
            .frame
            .clone()
            .map(Some)
            .ok_or_else(|| Box::new(frame_too_large()))
    }
}

pub(super) fn frame_too_large() -> Status {
    Status::resource_exhausted("environment directory frame exceeds 64 MiB encoded hard limit")
}

pub(super) fn subscriber(
    view: Arc<Mutex<View>>,
    changed: Arc<Notify>,
    full: pb::EnvironmentDirectoryFrame,
    cursor: u64,
    closing: watch::Receiver<bool>,
    subscription: Subscription,
) -> EnvironmentStream {
    // Tonic backpressure stops the cursor here. A blocked subscriber retains
    // no private backlog, and only clones the next frame when asked for it.
    Box::pin(stream::unfold(
        Some((view, changed, Some(full), cursor, closing, subscription)),
        |state| async move {
            let (view, changed, full, mut cursor, mut closing, subscription) = state?;
            if *closing.borrow() {
                return None;
            }
            if let Some(full) = full {
                return Some((
                    Ok(full),
                    Some((view, changed, None, cursor, closing, subscription)),
                ));
            }
            loop {
                let ready = changed.notified();
                tokio::pin!(ready);
                ready.as_mut().enable();
                let next = view.lock().await.environment_history.read(cursor);
                match next {
                    Ok(Some(frame)) => {
                        cursor += 1;
                        break Some((
                            Ok(frame.as_ref().clone()),
                            Some((
                                view.clone(),
                                changed.clone(),
                                None,
                                cursor,
                                closing,
                                subscription,
                            )),
                        ));
                    }
                    Err(error) => break Some((Err(*error), None)),
                    Ok(None) => tokio::select! {
                        _ = closing.wait_for(|value| *value) => break None,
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
        assert!(observed.retained_encoded_bytes <= observed.frame_encoded_bytes_limit);
        let cursor = history.cursor();
        assert_eq!(history.memory_snapshot(), observed);
        assert_eq!(history.cursor(), cursor);
    }

    #[test]
    fn memory_snapshot_reports_each_history_budget_and_singleton_exception() {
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

    #[test]
    fn history_keeps_small_frames_and_detects_a_weighted_gap() {
        let mut history = History::default();
        for _ in 0..100 {
            history.publish(pb::EnvironmentDirectoryFrame::default());
        }
        assert!(history.read(0).unwrap().is_some());
        let large = pb::EnvironmentDirectoryFrame {
            deleted: vec!["id".into(); MAX_HISTORY_UPDATES + 1],
            ..Default::default()
        };
        history.publish(large);
        assert_eq!(
            history.read(99).unwrap_err().code(),
            tonic::Code::OutOfRange
        );
        assert!(history.read(100).unwrap().is_some());
        assert!(history.read(history.cursor()).unwrap().is_none());
        history.publish(pb::EnvironmentDirectoryFrame::default());
        assert_eq!(
            history.read(100).unwrap_err().code(),
            tonic::Code::OutOfRange
        );
    }
}

#[cfg(test)]
mod idle_tests {
    use super::super::PublicationState;
    use super::*;
    use futures_util::StreamExt;
    use std::{collections::BTreeMap, sync::Weak, time::Duration};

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
                    environments: BTreeMap::new(),
                    environment_history: History::default(),
                    environment_subscribers: Arc::new(AtomicUsize::new(0)),
                })),
                changed: Arc::new(Notify::new()),
                closing: watch::channel(false).0,
            }
        }
        async fn open(&self) -> EnvironmentStream {
            let view = self.view.lock().await;
            let (full, cursor, lease) = view.environment_subscription(1).expect("ready view");
            drop(view);
            subscriber(
                self.view.clone(),
                self.changed.clone(),
                full,
                cursor,
                self.closing.subscribe(),
                lease,
            )
        }
        async fn publish(&self, revision: u64) -> Option<Weak<pb::EnvironmentDirectoryFrame>> {
            let mut view = self.view.lock().await;
            view.revision = Some(revision);
            let retired = view.publish_environment_history(pb::EnvironmentDirectoryFrame {
                epoch: 1,
                revision,
                base_revision: revision - 1,
                deleted: vec![format!("deleted-{revision}")],
                ..Default::default()
            });
            let weak = view
                .environment_history
                .entries
                .back()
                .and_then(|entry| entry.frame.as_ref())
                .map(Arc::downgrade);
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
            stream
                .next()
                .await
                .expect("full")
                .expect("valid full")
                .reset
        );
        assert_eq!(
            stream
                .next()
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
        assert!(fast.next().await.expect("full").expect("frame").reset);
        context.publish(2).await;
        assert_eq!(
            fast.next().await.expect("delta").expect("frame").revision,
            2
        );
        drop(fast);
        assert_eq!(context.active().await, 1);
        context.maintain().await;
        assert_eq!(context.frames().await, 1);
        assert!(slow.next().await.expect("full").expect("frame").reset);
        assert_eq!(
            slow.next().await.expect("delta").expect("frame").revision,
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
        let (full, cursor, lease) = view
            .environment_subscription(1)
            .expect("snapshot and registration");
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
            cursor,
            context.closing.subscribe(),
            lease,
        );
        drop(view);
        producer.await.expect("publisher");
        assert_eq!(
            stream.next().await.expect("full").expect("frame").revision,
            1
        );
        assert_eq!(
            stream.next().await.expect("delta").expect("frame").revision,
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
        let (full, cursor, lease) = view
            .environment_subscription(1)
            .expect("new subscriber under lock");
        let mut new = subscriber(
            context.view.clone(),
            context.changed.clone(),
            full,
            cursor,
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
        assert_eq!(new.next().await.expect("full").expect("frame").revision, 2);
        assert_eq!(new.next().await.expect("delta").expect("frame").revision, 3);
        drop(new);
        context.maintain().await;
        assert_eq!(context.frames().await, 0);
    }
    #[tokio::test]
    async fn poll_cancellation_does_not_unregister_a_still_owned_stream_but_close_does() {
        let context = Context::new();
        let mut stream = context.open().await;
        stream.next().await.expect("initial frame").expect("full");
        assert!(
            tokio::time::timeout(Duration::from_millis(5), stream.next())
                .await
                .is_err()
        );
        assert_eq!(
            context.active().await,
            1,
            "cancelling next() does not drop the stream"
        );
        context.closing.send_replace(true);
        assert!(stream.next().await.is_none());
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
        assert!(stream.next().await.expect("initial").expect("frame").reset);
        assert_eq!(
            stream
                .next()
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
        let full = new.next().await.expect("new full").expect("frame");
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
                .insert("visible".into(), published("visible"));
            view.environments.insert("gone".into(), published("gone"));
        }
        let mut old = context.open().await;
        assert_eq!(
            old.next()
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
            let retired = view.publish_environment_history(pb::EnvironmentDirectoryFrame {
                epoch: 1,
                revision: 2,
                base_revision: 1,
                deleted: vec!["gone".into()],
                ..Default::default()
            });
            drop(view);
            drop(retired);
        }
        assert_eq!(context.frames().await, 0);
        let mut new = context.open().await;
        let full = new.next().await.expect("current full").expect("frame");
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
        stream.next().await.expect("initial").expect("frame");
        {
            let mut view = context.view.lock().await;
            let retired = view.publish_environment_history(pb::EnvironmentDirectoryFrame {
                deleted: vec!["x".repeat(MAX_FRAME_BYTES + 1)],
                ..Default::default()
            });
            drop(view);
            drop(retired);
        }
        context.changed.notify_waiters();
        assert_eq!(
            stream
                .next()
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
                pb::PublishedEnvironment {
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
                },
            );
            let error = view
                .environment_subscription(1)
                .err()
                .expect("initial full frame too large");
            assert_eq!(error.code(), tonic::Code::ResourceExhausted);
            assert_eq!(view.environment_subscribers.load(Ordering::Acquire), 0);
        }
    }
}
