use super::{pb, PublicationState, View};
use adx_protocol::directory;
use futures_util::{stream, Stream};
use prost::Message;
use std::{collections::VecDeque, pin::Pin, sync::Arc};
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

#[derive(Default)]
pub(super) struct History {
    entries: VecDeque<Arc<Entry>>,
    next: u64,
    bytes: usize,
    updates: usize,
}

impl History {
    #[cfg(test)]
    fn publish(&mut self, frame: pb::EnvironmentDirectoryFrame) {
        let bytes = frame.encoded_len();
        self.publish_prepared(frame, bytes);
    }

    pub(super) fn publish_prepared(
        &mut self,
        frame: pb::EnvironmentDirectoryFrame,
        bytes: usize,
    ) -> Vec<Arc<Entry>> {
        let mut retired = Vec::new();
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
                retired.push(entry);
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
) -> Result<Arc<Snapshot>, Status> {
    let mut cached = cache.lock().await;
    let (revision, cursor, records) = {
        // Wait for an in-progress publisher, then pin its complete tree root.
        // Release both guards before traversal and construction.
        let _publication = publication.lock().await;
        let view = view.lock().await;
        if view.state != PublicationState::Ready {
            return Err(Status::unavailable("environment publication not ready"));
        }
        let revision = view
            .revision
            .ok_or_else(|| Status::unavailable("environment publication has no revision"))?;
        if let Some(snapshot) = &*cached {
            if snapshot.revision == revision {
                return Ok(snapshot.clone());
            }
        }
        (
            revision,
            view.environment_history.cursor(),
            view.environments.clone(),
        )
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
    Ok(snapshot)
}

pub(super) fn subscriber(
    view: Arc<Mutex<View>>,
    changed: Arc<Notify>,
    snapshot: Arc<Snapshot>,
    closing: watch::Receiver<bool>,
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
        )),
        |state| async move {
            let (view, changed, mut frames, mut index, mut cursor, mut closing) = state?;
            loop {
                if *closing.borrow() {
                    return None;
                }
                if let Some(frame) = frames.as_ref().and_then(|frames| frames.get(index)) {
                    let frame = frame.clone();
                    index += 1;
                    return Some((
                        Ok(frame),
                        Some((view, changed, frames, index, cursor, closing)),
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
        let (a, b, c) = (a.unwrap(), b.unwrap(), c.unwrap());
        assert!(Arc::ptr_eq(&a, &b) && Arc::ptr_eq(&a, &c));
        eprintln!("directory coordinator records=100000 subscribers=3 snapshot_builds=1 capture_and_build_ms={:.3} frames={}", started.elapsed().as_secs_f64()*1000.0, a.frames.len());
        let closing = watch::channel(false);
        let changed = Arc::new(Notify::new());
        let mut streams = [a, b, c]
            .map(|snapshot| subscriber(view.clone(), changed.clone(), snapshot, closing.1.clone()));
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
        let snapshot = tokio::time::timeout(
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
        let snapshot = snapshot(&view, &cache, 7, &publication).await.unwrap();
        let closing = watch::channel(false);
        let mut stream = subscriber(
            view.clone(),
            Arc::new(Notify::new()),
            snapshot.clone(),
            closing.1,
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
        let next = super::snapshot(&view, &cache, 7, &publication)
            .await
            .unwrap();
        assert_eq!(next.revision, MAX_HISTORY_FRAMES as u64 + 3);
    }
}

#[cfg(test)]
#[path = "directory_retirement_tests.rs"]
mod retirement_tests;
