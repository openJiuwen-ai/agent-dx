use super::*;
use futures_util::{poll, StreamExt};
use std::{future::Future, thread::ThreadId, time::Duration};
use tokio::sync::oneshot;

type Release = oneshot::Receiver<(ThreadId, String)>;

fn run(test: impl Future<Output = ()>) {
    // Async work stays on this test thread. Only the blocking pool gets this name.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .thread_name("directory-release-pool")
        .build()
        .unwrap()
        .block_on(test);
}

fn observe<T: Default + Send + 'static>(payload: &mut Arc<Payload<T>>) -> Release {
    let (send, receive) = oneshot::channel();
    Arc::get_mut(payload).unwrap().released = Some(send);
    receive
}

async fn released_on_pool(released: Release, label: &str) {
    let (thread, name) = tokio::time::timeout(Duration::from_secs(10), released)
        .await
        .unwrap()
        .unwrap();
    eprintln!(
        "directory retirement {label}: async={:?} destructor={thread:?} name={name}",
        std::thread::current().id()
    );
    assert_ne!(thread, std::thread::current().id(), "{label}");
    assert_eq!(name, "directory-release-pool", "{label}");
}

fn large_frame() -> pb::EnvironmentDirectoryFrame {
    let frame = pb::EnvironmentDirectoryFrame {
        epoch: 7,
        revision: 1,
        reset: true,
        upserts: (0..100_000)
            .map(|_| pb::PublishedEnvironment {
                node_address: "x".repeat(700),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    assert!(frame.encoded_len() > directory::MAX_FRAME_BYTES);
    frame
}

async fn evict_history(keep_reader: bool) {
    let mut history = History::default();
    history.publish(large_frame());
    let memory = history.memory_snapshot();
    assert_eq!(memory.retained_frames, 1);
    assert!(memory.retained_encoded_bytes > memory.frame_encoded_bytes_limit);
    let entry = Arc::get_mut(history.entries.back_mut().unwrap()).unwrap();
    let raw_released = observe(&mut entry.frame);
    let mut chunks = Payload::shared(directory::split((**entry.frame).clone()).unwrap());
    let chunks_released = observe(&mut chunks);
    assert!(entry.chunks.set(Ok(chunks)).is_ok());
    let reader = keep_reader.then(|| history.read(0).unwrap().unwrap());
    let retired = history.publish_prepared(
        pb::EnvironmentDirectoryFrame {
            epoch: 7,
            revision: 2,
            base_revision: 1,
            deleted: vec!["one-record".into()],
            ..Default::default()
        },
        32,
    );
    assert_eq!(retired.len(), 1);
    assert!(history.read(0).is_err());
    drop(retired);
    if let Some(reader) = reader {
        // The in-flight reader can outlive history eviction and retain chunks
        // even after it releases the Entry holding the original unsplit frame.
        let chunks = reader.frames().await.unwrap();
        drop(reader);
        released_on_pool(raw_released, "history raw with reader").await;
        drop(chunks);
    } else {
        released_on_pool(raw_released, "history raw without reader").await;
    }
    released_on_pool(chunks_released, "history chunks").await;
}

#[test]
fn history_eviction_releases_raw_and_chunks_on_pool() {
    run(evict_history(false));
}

#[test]
fn history_reader_outliving_eviction_releases_on_pool() {
    run(evict_history(true));
}

enum Finish {
    Complete,
    Cancel,
    Close,
}

async fn finish_slow_snapshot(finish: Finish) {
    let view = super::snapshot_tests::view(100_000);
    let cache = Mutex::new(None);
    let publication = Mutex::new(());
    let (mut old, lease) = snapshot(&view, &cache, 7, &publication).await.unwrap();
    drop(cache.lock().await.take());
    let mut released = observe(&mut Arc::get_mut(&mut old).unwrap().frames);
    *cache.lock().await = Some(old.clone());
    let count = old.frames.len();
    let old_snapshot = Arc::downgrade(&old);
    let closing = watch::channel(false);
    let mut stream = subscriber(view.clone(), Arc::new(Notify::new()), old, closing.1, lease);
    assert!(stream.next().await.unwrap().unwrap().reset); // BEGIN only.
    view.lock().await.revision = Some(2);
    let (new, _lease) = snapshot(&view, &cache, 7, &publication).await.unwrap();
    assert_eq!(new.revision, 2);
    tokio::time::timeout(Duration::from_secs(10), async {
        while old_snapshot.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    match finish {
        Finish::Complete => {
            for _ in 1..count {
                assert_eq!(stream.next().await.unwrap().unwrap().revision, 1);
            }
            // Poll past END: the subscriber releases the completed old batch
            // and waits for another update, while the new cache remains live.
            assert!(poll!(stream.next()).is_pending());
            released_on_pool(released, "slow snapshot completion").await;
        }
        Finish::Cancel => {
            let (ready, waiting) = oneshot::channel();
            let task = tokio::spawn(async move {
                let _stream = stream;
                ready.send(()).unwrap();
                std::future::pending::<()>().await;
            });
            waiting.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            released_on_pool(released, "cancelled slow snapshot").await;
        }
        Finish::Close => {
            closing.0.send_replace(true);
            assert!(stream.next().await.is_none());
            released_on_pool(released, "closed slow snapshot").await;
        }
    }
    assert!(Arc::ptr_eq(cache.lock().await.as_ref().unwrap(), &new));
}

#[test]
fn slow_snapshot_completion_releases_final_frames_on_pool() {
    run(finish_slow_snapshot(Finish::Complete));
}

#[test]
fn slow_snapshot_cancellation_releases_final_frames_on_pool() {
    run(finish_slow_snapshot(Finish::Cancel));
}

#[test]
fn slow_snapshot_close_releases_final_frames_on_pool() {
    run(finish_slow_snapshot(Finish::Close));
}
