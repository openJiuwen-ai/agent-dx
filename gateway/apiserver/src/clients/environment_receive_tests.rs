//! Real large payloads exercise receive cancellation and blocking-result ownership.
use super::*;
use std::{future::Future, thread::ThreadId};
use tokio::sync::oneshot;
use tokio_stream::wrappers::ReceiverStream;

type ThreadObservation = (ThreadId, String);
pub(super) type ReleaseSender = oneshot::Sender<ThreadObservation>;

#[derive(Default)]
pub(super) struct Probe {
    pub assembly_release: Option<ReleaseSender>,
    pub measured: Option<oneshot::Sender<(Weight, ThreadObservation)>>,
}

pub(super) fn thread_observation() -> ThreadObservation {
    let thread = std::thread::current();
    (thread.id(), thread.name().unwrap_or_default().into())
}

fn run_test(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .thread_name("directory-receive-pool")
        .build()
        .unwrap()
        .block_on(test);
}

async fn wait_for(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn assert_pool(observed: ThreadObservation, label: &str) {
    eprintln!(
        "receive payload {label}: async={:?} observed={:?} name={}",
        std::thread::current().id(),
        observed.0,
        observed.1
    );
    assert_ne!(observed.0, std::thread::current().id(), "{label}");
    assert_eq!(observed.1, "directory-receive-pool", "{label}");
}

async fn released_on_pool(released: oneshot::Receiver<ThreadObservation>, label: &str) {
    assert_pool(
        tokio::time::timeout(Duration::from_secs(30), released)
            .await
            .unwrap()
            .unwrap(),
        label,
    );
}

fn large_frame() -> pb::EnvironmentDirectoryFrame {
    let frame = pb::EnvironmentDirectoryFrame {
        epoch: 7,
        revision: 1,
        reset: true,
        upserts: (0..100_000)
            .map(|id| pb::PublishedEnvironment {
                record: Some(pb::EnvironmentRecord {
                    spec: Some(pb::EnvironmentSpec {
                        id: format!("env-{id}"),
                        tenant_id: "tenant".into(),
                        ..Default::default()
                    }),
                    assignment: Some(pb::Assignment {
                        environment_id: format!("env-{id}"),
                        node_id: "node".into(),
                        generation: 1,
                        ..Default::default()
                    }),
                    revision: 1,
                    ..Default::default()
                }),
                node_address: "x".repeat(700),
                relay_address: "node:9443".into(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    assert!(frame.encoded_len() > adx_protocol::directory::MAX_FRAME_BYTES);
    frame
}

async fn unfinished_batch(exit: &str) {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let (released, release) = oneshot::channel();
    metrics.receive_probe.lock().unwrap().assembly_release = Some(released);
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    let mut frames =
        tokio::task::spawn_blocking(|| adx_protocol::directory::split(large_frame()).unwrap())
            .await
            .unwrap();
    // Fill the entire temporary batch, withholding only END.
    frames.pop().unwrap();
    let count = frames.len() as u64;
    for frame in frames {
        tx.send(Ok(frame)).await.unwrap();
    }
    wait_for(|| {
        metrics.received_frames.load(Ordering::Relaxed) == count && metrics.pending_count() == 0
    })
    .await;
    assert_eq!(directory.read().await.unwrap().cursor(), None);
    assert!(!metrics.initial_sync_complete());
    match exit {
        "eof" => {
            drop(tx);
            assert_eq!(task.await.unwrap().0.unwrap_err().code(), Code::Unavailable);
        }
        "error" => {
            tx.send(Err(Status::unavailable("disconnect")))
                .await
                .unwrap();
            assert_eq!(task.await.unwrap().0.unwrap_err().code(), Code::Unavailable);
        }
        "abort" => {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        }
        _ => unreachable!(),
    }
    // The notification is emitted only after the real Assembly has been dropped.
    released_on_pool(release, exit).await;
    assert_eq!(metrics.queue_usage().frames, 0);
    assert_eq!(metrics.pending_count(), 0);
    assert_eq!(directory.read().await.unwrap().cursor(), None);
}

#[test]
fn unfinished_batch_eof_releases_on_pool() {
    run_test(unfinished_batch("eof"));
}

#[test]
fn unfinished_batch_stream_error_releases_on_pool() {
    run_test(unfinished_batch("error"));
}

#[test]
fn unfinished_batch_outer_abort_releases_on_pool() {
    run_test(unfinished_batch("abort"));
}

#[test]
fn abandoned_completed_blocking_result_releases_on_pool() {
    run_test(async {
        let (released, release) = oneshot::channel();
        let job = tokio::task::spawn_blocking(move || {
            let mut payload = ReceivePayload::new(large_frame());
            payload.released = Some(released);
            payload
        });
        // The completed blocking result is now owned by the JoinHandle. Drop it
        // on the async thread without ever taking the result, as cancellation can.
        wait_for(|| job.is_finished()).await;
        drop(job);
        released_on_pool(release, "abandoned completed result").await;
    });
}

#[test]
fn completed_batch_weight_is_measured_on_pool() {
    run_test(async {
        let directory = Arc::new(DirectoryLock::default());
        let metrics = Arc::new(DirectoryMetrics::default());
        let (measured, measurement) = oneshot::channel();
        metrics.receive_probe.lock().unwrap().measured = Some(measured);
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let task = tokio::spawn({
            let directory = directory.clone();
            let metrics = metrics.clone();
            async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
        });
        let (frames, expected) = tokio::task::spawn_blocking(|| {
            let frame = large_frame();
            let weight = Weight {
                updates: 100_000,
                bytes: frame.encoded_len(),
            };
            (adx_protocol::directory::split(frame).unwrap(), weight)
        })
        .await
        .unwrap();
        for frame in frames {
            tx.send(Ok(frame)).await.unwrap();
        }
        let (weight, thread) = tokio::time::timeout(Duration::from_secs(30), measurement)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(weight, expected);
        assert_pool(thread, "completed batch encoded_len");
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1 || task.is_finished())
            .await;
        if task.is_finished() {
            panic!("watch ended before publication: {:?}", task.await.unwrap());
        }
        assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 1)));
        assert_eq!(metrics.applied_updates.load(Ordering::Relaxed), 100_000);
        assert_eq!(
            metrics.applied_bytes.load(Ordering::Relaxed),
            expected.bytes as u64
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::task::spawn_blocking(move || drop(directory))
            .await
            .unwrap();
    });
}
