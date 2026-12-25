//! Contract tests exercise the same paired tasks used by the gRPC watcher.
use super::*;
use futures_util::stream;
use tokio_stream::wrappers::ReceiverStream;

fn frame(revision: u64, base_revision: u64, reset: bool) -> pb::EnvironmentDirectoryFrame {
    pb::EnvironmentDirectoryFrame {
        epoch: 7,
        revision,
        base_revision,
        reset,
        ..Default::default()
    }
}

async fn wait_for(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn receive_continues_while_directory_write_lock_is_blocked() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    tx.send(Ok(frame(1, 0, true))).await.unwrap();
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
    let held = directory.write().await.unwrap();
    for revision in 2..=6 {
        tx.send(Ok(frame(revision, revision - 1, false)))
            .await
            .unwrap();
    }
    wait_for(|| metrics.received_frames.load(Ordering::Relaxed) == 6).await;
    assert_eq!(metrics.applied_frames.load(Ordering::Relaxed), 1);
    // Dequeued/currently executing work remains charged while waiting for lock.
    assert_eq!(metrics.queue_usage().frames, 5);
    drop(held);
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 6).await;
    assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 6)));
    assert!(
        metrics.batches.load(Ordering::Relaxed) < metrics.applied_frames.load(Ordering::Relaxed)
    );
    tx.send(Err(Status::unavailable("disconnect")))
        .await
        .unwrap();
    assert_eq!(task.await.unwrap().0.unwrap_err().code(), Code::Unavailable);
    assert_eq!(metrics.queue_usage().frames, 0);
    assert_eq!(
        directory
            .read()
            .await
            .unwrap()
            .get("absent")
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn cancellation_invalidates_cached_reads_and_releases_executing_budget() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    tx.send(Ok(frame(1, 0, true))).await.unwrap();
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
    let held = directory.write().await.unwrap();
    tx.send(Ok(frame(2, 1, false))).await.unwrap();
    wait_for(|| metrics.queue_usage().frames == 1).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(held);
    wait_for(|| metrics.queue_usage().frames == 0).await;
    assert_eq!(
        directory
            .read()
            .await
            .unwrap()
            .get("absent")
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(metrics.pending_count(), 0);
    drop(tx);
}

#[tokio::test]
async fn invalid_sequence_clears_and_a_new_session_cannot_apply_old_work() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let frames = vec![Ok(frame(1, 0, true)), Ok(frame(3, 2, false))];
    let (result, _) = run(
        directory.clone(),
        stream::iter(frames).chain(stream::pending()),
        metrics.clone(),
        false,
        false,
    )
    .await;
    assert_eq!(result.unwrap_err().code(), Code::OutOfRange);
    assert_eq!(directory.read().await.unwrap().cursor(), None);
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    tx.send(Ok(frame(10, 0, true))).await.unwrap();
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) >= 2).await;
    assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 10)));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn oversized_singleton_blocks_later_admission_until_apply_or_cancellation() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    tx.send(Ok(frame(1, 0, true))).await.unwrap();
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
    let held = directory.write().await.unwrap();
    let mut large = frame(2, 1, false);
    large.deleted = (0..LIMITS.updates + 1)
        .map(|id| format!("environment-{id}"))
        .collect();
    tx.send(Ok(large)).await.unwrap();
    tx.send(Ok(frame(3, 2, false))).await.unwrap();
    wait_for(|| metrics.received_frames.load(Ordering::Relaxed) == 3).await;
    assert_eq!(metrics.queue_usage().updates, LIMITS.updates + 1);
    assert_eq!(metrics.queue_usage().frames, 1);
    assert_eq!(metrics.queue_usage().oversized_frames, 1);
    drop(held);
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 3).await;
    assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 3)));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    wait_for(|| metrics.queue_usage().frames == 0 && metrics.pending_count() == 0).await;
}

#[tokio::test]
async fn hard_size_limit_is_terminal_and_does_not_leave_a_reservation() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let mut huge = frame(1, 0, true);
    huge.deleted = vec!["x".repeat(LIMITS.max_frame_bytes)];
    let (result, synchronized) = run(
        directory.clone(),
        stream::iter([Ok(huge)]),
        metrics.clone(),
        false,
        false,
    )
    .await;
    assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
    assert!(synchronized.is_none());
    assert_eq!(metrics.queue_usage().frames, 0);
    assert_eq!(metrics.pending_count(), 0);
    assert_eq!(directory.read().await.unwrap().cursor(), None);
}

#[tokio::test]
async fn reset_boundary_and_empty_frames_preserve_wire_order() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    for frame in [
        frame(1, 0, true),
        frame(2, 1, false),
        frame(10, 0, true),
        frame(11, 10, false),
    ] {
        tx.send(Ok(frame)).await.unwrap();
    }
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 4).await;
    assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 11)));
    assert_eq!(metrics.applied_updates.load(Ordering::Relaxed), 0);
    assert!(metrics.batches.load(Ordering::Relaxed) >= 4);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[test]
fn fallback_metrics_count_cancellation_and_all_outcomes_without_labels_from_errors() {
    let metrics = DirectoryMetrics::default();
    drop(metrics.fallback());
    for result in [
        Ok(()),
        Err(Status::not_found("absent")),
        Err(Status::unavailable("private detail")),
    ] {
        let mut guard = metrics.fallback();
        guard.finish(&result);
    }
    let text = metrics.render();
    for outcome in ["hit", "not_found", "error", "cancelled"] {
        assert!(text.contains(&format!(
            "adx_api_directory_unsynchronized_fallbacks_total{{outcome=\"{outcome}\"}} 1\n"
        )));
    }
    assert!(!text.contains("private detail"));
}

#[tokio::test]
async fn normal_stream_end_invalidates_the_previous_synchronized_directory() {
    let directory = Arc::new(DirectoryLock::default());
    let metrics = Arc::new(DirectoryMetrics::default());
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let task = tokio::spawn({
        let directory = directory.clone();
        let metrics = metrics.clone();
        async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
    });
    tx.send(Ok(frame(1, 0, true))).await.unwrap();
    wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
    drop(tx);
    assert_eq!(task.await.unwrap().0.unwrap_err().code(), Code::Unavailable);
    assert_eq!(directory.read().await.unwrap().cursor(), None);
    assert_eq!(metrics.queue_usage().frames, 0);
    assert_eq!(metrics.pending_count(), 0);
}

#[test]
fn decoder_size_failure_is_terminal_but_history_gap_keeps_its_code() {
    assert_eq!(directory_stream_error(Status::out_of_range("Error, decoded message length too large: found 67108865 bytes, the limit is: 67108864 bytes")).code(), Code::ResourceExhausted);
    assert_eq!(
        directory_stream_error(Status::out_of_range("environment directory history gap")).code(),
        Code::OutOfRange
    );
}

pub(super) fn entry(id: &str, tenant: &str) -> pb::PublishedEnvironment {
    pb::PublishedEnvironment {
        record: Some(pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: id.into(),
                tenant_id: tenant.into(),
                ..Default::default()
            }),
            assignment: Some(pb::Assignment {
                environment_id: id.into(),
                node_id: "node".into(),
                generation: 1,
                ..Default::default()
            }),
            revision: 1,
            ..Default::default()
        }),
        node_address: "node:9000".into(),
        relay_address: "node:9443".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn list_filters_and_owner_authorization_run_after_bounded_read_unlock() {
    let config = serde_json::from_value(serde_json::json!({
        "listen": "127.0.0.1:0", "internal_security": "network", "coordinator_address": "http://127.0.0.1:1",
        "rpc_timeout_seconds": 1, "cache_entries": 8, "auth_cache_ttl_seconds": 1
    })).unwrap();
    // Construct the client without background network tasks to exercise its
    // actual list and lookup entrypoints against a controlled directory.
    let clients = Clients {
        config,
        workspace: None,
        directory: Mutex::default(),
        tls: RpcClient::network(adx_protocol::auth::Principal::ApiServer),
        node_tls: RpcClient::network(adx_protocol::auth::Principal::ApiServer),
        discovery: None,
        endpoint: CacheLock::new(1, false),
        channels: CacheLock::new(8, false),
        node_channels: CacheLock::new(8, false),
        auth: AuthCache::new(8, false),
        environments: Arc::default(),
        batch_environment_directory: true,
        environment_directory_metrics: Arc::default(),
        environment_directory_short_lock: true,
        environment_directory_lock_timing: false,
        environment_directory_lock_handoff_timing: false,
        reconnect_directory_on_history_gap: false,
        seed_create_owner: true,
        host_path_policy: Arc::new(crate::host_path_policy::HostPathPolicy::default()),
        nodes_synced: AtomicBool::new(false),
    };
    let mut reset = frame(1, 0, true);
    reset.upserts = (0..1000)
        .map(|id| {
            entry(
                &format!("environment-{id:04}"),
                if id < 800 { "other" } else { "tenant" },
            )
        })
        .collect();
    clients
        .with_environment_directory("test_reset", false, |directory| directory.update(reset))
        .await
        .unwrap()
        .unwrap();
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    let page = clients
        .filtered_environments(&caller, None, NonZeroUsize::new(2).unwrap(), |_| {
            assert!(
                clients.environments.try_write().is_ok(),
                "filter must execute outside directory read lock"
            );
            Ok(true)
        })
        .await
        .unwrap();
    let ids: Vec<_> = page
        .entries
        .iter()
        .map(|entry| {
            entry
                .record
                .as_ref()
                .unwrap()
                .spec
                .as_ref()
                .unwrap()
                .id
                .as_str()
        })
        .collect();
    assert_eq!(ids, ["environment-0800", "environment-0801"]);
    assert_eq!(page.next_after.as_deref(), Some("environment-0801"));
    let next = clients
        .filtered_environments(
            &caller,
            page.next_after.as_deref(),
            NonZeroUsize::new(250).unwrap(),
            |_| Ok(true),
        )
        .await
        .unwrap();
    assert_eq!(next.entries.len(), 198);
    assert!(next.next_after.is_none());
    let (owner, fence) = clients
        .cached_owner("test_lookup", "environment-0800", &caller, true)
        .await;
    assert!(owner.is_ok());
    assert_eq!(fence, Some(0));
    assert_eq!(
        clients
            .cached_owner("test_lookup", "environment-0000", &caller, false)
            .await
            .0
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_directory_lock_modes_apply_and_disconnect_with_the_same_contract() {
    for synchronous in [false, true] {
        let directory = Arc::new(DirectoryLock::new(synchronous));
        let metrics = Arc::new(DirectoryMetrics::default());
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let task = tokio::spawn({
            let directory = directory.clone();
            let metrics = metrics.clone();
            async move { run(directory, ReceiverStream::new(rx), metrics, true, true).await }
        });
        tx.send(Ok(frame(1, 0, true))).await.unwrap();
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
        tx.send(Ok(frame(2, 1, false))).await.unwrap();
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 2).await;
        assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 2)));
        tx.send(Err(Status::unavailable("disconnect")))
            .await
            .unwrap();
        assert_eq!(task.await.unwrap().0.unwrap_err().code(), Code::Unavailable);
        assert_eq!(
            directory
                .read()
                .await
                .unwrap()
                .get("absent")
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
        assert_eq!(metrics.pending_count(), 0);
        assert_eq!(metrics.queue_usage().frames, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_single_frame_and_concurrent_lookups_never_expose_half_a_revision() {
    for synchronous in [false, true] {
        let directory = Arc::new(DirectoryLock::new(synchronous));
        let metrics = Arc::new(DirectoryMetrics::default());
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let task = tokio::spawn({
            let directory = directory.clone();
            let metrics = metrics.clone();
            async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
        });
        let mut reset = frame(1, 0, true);
        reset.upserts = (0..10_000)
            .map(|i| entry(&format!("environment-{i:05}"), "tenant"))
            .collect();
        tx.send(Ok(reset)).await.unwrap();
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
        let mut delta = frame(2, 1, false);
        delta.upserts = (0..5_000)
            .map(|i| {
                let mut value = entry(&format!("environment-{i:05}"), "tenant");
                value.record.as_mut().unwrap().revision = 2;
                value
            })
            .collect();
        tx.send(Ok(delta)).await.unwrap();
        let mut lookup_samples = Vec::new();
        let mut before_publication = 0;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                {
                    let started = Instant::now();
                    let guard = directory.read().await.unwrap();
                    let revision = guard.cursor().unwrap().1;
                    for id in ["environment-00000", "environment-04999"] {
                        assert_eq!(
                            guard
                                .get_shared(id)
                                .unwrap()
                                .record
                                .as_ref()
                                .unwrap()
                                .revision,
                            revision
                        );
                    }
                    assert_eq!(
                        guard
                            .get_shared("environment-09999")
                            .unwrap()
                            .record
                            .as_ref()
                            .unwrap()
                            .revision,
                        1
                    );
                    lookup_samples.push(started.elapsed().as_secs_f64() * 1e6);
                    before_publication += usize::from(revision == 1);
                    if revision == 2 && lookup_samples.len() >= 128 {
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        lookup_samples.sort_by(f64::total_cmp);
        let n = lookup_samples.len();
        let mean = lookup_samples.iter().sum::<f64>() / n as f64;
        let p95 = lookup_samples[(n * 95).div_ceil(100) - 1];
        let p99 = lookup_samples[(n * 99).div_ceil(100) - 1];
        eprintln!("directory lookup lock={} n={n} before_publication={before_publication} mean_us={mean:.3} p95_us={p95:.3} p99_us={p99:.3}", directory.backend());
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 2).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        wait_for(|| metrics.queue_usage().frames == 0 && metrics.pending_count() == 0).await;
    }
}

#[tokio::test]
async fn cancelled_subscription_cannot_prepare_or_publish_a_large_frame() {
    let directory = DirectoryLock::new(true);
    let live = Arc::new(AtomicBool::new(true));
    let generation = {
        let mut guard = directory.write().await.unwrap();
        let generation = guard.begin_subscription(live.clone());
        guard.update(frame(1, 0, true)).unwrap();
        generation
    };
    let frames: Arc<[PreparedDirectoryFrame]> =
        vec![PreparedDirectoryFrame::new(frame(2, 1, false))].into();
    let mut budget = SnapshotRetryBudget::new();
    let mut snapshot = prepare_snapshot(&directory, generation, frames.clone(), &mut budget, None)
        .await
        .unwrap();
    live.store(false, Ordering::Release);
    assert_eq!(
        directory
            .write()
            .await
            .unwrap()
            .publish_frame_snapshot(&mut snapshot, generation)
            .unwrap_err()
            .code(),
        Code::Cancelled
    );
    assert_eq!(
        prepare_snapshot(&directory, generation, frames, &mut budget, None)
            .await
            .err()
            .unwrap()
            .code(),
        Code::Cancelled
    );
}

#[tokio::test]
async fn snapshot_conflicts_exhaust_one_budget_without_publishing_partial_frames() {
    let directory = DirectoryLock::new(true);
    let generation = {
        let mut guard = directory.write().await.unwrap();
        let generation = guard.begin_subscription(Arc::new(AtomicBool::new(true)));
        guard.update(frame(1, 0, true)).unwrap();
        generation
    };
    let mut delta = frame(2, 1, false);
    delta.upserts.push(entry("new-frame-entry", "tenant"));
    let frames: Arc<[PreparedDirectoryFrame]> = vec![PreparedDirectoryFrame::new(delta)].into();
    let mut budget = SnapshotRetryBudget::new();
    for _ in 0..SNAPSHOT_ATTEMPTS {
        let mut snapshot =
            prepare_snapshot(&directory, generation, frames.clone(), &mut budget, None)
                .await
                .unwrap();
        let mut guard = directory.write().await.unwrap();
        let local = entry("local-seed-equivalent", "tenant");
        guard
            .put(pb::GetEnvironmentResponse {
                record: local.record,
                node_address: local.node_address,
                relay_address: local.relay_address,
            })
            .unwrap();
        assert!(!guard
            .publish_frame_snapshot(&mut snapshot, generation)
            .unwrap());
    }
    let error = prepare_snapshot(&directory, generation, frames, &mut budget, None)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), Code::Unavailable);
    let guard = directory.read().await.unwrap();
    assert_eq!(guard.cursor(), Some((7, 1)));
    assert!(guard.get_shared("local-seed-equivalent").is_ok());
    assert_eq!(
        guard.get_shared("new-frame-entry").unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn blocking_snapshot_failure_becomes_retryable_unavailable() {
    let error = tokio::task::spawn_blocking(|| panic!("simulated snapshot worker failure"))
        .await
        .err()
        .unwrap();
    assert_eq!(snapshot_task_error(error).code(), Code::Unavailable);
}

#[tokio::test]
async fn cancellation_keeps_reservation_until_blocking_snapshot_work_finishes() {
    let (sender, mut receiver) = weighted_queue::channel(LIMITS);
    sender
        .send(
            (),
            Weight {
                updates: 1,
                bytes: 1,
            },
        )
        .await
        .unwrap();
    let (_, permit) = receiver.recv().await.unwrap().into_parts();
    let lease = Arc::new(SnapshotLease {
        _permits: vec![permit],
        _pending: vec![],
    });
    let entered = Arc::new(AtomicBool::new(false));
    let (release, blocked) = std::sync::mpsc::channel();
    let task = tokio::spawn({
        let entered = entered.clone();
        async move {
            snapshot_blocking(Some(lease), move || {
                entered.store(true, Ordering::Release);
                blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            })
            .await
        }
    });
    wait_for(|| entered.load(Ordering::Acquire)).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        sender.usage().frames,
        1,
        "running blocking work retains its queue charge"
    );
    release.send(()).unwrap();
    wait_for(|| sender.usage().frames == 0).await;
}

fn directory_benchmark_summary(mut samples_us: Vec<f64>) -> serde_json::Value {
    assert!(!samples_us.is_empty());
    samples_us.sort_by(f64::total_cmp);
    let n = samples_us.len();
    serde_json::json!({
        "n": n,
        "mean_us": samples_us.iter().sum::<f64>() / n as f64,
        "p95_us": samples_us[(n * 95).div_ceil(100) - 1],
        "p99_us": samples_us[(n * 99).div_ceil(100) - 1],
        "max_us": samples_us[n - 1],
    })
}

/// Run in release mode with --ignored --exact --nocapture --test-threads=1.
/// Measures in-process directory work, excluding gRPC transport and HTTP/SDK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark: large directory frames with concurrent single-record reads"]
async fn benchmark_large_single_frames_with_concurrent_single_environment_queries() {
    const LIVE_RECORDS: usize = 10_000;
    const CHANGED_RECORDS: usize = 4097;
    const FRAMES: u64 = 24;
    const READERS: usize = 8;
    const MAX_SAMPLES_PER_READER: usize = 262_144;

    for synchronous in [false, true] {
        let directory = Arc::new(DirectoryLock::new(synchronous));
        let metrics = Arc::new(DirectoryMetrics::default());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let watcher = tokio::spawn({
            let directory = directory.clone();
            let metrics = metrics.clone();
            async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
        });
        let mut reset = frame(1, 0, true);
        reset.upserts = (0..LIVE_RECORDS)
            .map(|i| entry(&format!("environment-{i:05}"), "tenant"))
            .collect();
        tx.send(Ok(reset)).await.unwrap();
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 1).await;
        wait_for(|| metrics.queue_usage().frames == 0 && metrics.pending_count() == 0).await;

        let running = Arc::new(AtomicBool::new(true));
        let active_revision = Arc::new(AtomicU64::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(READERS + 1));
        let mut readers = Vec::with_capacity(READERS);
        for reader in 0..READERS {
            let directory = directory.clone();
            let running = running.clone();
            let active_revision = active_revision.clone();
            let barrier = barrier.clone();
            readers.push(tokio::spawn(async move {
                // Each operation looks up exactly one ID. Probe both ends of
                // each alternating group across the concurrent reader tasks.
                let group_b = reader % 2 == 1;
                let offset = if reader % 4 < 2 {
                    0
                } else {
                    CHANGED_RECORDS - 1
                };
                let id = format!(
                    "environment-{:05}",
                    offset + if group_b { LIVE_RECORDS } else { 0 }
                );
                let mut samples = Vec::with_capacity(2048);
                let mut dropped_samples = 0;
                let mut old_view = 0;
                let mut new_view = 0;
                barrier.wait().await;
                while running.load(Ordering::Acquire) {
                    let active = active_revision.load(Ordering::Acquire);
                    if active == 0 {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let requested = Instant::now();
                    let (revision, result, held, wait) = {
                        let guard = directory.read().await.unwrap();
                        let acquired = Instant::now();
                        let revision = guard.cursor().unwrap().1;
                        let result = guard.get_shared(&id);
                        let held = acquired.elapsed();
                        let wait = acquired.duration_since(requested);
                        (revision, result, held, wait)
                    };
                    let total = requested.elapsed();
                    // Assertions and sample storage are outside the timed lock
                    // section. The cursor and result came from one read guard.
                    assert!((1..=FRAMES + 1).contains(&revision));
                    let present = (revision % 2 == 0) == group_b;
                    if present {
                        let value = result.unwrap();
                        let record = value.record.as_ref().unwrap();
                        assert_eq!(record.revision, revision);
                        assert_eq!(record.spec.as_ref().unwrap().id, id);
                        assert_eq!(record.assignment.as_ref().unwrap().environment_id, id);
                    } else {
                        assert_eq!(result.unwrap_err().code(), Code::NotFound);
                    }
                    old_view += usize::from(revision < active);
                    new_view += usize::from(revision >= active);
                    if samples.len() < MAX_SAMPLES_PER_READER {
                        samples.push([
                            wait.as_secs_f64() * 1e6,
                            held.as_secs_f64() * 1e6,
                            total.as_secs_f64() * 1e6,
                        ]);
                    } else {
                        dropped_samples += 1;
                    }
                    tokio::task::yield_now().await;
                }
                (samples, dropped_samples, old_view, new_view)
            }));
        }
        barrier.wait().await;
        let measured_at = Instant::now();
        let mut write_wait = Vec::with_capacity(FRAMES as usize);
        let mut write_hold = Vec::with_capacity(FRAMES as usize);
        let mut encoded_frame_bytes = Vec::with_capacity(FRAMES as usize);
        tokio::time::timeout(Duration::from_secs(60), async {
            for revision in 2..=FRAMES + 1 {
                let mut delta = frame(revision, revision - 1, false);
                let (upsert_base, delete_base) = if revision % 2 == 0 {
                    (LIVE_RECORDS, 0)
                } else {
                    (0, LIVE_RECORDS)
                };
                delta.upserts = (0..CHANGED_RECORDS)
                    .map(|i| {
                        let mut value =
                            entry(&format!("environment-{:05}", i + upsert_base), "tenant");
                        value.record.as_mut().unwrap().revision = revision;
                        value
                    })
                    .collect();
                delta.deleted = (0..CHANGED_RECORDS)
                    .map(|i| format!("environment-{:05}", i + delete_base))
                    .collect();
                encoded_frame_bytes.push(prost::Message::encoded_len(&delta));
                // Existing read-only counters provide one exact write sample
                // per singleton frame. No other writer runs in this test.
                let wait_before = metrics.lock_wait.nanoseconds.load(Ordering::Relaxed);
                let hold_before = metrics.apply.nanoseconds.load(Ordering::Relaxed);
                let wait_count = metrics.lock_wait.count.load(Ordering::Relaxed);
                let hold_count = metrics.apply.count.load(Ordering::Relaxed);
                active_revision.store(revision, Ordering::Release);
                tx.send(Ok(delta)).await.unwrap();
                wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == revision).await;
                wait_for(|| metrics.queue_usage().frames == 0 && metrics.pending_count() == 0)
                    .await;
                active_revision.store(0, Ordering::Release);
                assert_eq!(
                    metrics.lock_wait.count.load(Ordering::Relaxed) - wait_count,
                    1
                );
                assert_eq!(metrics.apply.count.load(Ordering::Relaxed) - hold_count, 1);
                write_wait.push(
                    (metrics.lock_wait.nanoseconds.load(Ordering::Relaxed) - wait_before) as f64
                        / 1e3,
                );
                write_hold.push(
                    (metrics.apply.nanoseconds.load(Ordering::Relaxed) - hold_before) as f64 / 1e3,
                );
            }
        })
        .await
        .expect("benchmark watchdog: all frames must finish");
        running.store(false, Ordering::Release);
        let mut samples = Vec::new();
        let mut dropped_samples = 0;
        let mut old_view = 0;
        let mut new_view = 0;
        for reader in readers {
            let (observed, dropped, old, new) = reader.await.unwrap();
            samples.extend(observed);
            dropped_samples += dropped;
            old_view += old;
            new_view += new;
        }
        assert!(
            old_view > 0 && new_view > 0,
            "readers must span frame publication"
        );
        assert_eq!(
            metrics.oversized_batches.load(Ordering::Relaxed),
            FRAMES + 1
        );
        let final_records = {
            let guard = directory.read().await.unwrap();
            assert_eq!(guard.cursor(), Some((7, FRAMES + 1)));
            let snapshot = guard.scan_shared(None, LIVE_RECORDS + 1).unwrap();
            assert!(snapshot.exhausted);
            snapshot.entries
        };
        assert_eq!(final_records.len(), LIVE_RECORDS);
        for (index, (id, value)) in final_records.iter().enumerate() {
            assert_eq!(id, &format!("environment-{index:05}"));
            assert_eq!(
                value.record.as_ref().unwrap().revision,
                if index < CHANGED_RECORDS {
                    FRAMES + 1
                } else {
                    1
                }
            );
        }
        let output = serde_json::json!({
            "benchmark": "large_single_frame_concurrent_single_environment_lookup",
            "lock_backend": directory.backend(),
            "initial_live_records": LIVE_RECORDS,
            "expected_live_records_after_each_frame": LIVE_RECORDS,
            "verified_final_live_records": final_records.len(),
            "measured_delta_frames": FRAMES,
            "upserts_per_frame": CHANGED_RECORDS,
            "real_deletes_per_frame": CHANGED_RECORDS,
            "encoded_delta_frame_bytes": encoded_frame_bytes,
            "record_fixture": "minimal entry() PublishedEnvironment with ID, tenant, assignment, revision, node and relay addresses",
            "lookup_outcomes": "mixed existing-record hits and expected NotFound as groups alternate",
            "reader_tasks": READERS,
            "tokio_worker_threads": 4,
            "available_parallelism": std::thread::available_parallelism().map(|n| n.get()).ok(),
            "queue_limits": { "updates": LIMITS.updates, "bytes": LIMITS.bytes,
                "frames": LIMITS.frames, "max_frame_bytes": LIMITS.max_frame_bytes },
            "blocking_pool": "Tokio default; one watch apply task; no concurrent directory writer",
            "elapsed_seconds_including_frame_construction": measured_at.elapsed().as_secs_f64(),
            "before_requested_frame_publication_queries": old_view,
            "at_or_after_requested_frame_publication_queries": new_view,
            "watchdog_seconds": 60,
            "per_progress_wait_watchdog_seconds": 2,
            "sampling": "all queries requested during active frame windows, capped to first max_samples_per_reader for each reader",
            "max_samples_per_reader": MAX_SAMPLES_PER_READER,
            "samples_dropped_at_cap": dropped_samples,
            "read_wait": directory_benchmark_summary(samples.iter().map(|s| s[0]).collect()),
            "read_held": directory_benchmark_summary(samples.iter().map(|s| s[1]).collect()),
            "single_query": directory_benchmark_summary(samples.iter().map(|s| s[2]).collect()),
            "frame_publication_write_wait": directory_benchmark_summary(write_wait),
            "frame_publication_write_held": directory_benchmark_summary(write_hold),
            "measurement_endpoints": {
                "query_window": "request starts before channel send through applied_frames and reservation drain; may complete later; construction excluded",
                "read_wait": "before DirectoryLock.read await to guard returned; includes scheduling and acquisition",
                "read_held": "guard returned through cursor and one get_shared; excludes unlock and assertions",
                "single_query": "before read await through guard drop; includes cursor, one lookup and unlock; excludes validation/storage/yield",
                "frame_publication_write_wait": "existing StageTiming lock_wait around acquire_write; includes timer/accounting overhead",
                "frame_publication_write_held": "existing StageTiming apply: acquired timestamp through snapshot validation/publication/take_retired; excludes unlock and disposal",
                "percentiles": "nearest rank over exact observed samples; no histogram interpolation",
            },
        });
        eprintln!("DIRECTORY_LARGE_FRAME_BENCHMARK {output}");
        watcher.abort();
        assert!(watcher.await.unwrap_err().is_cancelled());
        wait_for(|| metrics.queue_usage().frames == 0 && metrics.pending_count() == 0).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multipart_snapshot_delta_disconnect_and_epoch_replacement_are_atomic() {
    for synchronous in [false, true] {
        let directory = Arc::new(DirectoryLock::new(synchronous));
        let metrics = Arc::new(DirectoryMetrics::default());
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let task = tokio::spawn({
            let directory = directory.clone();
            let metrics = metrics.clone();
            async move { run(directory, ReceiverStream::new(rx), metrics, false, false).await }
        });
        let mut full = frame(1, 0, true);
        full.upserts = (0..3)
            .map(|id| {
                let mut entry = entry(&format!("env-{id}"), "tenant");
                entry.node_address = "x".repeat(adx_protocol::directory::TARGET_BYTES);
                entry
            })
            .collect();
        let frames = adx_protocol::directory::split(full).unwrap();
        for part in &frames[..frames.len() - 1] {
            tx.send(Ok(part.clone())).await.unwrap();
        }
        wait_for(|| {
            metrics.pending_count() == 0
                && metrics.received_frames.load(Ordering::Relaxed) == (frames.len() - 1) as u64
        })
        .await;
        assert!(!metrics.initial_sync_complete());
        assert_eq!(directory.read().await.unwrap().cursor(), None);
        tx.send(Ok(frames.last().unwrap().clone())).await.unwrap();
        wait_for(|| metrics.initial_sync_complete()).await;
        assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 1)));

        let mut delta = frame(2, 1, false);
        let mut updated = entry("env-0", "tenant");
        updated.node_address = "new".repeat(adx_protocol::directory::TARGET_BYTES);
        updated.record.as_mut().unwrap().revision = 2;
        delta.upserts.push(updated);
        delta.deleted.push("env-1".into());
        let parts = adx_protocol::directory::split(delta).unwrap();
        for part in &parts[..parts.len() - 1] {
            tx.send(Ok(part.clone())).await.unwrap();
        }
        wait_for(|| {
            metrics.pending_count() == 0
                && metrics.received_frames.load(Ordering::Relaxed)
                    == (frames.len() + parts.len() - 1) as u64
        })
        .await;
        {
            let guard = directory.read().await.unwrap();
            assert_eq!(guard.cursor(), Some((7, 1)));
            assert!(guard.get_shared("env-1").is_ok());
            assert_eq!(
                guard
                    .get_shared("env-0")
                    .unwrap()
                    .record
                    .as_ref()
                    .unwrap()
                    .revision,
                1
            );
        }
        tx.send(Ok(parts.last().unwrap().clone())).await.unwrap();
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 2).await;
        assert_eq!(directory.read().await.unwrap().cursor(), Some((7, 2)));
        assert_eq!(
            directory
                .read()
                .await
                .unwrap()
                .get_shared("env-1")
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        let mut delete = frame(3, 2, false);
        delete.deleted.push("env-0".into());
        tx.send(Ok(delete)).await.unwrap();
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 3).await;
        assert_eq!(
            directory
                .read()
                .await
                .unwrap()
                .get_shared("env-0")
                .unwrap_err()
                .code(),
            Code::NotFound
        );

        // An unfinished reset must not replace a previously committed directory.
        tx.send(Ok(frames[0].clone())).await.unwrap();
        tx.send(Ok(frames[1].clone())).await.unwrap();
        let mut replacement = frame(10, 0, true);
        replacement.epoch = 8;
        for part in adx_protocol::directory::split(replacement).unwrap() {
            tx.send(Ok(part)).await.unwrap();
        }
        wait_for(|| metrics.applied_frames.load(Ordering::Relaxed) == 4).await;
        assert_eq!(directory.read().await.unwrap().cursor(), Some((8, 10)));
        tx.send(Err(Status::unavailable("disconnect")))
            .await
            .unwrap();
        assert_eq!(task.await.unwrap().0.unwrap_err().code(), Code::Unavailable);
        assert_eq!(directory.read().await.unwrap().cursor(), None);
        assert!(
            metrics.initial_sync_complete(),
            "readiness keeps its existing first-sync latch"
        );
        assert_eq!(metrics.pending_count(), 0);
    }
}
