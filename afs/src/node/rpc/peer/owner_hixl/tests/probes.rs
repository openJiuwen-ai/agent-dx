//! Real OwnerFiles RPCs with the fixture's in-memory native lanes.

use super::*;

async fn probe_fixture() -> Fixture {
    let mut config = policy(DataMode::Hixl);
    config.sessions_per_home = 2;
    config.max_inflight = 2;
    let f = fixture(config, true).await;
    f.reader
        .home_pool("node-a")
        .unwrap()
        .health()
        .activate(&grant().home_session_id);
    f
}

async fn run(f: &Fixture, write: bool) -> afs_error::Result<()> {
    let client = f.client.cloned_client().unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    f.reader
        .probe("node-a", &client, &root_access(&grant()), write, deadline)
        .await
}

fn assert_no_file_io(f: &Fixture) {
    assert_eq!(f.handler.opens.load(Ordering::SeqCst), 0);
    assert_eq!(f.grpc_reads(), 0);
    assert_eq!(f.handler.grpc_writes.load(Ordering::SeqCst), 0);
    assert_eq!(f.write_prepares.load(Ordering::SeqCst), 0);
    assert_eq!(f.source.reads.load(Ordering::SeqCst), 0);
    assert_eq!(*f.source.data.lock().unwrap(), content());
    for phase in ["prepare", "read", "source_read"] {
        assert_eq!(operations(&f.registry, phase), 0, "{phase}");
    }
    for family in f.registry.gather() {
        if matches!(
            family.name(),
            "afs_ownerfs_hixl_reads_total" | "afs_ownerfiles_payload_bytes_total"
        ) {
            for metric in family.get_metric() {
                assert_eq!(metric.get_counter().get_value(), 0.0);
            }
        }
    }
}

#[tokio::test]
async fn directional_probes_transfer_only_the_challenge_and_release_before_success() {
    for first_write in [false, true] {
        let f = probe_fixture().await;
        run(&f, first_write).await.unwrap();
        assert_eq!(f.native_read_batches(), usize::from(!first_write));
        assert_eq!(f.native_writes(), usize::from(first_write));
        assert_eq!(f.exports.active(), 0);
        run(&f, !first_write).await.unwrap();
        assert_eq!(f.native_read_batches(), 1);
        assert_eq!(f.native_writes(), 1);
        assert_eq!(f.exports.active(), 0);
        assert_eq!(f.home_quarantines(), 0);
        assert_no_file_io(&f);
    }
}

#[tokio::test]
async fn corrupted_probe_fails_without_leaking_a_completed_export() {
    for write in [false, true] {
        let f = probe_fixture().await;
        f.native.corrupt.store(!write, Ordering::SeqCst);
        f.native.corrupt_next_write.store(write, Ordering::SeqCst);
        assert!(run(&f, write).await.is_err());
        f.wait_released().await;
        assert_eq!(f.native_read_batches() + f.native_writes(), 1);
        assert_eq!(f.home_quarantines(), 0);
        assert_no_file_io(&f);
    }
}

#[tokio::test]
async fn unknown_probe_dma_fences_both_ends_and_keeps_the_export() {
    for write in [false, true] {
        let f = probe_fixture().await;
        f.native.unknown_read.store(!write, Ordering::SeqCst);
        f.native.unknown_write.store(write, Ordering::SeqCst);
        assert!(run(&f, write).await.is_err());
        f.wait_until("Home fenced the probe", |f| f.home_quarantines() > 0)
            .await;
        assert!(f.native.quarantines.load(Ordering::SeqCst) > 0);
        assert_eq!(f.exports.active(), 1);
        assert!(run(&f, !write).await.is_err());
        assert_eq!(
            f.native.reads_started.load(Ordering::SeqCst) + f.native_writes(),
            1
        );
        assert_eq!(f.exports.active(), 1);
        assert_no_file_io(&f);
    }
}

#[tokio::test]
async fn cancelled_or_expired_waiter_cannot_start_an_overlapping_probe() {
    for cancel in [true, false] {
        let f = probe_fixture().await;
        f.native.hold_read_at.store(1, Ordering::SeqCst);
        let reader = f.reader.clone();
        let client = f.client.cloned_client().unwrap();
        let waiter = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(if cancel { 5 } else { 1 });
            reader
                .probe("node-a", &client, &root_access(&grant()), false, deadline)
                .await
        });
        f.native.wait_started(1).await.unwrap();
        if cancel {
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
        } else {
            let error = waiter.await.unwrap().unwrap_err();
            assert_eq!(error.code(), afs_error::CLIENT_DEADLINE_EXCEEDED);
        }
        let second = tokio::time::timeout(Duration::from_secs(1), run(&f, false)).await;
        let active = f.exports.active();
        let started = f.native.reads_started.load(Ordering::SeqCst);
        f.native.resume_read();
        assert_eq!(
            second.unwrap().unwrap_err().code(),
            afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED
        );
        assert_eq!((active, started), (1, 1));
        f.wait_released().await;
        f.wait_until("probe cleanup returned its lease", |f| {
            f.reader
                .home_pool("node-a")
                .unwrap()
                .permits
                .available_permits()
                == 2
        })
        .await;
        run(&f, false).await.unwrap();
        assert_eq!(f.exports.active(), 0);
        assert_no_file_io(&f);
    }
}

#[tokio::test]
async fn cancellation_during_prepare_releases_late_export_without_dma() {
    let f = probe_fixture().await;
    let (entered, resume) = f.exports.pause_next_export();
    let reader = f.reader.clone();
    let client = f.client.cloned_client().unwrap();
    let waiter = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(4);
        reader
            .probe("node-a", &client, &root_access(&grant()), true, deadline)
            .await
    });
    tokio::task::spawn_blocking(move || entered.recv_timeout(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();
    f.wait_released().await;
    f.wait_until("cancelled probe released its permit", |f| {
        f.reader
            .home_pool("node-a")
            .unwrap()
            .permits
            .available_permits()
            == 2
    })
    .await;
    assert_eq!(f.native_writes(), 0);
    assert_no_file_io(&f);
}

#[tokio::test]
async fn expired_and_saturated_probe_admission_report_local_capacity() {
    let f = probe_fixture().await;
    let client = f.client.cloned_client().unwrap();
    let pool = f.reader.home_pool("node-a").unwrap();
    for expired in [true, false] {
        let _held = if expired {
            None
        } else {
            Some(pool.permits.acquire_many(2).await.unwrap())
        };
        let deadline = if expired {
            Instant::now()
        } else {
            Instant::now() + Duration::from_millis(20)
        };
        let error = f
            .reader
            .probe("node-a", &client, &root_access(&grant()), false, deadline)
            .await
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED);
        assert!(!pool.probe_active.load(Ordering::Acquire));
    }
    assert_eq!(f.negotiations(), 0);
    assert_no_file_io(&f);
}

#[tokio::test]
async fn probe_capacity_timeout_neither_recovers_nor_backs_off_unlike_bad_data() {
    for saturated in [true, false] {
        let f = probe_fixture().await;
        let pool = f.reader.home_pool("node-a").unwrap();
        let generation = &grant().home_session_id;
        // One verified challenge already: counting cancellation as success would reopen.
        {
            let mut state = pool.health();
            let now = Instant::now();
            let token = state.admit(generation, Scope::Read).unwrap();
            state.finish(token, Outcome::Unsupported, now - Duration::from_secs(10));
            let at = now - Duration::from_secs(2);
            let token = state.probe(generation, Scope::Read, at).unwrap();
            state.finish(token, Outcome::Success, at);
        }
        let _held = if saturated {
            Some(pool.permits.acquire_many(2).await.unwrap())
        } else {
            f.native.corrupt.store(true, Ordering::SeqCst);
            None
        };
        let session = f.client.hixl_read_session().unwrap();
        let client = f.client.cloned_client().unwrap();
        let started = Instant::now();
        assert!(session.bypass(&f.client.runtime, &client, &grant(), false));
        tokio::time::timeout(f.reader.timeout + Duration::from_secs(3), async {
            while pool.scheduled[0].load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let retry = pool.health().retry_at(generation, Scope::Read).unwrap();
        let text = afs_metrics::encode_text(&f.registry).unwrap();
        let prefix = r#"afs_ownerfs_hixl_route_events_total{op="read",reason="#;
        let events: Vec<_> = text
            .lines()
            .filter_map(|s| s.strip_prefix(prefix))
            .collect();
        assert!(events.contains(&r#""bypass"} 1"#));
        if saturated {
            assert_eq!(events.len(), 1, "{events:?}");
            assert!(retry >= started + f.reader.timeout);
            assert!(retry <= Instant::now() + Duration::from_secs(1));
            assert_eq!(f.negotiations(), 0);
        } else {
            assert_eq!(events.len(), 2, "{events:?}");
            assert!(events.contains(&r#""probe_failed"} 1"#));
            assert!(retry >= started + Duration::from_secs(9));
        }
        assert_no_file_io(&f);
    }
}
