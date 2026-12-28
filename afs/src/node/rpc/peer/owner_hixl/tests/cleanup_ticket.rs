use super::*;

async fn fetch(fixture: &Fixture, file: &RemoteFile, offset: u64) -> afs_error::Result<Fetched> {
    fixture
        .reader
        .clone()
        .fetch(
            FetchRequest {
                direct: false,
                home: "node-a".to_owned(),
                client: fixture.client.cloned_client().unwrap(),
                access: root_access(&grant()),
                handle: file.handle.clone(),
                offset,
                size: SLOT,
                deadline: Instant::now() + Duration::from_secs(5),
            },
            None,
        )
        .await
}

fn record_releases(fixture: &Fixture) {
    *fixture.read_release_probe.lock().unwrap() = Some(ReadReleaseProbe {
        reject: false,
        attempts: Vec::new(),
    });
}

fn releases(fixture: &Fixture) -> Vec<OwnerReleaseHixlReadRequest> {
    fixture
        .read_release_probe
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .attempts
        .clone()
}

#[tokio::test]
async fn parked_read_is_carried_across_opens_with_eight_admissions() {
    let mut settings = policy(DataMode::Hixl);
    settings.sessions_per_home = 8;
    settings.snapshot_reads = false;
    let fixture = fixture_parking(
        settings,
        true,
        MemorySource::new(content(), SLOT),
        SLOT,
        SLOT,
        Duration::from_secs(10),
    )
    .await;
    record_releases(&fixture);
    for i in 0..12 {
        let file = fixture
            .with_client(|client| open(&client, libc::O_RDONLY))
            .await;
        let Fetched::Window(window) = fetch(&fixture, &file, i * 10).await.unwrap() else {
            panic!("expected a native read");
        };
        let start = (i * 10) as usize;
        assert_eq!(window.bytes.to_vec(), &content()[start..start + SLOT]);
        assert_eq!(fixture.exports.active(), 1);
        fixture
            .with_client(move |client| client.release(&grant(), file).unwrap())
            .await;
    }
    assert_eq!(fixture.native_read_batches(), 12);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 11);
    assert!(releases(&fixture).is_empty());
    assert_eq!(fixture.negotiations(), 1);
}

#[tokio::test]
async fn cleanup_preserves_both_the_prior_read_and_the_failed_prepare() {
    let fixture = parking_fixture(Duration::from_secs(3)).await;
    record_releases(&fixture);
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
    assert!(matches!(
        fetch(&fixture, &file, 0).await,
        Ok(Fetched::Window(_))
    ));
    fixture
        .lost_read_prepare_replies
        .store(PREPARE_ATTEMPTS, Ordering::SeqCst);
    fixture
        .lost_read_releases
        .store(RELEASE_ATTEMPTS, Ordering::SeqCst);
    assert!(fetch(&fixture, &file, SLOT as u64).await.is_err());
    assert!(fixture.exports.active() > 0);
    let failed = releases(&fixture).last().unwrap().clone();
    assert_eq!(failed.outcome, HixlReleaseOutcome::NotSubmitted as i32);
    assert!(!failed.content_validated);

    assert!(matches!(
        fetch(&fixture, &file, 2 * SLOT as u64).await,
        Ok(Fetched::Window(_))
    ));
    let attempts = releases(&fixture);
    assert!(attempts.iter().any(|attempt| {
        attempt.session_id == failed.session_id
            && attempt.read_id != failed.read_id
            && attempt.outcome == HixlReleaseOutcome::Completed as i32
            && attempt.content_validated
    }));
    assert!(
        attempts
            .iter()
            .filter(|attempt| **attempt == failed)
            .count()
            > RELEASE_ATTEMPTS
    );
    assert_eq!(fixture.home_quarantines(), 0);
    assert_eq!(fixture.native_read_batches(), 2);
}

#[tokio::test]
async fn shared_cleanup_recovers_after_prepare_and_release_reply_loss() {
    for reaped in [false, true] {
        let fixture = fixture_parking(
            policy(DataMode::Hixl),
            true,
            MemorySource::new(content(), 3000),
            SLOT,
            SLOT,
            Duration::from_secs(3),
        )
        .await;
        record_releases(&fixture);
        let file = fixture
            .with_client(|client| open(&client, libc::O_RDONLY))
            .await;
        fixture
            .lost_read_prepare_replies
            .store(PREPARE_ATTEMPTS, Ordering::SeqCst);
        fixture
            .lost_read_release_replies
            .store(RELEASE_ATTEMPTS, Ordering::SeqCst);

        let error = fetch(&fixture, &file, 0).await.err().unwrap();
        assert_eq!(error.kind(), afs_error::ErrorKind::Unavailable);
        assert_eq!(fixture.lost_read_prepare_replies.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.lost_read_release_replies.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.exports.active(), 0);
        assert_eq!(fixture.native.reads_started.load(Ordering::SeqCst), 0);
        let initial = releases(&fixture);
        assert_eq!(initial.len(), RELEASE_ATTEMPTS);
        assert_eq!(initial[0].outcome, HixlReleaseOutcome::NotSubmitted as i32);
        assert!(!initial[0].content_validated);
        assert!(initial.iter().all(|attempt| attempt == &initial[0]));
        if reaped {
            fixture.home.expire_drained_sessions_for_test();
        }

        let Fetched::Window(window) = fetch(&fixture, &file, SLOT as u64)
            .await
            .unwrap_or_else(|error| panic!("recovery failed with reaped={reaped}: {error}"))
        else {
            panic!("expected a recovered HIXL window with reaped={reaped}");
        };
        assert_eq!(window.bytes.to_vec(), &content()[SLOT..2 * SLOT]);
        assert_eq!(releases(&fixture).get(RELEASE_ATTEMPTS), Some(&initial[0]));
        assert_eq!(fixture.native.reads_started.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.home_quarantines(), 0);
    }
}

#[tokio::test]
async fn changing_home_generation_drains_both_windows_before_closing_the_shared_wire() {
    let mut policy = policy(DataMode::Hixl);
    policy.sessions_per_home = 2;
    let fixture = fixture_parking(
        policy,
        true,
        MemorySource::new(content(), 3000),
        SLOT,
        SLOT,
        Duration::from_secs(10),
    )
    .await;
    record_releases(&fixture);
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
    let pool = fixture.reader.home_pool("node-a").unwrap();
    for offset in [0, SLOT] {
        // Occupy the first slot on the second admission to model overlapping
        // reads. Otherwise its parked ticket can ride on the next Prepare.
        let _busy = if offset == 0 {
            None
        } else {
            Some(pool.slots[0].lock().await)
        };
        let Fetched::Window(window) = fetch(&fixture, &file, offset as u64).await.unwrap() else {
            panic!("expected a parked HIXL window at {offset}");
        };
        assert_eq!(window.bytes.to_vec(), &content()[offset..offset + SLOT]);
    }
    assert_eq!(fixture.exports.active(), 2);
    assert_eq!(fixture.negotiations(), 1);
    let mut tickets = Vec::new();
    for slot in &pool.slots {
        let slot = slot.lock().await;
        tickets.push(
            slot.parked
                .as_ref()
                .unwrap()
                .release(HixlReleaseOutcome::Completed, true),
        );
    }
    assert_eq!(tickets[0].session_id, tickets[1].session_id);
    assert_ne!(tickets[0].read_id, tickets[1].read_id);
    let original = tickets[0].session_id;
    let mut route = grant();
    let old_access = root_access(&route);
    route.home_session_id = "home-session-b".to_owned();
    let new_access = root_access(&route);
    fixture
        .reader
        .observe_home("node-a", 2, &route.home_session_id)
        .unwrap();
    let client = fixture.client.cloned_client().unwrap();
    let acquire = |access| {
        fixture.reader.acquire_for(
            "node-a",
            &client,
            access,
            Instant::now() + fixture.reader.timeout,
            LeaseUse::Read,
        )
    };
    fixture
        .lost_read_release_session
        .store(original, Ordering::SeqCst);
    assert!(acquire(&new_access).await.is_err());
    let failed = releases(&fixture);
    assert!(tickets.iter().all(|ticket| failed.contains(ticket)));
    assert!(failed.iter().all(|attempt| tickets.contains(attempt)));
    assert_eq!(fixture.exports.active(), 2);
    assert_eq!(operations(&fixture.registry, "close"), 0);
    assert_eq!(fixture.negotiations(), 1);

    fixture.lost_read_release_session.store(0, Ordering::SeqCst);
    let next = acquire(&new_access).await.unwrap().unwrap();
    assert_eq!(next.session.lane, 0);
    assert_eq!(
        next.session.reply.home_session_id,
        new_access.home_session_id
    );
    assert_ne!(next.session.reply.session_id, original);
    let next_id = next.session.reply.session_id;
    assert_eq!(fixture.exports.active(), 0);
    let replayed = releases(&fixture);
    assert!(
        tickets
            .iter()
            .all(|ticket| replayed[failed.len()..].contains(ticket))
    );
    assert_eq!(operations(&fixture.registry, "close"), 1);
    assert_eq!(fixture.negotiations(), 2);
    drop(next);

    // A stale caller is not a Meta update and cannot rotate the live wire back.
    assert!(acquire(&old_access).await.unwrap().is_none());
    let current = acquire(&new_access).await.unwrap().unwrap();
    assert_eq!(current.session.reply.session_id, next_id);
    assert_eq!(operations(&fixture.registry, "close"), 1);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.home_quarantines(), 0);
    drop(current);
    assert_eq!(pool.permits.available_permits(), 2);
}

#[tokio::test]
async fn unknown_dma_replays_lost_release_without_unfencing_for_a_new_home_generation() {
    let fixture = parking_fixture(RELEASE_PARK).await;
    record_releases(&fixture);
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
    let client = fixture.client.cloned_client().unwrap();
    let lease = fixture
        .reader
        .acquire_for(
            "node-a",
            &client,
            &root_access(&grant()),
            Instant::now() + fixture.reader.timeout,
            LeaseUse::Read,
        )
        .await
        .unwrap()
        .unwrap();
    let session = lease.session.clone();
    drop(lease);
    fixture
        .lost_read_releases
        .store(RELEASE_ATTEMPTS, Ordering::SeqCst);
    fixture.native.unknown_read.store(true, Ordering::SeqCst);
    let error = fetch(&fixture, &file, 0).await.err().unwrap();
    assert_eq!(error.code(), afs_error::IO_TIMEOUT);
    fixture
        .wait_until("the Home retained the read's exports", |fixture| {
            fixture.home_quarantines() > 0
        })
        .await;
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    *session.last_home_activity.lock().unwrap() = Instant::now() - HOME_POOL_IDLE;
    drop(session);
    let mut route = grant();
    for generation in ["home-session-a", "home-session-b"] {
        route.home_session_id = generation.to_owned();
        fixture
            .reader
            .observe_home(
                "node-a",
                if generation == "home-session-a" { 1 } else { 2 },
                generation,
            )
            .unwrap();
        let error = fixture
            .reader
            .acquire_for(
                "node-a",
                &client,
                &root_access(&route),
                Instant::now() + fixture.reader.timeout,
                LeaseUse::Read,
            )
            .await
            .err()
            .expect("even a new authorization cannot clear unknown DMA");
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNAVAILABLE);
    }
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(operations(&fixture.registry, "close"), 0);
    assert_eq!(fixture.exports.active(), pinned);
    let pool = fixture.reader.home_pool("node-a").unwrap();
    assert!(!pool.is_idle());
    let attempts = releases(&fixture);
    assert_eq!(attempts.len(), RELEASE_ATTEMPTS + 1);
    assert!(attempts.iter().all(|attempt| attempt == &attempts[0]));
    assert!(attempts.iter().all(|attempt| {
        attempt.outcome == HixlReleaseOutcome::Unknown as i32 && !attempt.content_validated
    }));
}
