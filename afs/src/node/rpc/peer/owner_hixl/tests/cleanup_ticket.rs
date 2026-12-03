use super::*;

async fn fetch(fixture: &Fixture, file: &RemoteFile, offset: u64) -> afs_error::Result<Fetched> {
    fixture
        .reader
        .clone()
        .fetch(
            FetchRequest {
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
        let mut shared = policy(DataMode::Hixl);
        shared.read_sessions_per_lane = true;
        shared.buffered_writes = false;
        let fixture = fixture_parking(
            shared,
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
        assert_eq!(window.bytes.as_ref(), &content()[SLOT..2 * SLOT]);
        assert_eq!(releases(&fixture).get(RELEASE_ATTEMPTS), Some(&initial[0]));
        assert_eq!(fixture.native.reads_started.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.home_quarantines(), 0);
    }
}

#[tokio::test]
async fn unknown_dma_keeps_the_home_fenced_and_its_exports_pinned() {
    let fixture = parking_fixture(RELEASE_PARK).await;
    record_releases(&fixture);
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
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
    assert!(fetch(&fixture, &file, SLOT as u64).await.is_err());
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(operations(&fixture.registry, "close"), 0);
    assert_eq!(fixture.exports.active(), pinned);
    let pool = fixture.reader.home_pool("node-a").unwrap();
    pool.slots[0].lock().await.touched = Some(Instant::now() - HOME_POOL_IDLE);
    assert!(!pool.is_idle());
    let attempts = releases(&fixture);
    assert!(!attempts.is_empty());
    assert!(attempts.iter().all(|attempt| {
        attempt.outcome == HixlReleaseOutcome::Unknown as i32 && !attempt.content_validated
    }));
}
