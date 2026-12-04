use super::*;

// One request slot is enough to consume both directions sequentially. The
// session count must be independent of the window admission limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_lane_reuses_its_write_session_across_reads_and_writable_opens() {
    let mut shared = policy(DataMode::Hixl);
    shared.read_sessions_per_lane = true;
    let fixture = fixture(shared, true).await;
    let offset = content().len() as u64;
    fixture
        .with_open(libc::O_WRONLY, move |client, file| {
            assert_eq!(client.write(&grant(), &file, offset, b"abc").unwrap(), 3);
        })
        .await;
    assert_eq!(fixture.negotiations(), 1, "a writer needs no read session");
    fixture
        .with_open(libc::O_RDONLY, move |client, file| {
            assert_eq!(read(&client, &file, offset, 3).unwrap(), b"abc");
        })
        .await;
    fixture
        .with_open(libc::O_WRONLY, move |client, file| {
            assert_eq!(client.write(&grant(), &file, offset, b"def").unwrap(), 3);
        })
        .await;
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.native_writes(), 2);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(
        &fixture.source.data.lock().unwrap()[content().len()..],
        b"def"
    );
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_lane_commit_recovers_the_original_append_receipt() {
    let requests = Arc::new(StdMutex::new(Vec::new()));
    let mut shared = policy(DataMode::Hixl);
    shared.read_sessions_per_lane = true;
    let fixture = fixture_with_commit_loss(
        shared,
        true,
        MemorySource::new(content(), 2),
        Arc::new(MemoryExports::new(SLOT, 2)),
        SLOT,
        RELEASE_PARK,
        Some(CommitLoss {
            requests: requests.clone(),
            ..Default::default()
        }),
    )
    .await;
    fixture
        .with_open(libc::O_WRONLY | libc::O_APPEND, |peer, file| {
            assert_eq!(
                peer.write(&grant(), &file, content().len() as u64, b"once")
                    .unwrap(),
                2
            );
        })
        .await;
    fixture.wait_released().await;
    let observed = requests.lock().unwrap();
    assert_eq!(observed.len(), PREPARE_ATTEMPTS);
    assert!(
        observed
            .iter()
            .all(|request| !request.is_empty() && request == &observed[0])
    );
    assert_eq!(fixture.native_writes(), 1);
    assert_eq!(
        *fixture.source.data.lock().unwrap(),
        [content(), b"on".to_vec()].concat()
    );
}
