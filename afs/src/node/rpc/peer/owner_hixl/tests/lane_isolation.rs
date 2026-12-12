use super::*;

pub(super) async fn multi_lane_fixture(lanes: usize, windows: usize) -> Fixture {
    let mut policy = policy(DataMode::Hixl);
    policy.sessions_per_home = windows;
    let pools: Vec<_> = (0..lanes)
        .map(|lane| {
            Arc::new(MemoryExports::with_info(
                engine(&format!("127.0.0.1:{}", 7930 + lane), 7, SLOT),
                8,
            ))
        })
        .collect();
    let readers: Vec<_> = pools
        .iter()
        .enumerate()
        .map(|(lane, remote)| {
            memory_reader(
                remote.clone(),
                engine(&format!("127.0.0.1:{}", 7940 + lane), 3, SLOT),
                &remote.info().engine_id,
            )
        })
        .collect();
    fixture_with_runtime(
        policy,
        true,
        MemorySource::new(content(), 3000),
        readers[0].clone(),
        (
            Arc::new(MemoryExportPools(pools)),
            Arc::new(MemoryLanes(readers)),
        ),
    )
    .await
}

struct ResumeWrite<'a>(&'a AtomicBool);

impl Drop for ResumeWrite<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_home_write_does_not_block_a_second_lane() {
    let fixture = multi_lane_fixture(2, 2).await;
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
    fixture.home_lanes[0]
        .hold_write
        .store(true, Ordering::SeqCst);
    let resume = ResumeWrite(&fixture.home_lanes[0].hold_write);
    let client = fixture.client.clone();
    let primary_file = file.clone();
    let primary = tokio::task::spawn_blocking(move || read(&client, &primary_file, 100, 1000));
    fixture
        .wait_until("primary Home WRITE entered", |f| {
            f.home_lanes[0].writes.load(Ordering::SeqCst) == 1
        })
        .await;
    assert_eq!(fixture.reader_exports[0].active(), 1);
    let second = tokio::time::timeout(
        Duration::from_secs(3),
        fixture.with_client(move |client| {
            // A second open has its own read-session lock; this test isolates lane scheduling.
            let second_file = open(&client, libc::O_RDONLY);
            read(&client, &second_file, 2000, 1000).unwrap()
        }),
    )
    .await
    .unwrap();
    assert_eq!(second, content()[2000..3000]);
    assert_eq!(fixture.home_lanes[1].writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.reader_exports[1].active(), 0);
    assert!(!primary.is_finished());
    drop(resume);
    assert_eq!(primary.await.unwrap().unwrap(), content()[100..1100]);
    assert_eq!(fixture.reader_exports[0].active(), 0);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_home_write_quarantines_only_its_reader_lane() {
    let fixture = multi_lane_fixture(2, 2).await;
    fixture.home_lanes[0]
        .unknown_write
        .store(true, Ordering::SeqCst);
    fixture.read_error("file", 100, 1000).await;
    assert_eq!(fixture.reader_exports[0].active(), 1);
    assert_eq!(
        fixture.reader_exports[0].quarantines.load(Ordering::SeqCst),
        1
    );
    let second = fixture
        .with_open(libc::O_RDONLY, |client, file| {
            read(&client, &file, 2000, 1000).unwrap()
        })
        .await;
    assert_eq!(second, content()[2000..3000]);
    assert_eq!(fixture.home_lanes[1].writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.reader_exports[1].active(), 0);
    assert_eq!(
        fixture.reader_exports[1].quarantines.load(Ordering::SeqCst),
        0
    );
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_warm_negotiation_is_reused_by_auto_demand_reads() {
    let fixture = fixture(policy(DataMode::Auto), true).await;
    fixture
        .reject_next_negotiation
        .store(true, Ordering::SeqCst);
    fixture.with_client(|client| client.warm(&grant())).await;
    fixture
        .wait_until("unsupported Home generation is cached", |f| {
            f.reader
                .home_pool("node-a")
                .unwrap()
                .unsupported(&root_access(&grant()).home_session_id)
        })
        .await;
    let bytes = fixture
        .with_open(libc::O_RDONLY, |client, file| {
            read(&client, &file, 123, 1000).unwrap()
        })
        .await;
    assert_eq!(bytes, content()[123..1123]);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.grpc_reads(), 1);
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 0);
}
