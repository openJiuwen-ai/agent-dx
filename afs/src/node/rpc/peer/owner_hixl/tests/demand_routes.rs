use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demand_route_uses_home_write_for_admitted_opens() {
    for (mode, flags, min_file_bytes, expect_hixl) in [
        (DataMode::Hixl, libc::O_RDWR, FILE_BYTES + 1, true),
        (DataMode::Auto, libc::O_RDWR, FILE_BYTES, true),
        (DataMode::Auto, libc::O_RDONLY, FILE_BYTES - 1, true),
        (DataMode::Auto, libc::O_RDONLY, FILE_BYTES + 1, false),
    ] {
        let mut policy = policy(mode);
        policy.min_file_bytes = min_file_bytes as u64;
        policy.snapshot_reads = false;
        let fixture = fixture(policy, true).await;
        let result = fixture
            .with_open(flags, |client, file| read(&client, &file, 0, 100).unwrap())
            .await;

        assert_eq!(result, content()[..100]);
        assert_eq!(
            fixture.home_native.writes.load(Ordering::SeqCst),
            usize::from(expect_hixl)
        );
        assert_eq!(fixture.grpc_reads(), usize::from(!expect_hixl));
        assert_eq!(fixture.native_read_batches(), 0);
        assert_eq!(fixture.exports.active(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_batch_home_pushes_and_batch_only_miss_still_uses_grpc() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    let client = fixture.client.clone();
    let tree = fixture.source.tree.clone();
    tree.insert_directory("stale");
    tree.insert("stale/f00", batch_content(0));
    tokio::task::spawn_blocking(move || {
        let file = open_path(&client, "d/f00");
        assert_eq!(
            read(&client, &file, 0, 2500).unwrap(),
            batch_content(0)[..2500]
        );
        let file = open_path(&client, "stale/f00");
        tree.insert("stale", vec![0]);
        assert_eq!(
            read(&client, &file, 0, 2500).unwrap(),
            batch_content(0)[..2500]
        );
    })
    .await
    .unwrap();
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 1);
    assert_eq!(fixture.exports.active(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demand_read_spans_two_home_writes_when_only_one_slot_is_available() {
    let mut policy = policy(DataMode::Hixl);
    policy.receive_slots = 1;
    policy.snapshot_reads = false;
    let fixture = fixture(policy, true).await;
    let result = fixture
        .with_open(libc::O_RDWR, |client, file| {
            read(&client, &file, 0, SLOT + 1).unwrap()
        })
        .await;

    assert_eq!(result, content()[..SLOT + 1]);
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.exports.active(), 0);
}
