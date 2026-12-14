use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acknowledged_home_write_returns_reader_slots_without_native_read() {
    let fixture = fixture(policy(DataMode::Hixl), true).await;
    let result = fixture
        .with_open(libc::O_RDONLY, |client, file| {
            read(&client, &file, 123, 1000).unwrap()
        })
        .await;
    assert_eq!(result, content()[123..1123]);
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.exports.active(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_home_write_is_not_delivered_and_returns_reader_slots() {
    let fixture = fixture(policy(DataMode::Auto), true).await;
    fixture
        .home_native
        .corrupt_next_write
        .store(true, Ordering::SeqCst);
    let error = fixture.read_error("file", 123, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_CORRUPT_DATA);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.exports.active(), 0);
    assert_eq!(fixture.exports.quarantines.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_home_write_keeps_reader_slots_pinned_without_grpc_replay() {
    let fixture = fixture(policy(DataMode::Auto), true).await;
    fixture
        .home_native
        .unknown_write
        .store(true, Ordering::SeqCst);
    fixture.read_error("file", 123, 1000).await;
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.exports.active(), 1);
    assert_eq!(fixture.exports.quarantines.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replay_after_lost_completion_does_not_repeat_home_write() {
    let fixture = fixture(policy(DataMode::Hixl), true).await;
    fixture
        .lose_next_reverse_reply
        .store(true, Ordering::SeqCst);
    let result = fixture
        .with_open(libc::O_RDONLY, |client, file| {
            read(&client, &file, 123, 1000).unwrap()
        })
        .await;
    assert_eq!(result, content()[123..1123]);
    assert!(!fixture.lose_next_reverse_reply.load(Ordering::SeqCst));
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.exports.active(), 0);
}
