use super::*;

// Use the ordinary loopback negotiation to seed the shared wire before enabling
// the direction switch. There is deliberately no Reader export provider: choosing
// Home WRITE fails before publishing a slot, while choosing Reader READ uses
// the real Prepare/native/Release path. This isolates client routing from Home
// reverse negotiation and DMA, which have their own tests.
async fn routed_client(
    fixture: &Fixture,
    reverse_reads: bool,
    reverse_writes: bool,
) -> Arc<OwnerPeerClient> {
    let policy = fixture.reader.policy;
    let mut reader = OwnerHixlReader::from_runtime(
        Arc::new(MemoryRuntime(fixture.native.clone())),
        "node-b".to_owned(),
        policy,
        Duration::from_secs(5),
    )
    .unwrap();
    let lease = reader
        .acquire(
            "node-a",
            &fixture.client.cloned_client().unwrap(),
            &root_access(&grant()),
            reader.operation_deadline().unwrap(),
        )
        .await
        .unwrap()
        .expect("loopback HIXL session");
    drop(lease);
    reader = reader.with_reverse_policy(reverse_reads, reverse_writes);
    Arc::new(
        owner_files_client_from_channel_with_runtime_and_metrics(
            fixture.channel.clone(),
            tokio::runtime::Handle::current(),
            None,
        )
        .with_data_transport(policy.mode, None, Duration::from_secs(5))
        .with_hixl(Arc::new(reader), "node-a".to_owned()),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demand_route_respects_read_switch_and_existing_window_admission() {
    for (mode, flags, min_file_bytes, reverse_reads, expect_push, expect_grpc) in [
        (
            DataMode::Hixl,
            libc::O_RDWR,
            FILE_BYTES + 1,
            true,
            true,
            false,
        ),
        (DataMode::Auto, libc::O_RDWR, FILE_BYTES, true, true, false),
        (
            DataMode::Auto,
            libc::O_RDONLY,
            FILE_BYTES - 1,
            true,
            true,
            false,
        ),
        (
            DataMode::Auto,
            libc::O_RDONLY,
            FILE_BYTES + 1,
            true,
            false,
            true,
        ),
        (
            DataMode::Auto,
            libc::O_RDWR,
            FILE_BYTES,
            false,
            false,
            false,
        ),
    ] {
        let mut policy = policy(mode);
        policy.min_file_bytes = min_file_bytes as u64;
        policy.snapshot_reads = flags != libc::O_RDONLY;
        let fixture = fixture(policy, true).await;
        let client = routed_client(&fixture, reverse_reads, false).await;
        let result = tokio::task::spawn_blocking(move || {
            let file = open(&client, flags);
            read(&client, &file, 0, 100)
        })
        .await
        .unwrap();
        if expect_push {
            let error = result.unwrap_err();
            assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
            assert!(
                error
                    .to_string()
                    .contains("reverse export provider is absent")
            );
        } else {
            assert_eq!(result.unwrap(), content()[..100]);
        }
        assert_eq!(fixture.grpc_reads(), usize::from(expect_grpc));
        assert_eq!(
            fixture.native_read_batches(),
            usize::from(!expect_push && !expect_grpc)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_window_and_prefetch_still_pull_when_reverse_reads_are_enabled() {
    let mut policy = policy(DataMode::Hixl);
    policy.max_inflight = 2;
    let fixture = fixture(policy, true).await;
    let client = routed_client(&fixture, true, false).await;
    let file = tokio::task::spawn_blocking({
        let client = client.clone();
        move || {
            let file = open(&client, libc::O_RDONLY);
            assert_eq!(read(&client, &file, 0, 100).unwrap(), content()[..100]);
            file
        }
    })
    .await
    .unwrap();
    fixture
        .wait_until("snapshot prefetch pulled the next window", |fixture| {
            fixture.native_read_batches() == 2
        })
        .await;
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            read(&client, &file, 100, SLOT).unwrap(),
            content()[100..SLOT + 100]
        );
    })
    .await
    .unwrap();
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn directory_batch_still_pulls_and_batch_only_miss_still_uses_grpc() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    let client = routed_client(&fixture, true, false).await;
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
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.grpc_reads(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_reverse_read_is_admitted_as_a_smaller_window() {
    let mut policy = policy(DataMode::Hixl);
    policy.receive_slots = 1;
    let fixture = fixture(policy, true).await;
    let client = routed_client(&fixture, true, false).await;
    let error = tokio::task::spawn_blocking(move || {
        let file = open(&client, libc::O_RDWR);
        read(&client, &file, 0, SLOT + 1).unwrap_err()
    })
    .await
    .unwrap();
    // The loopback has no reverse exports. Reaching that check proves the
    // first window passed reverse size validation without switching routes.
    assert!(
        error
            .to_string()
            .contains("reverse export provider is absent")
    );
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_reverse_write_preserves_single_ticket_admission() {
    for mode in [DataMode::Auto, DataMode::Hixl] {
        let mut policy = policy(mode);
        policy.receive_slots = 1;
        let fixture = fixture(policy, true).await;
        let client = routed_client(&fixture, false, true).await;
        let result = tokio::task::spawn_blocking(move || {
            let file = open(&client, libc::O_RDWR);
            client.write(&grant(), &file, 0, &vec![0x5a; SLOT + 1])
        })
        .await
        .unwrap();
        if mode == DataMode::Auto {
            // The loopback Home limits each write to 3000 bytes; preserve its
            // short count rather than completing the remainder on a second RPC.
            let written = result.unwrap();
            assert_eq!(written, 3000);
            let data = fixture.source.data.lock().unwrap();
            assert!(data[..written].iter().all(|&byte| byte == 0x5a));
            assert_eq!(data[written..=SLOT], content()[written..=SLOT]);
        } else {
            assert_eq!(
                result.unwrap_err().code(),
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED
            );
        }
        assert_eq!(
            fixture.handler.grpc_writes.load(Ordering::SeqCst),
            usize::from(mode == DataMode::Auto)
        );
        assert_eq!(fixture.write_prepares.load(Ordering::SeqCst), 0);
    }
}
