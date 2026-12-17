//! Ordinary gRPC reads using the loopback OwnerFiles fixture, without HIXL.
use super::*;

async fn wait_for_third_read(fixture: &Fixture) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while fixture.grpc_reads() < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sequential_reads_grow_and_prefetch_only_after_half_the_window() {
    let fixture = fixture_with(
        policy(DataMode::Auto),
        false,
        MemorySource::new(vec![42; 2 * 1024 * 1024], SLOT),
    )
    .await;
    let peer = fixture.grpc_client();
    let (peer, file) = tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        for i in 0..5 {
            let bytes = peer.read_reply(&grant(), &file, i * 4096, 4096).unwrap();
            assert_eq!(bytes.as_ref(), &[42; 4096]);
        }
        (peer, file)
    })
    .await
    .unwrap();
    // The first 4 KiB was demand-only. The next four reads consume
    // exactly half of the 32 KiB window, so the next RPC must wait.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        *fixture.handler.ranges.lock().unwrap(),
        [(0, 4096), (4096, 32 * 1024)]
    );
    let (peer, file) = tokio::task::spawn_blocking(move || {
        assert_eq!(read(&peer, &file, 5 * 4096, 4096).unwrap(), [42; 4096]);
        (peer, file)
    })
    .await
    .unwrap();
    wait_for_third_read(&fixture).await;
    assert_eq!(
        *fixture.handler.ranges.lock().unwrap(),
        [(0, 4096), (4096, 32 * 1024), (4096 + 32 * 1024, 128 * 1024)]
    );
    tokio::task::spawn_blocking(move || {
        for i in 6..512 {
            assert_eq!(read(&peer, &file, i * 4096, 4096).unwrap(), [42; 4096]);
        }
    })
    .await
    .unwrap();
    let ranges = fixture.handler.ranges.lock().unwrap();
    assert_eq!(ranges[3], (4096 + 160 * 1024, 512 * 1024));
    assert_eq!(ranges[4], (4096 + 672 * 1024, 1024 * 1024));
    assert_eq!(ranges.len(), 6);
}

#[tokio::test]
async fn threshold_uses_actual_aligned_bytes_when_read_sizes_change() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer = fixture.grpc_client();
    let (peer, file) = tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        // The 32 KiB target rounds down to 30,000 bytes. Consume 15,000.
        read(&peer, &file, 0, 6000).unwrap();
        read(&peer, &file, 6000, 6000).unwrap();
        read(&peer, &file, 12000, 9000).unwrap();
        (peer, file)
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        *fixture.handler.ranges.lock().unwrap(),
        [(0, 6000), (6000, 30000)]
    );
    // One more byte must trigger the tail even though 15,001 < 16 KiB.
    assert_eq!(
        read(&peer, &file, 21000, 1).unwrap(),
        content()[21000..21001]
    );
    wait_for_third_read(&fixture).await;
    assert_eq!(fixture.handler.ranges.lock().unwrap()[2], (36000, 14000));
}

#[tokio::test]
async fn partial_windows_never_shorten_a_read_or_leak_into_a_new_open() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer = fixture.grpc_client();
    let home = fixture.source.clone();
    tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        assert_eq!(scan(&peer, &file), content());
        home.data.lock().unwrap().fill(7);
        let fresh = open(&peer, libc::O_RDONLY);
        assert_eq!(read(&peer, &fresh, 4000, 64).unwrap(), [7; 64]);
    })
    .await
    .unwrap();
    assert_eq!(fixture.grpc_reads(), 5);
}

#[tokio::test]
async fn jumps_and_non_buffered_or_writable_handles_use_demand_reads() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer = fixture.grpc_client();
    tokio::task::spawn_blocking(move || {
        for flags in [libc::O_RDWR, libc::O_DIRECT | libc::O_RDONLY] {
            let file = open(&peer, flags);
            for offset in [0, 1024, 2048] {
                read(&peer, &file, offset, 1024).unwrap();
            }
        }
        let file = open(&peer, libc::O_RDONLY);
        for offset in [0, 1024, 12_000, 4_000] {
            read(&peer, &file, offset, 1024).unwrap();
        }
    })
    .await
    .unwrap();
    let ranges = fixture.handler.ranges.lock().unwrap();
    assert!(ranges[..7].iter().all(|&(_, len)| len == 1024));
    assert_eq!(ranges[7], (1024, 32 * 1024));
    assert_eq!(ranges[8..], [(12_000, 1024), (4_000, 1024)]);
}

#[tokio::test]
async fn write_through_another_client_invalidates_the_open_window() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let reads = OwnerReadCaches::default();
    let peer = reads.attach(&grant(), fixture.grpc_client());
    let other = reads.attach(&grant(), fixture.grpc_client());
    tokio::task::spawn_blocking(move || {
        let reader = open(&peer, libc::O_RDONLY);
        read(&peer, &reader, 0, 4).unwrap();
        read(&peer, &reader, 4, 4).unwrap();
        let writer = open(&other, libc::O_WRONLY);
        other.write(&grant(), &writer, 8, b"new!").unwrap();
        assert_eq!(read(&peer, &reader, 8, 4).unwrap(), b"new!");
    })
    .await
    .unwrap();
    assert_eq!(fixture.grpc_reads(), 3);
}

#[tokio::test]
async fn window_requires_the_original_grant_and_file_and_ends_at_release() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer =
        fixture
            .grpc_client()
            .with_data_transport(DataMode::Auto, None, Duration::from_secs(5));
    tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        read(&peer, &file, 0, 4).unwrap();
        read(&peer, &file, 4, 4).unwrap();
        let mut other = grant();
        other.access_generation += 1;
        peer.read_reply(&other, &file, 8, 4).unwrap();
        let mut other_file = file.clone();
        other_file.identity.0.push(1);
        read(&peer, &other_file, 8, 4).unwrap();
        read(&peer, &file, 8, 4).unwrap();
        peer.release(&grant(), file.clone()).unwrap();
        read(&peer, &file, 12, 4).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(fixture.grpc_reads(), 5);
    assert_eq!(fixture.handler.ranges.lock().unwrap()[1].1, 32 * 1024);
}

#[tokio::test]
async fn open_size_and_a_short_window_do_not_cache_eof() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer = fixture.grpc_client();
    let home = fixture.source.clone();
    tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        read(&peer, &file, 0, 4).unwrap();
        home.data.lock().unwrap().truncate(6);
        assert_eq!(read(&peer, &file, 4, 4).unwrap(), content()[4..6]);
        home.data.lock().unwrap().resize(FILE_BYTES + 4, 7);
        assert_eq!(read(&peer, &file, 6, 4).unwrap(), [7; 4]);
        assert_eq!(
            read(&peer, &file, FILE_BYTES as u64 - 4, 4).unwrap(),
            [7; 4]
        );
        assert_eq!(read(&peer, &file, FILE_BYTES as u64, 4).unwrap(), [7; 4]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn variable_reads_cross_window_boundaries_without_false_eof() {
    let data: Vec<u8> = (0..400_000).map(|i| (i % 251) as u8).collect();
    let fixture = fixture_with(
        policy(DataMode::Auto),
        false,
        MemorySource::new(data.clone(), SLOT),
    )
    .await;
    let peer = fixture.grpc_client();
    tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        let mut offset = 0;
        for size in [4096, 4096, 4096, 130_000, 30_000, 300_000] {
            let bytes = peer
                .read_reply(&grant(), &file, offset as u64, size)
                .unwrap();
            assert_eq!(&bytes[..], &data[offset..data.len().min(offset + size)]);
            offset += bytes.len();
        }
        assert_eq!(offset, data.len());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn idle_open_drops_both_windows_and_can_start_again() {
    let fixture = fixture_with(
        policy(DataMode::Auto),
        false,
        MemorySource::new(vec![42; 1024 * 1024], SLOT),
    )
    .await;
    let peer = fixture.grpc_client();
    let (peer, file) = tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        for i in 0..6 {
            read(&peer, &file, i * 4096, 4096).unwrap();
        }
        (peer, file)
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    fixture.source.data.lock().unwrap().fill(7);
    tokio::task::spawn_blocking(move || {
        for i in 6..8 {
            let data = read(&peer, &file, i * 4096, 4096).unwrap();
            assert!(data.iter().all(|&byte| byte == 7));
        }
    })
    .await
    .unwrap();
    let ranges = fixture.handler.ranges.lock().unwrap();
    assert_eq!(ranges[3..], [(6 * 4096, 4096), (7 * 4096, 32 * 1024)]);
}

#[tokio::test]
async fn disabled_windows_keep_demand_reads_and_small_open_prefetch() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer = fixture.grpc_client().with_grpc_readahead(false);
    let peer = tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        for offset in [0, 4096, 8192] {
            peer.read_reply(&grant(), &file, offset, 4096).unwrap();
        }
        peer
    })
    .await
    .unwrap();
    fixture.source.data.lock().unwrap().truncate(128);
    fixture
        .handler
        .provide_open_prefetch
        .store(true, Ordering::SeqCst);
    tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        assert_eq!(read(&peer, &file, 0, 128).unwrap(), content()[..128]);
    })
    .await
    .unwrap();
    assert_eq!(
        *fixture.handler.ranges.lock().unwrap(),
        [(0, 4096), (4096, 4096), (8192, 4096)]
    );
}

#[tokio::test]
async fn hits_extend_the_idle_deadline() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    let peer = fixture.grpc_client();
    let (peer, file) = tokio::task::spawn_blocking(move || {
        let file = open(&peer, libc::O_RDONLY);
        read(&peer, &file, 0, 1024).unwrap();
        read(&peer, &file, 1024, 1024).unwrap();
        (peer, file)
    })
    .await
    .unwrap();
    tokio::time::pause();
    for i in 2..6 {
        tokio::time::advance(Duration::from_millis(600)).await;
        tokio::task::yield_now().await;
        // A hit does not enter the synchronous RPC bridge.
        assert_eq!(
            peer.read_reply(&grant(), &file, i * 1024, 1024)
                .unwrap()
                .len(),
            1024
        );
    }
    assert_eq!(fixture.grpc_reads(), 2);
}
