use super::*;
use crate::node::rpc::peer::MAX_PENDING_RELEASES;

fn create_lock(client: &OwnerPeerClient, flags: i32) -> afs_error::Result<RemoteFile> {
    use crate::node::vfs::{ownerfs::files::FileIdentity, types::RequestContext};
    let context = RequestContext {
        uid: 1000,
        gid: 1000,
        pid: 42,
        umask: 0o022,
        supplementary_gids: Vec::new(),
    };
    let created = client.create(
        &context,
        &grant(),
        OsStr::new(".git/index.lock"),
        flags | libc::O_CREAT | libc::O_EXCL,
        0o600,
        &FileIdentity(b"parent".to_vec()),
    )?;
    Ok(created.file)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_hixl_create_tracks_new_handles_for_buffered_io() {
    for flags in [libc::O_WRONLY, libc::O_RDWR] {
        let fixture = fixture(policy(DataMode::Hixl), true).await;
        fixture.source.data.lock().unwrap().clear();
        fixture
            .with_client(move |client| {
                let file = create_lock(&client, flags).unwrap();
                assert_eq!(client.write(&grant(), &file, 0, b"index").unwrap(), 5);
                if flags == libc::O_RDWR {
                    assert_eq!(read(&client, &file, 0, 5).unwrap(), b"index");
                }
                client.release(&grant(), file).unwrap();
            })
            .await;
        assert_eq!(fixture.handler.opens.load(Ordering::SeqCst), 1);
        assert_eq!(*fixture.source.data.lock().unwrap(), b"index");
        assert_eq!(fixture.native_writes(), 1);
        assert_eq!(
            fixture.native_read_batches(),
            usize::from(flags == libc::O_RDWR)
        );
        assert_eq!(fixture.handler.grpc_writes.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.grpc_reads(), 0);
        fixture.wait_released().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_hixl_create_rejects_unsupported_io_before_home_mutation() {
    for (enabled, flags) in [
        (false, libc::O_WRONLY),
        (false, libc::O_RDONLY | libc::O_TRUNC),
        (true, libc::O_RDWR | libc::O_DIRECT),
    ] {
        let fixture = fixture(policy(DataMode::Hixl), enabled).await;
        let error = fixture
            .with_client(move |client| create_lock(&client, flags).unwrap_err())
            .await;
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNSUPPORTED);
        assert_eq!(fixture.handler.opens.load(Ordering::SeqCst), 0);
        assert_eq!(*fixture.source.data.lock().unwrap(), content());
    }
}

// One request slot is enough to consume both directions sequentially. The
// session count must be independent of the window admission limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_lane_reuses_one_wire_across_reads_and_writable_opens() {
    let fixture = fixture(policy(DataMode::Hixl), true).await;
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
    assert_eq!(fixture.connects(), 1);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.native_writes(), 2);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(
        &fixture.source.data.lock().unwrap()[content().len()..],
        b"def"
    );
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_uses_the_same_wire_while_another_window_is_reading() {
    let mut policy = policy(DataMode::Hixl);
    policy.sessions_per_home = 2;
    let fixture = fixture(policy, true).await;
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
    let pause = lane_isolation::PauseFirstRead::new(&fixture.native);
    let read_task = tokio::spawn(fixture.reader.clone().fetch(
        FetchRequest {
            home: "node-a".to_owned(),
            client: fixture.client.hixl_control_client(),
            access: root_access(&grant()),
            handle: file.handle,
            offset: 0,
            size: 1000,
            deadline: Instant::now() + fixture.reader.timeout,
        },
        None,
    ));
    fixture
        .wait_until("the reader entered native READ", |fixture| {
            fixture.native.reads_started.load(Ordering::SeqCst) == 1
        })
        .await;
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    let offset = FILE_BYTES as u64;
    tokio::time::timeout(
        Duration::from_secs(3),
        fixture.with_open(libc::O_WRONLY, move |client, file| {
            assert_eq!(client.write(&grant(), &file, offset, b"mixed").unwrap(), 5);
            client.release(&grant(), file).unwrap();
        }),
    )
    .await
    .expect("WRITE and file Close must finish while the other window is reading");
    fixture
        .wait_until("the writer returned its successor window", |fixture| {
            fixture.exports.active() == pinned
        })
        .await;
    assert!(!read_task.is_finished());
    assert_eq!(operations(&fixture.registry, "close"), 0);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.connects(), 1);
    assert_eq!(fixture.native_writes(), 1);
    assert_eq!(fixture.handler.grpc_writes.load(Ordering::SeqCst), 0);
    assert_eq!(&fixture.source.data.lock().unwrap()[FILE_BYTES..], b"mixed");

    drop(pause);
    let Fetched::Window(window) = read_task.await.unwrap().unwrap() else {
        panic!("the original read must complete through HIXL");
    };
    assert_eq!(window.bytes.to_vec(), &content()[..1000]);
    fixture.wait_released().await;
    assert_eq!(fixture.home_quarantines(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_lane_commit_recovers_the_original_append_receipt() {
    let requests = Arc::new(StdMutex::new(Vec::new()));
    let fixture = fixture_with_commit_loss(
        policy(DataMode::Hixl),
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
    assert_eq!(operations(&fixture.registry, "write_commit"), 1);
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

#[tokio::test]
async fn matching_writer_reuses_successor_across_eight_admissions() {
    let mut settings = policy(DataMode::Hixl);
    settings.sessions_per_home = 8;
    let fixture = fixture_parking(
        settings,
        true,
        MemorySource::new(content(), SLOT),
        SLOT,
        SLOT,
        Duration::from_secs(10),
    )
    .await;
    fixture
        .with_client(|client| {
            let a = open(&client, libc::O_WRONLY);
            let b = open(&client, libc::O_WRONLY);
            for i in 0..8 {
                let writer = if i % 2 == 0 { &a } else { &b };
                assert_eq!(client.write(&grant(), writer, i, &[i as u8]).unwrap(), 1);
            }
            client.release(&grant(), a).unwrap();
            client.release(&grant(), b).unwrap();
        })
        .await;
    assert_eq!(fixture.write_prepares.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.native_writes(), 8);
    assert_eq!(
        &fixture.source.data.lock().unwrap()[..8],
        &[0, 1, 2, 3, 4, 5, 6, 7]
    );
    fixture.wait_released().await;
}

#[tokio::test]
async fn reused_commit_checks_the_current_body_before_writing() {
    const MAX: usize = crate::node::storage::MAX_TRANSFER_BYTES;
    let fixture = fixture_parking(
        policy(DataMode::Hixl),
        true,
        MemorySource::new(Vec::new(), MAX),
        4 * MAX,
        4 * MAX,
        Duration::from_secs(30),
    )
    .await;
    let native = fixture.native.clone();
    fixture
        .with_open(libc::O_WRONLY, move |peer, file| {
            for (offset, byte) in [(0, 1), (MAX as u64, 2)] {
                assert_eq!(
                    peer.write(&grant(), &file, offset, &vec![byte; MAX])
                        .unwrap(),
                    MAX
                );
            }
            native.corrupt_next_write.store(true, Ordering::SeqCst);
            let error = peer.write(&grant(), &file, 0, &vec![3; MAX]).unwrap_err();
            assert_eq!(
                error.code(),
                afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM
            );
            peer.release(&grant(), file).unwrap();
        })
        .await;
    assert_eq!(fixture.write_prepares.load(Ordering::SeqCst), 1);
    assert!(
        fixture.source.data.lock().unwrap().as_slice() == [vec![1; MAX], vec![2; MAX]].concat()
    );
    assert_eq!(operations(&fixture.registry, "write_commit"), 3);
    fixture.wait_released().await;
}

#[tokio::test]
async fn small_writes_reserve_a_bounded_prefix_then_grow_once() {
    const SMALL: usize = 64 * 1024;
    const MAX: usize = crate::node::storage::MAX_TRANSFER_BYTES;
    let fixture = fixture_parking(
        policy(DataMode::Hixl),
        true,
        MemorySource::new(Vec::new(), MAX),
        4 * MAX,
        4 * MAX,
        Duration::from_secs(30),
    )
    .await;
    let mut file = fixture
        .with_client(|peer| open(&peer, libc::O_WRONLY))
        .await;
    for (length, capacity, prepares) in [
        (1, SMALL, 1),
        (SMALL, SMALL, 1),
        (SMALL + 1, MAX, 2),
        (1, MAX, 2),
        (MAX, MAX, 2),
    ] {
        file = fixture
            .with_client(move |peer| {
                let data = vec![0x5a; length];
                assert_eq!(peer.write(&grant(), &file, 0, &data).unwrap(), length);
                file
            })
            .await;
        assert_eq!(fixture.exports.reserved_bytes(), capacity);
        assert_eq!(fixture.write_prepares.load(Ordering::SeqCst), prepares);
    }
    assert_eq!(fixture.native_writes(), 5);
    assert_eq!(*fixture.source.data.lock().unwrap(), vec![0x5a; MAX]);
    fixture.client.release(&grant(), file).unwrap();
    fixture.wait_released().await;
}

#[tokio::test]
async fn close_queues_window_return_with_file_release() {
    let fixture = fixture_parking(
        policy(DataMode::Hixl),
        true,
        MemorySource::new(content(), SLOT),
        SLOT,
        SLOT,
        Duration::from_secs(30),
    )
    .await;
    let file = fixture
        .with_open(libc::O_WRONLY, |peer, file| {
            assert_eq!(peer.write(&grant(), &file, 0, b"data").unwrap(), 4);
            file
        })
        .await;
    let handle = file.handle.clone();
    // No task can run on this current-thread runtime until the next await.
    fixture.client.release(&grant(), file).unwrap();
    let session = fixture.client.hixl_read_session().unwrap();
    assert!(!session.is_buffered_writer(&handle));
    assert_eq!(fixture.client.pending_releases.load(Ordering::Acquire), 1);
    assert_eq!(fixture.exports.active(), 1);
    fixture.wait_released().await;
    fixture
        .wait_until("the bounded close job completed", |f| {
            f.client.pending_releases.load(Ordering::Acquire) == 0
        })
        .await;
    assert_eq!(fixture.handler.file_releases.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.home_quarantines(), 0);
}

#[tokio::test]
async fn full_close_queue_returns_the_window_and_file_inline() {
    let fixture = fixture_parking(
        policy(DataMode::Hixl),
        true,
        MemorySource::new(content(), SLOT),
        SLOT,
        SLOT,
        Duration::from_secs(30),
    )
    .await;
    fixture
        .with_open(libc::O_WRONLY, |peer, file| {
            assert_eq!(peer.write(&grant(), &file, 0, b"data").unwrap(), 4);
            peer.pending_releases
                .store(MAX_PENDING_RELEASES, Ordering::Release);
            peer.release(&grant(), file).unwrap();
            assert_eq!(
                peer.pending_releases.load(Ordering::Acquire),
                MAX_PENDING_RELEASES
            );
        })
        .await;
    assert_eq!(fixture.exports.active(), 0);
    assert_eq!(fixture.handler.file_releases.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn writable_open_does_not_evict_another_handles_successor() {
    let fixture = fixture_parking(
        policy(DataMode::Hixl),
        true,
        MemorySource::new(content(), SLOT),
        SLOT,
        SLOT,
        Duration::from_secs(30),
    )
    .await;
    fixture
        .with_client(|client| {
            let first = open(&client, libc::O_WRONLY);
            client.write(&grant(), &first, 0, b"a").unwrap();
            let second = open(&client, libc::O_WRONLY);
            client.write(&grant(), &first, 1, b"b").unwrap();
            client.release(&grant(), second).unwrap();
            client.release(&grant(), first).unwrap();
        })
        .await;
    fixture.wait_released().await;
    assert_eq!(fixture.write_prepares.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.native_writes(), 2);
    assert_eq!(&fixture.source.data.lock().unwrap()[..2], b"ab");
}
