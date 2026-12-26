use super::*;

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
async fn explicit_hixl_create_tracks_buffered_and_direct_handles() {
    for flags in [
        libc::O_WRONLY,
        libc::O_RDWR,
        libc::O_WRONLY | libc::O_DIRECT,
        libc::O_RDWR | libc::O_DIRECT,
    ] {
        let readable = flags & libc::O_ACCMODE == libc::O_RDWR;
        let fixture = fixture(policy(DataMode::Hixl), true).await;
        fixture.source.data.lock().unwrap().clear();
        fixture
            .with_client(move |client| {
                let file = create_lock(&client, flags).unwrap();
                assert_eq!(client.write(&grant(), &file, 0, b"index").unwrap(), 5);
                if readable {
                    assert_eq!(read(&client, &file, 0, 5).unwrap(), b"index");
                }
                client.release(&grant(), file).unwrap();
            })
            .await;
        assert_eq!(fixture.handler.opens.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture.handler.open_flags.load(Ordering::SeqCst),
            (flags | libc::O_CREAT | libc::O_EXCL) as u32
        );
        assert_eq!(*fixture.source.data.lock().unwrap(), b"index");
        assert_eq!(fixture.native_writes(), 1);
        assert_eq!(fixture.native_read_batches(), usize::from(readable));
        assert_eq!(fixture.handler.grpc_writes.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.grpc_reads(), 0);
        fixture.wait_released().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_preflight_creates_once_and_uses_original_handle() {
    for flags in [
        libc::O_WRONLY,
        libc::O_RDONLY | libc::O_TRUNC,
        libc::O_RDWR | libc::O_DIRECT,
        libc::O_RDONLY | libc::O_DIRECT,
    ] {
        let fixture = fixture(policy(DataMode::Hixl), false).await;
        fixture
            .with_client(move |client| {
                let file = create_lock(&client, flags).unwrap();
                if flags & libc::O_ACCMODE != libc::O_RDONLY {
                    assert_eq!(client.write(&grant(), &file, 0, b"xyz").unwrap(), 3);
                } else {
                    let _ = read(&client, &file, 0, 4096).unwrap();
                }
                client.release(&grant(), file).unwrap();
            })
            .await;
        assert_eq!(fixture.handler.opens.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture.handler.open_flags.load(Ordering::SeqCst),
            (flags | libc::O_CREAT | libc::O_EXCL) as u32
        );
        assert_eq!(fixture.native_writes() + fixture.native_read_batches(), 0);
        assert_eq!(
            fixture.handler.grpc_writes.load(Ordering::SeqCst) + fixture.grpc_reads(),
            1
        );
        assert_eq!(fixture.negotiations(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_preflight_only_bypasses_direct_handles_on_incapable_home() {
    let mut source = MemorySource::new(content(), SLOT);
    source.direct_io_supported = false;
    let fixture = fixture_with(policy(DataMode::Hixl), true, source).await;
    fixture
        .with_client(|client| {
            let buffered = open(&client, libc::O_RDWR);
            let direct = create_lock(&client, libc::O_RDWR | libc::O_DIRECT).unwrap();
            assert_eq!(client.write(&grant(), &direct, 0, b"abc").unwrap(), 3);
            assert_eq!(read(&client, &direct, 0, 3).unwrap(), b"abc");
            assert_eq!(client.write(&grant(), &buffered, 0, b"def").unwrap(), 3);
            assert_eq!(read(&client, &buffered, 0, 3).unwrap(), b"def");
            client.release(&grant(), direct).unwrap();
            client.release(&grant(), buffered).unwrap();
        })
        .await;
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.handler.opens.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.native_writes(), 1);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.handler.grpc_writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.grpc_reads(), 1);
    fixture.wait_released().await;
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
            direct: false,
            home: "node-a".to_owned(),
            client: fixture.client.cloned_client().unwrap(),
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
