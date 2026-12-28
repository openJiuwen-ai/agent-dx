use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_without_window_trust_preserves_file_access_and_grant_checks() {
    use crate::node::vfs::{ownerfs::files::FileIdentity, types::RequestContext};

    let f = fixture(policy(DataMode::Hixl), true).await;
    let client = f
        .grpc_client()
        .with_data_transport(DataMode::Grpc, None, Duration::from_secs(5));
    tokio::task::spawn_blocking(move || {
        let file = open(&client, libc::O_RDONLY);
        assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
        client.release(&grant(), file).unwrap();
        let caller = RequestContext {
            uid: 1000,
            gid: 1000,
            pid: 42,
            umask: 0o022,
            supplementary_gids: Vec::new(),
        };
        let file = client
            .create(
                &caller,
                &grant(),
                OsStr::new(".git/index.lock"),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                0o600,
                &FileIdentity(b"parent".to_vec()),
            )
            .unwrap()
            .file;
        assert_eq!(client.write(&grant(), &file, 0, b"new").unwrap(), 3);
        let mut invalid = grant();
        invalid.id = RootId("unknown".into());
        let error = client.write(&invalid, &file, 0, b"bad").unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_INVALID_GRANT);
        assert_eq!(read(&client, &file, 0, 3).unwrap(), b"new");
        client.release(&grant(), file).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(f.grpc_reads(), 2);
    assert_eq!(f.home.live_sessions_for_test(), 0);
    f.with_open(libc::O_RDONLY, |client, file| {
        assert_eq!(read(&client, &file, 0, 3).unwrap(), b"new");
    })
    .await;
    assert_eq!(f.native_read_batches(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quarantined_home_declines_only_authorized_new_transfers() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    f.native.unknown_write.store(true, Ordering::SeqCst);
    f.with_open(libc::O_WRONLY, |client, file| {
        client
            .write(&grant(), &file, 0, b"not replayed")
            .unwrap_err();
    })
    .await;
    assert_eq!(f.home_quarantines(), 1);
    assert_eq!(f.handler.grpc_writes.load(Ordering::SeqCst), 0);

    // A different reader has no local fence or prior circuit history.
    let native = memory_reader(
        f.exports.clone(),
        engine("127.0.0.1:7941", 4, SLOT),
        HOME_ENGINE,
    );
    let timeout = Duration::from_secs(5);
    let reader = Arc::new(
        OwnerHixlReader::from_runtime(
            Arc::new(MemoryRuntime(native.clone())),
            "node-b".to_owned(),
            policy(DataMode::Hixl),
            timeout,
        )
        .unwrap(),
    );
    let client = f
        .grpc_client()
        .with_data_transport(DataMode::Hixl, None, timeout)
        .with_hixl(reader.clone(), "node-a".to_owned());
    tokio::task::spawn_blocking(move || {
        let mut invalid = grant();
        invalid.id = RootId("unknown".into());
        let error = client
            .open(&invalid, OsStr::new("file"), libc::O_RDWR, None)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_INVALID_GRANT);
        let file = open(&client, libc::O_RDONLY);
        assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
        client.release(&grant(), file).unwrap();
        let file = open(&client, libc::O_RDWR);
        assert_eq!(client.write(&grant(), &file, 0, b"new").unwrap(), 3);
        client.release(&grant(), file).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(f.grpc_reads(), 1);
    assert_eq!(f.handler.grpc_writes.load(Ordering::SeqCst), 1);
    assert_eq!(native.connects.load(Ordering::SeqCst), 0);
    let routes = reader.route_status();
    assert_eq!(routes["homes_with_paused_reads"], 1);
    assert_eq!(routes["homes_with_paused_writes"], 1);
    assert_eq!(f.exports.active(), 1);
    assert_eq!(f.home_quarantines(), 1);

    // Shutdown takes precedence even if the entire runtime is already fenced.
    f.home.drain(Duration::ZERO).await.unwrap_err();
    let client = f.client.cloned_client().unwrap();
    let deadline = Instant::now() + timeout;
    let result = reader
        .establish("node-a", &client, &root_access(&grant()), deadline, 0)
        .await;
    assert!(matches!(result, Err(e) if e.code() == afs_error::NODE_TRANSFER_UNAVAILABLE));
    assert_eq!(f.exports.active(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_home_session_is_not_a_capability_refusal() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    f.with_client(|client| client.warm(&grant())).await;
    f.wait_until("the warmed session is connected", |f| f.connects() == 1)
        .await;
    f.home.expire_drained_sessions_for_test();
    let error = f.read_error("file", 0, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNAVAILABLE);
    assert_eq!(f.grpc_reads(), 0);
    assert_eq!(f.native_read_batches(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn home_session_quota_does_not_trip_the_link() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    let client = f.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let mut sessions = Vec::new();
    for _ in 0..crate::config::MAX_OWNERFS_HIXL_SESSIONS_PER_HOME {
        let deadline = Instant::now() + Duration::from_secs(5);
        let routing::Establishment::Ready(session) = f
            .reader
            .establish("node-a", &client, &access, deadline, 0)
            .await
            .unwrap()
        else {
            panic!("expected a live session");
        };
        sessions.push(session);
    }
    for _ in 0..4 {
        let error = f.read_error("file", 0, 1000).await;
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED);
    }
    let routes = f.reader.route_status();
    assert_eq!(routes["homes_with_paused_reads"], 0);
    assert_eq!(routes["homes_with_paused_writes"], 0);
    assert_eq!(f.grpc_reads(), 0);
    for session in sessions {
        close_session(&session, Duration::from_secs(5))
            .await
            .unwrap();
    }
    f.with_open(libc::O_RDONLY, |client, file| {
        assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
    })
    .await;
    assert_eq!(f.native_read_batches(), 1);
}
