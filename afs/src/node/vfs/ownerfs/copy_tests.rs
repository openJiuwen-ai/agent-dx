use super::*;
use crate::node::vfs::types::CopyFileRange;

#[test]
fn buffered_copy_bounds_the_data_left_for_close() {
    let (_temp, fs, ctx) = fixture();
    let root = BackendInode {
        value: OWNERFS_ROOT_INODE,
    };
    let dir = fs.mkdir(&ctx, root, OsStr::new("data"), 0o755).unwrap();
    let file = fs
        .create(&ctx, dir.inode, OsStr::new("out"), 0o600, libc::O_RDWR)
        .unwrap();
    let slot = fs
        .require_local()
        .unwrap()
        .open_file_handle(file.handle)
        .unwrap();
    let mut slot = slot.lock().unwrap();
    let OpenFileHandle::Local(open) = &mut slot.file else {
        unreachable!()
    };
    // Exercise the post-copy accounting without allocating a large fixture.
    for _ in 0..2 {
        for part in 1..=8 {
            open.finish_copy(16 * 1024 * 1024).unwrap();
            assert_eq!(open.needs_flush, part < 8);
        }
    }
}

#[test]
fn local_fallback_does_not_disable_the_mount() {
    let (_temp, fs, ctx) = fixture();
    let root = BackendInode {
        value: OWNERFS_ROOT_INODE,
    };
    let dir = fs.mkdir(&ctx, root, OsStr::new("local"), 0o755).unwrap();
    let file = fs
        .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
        .unwrap();
    let range = CopyFileRange {
        source: file.handle,
        source_offset: 0,
        destination: file.handle,
        destination_offset: 8,
        length: 4,
    };
    let error = fs.copy_file_range(&ctx, range).unwrap_err();
    assert_eq!(crate::error::errno(&error), libc::EOPNOTSUPP);
}

#[test]
fn falls_back_across_homes_but_rejects_stale_sessions() {
    let (_temp, fs, ctx) = fixture();
    let root = root::root_id_from_name(OsStr::new("job-42")).unwrap();
    let remote = Arc::new(SlowRemoteFiles::new(root, Duration::ZERO));
    let range = CopyFileRange {
        source: insert_slow_remote_handle(&fs, remote.clone(), 1),
        destination: insert_slow_remote_handle(&fs, remote, 2),
        source_offset: 0,
        destination_offset: 0,
        length: 1,
    };
    let slot = fs
        .require_local()
        .unwrap()
        .open_file_handle(range.destination)
        .unwrap();
    for (node, session, expected) in [
        ("node-c", "session-c", libc::EXDEV),
        ("node-a", "replacement", libc::ESTALE),
    ] {
        {
            let mut dst = slot.lock().unwrap();
            let OpenFileHandle::Remote(file) = &mut dst.file else {
                unreachable!()
            };
            file.grant.home_node_id = node.into();
            file.grant.home_session_id = session.into();
            file.handle.owner_node_id = node.into();
            file.handle.owner_session_id = session.into();
        }
        let error = fs.copy_file_range(&ctx, range).unwrap_err();
        assert_eq!(crate::error::errno(&error), expected);
    }
}

#[tokio::test]
async fn across_remote_roots_preserves_edges_and_invalidates_prefetch() {
    let (_temp, home, ctx) = fixture();
    let (client, server) = start_peer_server(&home).await;
    let (other, other_server) = start_peer_server(&home).await;
    let seed = |name: &str, data: &[u8]| {
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let dir = home.mkdir(&ctx, root, OsStr::new(name), 0o755).unwrap();
        let file = home
            .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        home.write(&ctx, file.handle, 0, data).unwrap();
        home.release(&ctx, file.handle).unwrap();
        let id = root::root_id_from_name(OsStr::new(name)).unwrap();
        let root_use = home
            .require_local()
            .unwrap()
            .roots
            .enter_root(&id, RootRight::Read)
            .unwrap();
        let mut grant = root_use.grant().clone();
        grant.holder_node_id = "node-b".into();
        grant.session_id = "session-b".into();
        grant
    };
    let src = seed("src", b"abcdef");
    let dst = seed("dst", b"12345678");
    let reads = crate::node::rpc::peer::OwnerReadCaches::default();
    let client: Arc<dyn remote::RemoteFiles> = Arc::new(reads.attach(&src, client));
    let other: Arc<dyn remote::RemoteFiles> = Arc::new(reads.attach(&dst, other));
    crate::node::bridge::spawn_blocking(move || {
        let (_temp, fs, ctx) = fixture();
        let open_on = |client: &Arc<dyn remote::RemoteFiles>, grant: &RootGrant, flags| {
            let (file, _) = client.open(grant, OsStr::new("file"), flags, None).unwrap();
            fs.require_local()
                .unwrap()
                .state
                .lock()
                .unwrap()
                .insert_remote_file_handle(
                    grant.clone(),
                    client.clone(),
                    file,
                    false,
                    flags_allow_write(flags),
                )
        };
        let open = |grant: &RootGrant, flags| open_on(&client, grant, flags);
        let source = open(&src, libc::O_RDONLY);
        let destination = open(&dst, libc::O_RDWR);
        let reader = open(&dst, libc::O_RDONLY);
        let second = open_on(&other, &dst, libc::O_RDONLY);
        let mut buf = [0; 8];
        fs.read(&ctx, reader, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"12345678");
        let copy = |source, destination, from, to, length| {
            fs.copy_file_range(
                &ctx,
                CopyFileRange {
                    source,
                    destination,
                    source_offset: from,
                    destination_offset: to,
                    length,
                },
            )
        };
        assert_eq!(copy(source, destination, 2, 1, 10).unwrap(), 4);
        fs.fsync(&ctx, destination, SyncMode::Full).unwrap();
        fs.read(&ctx, reader, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"1cdef678");
        fs.read(&ctx, second, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"1cdef678");
        fs.release(&ctx, second).unwrap();
        assert_eq!(copy(source, destination, 6, 0, 10).unwrap(), 0);
        let write_only = open(&dst, libc::O_WRONLY);
        let append = open(&dst, libc::O_WRONLY | libc::O_APPEND);
        for (source, destination) in [
            (write_only, destination),
            (source, reader),
            (source, append),
        ] {
            let error = copy(source, destination, 0, 4, 2).unwrap_err();
            assert_eq!(crate::error::errno(&error), libc::EBADF);
        }
        for (source, offset) in [(destination, 1), (reader, 1), (source, u64::MAX)] {
            let error = copy(source, destination, offset, 2, 3).unwrap_err();
            assert_eq!(crate::error::errno(&error), libc::EINVAL);
        }
        assert_eq!(copy(destination, destination, 0, 6, 2).unwrap(), 2);
        fs.flush(&ctx, destination).unwrap();
        fs.read(&ctx, reader, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"1cdef61c");
        for handle in [append, write_only, reader, source, destination] {
            fs.release(&ctx, handle).unwrap();
        }
    })
    .await
    .unwrap();
    server.abort();
    other_server.abort();
}

fn copy_files(
    home: &OwnerFs,
    ctx: &RequestContext,
) -> (RootGrant, files::RemoteFile, files::RemoteFile) {
    let root = BackendInode {
        value: OWNERFS_ROOT_INODE,
    };
    let dir = home.mkdir(ctx, root, OsStr::new("job-a"), 0o755).unwrap();
    let local = home.require_local().unwrap();
    let parent = local.record(dir.inode.value).unwrap();
    let grant = test_grant(parent.root_id);
    let executor = home.peer_executor().unwrap();
    let access = presented(&grant);
    let create = |name: &str| {
        executor
            .create(
                ctx,
                "node-b",
                &access,
                OsStr::new(name),
                libc::O_RDWR | libc::O_SYNC,
                0o600,
                &parent.identity,
            )
            .unwrap()
            .file
    };
    let input = create("in");
    let output = create("out");
    executor
        .write("node-b", &access, &input, 0, b"abcd")
        .unwrap();
    (grant, input, output)
}

fn insert_copy_handles(
    fs: &OwnerFs,
    grant: RootGrant,
    client: Arc<dyn remote::RemoteFiles>,
    input: files::RemoteFile,
    output: files::RemoteFile,
) -> CopyFileRange {
    let mut state = fs.require_local().unwrap().state.lock().unwrap();
    let mut insert =
        |file| state.insert_remote_file_handle(grant.clone(), client.clone(), file, false, true);
    CopyFileRange {
        source: insert(input),
        destination: insert(output),
        source_offset: 0,
        destination_offset: 0,
        length: 4,
    }
}

#[tokio::test]
async fn home_checks_both_grants_and_fences_copy_after_failed_sync() {
    let (_temp, home, ctx) = fixture();
    let (grant, input, output) = copy_files(&home, &ctx);
    let local = home.require_local().unwrap();
    let slot = local
        .open_file_handle(decode_file_handle(&output).unwrap())
        .unwrap();
    {
        let mut slot = slot.lock().unwrap();
        let OpenFileHandle::Local(open) = &mut slot.file else {
            unreachable!()
        };
        open.test_write_fault = Some(TestHomeWriteFault::Sync);
    }
    let (client, server) = start_peer_server(&home).await;
    crate::node::bridge::spawn_blocking(move || {
        use remote::{CopyEndpoint, RemoteFiles};
        let mut other = grant.clone();
        other.fencing_token = "another-open".into();
        let request = |src, dst, len| {
            client.copy_file_range(
                CopyEndpoint {
                    access: src,
                    file: &input,
                    offset: 0,
                },
                CopyEndpoint {
                    access: dst,
                    file: &output,
                    offset: 0,
                },
                len,
            )
        };
        for (src, dst) in [(&other, &grant), (&grant, &other)] {
            let error = request(src, dst, 4).unwrap_err();
            assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        }
        let too_large = request(&grant, &grant, remote::MAX_COPY_LENGTH + 1).unwrap_err();
        assert_eq!(too_large.code(), afs_error::IO_INVALID);
        let (_temp, fs, ctx) = fixture();
        let range = insert_copy_handles(&fs, grant, Arc::new(client), input, output);
        let CopyFileRange {
            source,
            destination,
            ..
        } = range;
        let error = fs.copy_file_range(&ctx, range).unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_UNKNOWN);
        assert_eq!(fs.copy_file_range(&ctx, range).unwrap_err(), error);
        assert_eq!(fs.write(&ctx, destination, 0, b"later").unwrap_err(), error);
        assert_eq!(fs.flush(&ctx, destination).unwrap_err(), error);
        assert_eq!(
            fs.fsync(&ctx, destination, SyncMode::Full).unwrap_err(),
            error
        );
        fs.release(&ctx, destination).unwrap();
        fs.release(&ctx, source).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(slot.lock().unwrap().file.attributes().unwrap().size, 4);
    server.abort();
}

#[tokio::test]
#[allow(unsafe_code)]
async fn clone_failure_leaves_destination_writable() {
    // Isolate the process-wide descriptor limit from concurrent tests.
    const CHILD: &str = "AFS_TEST_COPY_NOFILE";
    if env::var_os(CHILD).is_none() {
        let status = Command::new(env::current_exe().unwrap())
            .arg("copy_file_range::clone_failure_leaves_destination_writable")
            .arg("--nocapture")
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let (_temp, home, ctx) = fixture();
    let (grant, input, output) = copy_files(&home, &ctx);
    let (client, server) = start_peer_server(&home).await;
    crate::node::bridge::spawn_blocking(move || {
        let (_temp, fs, ctx) = fixture();
        let range = insert_copy_handles(&fs, grant, Arc::new(client), input, output);
        let CopyFileRange {
            source,
            destination,
            ..
        } = range;
        fs.fsync(&ctx, destination, SyncMode::Full).unwrap();
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: both pointers refer to live rlimit values in this isolated process.
        unsafe {
            assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
            // Rust duplicates descriptors starting at 3. FD 3 is occupied by Tokio.
            let exhausted = libc::rlimit {
                rlim_cur: 4,
                ..limit
            };
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &exhausted), 0);
        }
        let failed = fs.copy_file_range(&ctx, range);
        // SAFETY: restore the saved limit before any assertions or cleanup.
        unsafe {
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
        }
        let error = failed.unwrap_err();
        assert_eq!(crate::error::errno(&error), libc::EIO);
        assert_eq!(fs.write(&ctx, destination, 0, b"next").unwrap(), 4);
        fs.fsync(&ctx, destination, SyncMode::Full).unwrap();
        assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO);
        assert_eq!(fs.copy_file_range(&ctx, range).unwrap(), 4);
        fs.release(&ctx, destination).unwrap();
        fs.release(&ctx, source).unwrap();
    })
    .await
    .unwrap();
    server.abort();
}
