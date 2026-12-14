use std::{
    future::ready,
    net::{Shutdown, TcpStream},
    os::fd::AsFd,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use afs_protocol::node_data::{
    OwnerFlushReply, OwnerFlushRequest, OwnerFsyncReply, OwnerFsyncRequest, OwnerReleaseDirReply,
    OwnerReleaseDirRequest, OwnerReleaseReply, OwnerReleaseRequest, OwnerWriteReply,
    OwnerWriteRequest,
};
use futures_util::StreamExt;
use tokio::{net::TcpListener, runtime::Handle, task::JoinHandle, time};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use super::{
    Backend, BackendInode, OWNERFS_ROOT_INODE, OpenLocalDirectory, OpenOptions,
    OpenRemoteDirectory, OsStr, OwnerFs, Result, RootGrant, SyncMode, decode_directory_handle,
    decode_file_handle, fixture, fs, home_data_dir, peer_handle_counts, presented, test_grant,
};
use crate::node::{
    bridge::{SyncRuntime, spawn_blocking},
    rpc::{
        data::{
            OwnerFilesHandler, PeerAuthenticator, make_owner_files_handler,
            make_owner_files_server_with_handler,
        },
        peer::{OwnerPeerClient, PeerConnectionPool},
    },
};

struct AccessPeer;

impl PeerAuthenticator for AccessPeer {
    fn authenticate(&self, _: Option<&[u8]>, _: Option<&str>) -> Result<String> {
        Ok("node-b".into())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LostAck {
    None,
    Write,
    Release,
}

struct RecordingHome {
    vfs: Arc<OwnerFs>,
    fault: LostAck,
    home: Arc<dyn OwnerFilesHandler>,
    writes: Mutex<Vec<(u64, Vec<u8>)>>,
    socket: Mutex<Option<TcpStream>>,
    lost_acks: AtomicUsize,
    file_releases: Mutex<Vec<(usize, usize)>>,
    dir_releases: Mutex<Vec<(usize, usize)>>,
}

impl RecordingHome {
    fn new(vfs: Arc<OwnerFs>, fault: LostAck) -> Arc<Self> {
        Arc::new(Self {
            home: make_owner_files_handler(vfs.peer_executor().unwrap()),
            vfs,
            fault,
            writes: Mutex::new(Vec::new()),
            socket: Mutex::default(),
            lost_acks: AtomicUsize::new(0),
            file_releases: Mutex::new(Vec::new()),
            dir_releases: Mutex::new(Vec::new()),
        })
    }

    fn drop_reply(&self) {
        self.socket
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .shutdown(Shutdown::Both)
            .unwrap();
        self.lost_acks.fetch_add(1, Ordering::Relaxed);
    }

    fn release_with_fault<T>(
        &self,
        attempts: &Mutex<Vec<(usize, usize)>>,
        count_handles: impl Fn() -> usize,
        release: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        if self.fault != LostAck::Release {
            return release();
        }
        let before = count_handles();
        let result = release();
        let after = count_handles();
        let mut attempts = attempts.lock().unwrap();
        attempts.push((before, after));
        if attempts.len() == 1 && result.is_ok() {
            self.drop_reply();
        }
        result
    }
}

impl OwnerFilesHandler for RecordingHome {
    fn write(&self, peer: &str, request: OwnerWriteRequest) -> Result<OwnerWriteReply> {
        self.writes
            .lock()
            .unwrap()
            .push((request.offset, request.data.clone()));
        let reply = self.home.write(peer, request)?;
        if self.fault == LostAck::Write {
            self.drop_reply();
        }
        Ok(reply)
    }

    fn flush(&self, peer: &str, request: OwnerFlushRequest) -> Result<OwnerFlushReply> {
        self.home.flush(peer, request)
    }

    fn fsync(&self, peer: &str, request: OwnerFsyncRequest) -> Result<OwnerFsyncReply> {
        self.home.fsync(peer, request)
    }

    fn release(&self, peer: &str, request: OwnerReleaseRequest) -> Result<OwnerReleaseReply> {
        self.release_with_fault(
            &self.file_releases,
            || peer_handle_counts(&self.vfs).1,
            || self.home.release(peer, request),
        )
    }

    fn release_dir(
        &self,
        peer: &str,
        request: OwnerReleaseDirRequest,
    ) -> Result<OwnerReleaseDirReply> {
        self.release_with_fault(
            &self.dir_releases,
            || peer_handle_counts(&self.vfs).0,
            || self.home.release_dir(peer, request),
        )
    }
}

fn home_with_file() -> (tempfile::TempDir, Arc<OwnerFs>, RootGrant, PathBuf) {
    let (home_temp, home, ctx) = fixture();
    let workspace = home
        .mkdir(
            &ctx,
            BackendInode {
                value: OWNERFS_ROOT_INODE,
            },
            OsStr::new("job-a"),
            0o755,
        )
        .unwrap();
    let local = home.require_local().unwrap();
    let grant = test_grant(local.record(workspace.inode.value).unwrap().root_id.clone());
    let path = home_data_dir(&home_temp, &home, &grant.id).join("file");
    fs::write(&path, b"").unwrap();
    (home_temp, Arc::new(home), grant, path)
}

async fn serve_home(
    recorder: Arc<RecordingHome>,
    allowed: usize,
) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let sockets = Arc::new(AtomicUsize::new(0));
    let accepted = sockets.clone();
    // Filtering drops excess sockets immediately and leaves admitted HTTP/2 connections open.
    let probe = recorder.clone();
    let incoming = TcpListenerStream::new(listener).filter(move |socket| {
        let Ok(socket) = socket else {
            return ready(true);
        };
        let admitted = accepted.fetch_add(1, Ordering::Relaxed) < allowed;
        if admitted && probe.fault != LostAck::None {
            *probe.socket.lock().unwrap() =
                Some(socket.as_fd().try_clone_to_owned().unwrap().into());
        }
        ready(admitted)
    });
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(make_owner_files_server_with_handler(
                recorder,
                Arc::new(AccessPeer),
            ))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (endpoint, sockets, server)
}

fn peer_pool(configured: u8) -> PeerConnectionPool {
    PeerConnectionPool::new(
        afs_transport::GrpcConfig::default(),
        afs_transport::TlsConfig::Disabled,
        1,
    )
    .unwrap()
    .with_channel_runtime(Handle::current())
    .with_owner_files_connections(configured)
}

async fn check_closeout(configured: u8, allowed: usize, fault: LostAck) {
    let (_home_temp, home, grant, path) = home_with_file();
    let local = home.require_local().unwrap();
    // Pre-open on Home so the measured Access operations start at the first WRITE.
    let (remote, _, _) = local
        .peer_open_with_options(
            "node-b",
            &presented(&grant),
            OsStr::new("file"),
            libc::O_RDWR | libc::O_SYNC,
            None,
            OpenOptions::default(),
        )
        .unwrap();
    let home_handle = decode_file_handle(&remote).unwrap();
    let recorder = RecordingHome::new(home.clone(), fault);
    let (endpoint, sockets, server) = serve_home(recorder.clone(), allowed).await;
    let peers = peer_pool(configured);
    let channels = peers
        .owner_files_channels("node-a", 1, &endpoint)
        .await
        .unwrap();
    let runtime = SyncRuntime::Existing(Handle::current());
    let peer = OwnerPeerClient::from_channels(channels, runtime, None);
    let (_access_temp, access, ctx) = fixture();
    let handle = access
        .require_local()
        .unwrap()
        .state
        .lock()
        .unwrap()
        .insert_remote_file_handle(grant, Arc::new(peer), remote, false, true);
    let (first, second, flush, fsync, release) = spawn_blocking(move || {
        (
            access.write(&ctx, handle, 0, b"abcd"),
            access.write(&ctx, handle, 4, b"efgh"),
            access.flush(&ctx, handle),
            access.fsync(&ctx, handle, SyncMode::Full),
            access.release(&ctx, handle),
        )
    })
    .await
    .unwrap();
    let removed = time::timeout(Duration::from_secs(5), async {
        while local
            .state
            .lock()
            .unwrap()
            .file_handles
            .contains_key(&home_handle)
        {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    let bytes = fs::read(path);
    let writes = recorder.writes.lock().unwrap().clone();
    let attempted = sockets.load(Ordering::Relaxed);
    let dropped = attempted.saturating_sub(allowed);
    let lost_acks = recorder.lost_acks.load(Ordering::Relaxed);
    server.abort();

    eprintln!(
        "{configured}/{allowed} lost_acks={lost_acks} sockets={attempted} dropped={dropped} \
         writes={writes:?} home_bytes={bytes:?} home_handle_removed={removed} \
         write0={first:?} write4={second:?} flush={flush:?} fsync={fsync:?} release={release:?}"
    );
    if fault == LostAck::Write {
        assert_eq!(lost_acks, 1);
        let unknown = first.unwrap_err();
        assert_eq!(unknown.code(), afs_error::NODE_OWNER_WRITE_UNKNOWN);
        assert_eq!(second.unwrap_err(), unknown);
        assert_eq!(flush.unwrap_err(), unknown);
        assert_eq!(fsync.unwrap_err(), unknown);
        assert_eq!(writes, [(0, b"abcd".to_vec())]);
        assert_eq!(bytes.unwrap(), b"abcd");
    } else {
        assert_eq!(first.unwrap(), 4);
        assert_eq!(second.unwrap(), 4);
        flush.unwrap();
        fsync.unwrap();
        assert_eq!(writes, [(0, b"abcd".to_vec()), (4, b"efgh".to_vec())]);
        assert_eq!(bytes.unwrap(), b"abcdefgh");
    }
    release.unwrap();
    assert!(removed, "Access release must remove the actual Home handle");
}

#[tokio::test]
async fn writes_sync_and_release_on_a_single_connection() {
    check_closeout(1, 1, LostAck::None).await;
}

#[tokio::test]
async fn writes_sync_and_release_with_all_connections_available() {
    check_closeout(5, 5, LostAck::None).await;
}

#[tokio::test]
async fn writes_sync_and_release_with_only_the_primary_available() {
    check_closeout(5, 1, LostAck::None).await;
}

#[tokio::test]
async fn writes_sync_and_release_when_the_fifth_connection_is_refused() {
    check_closeout(5, 4, LostAck::None).await;
}

#[tokio::test]
async fn lost_write_ack_is_sticky_and_handle_is_released() {
    check_closeout(5, 5, LostAck::Write).await;
}

#[tokio::test]
async fn lost_release_acks_retry_without_closing_siblings() {
    let (_home_temp, home, grant, _) = home_with_file();
    let local = home.require_local().unwrap();
    let access = presented(&grant);
    let open_file = || {
        local
            .peer_open_with_options(
                "node-b",
                &access,
                OsStr::new("file"),
                libc::O_RDONLY,
                None,
                OpenOptions::default(),
            )
            .unwrap()
            .0
    };
    let open_dir = || {
        local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap()
    };
    let (file, sibling_file) = (open_file(), open_file());
    let (dir, sibling_dir) = (open_dir(), open_dir());
    let file_id = decode_file_handle(&file).unwrap();
    let dir_id = decode_directory_handle(&dir).unwrap();
    let sibling_file_id = decode_file_handle(&sibling_file).unwrap();
    let sibling_dir_id = decode_directory_handle(&sibling_dir).unwrap();

    let recorder = RecordingHome::new(home.clone(), LostAck::Release);
    let (endpoint, _, server) = serve_home(recorder.clone(), usize::MAX).await;
    let peers = peer_pool(1);
    let channels = peers
        .owner_files_channels("node-a", 1, &endpoint)
        .await
        .unwrap();
    let (_access_temp, access, ctx) = fixture();
    let (file_release, dir_release) = spawn_blocking(move || {
        // The private runtime makes both calls return their completed retry result.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let peer = Arc::new(OwnerPeerClient::from_channels(
            channels,
            SyncRuntime::Owned(Arc::new(runtime)),
            None,
        ));
        let (file_handle, dir_handle) = {
            let mut state = access.require_local().unwrap().state.lock().unwrap();
            let file_handle =
                state.insert_remote_file_handle(grant.clone(), peer.clone(), file, false, false);
            let dir_handle = state.insert_dir_handle(
                OWNERFS_ROOT_INODE,
                OpenLocalDirectory::Remote(OpenRemoteDirectory {
                    grant,
                    files: peer,
                    handle: dir,
                }),
            );
            (file_handle, dir_handle)
        };
        (
            access.release(&ctx, file_handle),
            access.releasedir(&ctx, dir_handle),
        )
    })
    .await
    .unwrap();
    let file_attempts = recorder.file_releases.lock().unwrap().clone();
    let dir_attempts = recorder.dir_releases.lock().unwrap().clone();
    let state = local.state.lock().unwrap();
    let targets_removed =
        !state.file_handles.contains_key(&file_id) && !state.dir_handles.contains_key(&dir_id);
    let siblings_present = state.file_handles.contains_key(&sibling_file_id)
        && state.dir_handles.contains_key(&sibling_dir_id);
    server.abort();
    eprintln!(
        "lost release ACKs file={file_release:?} dir={dir_release:?} \
         Home handle counts file={file_attempts:?} dir={dir_attempts:?} \
         targets_removed={targets_removed} siblings_present={siblings_present}"
    );
    file_release.unwrap();
    dir_release.unwrap();
    assert_eq!(recorder.lost_acks.load(Ordering::Relaxed), 2);
    assert_eq!(file_attempts, [(2, 1), (1, 1)]);
    assert_eq!(dir_attempts, [(2, 1), (1, 1)]);
    assert!(targets_removed);
    assert!(siblings_present);
}
