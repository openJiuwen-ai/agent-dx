//! Loopback OwnerFiles tests with separate Home and Reader native endpoints.

use super::super::batch;
use super::super::*;
use super::*;
use crate::node::data_plane::hixl::{ExportProvider, TransferLane};
use crate::node::rpc::data::owner_hixl::test_support::{
    HOME_ENGINE, MemoryExports, MemorySource, OPEN_HANDLE, tree_path,
};
use crate::node::rpc::data::owner_hixl::{OwnerHixlService, OwnerWindowSource};
use crate::node::rpc::data::{
    OwnerFilesHandler, OwnerFilesService, PeerAuthenticator, presented_access,
    remote_file_for_handle,
};
use crate::node::rpc::hixl::test_support::{engine, native_error, negotiations, operations};
use crate::node::rpc::peer::{
    OwnerPeerClient, owner_files_client_from_channel_with_runtime_and_metrics,
};
use crate::node::vfs::ownerfs::remote::RemoteFiles;
use crate::node::vfs::ownerfs::root::{RootId, RootRight};
use afs_protocol::node_data::{
    OwnerFileAttr, OwnerFileKind, OwnerOpenReply, OwnerOpenRequest, OwnerReadReply,
    OwnerReadRequest, OwnerWriteReply, OwnerWriteRequest, owner_files_server::OwnerFilesServer,
};
use afs_transport::hixl::{
    EngineInfo, HixlError, HixlErrorKind, HixlPhase, HixlReadOutcome, HixlReadTiming, TransferRole,
};
use std::ffi::OsStr;
use std::sync::atomic::AtomicUsize;
use tokio_stream::wrappers::TcpListenerStream;

#[path = "tests/demand_routes.rs"]
mod demand_routes;

#[path = "tests/push_pipeline.rs"]
mod push_pipeline;

#[path = "tests/lane_isolation.rs"]
mod lane_isolation;

#[path = "tests/cleanup_ticket.rs"]
mod cleanup_ticket;

#[path = "tests/four_lane_wires.rs"]
mod four_lane_wires;

#[path = "tests/lane_writes.rs"]
mod lane_writes;

const SLOT: usize = 4096;
const FILE_BYTES: usize = 50_000;

struct MemoryReader {
    exports: Arc<MemoryExports>,
    info: EngineInfo,
    peer_engine: String,
    batches: AtomicUsize,
    corrupt: AtomicBool,
    /// While set, `connect` waits, like a native connect still in progress.
    hold_connect: AtomicBool,
    connects: AtomicUsize,
    writes: AtomicUsize,
    hold_write: AtomicBool,
    unknown_write: AtomicBool,
    corrupt_next_write: AtomicBool,
}

impl TransferLane for MemoryReader {
    fn connect(&self, peer: &str, _deadline: Instant) -> Result<(), HixlError> {
        assert_eq!(peer, self.peer_engine);
        while self.hold_connect.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.connects.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn prepare_read_batch_buffer(&self, length: usize) -> Result<Vec<u8>, HixlError> {
        Ok(Vec::with_capacity(length))
    }

    fn read_batch_timed_into(
        &self,
        _role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        mut output: Vec<u8>,
        _deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError> {
        assert_eq!(peer, self.peer_engine);
        assert!(output.is_empty());
        for (address, length) in windows {
            if *length > self.info.window_bytes {
                return Err(native_error(
                    HixlPhase::SubmitRead,
                    HixlErrorKind::InvalidArgument,
                    "window exceeds the reader slot",
                ));
            }
            let bytes = self.exports.read(*address, *length).ok_or_else(|| {
                native_error(
                    HixlPhase::SubmitRead,
                    HixlErrorKind::InvalidArgument,
                    "window is not exported",
                )
            })?;
            output.extend_from_slice(&bytes);
        }
        if self.corrupt.load(Ordering::SeqCst) {
            output[0] ^= 0xff;
        }
        self.batches.fetch_add(1, Ordering::SeqCst);
        Ok(HixlReadOutcome {
            bytes: output,
            timing: HixlReadTiming::default(),
        })
    }

    fn write_batch(
        &self,
        _role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        mut bytes: Vec<u8>,
        _deadline: Instant,
    ) -> Result<(), HixlError> {
        assert_eq!(peer, self.peer_engine);
        self.writes.fetch_add(1, Ordering::SeqCst);
        while self.hold_write.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        if self.unknown_write.load(Ordering::SeqCst) {
            return Err(HixlError {
                read_may_be_in_flight: true,
                ..native_error(
                    HixlPhase::WriteBatch,
                    HixlErrorKind::DeadlineExceeded,
                    "DMA outcome unknown",
                )
            });
        }
        if self.corrupt_next_write.swap(false, Ordering::SeqCst) {
            bytes[0] ^= 0xff;
        }

        let mut body = bytes.as_slice();
        for &(address, length) in windows {
            let (part, rest) = body.split_at(length);
            self.exports.write(address, part);
            body = rest;
        }
        assert!(body.is_empty());
        Ok(())
    }
}

struct MemoryRuntime(Arc<MemoryReader>);

impl TransferRuntime for MemoryRuntime {
    fn info(&self) -> EngineInfo {
        self.0.info.clone()
    }

    fn infos(&self) -> Vec<EngineInfo> {
        vec![self.0.info.clone()]
    }

    fn lane_count(&self) -> usize {
        1
    }

    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>> {
        (lane == 0).then(|| self.0.clone() as Arc<dyn TransferLane>)
    }
}

struct MemoryLanes(Vec<Arc<MemoryReader>>);

impl TransferRuntime for MemoryLanes {
    fn info(&self) -> EngineInfo {
        self.0[0].info.clone()
    }

    fn infos(&self) -> Vec<EngineInfo> {
        self.0.iter().map(|lane| lane.info.clone()).collect()
    }

    fn lane_count(&self) -> usize {
        self.0.len()
    }

    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>> {
        self.0
            .get(lane)
            .map(|native| native.clone() as Arc<dyn TransferLane>)
    }
}

struct MemoryExportPools(Vec<Arc<MemoryExports>>);

impl ExportProvider for MemoryExportPools {
    fn info(&self) -> EngineInfo {
        self.0[0].info()
    }

    fn lane_infos(&self) -> Vec<EngineInfo> {
        self.0.iter().map(|pool| pool.info()).collect()
    }

    fn export_slots(&self, lane: usize) -> usize {
        self.0[lane].export_slots(0)
    }

    fn reserve_exports(
        &self,
        lane: usize,
        lengths: &[usize],
        deadline: Instant,
    ) -> Result<Vec<afs_transport::hixl::ReservedExport>, HixlError> {
        self.0[lane].reserve_exports(0, lengths, deadline)
    }

    unsafe fn release_exports(&self, lane: usize, slots: Vec<(u64, u64)>) -> Result<(), HixlError> {
        // SAFETY: The caller guarantees that Home no longer accesses these slots.
        unsafe { self.0[lane].release_exports(0, slots) }
    }

    fn quarantine_lane(&self, lane: usize) -> Result<(), HixlError> {
        self.0[lane].quarantine_lane(0)
    }

    fn quarantine(&self) -> Result<(), HixlError> {
        self.0.iter().try_for_each(|pool| pool.quarantine())
    }
}

struct AllowPeer;

impl PeerAuthenticator for AllowPeer {
    fn authenticate(&self, _: Option<&[u8]>, _: Option<&str>) -> afs_error::Result<String> {
        Ok("node-b".to_owned())
    }
}

/// Ordinary OwnerFiles RPCs over the same file as the HIXL service.
struct FileHandler {
    source: Arc<MemorySource>,
    grpc_reads: AtomicUsize,
    grpc_writes: AtomicUsize,
    opens: AtomicUsize,
    disable_prefetch: AtomicBool,
    provide_open_prefetch: AtomicBool,
}

impl OwnerFilesHandler for FileHandler {
    fn open(&self, peer: &str, request: OwnerOpenRequest) -> afs_error::Result<OwnerOpenReply> {
        assert_eq!(peer, "node-b");
        // A path of the tree opens that file; any other path the single file.
        let tree = self.source.tree.get(&request.path);
        let (size, identity, mtime_ns) = match &tree {
            Some(entry) => (
                entry.data.len() as u64,
                entry.identity.clone(),
                entry.mtime_ns,
            ),
            None => {
                let mut data = self.source.data.lock().unwrap();
                if request.flags & (libc::O_TRUNC as u32) != 0 {
                    data.clear();
                }
                (data.len() as u64, b"identity-a".to_vec(), 0)
            }
        };
        let identity = afs_protocol::node_data::FileIdentity { opaque: identity };
        // Every OPEN is a distinct Home handle, like the real executor.
        self.disable_prefetch
            .store(request.disable_prefetch, Ordering::SeqCst);
        let open = self.opens.fetch_add(1, Ordering::SeqCst);
        let mut handle = OPEN_HANDLE.to_vec();
        handle.extend_from_slice(format!("-{open}").as_bytes());
        if tree.is_some() {
            handle.push(b'#');
            handle.extend_from_slice(&request.path);
        }
        Ok(OwnerOpenReply {
            handle: Some(OwnerHandle { opaque: handle }),
            file_identity: Some(identity.clone()),
            owner_session_id: "home-session-a".to_owned(),
            attr: Some(OwnerFileAttr {
                identity: Some(identity),
                kind: OwnerFileKind::Regular as i32,
                mode: 0o100_644,
                size,
                nlink: 1,
                mtime_ns,
                ctime_ns: mtime_ns,
                ..Default::default()
            }),
            prefetched_data: (self.provide_open_prefetch.load(Ordering::SeqCst)
                && !request.disable_prefetch)
                .then(|| self.source.data.lock().unwrap().clone()),
        })
    }

    fn read(&self, peer: &str, request: OwnerReadRequest) -> afs_error::Result<OwnerReadReply> {
        assert_eq!(peer, "node-b");
        self.grpc_reads.fetch_add(1, Ordering::SeqCst);
        let handle = request
            .handle
            .as_ref()
            .map_or(&[][..], |handle| &handle.opaque);
        let data = match tree_path(handle) {
            Some(path) => self.source.tree.get(path).unwrap().data,
            None => self.source.data.lock().unwrap().clone(),
        };
        let start = (request.offset as usize).min(data.len());
        let end = (start + request.length as usize).min(data.len());
        Ok(OwnerReadReply {
            data: data[start..end].to_vec().into(),
            read: (end - start) as u32,
            eof: end - start < request.length as usize,
            data_checksum: Vec::new(),
        })
    }

    fn write(&self, peer: &str, request: OwnerWriteRequest) -> afs_error::Result<OwnerWriteReply> {
        assert_eq!(peer, "node-b");
        self.grpc_writes.fetch_add(1, Ordering::SeqCst);
        let access = presented_access(request.access)?;
        let file = remote_file_for_handle(&access, request.handle.unwrap().opaque);
        let written = self.source.write(
            peer,
            &access,
            &file,
            request.offset,
            &request.data,
            crate::node::vfs::types::WriteOptions {
                kill_suidgid: request.kill_suidgid,
            },
        )?;
        Ok(OwnerWriteReply {
            written: u32::try_from(written).unwrap(),
        })
    }
}

struct OpenReplyPause {
    entered: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
}

struct Fixture {
    channel: Channel,
    reject_next_negotiation: Arc<AtomicBool>,
    client: Arc<OwnerPeerClient>,
    exports: Arc<MemoryExports>,
    source: Arc<MemorySource>,
    native: Arc<MemoryReader>,
    home_native: Arc<MemoryReader>,
    home_lanes: Vec<Arc<MemoryReader>>,
    reader_exports: Vec<Arc<MemoryExports>>,
    reader: Arc<OwnerHixlReader>,
    handler: Arc<FileHandler>,
    push_probe: Arc<StdMutex<Option<Arc<push_pipeline::PushProbe>>>>,
    lost_batch_replies: Arc<AtomicUsize>,
    lose_next_reverse_reply: Arc<AtomicBool>,
    open_reply_pause: Arc<StdMutex<Option<OpenReplyPause>>>,
    /// The Home window service; attached to the server only with `home_hixl`.
    home: Arc<OwnerHixlService>,
    registry: afs_metrics::Registry,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn with_client<T: Send + 'static>(
        &self,
        work: impl FnOnce(Arc<OwnerPeerClient>) -> T + Send + 'static,
    ) -> T {
        let client = self.client.clone();
        tokio::task::spawn_blocking(move || work(client))
            .await
            .unwrap()
    }

    async fn with_open<T: Send + 'static>(
        &self,
        flags: i32,
        work: impl FnOnce(Arc<OwnerPeerClient>, RemoteFile) -> T + Send + 'static,
    ) -> T {
        self.with_client(move |client| {
            let file = open(&client, flags);
            work(client, file)
        })
        .await
    }

    async fn read_error(&self, path: &'static str, offset: u64, size: usize) -> afs_error::Error {
        self.with_client(move |client| {
            let file = open_path(&client, path);
            read(&client, &file, offset, size).unwrap_err()
        })
        .await
    }

    fn grpc_reads(&self) -> usize {
        self.handler.grpc_reads.load(Ordering::SeqCst)
    }

    fn native_read_batches(&self) -> usize {
        self.native.batches.load(Ordering::SeqCst)
    }

    fn home_quarantines(&self) -> usize {
        self.exports.quarantines.load(Ordering::SeqCst)
    }

    fn reads(&self, outcome: &str) -> u64 {
        self.registry
            .gather()
            .into_iter()
            .find(|family| family.name() == "afs_ownerfs_hixl_reads_total")
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|metric| {
                        metric
                            .get_label()
                            .iter()
                            .any(|label| label.name() == "outcome" && label.value() == outcome)
                    })
                    .map(|metric| metric.get_counter().get_value() as u64)
            })
            .unwrap_or(0)
    }

    /// Negotiations this reader sent, successful or not.
    fn negotiations(&self) -> u64 {
        negotiations(&self.registry)
    }

    fn connects(&self) -> usize {
        self.native.connects.load(Ordering::SeqCst)
    }

    async fn wait_until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        for _ in 0..500 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting until {what}");
    }

    async fn wait_released(&self) {
        for _ in 0..200 {
            if self.exports.active() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("HIXL slots were not released");
    }
}

fn policy(mode: DataMode) -> OwnerHixlPolicy {
    OwnerHixlPolicy {
        mode,
        snapshot_reads: true,
        buffered_writes: true,
        max_group_bytes: 4 * SLOT,
        max_inflight: 1,
        host_budget_bytes: 1024 * 1024,
        min_file_bytes: 1,
        min_write_bytes: 1,
        receive_slots: 16,
        sessions_per_home: 1,
        session_idle: Duration::from_secs(20),
        batch_max_file_bytes: 0,
    }
}

fn grant() -> RootGrant {
    RootGrant {
        id: RootId("root-a".to_owned()),
        epoch: 1,
        home_node_id: "node-a".to_owned(),
        home_session_id: "home-session-a".to_owned(),
        holder_node_id: "node-b".to_owned(),
        session_id: "grant-session-b".to_owned(),
        access_generation: 1,
        rights: vec![RootRight::Lookup, RootRight::Read, RootRight::Write],
        fencing_token: "fence-a".to_owned(),
    }
}

fn content() -> Vec<u8> {
    (0..FILE_BYTES).map(|index| (index % 251) as u8).collect()
}

async fn fixture(policy: OwnerHixlPolicy, home_hixl: bool) -> Fixture {
    fixture_with(policy, home_hixl, MemorySource::new(content(), 3000)).await
}

async fn fixture_with(policy: OwnerHixlPolicy, home_hixl: bool, source: MemorySource) -> Fixture {
    fixture_windows(policy, home_hixl, source, SLOT, SLOT).await
}

/// A reader whose native window is `reader_slot` bytes against a Home
/// window of `home_slot` bytes.
async fn fixture_windows(
    policy: OwnerHixlPolicy,
    home_hixl: bool,
    source: MemorySource,
    home_slot: usize,
    reader_slot: usize,
) -> Fixture {
    fixture_windows_inner(policy, home_hixl, source, home_slot, reader_slot).await
}

fn memory_reader(
    exports: Arc<MemoryExports>,
    info: EngineInfo,
    peer_engine: &str,
) -> Arc<MemoryReader> {
    Arc::new(MemoryReader {
        exports,
        info,
        peer_engine: peer_engine.to_owned(),
        batches: AtomicUsize::new(0),
        corrupt: AtomicBool::new(false),
        hold_connect: AtomicBool::new(false),
        connects: AtomicUsize::new(0),
        writes: AtomicUsize::new(0),
        hold_write: AtomicBool::new(false),
        unknown_write: AtomicBool::new(false),
        corrupt_next_write: AtomicBool::new(false),
    })
}

async fn fixture_windows_inner(
    policy: OwnerHixlPolicy,
    home_hixl: bool,
    source: MemorySource,
    home_slot: usize,
    reader_slot: usize,
) -> Fixture {
    let exports = Arc::new(MemoryExports::new(home_slot, 8));
    fixture_with_exports(policy, home_hixl, source, exports, reader_slot).await
}

async fn fixture_with_exports(
    policy: OwnerHixlPolicy,
    home_hixl: bool,
    source: MemorySource,
    exports: Arc<MemoryExports>,
    reader_slot: usize,
) -> Fixture {
    let native = memory_reader(
        exports.clone(),
        engine("127.0.0.1:7940", 3, reader_slot),
        HOME_ENGINE,
    );
    fixture_with_runtime(
        policy,
        home_hixl,
        source,
        native.clone(),
        (exports, Arc::new(MemoryRuntime(native))),
    )
    .await
}

async fn fixture_with_runtime(
    policy: OwnerHixlPolicy,
    home_hixl: bool,
    source: MemorySource,
    native: Arc<MemoryReader>,
    (provider, runtime): (Arc<dyn ExportProvider>, Arc<dyn TransferRuntime>),
) -> Fixture {
    let source = Arc::new(source);
    let handler = Arc::new(FileHandler {
        source: source.clone(),
        grpc_reads: AtomicUsize::new(0),
        grpc_writes: AtomicUsize::new(0),
        opens: AtomicUsize::new(0),
        disable_prefetch: AtomicBool::new(false),
        provide_open_prefetch: AtomicBool::new(false),
    });
    let mut service = OwnerFilesService::new(handler.clone(), Arc::new(AllowPeer));
    let reader_exports: Vec<_> = runtime
        .infos()
        .into_iter()
        .enumerate()
        .map(|(lane, info)| Arc::new(MemoryExports::with_info(info, provider.export_slots(lane))))
        .collect();
    let home_native: Vec<_> = provider
        .lane_infos()
        .into_iter()
        .zip(&reader_exports)
        .map(|(info, pool)| memory_reader(pool.clone(), info, &pool.info().engine_id))
        .collect();
    let home = Arc::new(
        OwnerHixlService::from_parts(provider, source.clone())
            .with_reverse_native_for_test(Arc::new(MemoryLanes(home_native.clone())))
            .with_reverse_policy(true, policy.buffered_writes),
    );
    if home_hixl {
        service = service.with_hixl(home.clone());
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let lost_batch_replies = Arc::new(AtomicUsize::new(0));
    let lose_batch_replies = lost_batch_replies.clone();
    let lose_next_reverse_reply = Arc::new(AtomicBool::new(false));
    let lose_reverse_reply = lose_next_reverse_reply.clone();
    let open_reply_pause = Arc::new(StdMutex::new(None::<OpenReplyPause>));
    let pause_open_reply = open_reply_pause.clone();
    let reject_next_negotiation = Arc::new(AtomicBool::new(false));
    let reject_negotiation = reject_next_negotiation.clone();
    let push_probe = Arc::new(StdMutex::new(None::<Arc<push_pipeline::PushProbe>>));
    let reverse_probe = push_probe.clone();
    // The loopback transport has no TLS identity. Decode only negotiation
    // here, and run the real grant and native endpoint checks in Home.
    let negotiate_home = home_hixl.then(|| home.clone());
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(tower::layer::layer_fn(
                move |inner: tonic::service::Routes| {
                    let lose_batch_replies = lose_batch_replies.clone();
                    let lose_reverse_reply = lose_reverse_reply.clone();
                    let pause_open_reply = pause_open_reply.clone();
                    let reject_negotiation = reject_negotiation.clone();
                    let reverse_probe = reverse_probe.clone();
                    let negotiate_home = negotiate_home.clone();
                    tower::service_fn(move |request: axum::http::Request<tonic::body::Body>| {
                        use tower::ServiceExt;
                        let path = request.uri().path();
                        let is_negotiate = path.ends_with("/NegotiateHixl");
                        let lose_reverse = path.ends_with("/ReverseHixl")
                            && lose_reverse_reply.swap(false, Ordering::SeqCst);
                        let lose_batch_reply = path.ends_with("/PushBatchHixl")
                            && lose_batch_replies
                                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                                    left.checked_sub(1)
                                })
                                .is_ok();
                        let open_pause = path
                            .ends_with("/Open")
                            .then(|| pause_open_reply.lock().unwrap().take())
                            .flatten();
                        let unsupported =
                            is_negotiate && reject_negotiation.swap(false, Ordering::SeqCst);
                        let reverse = (is_negotiate || path.ends_with("/ReverseHixl"))
                            .then(|| reverse_probe.lock().unwrap().clone())
                            .flatten();
                        let inner = inner.clone();
                        let negotiate_home = negotiate_home.clone();
                        async move {
                            if unsupported
                                || (is_negotiate && reverse.is_none() && negotiate_home.is_none())
                            {
                                return Ok::<_, std::convert::Infallible>(
                                    afs_transport::grpc::error_status::coded_status(
                                        afs_error::NODE_TRANSFER_UNSUPPORTED,
                                        "OwnerFs HIXL capability is unavailable",
                                    )
                                    .into_http(),
                                );
                            }
                            if let Some(probe) = reverse {
                                return Ok(probe.respond(request).await);
                            }
                            if is_negotiate && let Some(home) = negotiate_home {
                                use prost::Message;
                                let wire = axum::body::to_bytes(
                                    axum::body::Body::new(request.into_body()),
                                    4096,
                                )
                                .await
                                .unwrap();
                                assert_eq!(wire[0], 0);
                                let hello =
                                    afs_protocol::node_data::OwnerNegotiateHixlRequest::decode(
                                        &wire[5..],
                                    )
                                    .unwrap();
                                return Ok(
                                    match home.negotiate("node-b".to_owned(), hello).await {
                                        Ok(reply) => grpc_test_reply(reply.into_inner()),
                                        Err(status) => status.into_http(),
                                    },
                                );
                            }
                            let reply = inner.oneshot(request).await?;
                            if let Some(pause) = open_pause {
                                let _ = pause.entered.send(());
                                let _ = pause.resume.await;
                            }
                            if lose_batch_reply || lose_reverse {
                                return Ok(tonic::Status::unavailable(
                                    "injected lost Home I/O reply",
                                )
                                .into_http());
                            }
                            Ok(reply)
                        }
                    })
                },
            ))
            .add_service(OwnerFilesServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let registry = afs_metrics::Registry::new();
    let mut reader =
        OwnerHixlReader::from_runtime(runtime, "node-b".to_owned(), policy, Duration::from_secs(5))
            .unwrap()
            .with_reverse_policy(true, policy.buffered_writes)
            .with_metrics(HixlMetrics::register(&registry).unwrap());
    reader.reverse_exports = Some(Arc::new(MemoryExportPools(reader_exports.clone())));
    let reader = Arc::new(reader);
    let client = owner_files_client_from_channel_with_runtime_and_metrics(
        channel.clone(),
        tokio::runtime::Handle::current(),
        None,
    )
    .with_data_transport(policy.mode, None, Duration::from_secs(5))
    .with_hixl(reader.clone(), "node-a".to_owned());
    Fixture {
        channel,
        client: Arc::new(client),
        reject_next_negotiation,
        exports: reader_exports[0].clone(),
        home_native: home_native[0].clone(),
        home_lanes: home_native,
        reader_exports,
        source,
        native,
        reader,
        handler,
        push_probe,
        lost_batch_replies,
        lose_next_reverse_reply,
        open_reply_pause,
        home,
        registry,
        server,
    }
}

fn grpc_test_reply(message: impl prost::Message) -> axum::http::Response<tonic::body::Body> {
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.encoded_len()).unwrap().to_be_bytes());
    message.encode(&mut frame).unwrap();
    axum::http::Response::builder()
        .header("content-type", "application/grpc")
        .header("grpc-status", "0")
        .body(tonic::body::Body::new(axum::body::Body::from(frame)))
        .unwrap()
}

/// Runs synchronous OwnerFiles calls off the async runtime, like FUSE workers.
fn open(client: &OwnerPeerClient, flags: i32) -> RemoteFile {
    client
        .open(&grant(), OsStr::new("file"), flags, None)
        .unwrap()
        .0
}

fn read(
    client: &OwnerPeerClient,
    file: &RemoteFile,
    offset: u64,
    length: usize,
) -> afs_error::Result<Vec<u8>> {
    let mut out = vec![0; length];
    let read = client.read(&grant(), file, offset, &mut out)?;
    out.truncate(read);
    Ok(out)
}

/// Reads the whole file in 1000-byte READs, which straddle every window edge.
fn scan(client: &OwnerPeerClient, file: &RemoteFile) -> Vec<u8> {
    let mut all = Vec::new();
    loop {
        let chunk = read(client, file, all.len() as u64, 1000).unwrap();
        if chunk.is_empty() {
            return all;
        }
        all.extend(chunk);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_uses_hixl_for_an_eligible_open_from_the_first_read() {
    let fixture = fixture(policy(DataMode::Auto), true).await;
    let reads = fixture
        .with_open(libc::O_RDONLY, move |client, file| {
            // Random reads go through the same Home WRITE route.
            [20_000, 21_000, 22_000].map(|offset| read(&client, &file, offset, 1000).unwrap())
        })
        .await;
    for (index, data) in reads.iter().enumerate() {
        let offset = 20_000 + index * 1000;
        assert_eq!(*data, content()[offset..offset + 1000]);
    }
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.reads("fallback"), 0);
}

/// Two opens of one Home prepare concurrently only with a session pool.
#[test]
fn reader_window_budget_is_independent_of_the_home_control_session_limit() {
    for (windows, valid) in [(0, false), (1, true), (33, true), (128, true), (129, false)] {
        let mut policy = policy(DataMode::Hixl);
        policy.sessions_per_home = windows;
        let native = memory_reader(
            Arc::new(MemoryExports::new(SLOT, 128)),
            engine("127.0.0.1:7940", 3, SLOT),
            HOME_ENGINE,
        );
        let result = OwnerHixlReader::from_runtime(
            Arc::new(MemoryRuntime(native)),
            "node-b".to_owned(),
            policy,
            Duration::from_secs(5),
        );
        if valid {
            let reader = result.expect("valid window budget");
            let pool = reader.home_pool("node-a").unwrap();
            assert_eq!(pool.permits.available_permits(), windows);
        } else {
            let Err(error) = result else {
                panic!("the runtime admitted an invalid window budget of {windows}");
            };
            assert_eq!(error.code(), afs_error::NODE_TRANSFER_INVALID);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_windows_on_one_wire_split_a_128_slot_export_pool() {
    const WINDOWS: usize = 8;
    const EXPORT_SLOTS: usize = 128;
    const GROUP: usize = 16 * SLOT;
    const REQUEST: usize = GROUP + SLOT;
    let mut pooled = policy(DataMode::Hixl);
    pooled.sessions_per_home = WINDOWS;
    pooled.max_group_bytes = GROUP;
    pooled.receive_slots = EXPORT_SLOTS;
    // Keep the file longer than the requested window so EOF cannot hide a
    // request that exceeds one admitted window's share of the slots.
    let content: Vec<u8> = (0..REQUEST + SLOT)
        .map(|index| (index % 251) as u8)
        .collect();
    let fixture = fixture_with_exports(
        pooled,
        true,
        MemorySource::new(content.clone(), SLOT),
        Arc::new(MemoryExports::new(SLOT, EXPORT_SLOTS)),
        SLOT,
    )
    .await;
    let file = fixture
        .with_client(move |client| open(&client, libc::O_RDONLY))
        .await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let mut readers = tokio::task::JoinSet::new();
    fixture.home_native.hold_write.store(true, Ordering::SeqCst);
    for _ in 0..WINDOWS {
        let request = FetchRequest {
            purpose: FetchPurpose::Demand,
            home: "node-a".to_owned(),
            client: client.clone(),
            access: access.clone(),
            handle: file.handle.clone(),
            offset: 0,
            size: REQUEST,
            deadline: Instant::now() + Duration::from_secs(15),
        };
        readers.spawn(fixture.reader.clone().fetch(request, None));
    }
    // Each Home WRITE has pinned its Reader slots and still holds a lane lease.
    // Always resume the blocking workers before asserting, including on timeout.
    let entered = tokio::time::timeout(Duration::from_secs(10), async {
        while fixture.home_native.writes.load(Ordering::SeqCst) < WINDOWS {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let pinned = fixture.exports.active();
    fixture
        .home_native
        .hold_write
        .store(false, Ordering::SeqCst);
    entered.expect("all eight Home writes must overlap on one Home");
    assert_eq!(pinned, EXPORT_SLOTS);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.connects(), 1);
    while let Some(result) = readers.join_next().await {
        let Fetched::Window(window) = result.unwrap().unwrap() else {
            panic!("the negotiated HIXL fetch should return a window");
        };
        assert!(!window.eof);
        assert_eq!(window.bytes.as_ref(), &content[..GROUP]);
    }
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), WINDOWS);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.exports.exports.load(Ordering::SeqCst), EXPORT_SLOTS);
    fixture.wait_released().await;
}

#[test]
fn admitted_windows_split_the_remote_export_slots() {
    assert_eq!(window_slots(16, 16, 1), 16);
    assert_eq!(window_slots(16, 16, 4), 4);
    assert_eq!(window_slots(8, 16, 2), 4);
    assert_eq!(window_slots(16, 4, 2), 4);
    assert_eq!(window_slots(2, 16, 4), 0);
    assert_eq!(window_slots(128, 128, 4), 32);
    assert_eq!(window_slots(128, 128, 1), 64);
    assert_eq!(window_slots(256, 256, 8), 32);
    assert_eq!(window_slots(256, 256, 1), MAX_BATCH_WINDOWS);
}

#[tokio::test]
async fn classic_reader_checks_version_memory_and_window_capacity_before_connecting() {
    use afs_protocol::node_data::{HixlMemoryKind, HixlSlotChecksumAlgorithm, HixlTransport};

    let mut reader_policy = policy(DataMode::Hixl);
    reader_policy.sessions_per_home = 8;
    let fixture = fixture(reader_policy, true).await;
    let access = root_access(&grant());
    let reply = OwnerNegotiateHixlReply {
        session_id: 1,
        reverse_reads: true,
        reverse_writes: reader_policy.buffered_writes,
        home_session_id: access.home_session_id.clone(),
        protocol_version: 1,
        transport: HixlTransport::Roce as i32,
        memory_kind: HixlMemoryKind::ClassicHost as i32,
        slot_checksum_algorithm: HixlSlotChecksumAlgorithm::Blake3 as i32,
        lanes: vec![HixlLane {
            lane_id: 0,
            engine_id: HOME_ENGINE.to_owned(),
            engine_generation: 7,
            window_bytes: SLOT as u64,
            export_slots: u32::try_from(MAX_OWNERFS_HIXL_SLOTS_PER_POOL).unwrap(),
        }],
        ..Default::default()
    };
    fixture
        .reader
        .validate_negotiation(&reply, &access)
        .unwrap();
    let mut small = reply.clone();
    small.lanes[0].export_slots = 7;
    let error = fixture
        .reader
        .admit_negotiated(
            "node-a",
            &small,
            &access,
            Instant::now() + Duration::from_secs(5),
            0,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
    assert_eq!(fixture.connects(), 0);
    small.lanes[0].export_slots = 8;
    fixture
        .reader
        .validate_negotiation(&small, &access)
        .unwrap();
    for (version, kind) in [(2, 1), (3, 1), (1, 0), (1, 2), (1, i32::MAX)] {
        let invalid = OwnerNegotiateHixlReply {
            protocol_version: version,
            memory_kind: kind,
            ..reply.clone()
        };
        let error = fixture
            .reader
            .admit_negotiated(
                "node-a",
                &invalid,
                &access,
                Instant::now() + Duration::from_secs(5),
                0,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
    }
    assert_eq!(fixture.connects(), 0);
}

#[tokio::test]
async fn fabric_reader_requires_matching_v1_memory_link_pool_and_domain() {
    use afs_protocol::node_data::{HixlMemoryKind, HixlSlotChecksumAlgorithm, HixlTransport};
    use afs_transport::hixl::ReadTransport;

    let access = root_access(&grant());
    let mut info = engine("127.0.0.1:7940", 3, SLOT);
    info.transport = ReadTransport::HccsFabric;
    info.hccs_domain_id = Some(7);
    let exports = Arc::new(MemoryExports::new(SLOT, 256));
    let native = memory_reader(exports, info, HOME_ENGINE);
    let reader = OwnerHixlReader::from_runtime(
        Arc::new(MemoryRuntime(native.clone())),
        "node-b".to_owned(),
        policy(DataMode::Hixl),
        Duration::from_secs(5),
    )
    .unwrap();
    let reply = OwnerNegotiateHixlReply {
        session_id: 1,
        home_session_id: access.home_session_id.clone(),
        protocol_version: 1,
        transport: HixlTransport::Hccs as i32,
        memory_kind: HixlMemoryKind::FabricHost as i32,
        hccs_domain_id: Some(7),
        slot_checksum_algorithm: HixlSlotChecksumAlgorithm::Blake3 as i32,
        lanes: vec![HixlLane {
            lane_id: 0,
            engine_id: HOME_ENGINE.to_owned(),
            engine_generation: 7,
            window_bytes: SLOT as u64,
            export_slots: u32::try_from(MAX_OWNERFS_HIXL_SLOTS_PER_POOL).unwrap(),
        }],
        ..Default::default()
    };
    for invalid in [
        OwnerNegotiateHixlReply {
            protocol_version: 2,
            ..reply.clone()
        },
        OwnerNegotiateHixlReply {
            memory_kind: HixlMemoryKind::ClassicHost as i32,
            ..reply.clone()
        },
        OwnerNegotiateHixlReply {
            transport: HixlTransport::Roce as i32,
            ..reply.clone()
        },
        OwnerNegotiateHixlReply {
            buffer_pool_count: 4,
            buffer_pool_size_mib: 8,
            ..reply.clone()
        },
        OwnerNegotiateHixlReply {
            hccs_domain_id: None,
            ..reply.clone()
        },
        OwnerNegotiateHixlReply {
            hccs_domain_id: Some(8),
            ..reply.clone()
        },
    ] {
        let error = reader
            .admit_negotiated(
                "node-a",
                &invalid,
                &access,
                Instant::now() + Duration::from_secs(5),
                0,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), afs_error::CLIENT_PROTOCOL_VIOLATION);
    }
    assert_eq!(native.connects.load(Ordering::SeqCst), 0);
    reader
        .admit_negotiated(
            "node-a",
            &reply,
            &access,
            Instant::now() + Duration::from_secs(5),
            0,
        )
        .await
        .unwrap();
    assert_eq!(native.connects.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_and_writable_opens_keep_the_grpc_path() {
    let mut small = policy(DataMode::Auto);
    small.min_file_bytes = FILE_BYTES as u64 + 1;
    let fixture = fixture(small, true).await;
    fixture
        .with_open(libc::O_RDONLY, move |client, file| {
            assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
            let file = open(&client, libc::O_RDWR);
            assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
        })
        .await;
    assert_eq!(fixture.grpc_reads(), 2);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn home_without_capability_falls_back_only_in_auto_mode() {
    let fixture = fixture(policy(DataMode::Auto), false).await;
    // A warm first asks the Home once; it must not make the reads retry or
    // open a native connection that the Home cannot serve.
    fixture
        .with_client(move |client| client.warm(&grant()))
        .await;
    fixture
        .wait_until("the warm negotiation finished", |fixture| {
            fixture.negotiations() == 1
        })
        .await;
    let data = fixture
        .with_open(libc::O_RDONLY, move |client, file| {
            let first = read(&client, &file, 0, 1000).unwrap();
            let second = read(&client, &file, 1000, 1000).unwrap();
            [first, second].concat()
        })
        .await;
    assert_eq!(data, content()[..2000]);
    assert_eq!(fixture.grpc_reads(), 2);
    assert_eq!(fixture.negotiations(), 1, "reads do not ask the Home again");
    assert_eq!(fixture.connects(), 0);

    let fixture = self::fixture(policy(DataMode::Hixl), false).await;
    let error = fixture.read_error("file", 0, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNSUPPORTED);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn draining_home_returns_an_error_in_both_modes() {
    for mode in [DataMode::Auto, DataMode::Hixl] {
        let fixture = fixture(policy(mode), true).await;
        fixture.home.drain(Duration::ZERO).await.unwrap();
        let error = fixture.read_error("file", 0, 1000).await;
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNAVAILABLE);
        assert_eq!(fixture.grpc_reads(), 0);
        assert_eq!(fixture.native_read_batches(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_explicit_hixl_negotiation_prevents_truncating_home_open() {
    for flags in [libc::O_RDWR | libc::O_TRUNC, libc::O_RDONLY | libc::O_TRUNC] {
        let fixture = fixture(policy(DataMode::Hixl), false).await;
        let error = fixture
            .with_client(move |client| {
                client
                    .open(&grant(), OsStr::new("file"), flags, None)
                    .unwrap_err()
            })
            .await;
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNSUPPORTED);
        assert_eq!(fixture.handler.opens.load(Ordering::SeqCst), 0);
        assert_eq!(*fixture.source.data.lock().unwrap(), content());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_hixl_read_does_not_prepare_a_directory_batch() {
    let fixture = batch_fixture(batch_policy(DataMode::Hixl), true).await;
    fixture
        .with_client(move |client| {
            let file = open_path(&client, "d/f00");
            let bytes = client.read_reply(&grant(), &file, 0, 0).unwrap();
            assert!(bytes.is_empty());
        })
        .await;
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.grpc_reads(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_session_idle_limit_replaces_an_idle_session() {
    let mut short = policy(DataMode::Hixl);
    short.session_idle = Duration::from_secs(1);
    let fixture =
        fixture_windows_inner(short, true, MemorySource::new(content(), 3000), SLOT, SLOT).await;
    let file = fixture
        .with_open(libc::O_RDONLY, move |client, file| {
            assert_eq!(read(&client, &file, 0, 1000).unwrap(), content()[..1000]);
            file
        })
        .await;
    assert_eq!(fixture.negotiations(), 1);
    fixture.wait_released().await;
    let client = fixture.client.cloned_client().unwrap();
    let lease = fixture
        .reader
        .acquire_for(
            "node-a",
            &client,
            &root_access(&grant()),
            Instant::now() + fixture.reader.timeout,
            LeaseUse::Reverse,
        )
        .await
        .unwrap()
        .unwrap();
    *lease.session.last_home_activity.lock().unwrap() = Instant::now() - Duration::from_secs(2);
    drop(lease);
    let next = fixture
        .with_client(move |client| read(&client, &file, SLOT as u64, 1000).unwrap())
        .await;
    assert_eq!(next, content()[SLOT..SLOT + 1000]);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.home_quarantines(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demand_hixl_reads_on_one_open_see_remote_overwrite_and_append() {
    let mut demand = policy(DataMode::Hixl);
    demand.snapshot_reads = false;
    let fixture = fixture(demand, true).await;
    let source = fixture.source.clone();
    fixture
        .with_open(libc::O_RDONLY, move |client, file| {
            assert!(
                read(&client, &file, FILE_BYTES as u64, 4)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                read(&client, &file, 1000, 4).unwrap(),
                &content()[1000..1004]
            );
            let mut body = source.data.lock().unwrap();
            body[1000..1004].copy_from_slice(b"edit");
            body.extend_from_slice(b"tail");
            drop(body);
            assert_eq!(read(&client, &file, FILE_BYTES as u64, 4).unwrap(), b"tail");
            assert_eq!(read(&client, &file, 1000, 4).unwrap(), b"edit");
        })
        .await;
    assert_eq!(fixture.handler.grpc_reads.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_negotiates_crc32c_slot_checksums_with_a_capable_home() {
    let fixture = fixture(policy(DataMode::Hixl), true).await;
    let all = fixture
        .with_open(libc::O_RDONLY, move |client, file| scan(&client, &file))
        .await;
    assert_eq!(all, content());
    assert_eq!(
        fixture.home.negotiated_slot_checksums(),
        vec![
            afs_protocol::node_data::HixlSlotChecksumAlgorithm::Crc32c as i32,
            afs_protocol::node_data::HixlSlotChecksumAlgorithm::Blake3 as i32,
        ],
        "a reader offers CRC32C first and keeps BLAKE3 for older Homes"
    );
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_with_smaller_slots_than_home_reads_through_hixl() {
    let fixture = fixture_windows(
        policy(DataMode::Hixl),
        true,
        MemorySource::new(content(), 3000),
        SLOT,
        SLOT / 2,
    )
    .await;
    let all = fixture
        .with_open(libc::O_RDONLY, move |client, file| scan(&client, &file))
        .await;
    assert_eq!(all, content());
    assert_eq!(fixture.grpc_reads(), 0);
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_with_smaller_windows_than_the_reader_still_serves_full_content() {
    // The configured window is an upper bound: the negotiated capacity is
    // min(local slot, Home window) times the shared slot count, so a smaller
    // Home window shortens each request instead of failing it.
    let mut sized = policy(DataMode::Hixl);
    sized.max_group_bytes = 4 * SLOT;
    let fixture = fixture_windows(
        sized,
        true,
        MemorySource::new(content(), 3000),
        SLOT / 2,
        SLOT,
    )
    .await;
    let all = fixture
        .with_open(libc::O_RDONLY, move |client, file| scan(&client, &file))
        .await;
    assert_eq!(all, content());
    assert_eq!(fixture.grpc_reads(), 0);
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_home_table_evicts_idle_pools_and_otherwise_reports_backpressure() {
    let fixture = fixture(policy(DataMode::Auto), true).await;
    let reader = fixture.client.hixl_read_session().unwrap().reader.clone();
    for index in 0..MAX_OWNER_HIXL_HOMES {
        let pool = reader.home_pool(&format!("idle-home-{index}")).unwrap();
        pool.set_unsupported(
            Instant::now()
                .checked_add(UNSUPPORTED_RETRY)
                .map(|until| ("old".to_owned(), until)),
        );
        assert!(pool.unsupported("old"));
        assert!(!pool.unsupported("new"));
    }
    assert!(
        reader.home_pool("new-home").is_some(),
        "idle unsupported pools must make room"
    );
    let busy = (0..MAX_OWNER_HIXL_HOMES)
        .map(|index| reader.home_pool(&format!("busy-home-{index}")))
        .collect::<Vec<_>>();
    assert!(busy.iter().all(Option::is_some));
    assert!(reader.home_pool("one-too-many").is_none());
    let error = fixture.read_error("file", 0, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED);
    assert_eq!(fixture.grpc_reads(), 0);
    drop(busy);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warming_a_grant_returns_before_the_home_connect_finishes() {
    let fixture = fixture(policy(DataMode::Hixl), true).await;
    fixture.native.hold_connect.store(true, Ordering::SeqCst);
    fixture
        .with_client(move |client| client.warm(&grant()))
        .await;
    assert_eq!(
        fixture.connects(),
        0,
        "warm returned while the connect still runs"
    );

    fixture.native.hold_connect.store(false, Ordering::SeqCst);
    fixture
        .wait_until("the warmed session is connected", |fixture| {
            fixture.connects() == 1
        })
        .await;
    assert_eq!(fixture.negotiations(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_read_after_warming_reuses_the_warmed_session() {
    let fixture = fixture(policy(DataMode::Hixl), true).await;
    fixture
        .with_client(move |client| client.warm(&grant()))
        .await;
    fixture
        .wait_until("the warmed session is connected", |fixture| {
            fixture.connects() == 1
        })
        .await;

    let all = fixture
        .with_open(libc::O_RDONLY, move |client, file| scan(&client, &file))
        .await;
    assert_eq!(all, content());
    assert_eq!(fixture.negotiations(), 1, "no foreground negotiation");
    assert_eq!(fixture.connects(), 1, "no foreground connect");
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_warms_of_one_home_negotiate_once() {
    let mut policy = policy(DataMode::Hixl);
    policy.sessions_per_home = 2;
    let fixture = fixture(policy, true).await;
    fixture.native.hold_connect.store(true, Ordering::SeqCst);
    fixture
        .with_client(move |client| {
            client.warm(&grant());
            client.warm(&grant());
        })
        .await;
    fixture
        .wait_until("the first warm negotiated", |fixture| {
            fixture.negotiations() == 1
        })
        .await;

    fixture.native.hold_connect.store(false, Ordering::SeqCst);
    fixture
        .wait_until("the warmed session is connected", |fixture| {
            fixture.connects() == 1
        })
        .await;
    // A late second negotiation would show up within this window.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.connects(), 1);
}

/// Slot size of the batch tests: one slot holds two 6000-byte files.
const BATCH_SLOT: usize = 16 * 1024;
const BATCH_FILE: usize = 6000;

fn batch_policy(mode: DataMode) -> OwnerHixlPolicy {
    OwnerHixlPolicy {
        max_group_bytes: 4 * BATCH_SLOT,
        // Below this, auto opens are served by batches or gRPC only.
        min_file_bytes: 1024 * 1024,
        batch_max_file_bytes: BATCH_SLOT as u64,
        ..policy(mode)
    }
}

fn batch_content(index: usize) -> Vec<u8> {
    (0..BATCH_FILE)
        .map(|offset| ((offset + index * 7) % 251) as u8)
        .collect()
}

/// `d/f00` .. `d/f15`, 6000 bytes each: a batch of four slots packs eight.
async fn batch_fixture(policy: OwnerHixlPolicy, home_hixl: bool) -> Fixture {
    let source = MemorySource::new(content(), 3000);
    source.tree.insert_directory("d");
    for index in 0..16 {
        source
            .tree
            .insert(&format!("d/f{index:02}"), batch_content(index));
    }
    fixture_windows(policy, home_hixl, source, BATCH_SLOT, BATCH_SLOT).await
}

fn open_path(client: &OwnerPeerClient, path: &str) -> RemoteFile {
    client
        .open(&grant(), OsStr::new(path), libc::O_RDONLY, None)
        .unwrap()
        .0
}

/// Opens a file and reads it whole: a copying READ, then zero-copy READs.
fn read_file(client: &OwnerPeerClient, path: &str) -> Vec<u8> {
    let file = open_path(client, path);
    let mut all = read(client, &file, 0, 2500).unwrap();
    loop {
        let chunk = client
            .read_reply(&grant(), &file, all.len() as u64, 2500)
            .unwrap();
        if chunk.is_empty() {
            return all;
        }
        all.extend_from_slice(&chunk);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_small_files_are_served_from_directory_batches() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    let files = fixture
        .with_client(move |client| {
            (0..16)
                .map(|index| read_file(&client, &format!("d/f{index:02}")))
                .collect::<Vec<_>>()
        })
        .await;
    for (index, data) in files.iter().enumerate() {
        assert_eq!(*data, batch_content(index), "f{index:02}");
    }
    // The first file starts a batch and waits for it; a quarter into it the
    // lookahead fetches the second half of the directory.
    assert_eq!(fixture.home_native.writes.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.reads("batch_fetch"), 1);
    assert_eq!(fixture.reads("fetch"), 0, "no single-file window");
    assert_eq!(fixture.grpc_reads(), 0);
    assert!(fixture.reads("batch_hit") >= 16 * 3);
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_hit_is_a_slice_of_the_batch_buffer() {
    let fixture = batch_fixture(batch_policy(DataMode::Hixl), true).await;
    fixture
        .with_client(move |client| {
            let first = open_path(&client, "d/f00");
            assert_eq!(
                read(&client, &first, 0, 100).unwrap(),
                batch_content(0)[..100]
            );
            let second = open_path(&client, "d/f01");
            let head = client.read_reply(&grant(), &second, 0, 1000).unwrap();
            let tail = client.read_reply(&grant(), &second, 1000, 1000).unwrap();
            assert_eq!(head, batch_content(1)[..1000]);
            // Both READs point into the one buffer the native READ filled.
            assert_eq!(head.as_ptr().wrapping_add(1000), tail.as_ptr());
            // Past EOF the claimed slice still answers, without a fetch.
            assert!(
                client
                    .read_reply(&grant(), &second, BATCH_FILE as u64, 1000)
                    .unwrap()
                    .is_empty()
            );
        })
        .await;
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.reads("fetch"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_that_sees_a_newer_version_does_not_use_the_batch() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    let source = fixture.source.clone();
    let rewritten = vec![9_u8; BATCH_FILE];
    let expected = rewritten.clone();
    let data = fixture
        .with_client(move |client| {
            assert_eq!(read_file(&client, "d/f00"), batch_content(0));
            // Home rewrites f01 after the batch packed it.
            source.tree.write("d/f01", rewritten);
            read_file(&client, "d/f01")
        })
        .await;
    assert_eq!(data, expected);
    assert!(fixture.grpc_reads() > 0);
    assert!(fixture.reads("batch_fallback") > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_local_write_drops_the_files_batch_slice() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    fixture
        .with_client(move |client| {
            assert_eq!(read_file(&client, "d/f00"), batch_content(0));
            client
                .hixl_read_session()
                .unwrap()
                .invalidate(b"identity:d/f01");
            assert_eq!(read_file(&client, "d/f01"), batch_content(1));
        })
        .await;
    assert!(fixture.grpc_reads() > 0);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backward_misses_do_not_start_batches() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    fixture
        .with_client(move |client| {
            assert_eq!(read_file(&client, "d/f05"), batch_content(5));
            assert_eq!(read_file(&client, "d/f02"), batch_content(2));
        })
        .await;
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.reads("batch_fetch"), 1);
    assert!(fixture.grpc_reads() > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_files_and_disabled_batches_keep_their_paths() {
    let fixture = batch_fixture(batch_policy(DataMode::Hixl), true).await;
    fixture
        .source
        .tree
        .insert("d/large", vec![3; BATCH_SLOT + 1]);
    let data = fixture
        .with_client(move |client| read_file(&client, "d/large"))
        .await;
    assert_eq!(data, vec![3; BATCH_SLOT + 1]);
    assert_eq!(fixture.reads("batch_fetch"), 0);
    assert!(fixture.reads("fetch") > 0);

    let mut off = batch_policy(DataMode::Auto);
    off.batch_max_file_bytes = 0;
    let fixture = batch_fixture(off, true).await;
    let data = fixture
        .with_client(move |client| read_file(&client, "d/f00"))
        .await;
    assert_eq!(data, batch_content(0));
    assert_eq!(fixture.native_read_batches(), 0);
    assert!(fixture.grpc_reads() > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_files_fall_back_per_mode_when_home_lacks_hixl() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), false).await;
    let data = fixture
        .with_client(move |client| read_file(&client, "d/f00"))
        .await;
    assert_eq!(data, batch_content(0));
    assert!(fixture.grpc_reads() > 0);

    let fixture = batch_fixture(batch_policy(DataMode::Hixl), false).await;
    let error = fixture.read_error("d/f00", 0, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNSUPPORTED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_propagates_a_directory_batch_checksum_error_without_grpc() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    fixture
        .home_native
        .corrupt_next_write
        .store(true, Ordering::SeqCst);
    let error = fixture.read_error("d/f00", 0, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_CORRUPT_DATA);
    assert_eq!(fixture.grpc_reads(), 0);
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_returns_backpressure_when_the_directory_batch_budget_is_full() {
    let mut policy = batch_policy(DataMode::Auto);
    policy.host_budget_bytes = 1;
    let fixture = batch_fixture(policy, true).await;
    let error = fixture.read_error("d/f00", 0, 1000).await;
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED);
    assert_eq!(fixture.grpc_reads(), 0);
}

fn landed(files: &[(&str, usize)]) -> batch::FetchedBatch {
    let total = files.iter().map(|(_, length)| *length).sum::<usize>();
    let mut start = 0;
    batch::FetchedBatch {
        bytes: vec![7; total],
        files: files
            .iter()
            .map(|(name, length)| {
                let range = start..start + length;
                start += length;
                (name.as_bytes().to_vec(), version(*length as u64), range)
            })
            .collect(),
        next: b"z".to_vec(),
    }
}

fn version(size: u64) -> FileVersion {
    FileVersion {
        size,
        mtime_ns: 1,
        ctime_ns: 1,
    }
}

fn begin_test_batch(
    store: &mut batch::BatchStore,
    budget: &Arc<WindowBudget>,
    anchor: &str,
    capacity: usize,
) -> batch::BatchStart {
    store
        .begin(b"root-a\0d", anchor.as_bytes(), 4096, capacity, budget)
        .unwrap()
}

#[test]
fn a_file_written_while_its_batch_is_in_flight_is_not_published() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    let start = begin_test_batch(&mut store, &budget, "a", 64 * 1024);
    store.invalidate(b"a");
    store.finish(
        b"root-a\0d",
        start,
        Ok(Some(landed(&[("a", 100), ("b", 100)]))),
    );
    assert!(matches!(
        store.claim(b"a", &dir_route("d", "a", 100), false),
        Claim::Miss
    ));
    assert!(matches!(
        store.claim(b"b", &dir_route("d", "b", 100), false),
        Claim::Hit(..)
    ));
}

#[test]
fn claimed_batch_slices_keep_the_budget_and_a_stale_version_misses() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    let start = begin_test_batch(&mut store, &budget, "a", 64 * 1024);
    assert_eq!(budget.used.load(Ordering::SeqCst), 4096);
    store.finish(
        b"root-a\0d",
        start,
        Ok(Some(landed(&[("a", 100), ("b", 100), ("c", 100)]))),
    );
    assert_eq!(store.held(), 300);
    assert_eq!(budget.used.load(Ordering::SeqCst), 300);
    // The open saw another size: the slice is dropped, not served.
    assert!(matches!(
        store.claim(b"a", &dir_route("d", "a", 101), false),
        Claim::Miss
    ));
    let Claim::Hit(bytes, lookahead) = store.claim(b"b", &dir_route("d", "b", 100), false) else {
        panic!("b is resident");
    };
    assert_eq!(bytes.len(), 100);
    assert_eq!(lookahead, Some(b"z".to_vec()), "a quarter is claimed");
    // No lookahead started, so the next hit asks again.
    let Claim::Hit(last, lookahead) = store.claim(b"c", &dir_route("d", "c", 100), false) else {
        panic!("c is resident");
    };
    assert_eq!(lookahead, Some(b"z".to_vec()));
    assert_eq!(store.held(), 0);
    let last_slice = last.slice(10..20);
    drop(last);
    drop(bytes);
    assert_eq!(budget.used.load(Ordering::SeqCst), 300);
    drop(last_slice);
    assert_eq!(budget.used.load(Ordering::SeqCst), 0);
}

#[test]
fn evicting_a_batch_does_not_refund_a_claimed_slice() {
    let budget = Arc::new(WindowBudget::new(4096));
    let mut store = batch::BatchStore::default();
    let start = begin_test_batch(&mut store, &budget, "a", 4096);
    store.finish(
        b"root-a\0d",
        start,
        Ok(Some(landed(&[("a", 1024), ("b", 1024)]))),
    );
    let Claim::Hit(bytes, _) = store.claim(b"a", &dir_route("d", "a", 1024), false) else {
        panic!("a is resident");
    };
    let later = Instant::now() + Duration::from_secs(2);
    assert!(
        store
            .begin_at(b"root-a\0e", b"c", 4096, 4096, &budget, false, later)
            .is_none()
    );
    assert_eq!(store.held(), 0);
    assert_eq!(budget.used.load(Ordering::SeqCst), 2048);
    assert_eq!(bytes.len(), 1024);
    drop(bytes);
    assert_eq!(budget.used.load(Ordering::SeqCst), 0);
    assert!(
        store
            .begin(b"root-a\0e", b"c", 4096, 4096, &budget)
            .is_some()
    );
}

#[test]
fn only_a_first_touch_or_the_next_anchor_starts_a_batch() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    assert!(matches!(
        store.claim(b"x", &dir_route("d", "m", 100), true),
        Claim::Start
    ));
    let start = begin_test_batch(&mut store, &budget, "m", 64 * 1024);
    // In flight: a later name waits, an earlier one does not.
    assert!(matches!(
        store.claim(b"x", &dir_route("d", "n", 100), true),
        Claim::Wait(_)
    ));
    assert!(matches!(
        store.claim(b"x", &dir_route("d", "a", 100), true),
        Claim::Miss
    ));
    store.finish(b"root-a\0d", start, Ok(Some(landed(&[("m", 100)]))));
    assert!(matches!(
        store.claim(b"x", &dir_route("d", "q", 100), true),
        Claim::Miss
    ));
    assert!(matches!(
        store.claim(b"x", &dir_route("d", "z", 100), true),
        Claim::Start
    ));
}

fn dir_route(parent: &str, name: &str, size: u64) -> BatchRoute {
    BatchRoute {
        parent: format!("root-a\0{parent}").into_bytes(),
        parent_path: parent.as_bytes().to_vec(),
        name: name.as_bytes().to_vec(),
        version: version(size),
        batch_only: true,
    }
}

fn dir_batch(names: &[&str], length: usize, next: &str) -> batch::FetchedBatch {
    let mut batch = landed(&names.iter().map(|name| (*name, length)).collect::<Vec<_>>());
    batch.next = next.as_bytes().to_vec();
    batch
}

#[test]
fn a_new_directory_does_not_evict_batches_other_directories_are_reading() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    // Two directories each read the first file of a two-file batch; the
    // store is then full.
    for dir in ["a", "b"] {
        let start = store
            .begin(
                format!("root-a\0{dir}").as_bytes(),
                b"1",
                4096,
                8192,
                &budget,
            )
            .unwrap();
        let files = [format!("{dir}1"), format!("{dir}2")];
        let names = files.iter().map(String::as_str).collect::<Vec<_>>();
        store.finish(
            format!("root-a\0{dir}").as_bytes(),
            start,
            Ok(Some(dir_batch(&names, 2048, "3"))),
        );
        let first = format!("{dir}1");
        assert!(matches!(
            store.claim(first.as_bytes(), &dir_route(dir, "1", 2048), false),
            Claim::Hit(..)
        ));
    }
    // A third directory finds no room: it is refused instead of taking the
    // place of a batch that still holds unread files.
    assert!(
        store
            .begin(b"root-a\0c", b"1", 4096, 8192, &budget)
            .is_none()
    );
    for dir in ["a", "b"] {
        let second = format!("{dir}2");
        assert!(
            matches!(
                store.claim(second.as_bytes(), &dir_route(dir, "2", 2048), false),
                Claim::Hit(..)
            ),
            "{dir}2 is still resident"
        );
    }
    // Both batches are read: the third directory starts now.
    assert!(matches!(
        store.claim(b"c1", &dir_route("c", "1", 2048), true),
        Claim::Start
    ));
    assert!(
        store
            .begin(b"root-a\0c", b"1", 4096, 8192, &budget)
            .is_some()
    );
}

/// Lands a two-file batch of `dir` at `anchor` and claims its first file.
fn read_first(
    store: &mut batch::BatchStore,
    budget: &Arc<WindowBudget>,
    dir: &str,
    anchor: &str,
    next: &str,
) -> Option<Vec<u8>> {
    let parent = format!("root-a\0{dir}");
    let start = store
        .begin(parent.as_bytes(), anchor.as_bytes(), 4096, 8192, budget)
        .unwrap();
    let files = [format!("{dir}{anchor}1"), format!("{dir}{anchor}2")];
    let names = files.iter().map(String::as_str).collect::<Vec<_>>();
    store.finish(
        parent.as_bytes(),
        start,
        Ok(Some(dir_batch(&names, 2048, next))),
    );
    let Claim::Hit(_, lookahead) = store.claim(
        files[0].as_bytes(),
        &dir_route(dir, &format!("{anchor}1"), 2048),
        false,
    ) else {
        panic!("{} is resident", files[0]);
    };
    lookahead
}

#[test]
fn an_idle_batch_makes_room_and_a_lookahead_never_evicts_a_read_batch() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    let next = read_first(&mut store, &budget, "a", "1", "3").unwrap();
    assert_eq!(next, b"3");
    read_first(&mut store, &budget, "b", "1", "3");
    // Full: a's lookahead does not take b's place and is offered again.
    assert!(
        store
            .begin_lookahead(b"root-a\0a", &next, 4096, 8192, &budget)
            .is_none()
    );
    assert!(matches!(
        store.claim(b"a12", &dir_route("a", "12", 2048), false),
        Claim::Hit(_, Some(_))
    ));
    // a is read through; c takes its room and the store is full again.
    assert!(
        store
            .begin(b"root-a\0c", b"1", 4096, 8192, &budget)
            .is_some()
    );
    // b stops reading: after the idle time its batch makes room.
    let later = Instant::now() + Duration::from_secs(2);
    assert!(
        store
            .begin_at(b"root-a\0d", b"1", 4096, 8192, &budget, false, later)
            .is_some()
    );
    assert!(matches!(
        store.claim(b"b12", &dir_route("b", "12", 2048), false),
        Claim::Miss
    ));
}

#[test]
fn a_needed_batch_drops_an_unread_lookahead_and_its_directory_resumes_there() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    let cap = 3 * 4096;
    let parent = b"root-a\0a";
    let start = store.begin(parent, b"1", 4096, cap, &budget).unwrap();
    store.finish(
        parent,
        start,
        Ok(Some(dir_batch(&["a11", "a12"], 2048, "3"))),
    );
    assert!(matches!(
        store.claim(b"a11", &dir_route("a", "11", 2048), false),
        Claim::Hit(_, Some(_))
    ));
    let start = store
        .begin_lookahead(parent, b"3", 4096, cap, &budget)
        .unwrap();
    // The lookahead started, so the current batch stops asking for it.
    assert!(matches!(
        store.claim(b"a12", &dir_route("a", "12", 2048), false),
        Claim::Hit(_, None)
    ));
    store.finish(parent, start, Ok(Some(dir_batch(&["a3", "a4"], 2048, "5"))));
    let start = store.begin(b"root-a\0b", b"1", 4096, cap, &budget).unwrap();
    store.finish(
        b"root-a\0b",
        start,
        Ok(Some(dir_batch(&["b11", "b12"], 2048, "3"))),
    );
    // c needs a batch: a's unread lookahead gives way, b's batch stays.
    assert!(
        store
            .begin(b"root-a\0c", b"1", 4096, cap - 4096, &budget)
            .is_some()
    );
    assert!(matches!(
        store.claim(b"b11", &dir_route("b", "11", 2048), false),
        Claim::Hit(..)
    ));
    // a starts again where the dropped lookahead began.
    assert!(matches!(
        store.claim(b"a3", &dir_route("a", "3", 2048), true),
        Claim::Start
    ));
}

#[test]
fn a_refused_start_lets_the_next_miss_of_its_directory_try_again() {
    let budget = Arc::new(WindowBudget::new(1024 * 1024));
    let mut store = batch::BatchStore::default();
    read_first(&mut store, &budget, "a", "1", "3");
    read_first(&mut store, &budget, "b", "1", "3");
    // a reached its next anchor but has no room.
    assert!(matches!(
        store.claim(b"a3", &dir_route("a", "3", 2048), true),
        Claim::Start
    ));
    assert!(
        store
            .begin(b"root-a\0a", b"3", 4096, 8192, &budget)
            .is_none()
    );
    // The following file is past the anchor, yet it may start.
    assert!(matches!(
        store.claim(b"a4", &dir_route("a", "4", 2048), true),
        Claim::Start
    ));
}

#[tokio::test]
async fn auto_open_prefetch_requires_snapshot_reads() {
    for snapshot_reads in [false, true] {
        let mut policy = batch_policy(DataMode::Auto);
        policy.snapshot_reads = snapshot_reads;
        let fixture = batch_fixture(policy, true).await;
        fixture
            .with_client(|client| open_path(&client, "d/f00"))
            .await;
        assert_eq!(
            fixture.handler.disable_prefetch.load(Ordering::SeqCst),
            !snapshot_reads
        );
    }
}

#[tokio::test]
async fn auto_without_a_hixl_adapter_preserves_grpc_open_prefetch() {
    let mut fixture = fixture_with(
        policy(DataMode::Auto),
        false,
        MemorySource::new(b"short file".to_vec(), 0),
    )
    .await;
    // Assembly supplies no HIXL adapter when the local module cannot be loaded.
    Arc::get_mut(&mut fixture.client).unwrap().read_session = None;
    fixture
        .handler
        .provide_open_prefetch
        .store(true, Ordering::SeqCst);
    fixture
        .with_open(libc::O_RDONLY, |client, file| {
            assert_eq!(read(&client, &file, 0, 10).unwrap(), b"short file");
        })
        .await;
    assert!(!fixture.handler.disable_prefetch.load(Ordering::SeqCst));
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test]
async fn auto_grpc_open_prefetch_is_invalidated_by_another_handle_write() {
    assert_auto_grpc_open_prefetch_invalidation(false).await;
}

#[tokio::test]
async fn auto_grpc_open_prefetch_is_invalidated_by_truncating_open() {
    assert_auto_grpc_open_prefetch_invalidation(true).await;
}

async fn assert_auto_grpc_open_prefetch_invalidation(truncate: bool) {
    const OLD: &[u8] = b"old bytes";
    const NEW: &[u8] = b"new bytes";
    let mut fixture = fixture_with(
        policy(DataMode::Auto),
        false,
        MemorySource::new(OLD.to_vec(), SLOT),
    )
    .await;
    Arc::get_mut(&mut fixture.client).unwrap().read_session = None;
    fixture
        .handler
        .provide_open_prefetch
        .store(true, Ordering::SeqCst);
    let reader = fixture
        .with_open(libc::O_RDONLY, |peer, file| {
            assert_eq!(read(&peer, &file, 0, OLD.len()).unwrap(), OLD);
            file
        })
        .await;
    assert_eq!(fixture.grpc_reads(), 0);
    let observed = fixture
        .with_client(move |peer| {
            let flags = if truncate {
                libc::O_WRONLY | libc::O_TRUNC
            } else {
                libc::O_WRONLY
            };
            let writer = open(&peer, flags);
            assert_ne!(reader.handle, writer.handle);
            assert_eq!(reader.identity, writer.identity);
            if !truncate {
                assert_eq!(peer.write(&grant(), &writer, 0, NEW).unwrap(), NEW.len());
            }
            read(&peer, &reader, 0, OLD.len()).unwrap()
        })
        .await;
    assert_eq!(observed, if truncate { &[][..] } else { NEW });
    assert_eq!(fixture.grpc_reads(), 1);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test]
async fn late_grpc_open_reply_cannot_restore_body_after_write() {
    assert_late_grpc_open_reply_is_discarded(false).await;
}

#[tokio::test]
async fn late_grpc_open_reply_cannot_restore_body_after_truncate() {
    assert_late_grpc_open_reply_is_discarded(true).await;
}

async fn assert_late_grpc_open_reply_is_discarded(truncate: bool) {
    const OLD: &[u8] = b"old bytes";
    const NEW: &[u8] = b"new bytes";
    let mut fixture = fixture_with(
        policy(DataMode::Auto),
        false,
        MemorySource::new(OLD.to_vec(), SLOT),
    )
    .await;
    Arc::get_mut(&mut fixture.client).unwrap().read_session = None;
    let writer = fixture
        .with_client(|peer| open(&peer, libc::O_WRONLY))
        .await;
    fixture
        .handler
        .provide_open_prefetch
        .store(true, Ordering::SeqCst);
    let (entered, snapshotted) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    *fixture.open_reply_pause.lock().unwrap() = Some(OpenReplyPause {
        entered,
        resume: wait,
    });
    let client = fixture.client.clone();
    let reader = tokio::task::spawn_blocking(move || open(&client, libc::O_RDONLY));
    tokio::time::timeout(Duration::from_secs(2), snapshotted)
        .await
        .unwrap()
        .unwrap();
    fixture
        .with_client(move |peer| {
            if truncate {
                let truncation = open(&peer, libc::O_WRONLY | libc::O_TRUNC);
                assert_eq!(truncation.identity, writer.identity);
            } else {
                assert_eq!(peer.write(&grant(), &writer, 0, NEW).unwrap(), NEW.len());
            }
        })
        .await;
    resume.send(()).unwrap();
    let reader = reader.await.unwrap();
    assert_eq!(fixture.grpc_reads(), 0);
    let observed = fixture
        .with_client(move |peer| read(&peer, &reader, 0, OLD.len()).unwrap())
        .await;
    assert_eq!(observed, if truncate { &[][..] } else { NEW });
    assert_eq!(fixture.grpc_reads(), 1);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test]
async fn stale_batch_parent_falls_back_to_open_handle() {
    for (mode, expected_grpc_reads) in [(DataMode::Auto, 1), (DataMode::Hixl, 0)] {
        let fixture = batch_fixture(batch_policy(mode), true).await;
        let tree = fixture.source.tree.clone();
        fixture
            .with_client(move |client| {
                let file = open_path(&client, "d/f00");
                // Model a parent rename followed by replacement: the old path
                // no longer names a directory, but the open file is still live.
                tree.insert("d", vec![0]);
                assert_eq!(
                    read(&client, &file, 0, 2500).unwrap(),
                    batch_content(0)[..2500]
                );
            })
            .await;
        assert_eq!(fixture.grpc_reads(), expected_grpc_reads);
        assert_eq!(fixture.reads("batch_fallback"), 1);
    }
}

#[tokio::test]
async fn batch_parent_miss_does_not_mask_a_revoked_grant() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    let tree = fixture.source.tree.clone();
    let error = fixture
        .with_client(move |client| {
            let file = open_path(&client, "d/f00");
            tree.insert("d", vec![0]);
            let mut revoked = grant();
            revoked.fencing_token = "revoked".into();
            let mut out = vec![0; 2500];
            client.read(&revoked, &file, 0, &mut out).unwrap_err()
        })
        .await;
    assert_eq!(error.code(), afs_error::NODE_OWNER_INVALID_GRANT);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test]
async fn batch_completion_loss_does_not_fall_back_to_grpc() {
    let fixture = batch_fixture(batch_policy(DataMode::Auto), true).await;
    fixture.lost_batch_replies.store(3, Ordering::SeqCst);
    let error = fixture.read_error("d/f00", 0, 2500).await;
    assert_eq!(error.kind(), afs_error::ErrorKind::Unavailable);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.native_read_batches(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_session_waits_for_its_last_inflight_lease_before_rotating() {
    let mut config = policy(DataMode::Hixl);
    config.sessions_per_home = 2;
    let fixture = fixture(config, true).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let deadline = Instant::now() + Duration::from_secs(3);
    let acquire = || fixture.reader.acquire("node-a", &client, &access, deadline);
    let last = acquire().await.unwrap().unwrap();
    let old_id = last.session.reply.session_id;
    for _ in 0..write_budget::MAX_SESSION_WRITE_TICKETS {
        last.session.write_budget.try_reserve().unwrap().mark_sent();
    }
    let mut next = std::pin::pin!(acquire());
    assert!(futures_util::poll!(&mut next).is_pending());
    drop(last);
    let next = next.await.unwrap().unwrap();
    assert_ne!(next.session.reply.session_id, old_id);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(operations(&fixture.registry, "close"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reverse_admission_owns_the_last_credit_and_refunds_an_unsent_request() {
    let mut config = policy(DataMode::Hixl);
    config.sessions_per_home = 2;
    let fixture = fixture(config, true).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let deadline = Instant::now() + Duration::from_secs(3);
    let acquire = || {
        fixture
            .reader
            .acquire_for("node-a", &client, &access, deadline, LeaseUse::Reverse)
    };
    let last = acquire().await.unwrap().unwrap();
    let old_id = last.session.reply.session_id;
    for _ in 1..write_budget::MAX_SESSION_WRITE_TICKETS {
        last.session.write_budget.try_reserve().unwrap().mark_sent();
    }
    assert!(last.session.write_budget.is_full());
    let mut next = std::pin::pin!(acquire());
    assert!(futures_util::poll!(&mut next).is_pending());
    drop(last); // Never dispatched: the last credit is reusable on this grant.
    let mut next = next.await.unwrap().unwrap();
    assert_eq!(next.session.reply.session_id, old_id);
    next.reverse_credit.as_mut().unwrap().mark_sent();
    drop(next);
    let successor = acquire().await.unwrap().unwrap();
    assert_ne!(successor.session.reply.session_id, old_id);
    assert_eq!(fixture.negotiations(), 2);
}

#[test]
fn profile_window_respects_eof_and_never_expands_random_reads() {
    let m = 1024 * 1024;
    assert_eq!(profile_window_size(m, 4 * m, 16 * m, true), 4 * m);
    assert_eq!(profile_window_size(m, 8 * m, 12 * m, true), 8 * m);
    assert_eq!(profile_window_size(m, 16 * m, 4 * m, true), 4 * m);
    assert_eq!(profile_window_size(m, 16 * m, 16 * m, false), m);
}
