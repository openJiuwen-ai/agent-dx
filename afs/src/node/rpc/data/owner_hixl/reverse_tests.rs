use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use afs_protocol::node_data::{
    HixlMemoryKind, HixlSlotChecksumAlgorithm, HixlTransport, OwnerHandle, OwnerHixlSlot,
    OwnerNegotiateHixlRequest, OwnerReverseHixlReply, OwnerReverseHixlRequest, RootAccess,
};
use afs_transport::hixl::{EngineInfo, HixlError, HixlReadOutcome, ReadTransport, TransferRole};
use tonic::{Code, Status};

use super::OwnerHixlService;
use super::test_support::{HOME_ENGINE, MemoryExports, MemorySource, OPEN_HANDLE};
use crate::node::data_plane::hixl::{SlotChecksum, TransferLane, TransferRuntime};
use crate::node::rpc::hixl::HIXL_PROTOCOL_VERSION;
use crate::node::rpc::hixl::test_support::engine;

const PEER: &str = "node-b";
const PEER_ENGINE: &str = "127.0.0.1:7940";
const PEER_GENERATION: u64 = 3;
const SECOND_PEER_ENGINE: &str = "127.0.0.1:7941";
const SECOND_PEER_GENERATION: u64 = 4;
const SECOND_HOME_ENGINE: &str = "127.0.0.1:7931";
const SECOND_HOME_GENERATION: u64 = 8;
const HOME_GENERATION: u64 = 7;
const WINDOW: usize = 4096;
const FIRST: u64 = 0x1000;
const SECOND: u64 = 0x2000;
const CHECKSUM: SlotChecksum = SlotChecksum::Crc32c;

#[test]
fn reverse_engine_must_match_the_transport_verified_ipv4_node() {
    let peer = Some("node-192-0-2-1");
    for (endpoint, valid) in [
        ("192.0.2.1:23456", true),
        ("[::ffff:192.0.2.1]:23456", true),
        ("192.0.2.2:23456", false),
        ("192.0.2.1:0", false),
        ("[::1]:23456", false),
    ] {
        assert_eq!(
            super::validate_reverse_endpoint(endpoint, peer).is_ok(),
            valid
        );
    }
    assert!(super::validate_reverse_endpoint("192.0.2.1:23456", None).is_err());
}

type PausedConnect = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

struct PeerMemory {
    pause_connect: Mutex<Option<PausedConnect>>,
    engine: &'static str,
    connects: AtomicUsize,
    writes_in_flight: std::sync::atomic::AtomicBool,
    single_export_writes: AtomicUsize,
    multi_export_writes: AtomicUsize,
    expected_write_lengths: Mutex<Vec<usize>>,
    windows: Mutex<[[u8; 4]; 2]>,
    reads: AtomicUsize,
    writes: AtomicUsize,
}

impl PeerMemory {
    fn new(engine: &'static str) -> Self {
        Self {
            engine,
            pause_connect: Mutex::default(),
            connects: AtomicUsize::new(0),
            writes_in_flight: std::sync::atomic::AtomicBool::new(false),
            single_export_writes: AtomicUsize::new(0),
            multi_export_writes: AtomicUsize::new(0),
            expected_write_lengths: Mutex::new(vec![4, 1]),
            windows: Mutex::default(),
            reads: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
        }
    }

    fn index(address: u64) -> usize {
        match address {
            FIRST => 0,
            SECOND => 1,
            _ => panic!("unexpected peer address: {address:#x}"),
        }
    }

    fn record_export_write(
        &self,
        peer: &str,
        windows: &[(u64, u64, u64, usize)],
    ) -> Result<(), HixlError> {
        assert_eq!(peer, self.engine);
        let lengths = self.expected_write_lengths.lock().unwrap();
        assert_eq!(windows.len(), lengths.len());
        for ((window, &length), address) in windows.iter().zip(lengths.iter()).zip([FIRST, SECOND])
        {
            assert_eq!((window.2, window.3), (address, length));
        }
        assert!(windows.windows(2).all(|pair| pair[0].0 != pair[1].0));
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.writes_in_flight.load(Ordering::SeqCst) {
            return Err(HixlError {
                phase: afs_transport::hixl::HixlPhase::WriteBatch,
                kind: afs_transport::hixl::HixlErrorKind::DeadlineExceeded,
                native_status: None,
                message: "injected uncertain direct WRITE".into(),
                read_may_be_in_flight: true,
            });
        }
        Ok(())
    }

    fn assert_export_write_counts(&self, single: usize, multi: usize) {
        assert_eq!(self.single_export_writes.load(Ordering::SeqCst), single);
        assert_eq!(self.multi_export_writes.load(Ordering::SeqCst), multi);
    }

    fn assert_dma_counts(&self, reads: usize, writes: usize) {
        assert_eq!(
            self.reads.load(Ordering::SeqCst),
            reads,
            "native READ calls"
        );
        assert_eq!(
            self.writes.load(Ordering::SeqCst),
            writes,
            "native WRITE calls"
        );
    }
}

impl TransferLane for PeerMemory {
    fn connect(&self, peer: &str, _deadline: Instant) -> Result<(), HixlError> {
        assert_eq!(peer, self.engine);
        self.connects.fetch_add(1, Ordering::SeqCst);
        let pause = self.pause_connect.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.recv_timeout(std::time::Duration::from_secs(10));
        }
        Ok(())
    }

    fn prepare_read_batch_buffer(&self, length: usize) -> Result<Vec<u8>, HixlError> {
        Ok(Vec::with_capacity(length))
    }

    fn read_batch_timed_into(
        &self,
        role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        mut output: Vec<u8>,
        _deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError> {
        assert_eq!(peer, self.engine);
        assert!(output.is_empty());
        assert_eq!(role, TransferRole::HomeDemand);
        self.reads.fetch_add(1, Ordering::SeqCst);
        let memory = self.windows.lock().unwrap();
        for &(address, length) in windows {
            output.extend_from_slice(&memory[Self::index(address)][..length]);
        }
        Ok(HixlReadOutcome {
            bytes: output,
            timing: Default::default(),
        })
    }

    unsafe fn write_export(
        &self,
        peer: &str,
        id: u64,
        generation: u64,
        (address, length): (u64, usize),
        _deadline: Instant,
    ) -> Result<(), HixlError> {
        self.single_export_writes.fetch_add(1, Ordering::SeqCst);
        self.record_export_write(peer, &[(id, generation, address, length)])
    }

    unsafe fn write_exports(
        &self,
        peer: &str,
        windows: &[(u64, u64, u64, usize)],
        _deadline: Instant,
    ) -> Result<(), HixlError> {
        self.multi_export_writes.fetch_add(1, Ordering::SeqCst);
        self.record_export_write(peer, windows)
    }

    fn write_batch(
        &self,
        role: TransferRole,
        peer: &str,
        windows: &[(u64, usize)],
        bytes: Vec<u8>,
        _deadline: Instant,
    ) -> Result<(), HixlError> {
        assert_eq!(peer, self.engine);
        self.writes.fetch_add(1, Ordering::SeqCst);
        assert_eq!(role, TransferRole::HomeDemand);
        if self.writes_in_flight.load(Ordering::SeqCst) {
            return Err(HixlError {
                phase: afs_transport::hixl::HixlPhase::WriteBatch,
                kind: afs_transport::hixl::HixlErrorKind::DeadlineExceeded,
                native_status: None,
                message: "injected uncertain WRITE".into(),
                read_may_be_in_flight: true,
            });
        }
        let mut remaining = bytes.as_slice();
        let mut memory = self.windows.lock().unwrap();
        for &(address, length) in windows {
            let (prefix, tail) = remaining.split_at(length);
            memory[Self::index(address)][..length].copy_from_slice(prefix);
            remaining = tail;
        }
        assert!(remaining.is_empty(), "some staged bytes were not sent");
        Ok(())
    }
}

struct ReverseRuntime {
    lanes: Vec<Arc<PeerMemory>>,
    infos: Vec<EngineInfo>,
}

impl TransferRuntime for ReverseRuntime {
    fn info(&self) -> EngineInfo {
        self.infos[0].clone()
    }

    fn infos(&self) -> Vec<EngineInfo> {
        self.infos.clone()
    }

    fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>> {
        self.lanes
            .get(lane)
            .map(|memory| Arc::clone(memory) as Arc<dyn TransferLane>)
    }
}

struct Fixture {
    home: OwnerHixlService,
    source: Arc<MemorySource>,
    peer_memory: Arc<PeerMemory>,
    session_id: u64,
}

fn access() -> RootAccess {
    RootAccess {
        root_id: "root-a".into(),
        root_epoch: 1,
        access_generation: 1,
        holder_node_id: PEER.into(),
        home_node_id: "node-a".into(),
        session_id: "grant-session-b".into(),
        fencing_token: "fence-a".into(),
        home_session_id: "home-session-a".into(),
    }
}

fn reverse_home(
    file: &[u8],
    max_chunk: usize,
    lane_count: usize,
) -> (
    OwnerHixlService,
    Arc<MemorySource>,
    Vec<Arc<PeerMemory>>,
    Arc<MemoryExports>,
) {
    reverse_home_with_transport(file, max_chunk, lane_count, ReadTransport::Roce)
}

fn reverse_home_with_transport(
    file: &[u8],
    max_chunk: usize,
    lane_count: usize,
    transport: ReadTransport,
) -> (
    OwnerHixlService,
    Arc<MemorySource>,
    Vec<Arc<PeerMemory>>,
    Arc<MemoryExports>,
) {
    let mut info = engine(HOME_ENGINE, HOME_GENERATION, WINDOW);
    info.transport = transport;
    info.hccs_domain_id = transport.is_fabric_mem().then_some(7);
    let mut infos = vec![info];
    let mut lanes = vec![Arc::new(PeerMemory::new(PEER_ENGINE))];
    if lane_count == 2 {
        infos.push(engine(SECOND_HOME_ENGINE, SECOND_HOME_GENERATION, WINDOW));
        lanes.push(Arc::new(PeerMemory::new(SECOND_PEER_ENGINE)));
    }
    let exports = Arc::new(
        MemoryExports::with_info(infos[0].clone(), 2).with_additional_lanes(infos[1..].to_vec()),
    );
    let source = Arc::new(MemorySource::new(file.to_vec(), max_chunk));
    let mut home = OwnerHixlService::from_parts(exports.clone(), source.clone())
        .with_reverse_policy(true, true);
    home.reverse_native = Some(Arc::new(ReverseRuntime {
        lanes: lanes.clone(),
        infos,
    }));
    (home, source, lanes, exports)
}

fn hello(lane_count: u32, lane_id: u32) -> OwnerNegotiateHixlRequest {
    let (endpoint, generation) = if lane_id == 0 {
        (PEER_ENGINE, PEER_GENERATION)
    } else {
        (SECOND_PEER_ENGINE, SECOND_PEER_GENERATION)
    };
    OwnerNegotiateHixlRequest {
        access: Some(access()),
        client_engine_id: endpoint.into(),
        client_engine_generation: generation,
        protocol_version: HIXL_PROTOCOL_VERSION,
        memory_kind: HixlMemoryKind::ClassicHost as i32,
        transport: HixlTransport::Roce as i32,
        lane_count,
        lane_id,
        reverse_reads: true,
        reverse_writes: true,
        slot_checksum_algorithms: vec![HixlSlotChecksumAlgorithm::Crc32c as i32],
        ..Default::default()
    }
}

impl Fixture {
    async fn new(file: &[u8], max_chunk: usize) -> Self {
        let (home, source, lanes, _) = reverse_home(file, max_chunk, 1);
        let peer_memory = lanes[0].clone();
        let negotiated = home
            .negotiate(PEER.into(), hello(1, 0))
            .await
            .unwrap()
            .into_inner();
        assert_ne!(negotiated.session_id, 0);
        assert_eq!(negotiated.lanes.len(), 1);
        assert_eq!(negotiated.lanes[0].engine_generation, HOME_GENERATION);
        assert_eq!(
            negotiated.slot_checksum_algorithm,
            HixlSlotChecksumAlgorithm::Crc32c as i32,
        );
        Self {
            home,
            source,
            peer_memory,
            session_id: negotiated.session_id,
        }
    }

    fn request(&self, operation_id: &str, file_write: bool) -> OwnerReverseHixlRequest {
        OwnerReverseHixlRequest {
            session_id: self.session_id,
            operation_id: operation_id.into(),
            access: Some(access()),
            handle: Some(OwnerHandle {
                opaque: OPEN_HANDLE.to_vec(),
            }),
            offset: 0,
            file_write,
            snapshot_profile: false,
            length: 8,
            client_engine_generation: PEER_GENERATION,
            lane_id: 0,
            slots: vec![
                OwnerHixlSlot {
                    slot_id: 1,
                    slot_generation: 2,
                    address: FIRST,
                    length: 4,
                    checksum: Vec::new(),
                },
                OwnerHixlSlot {
                    slot_id: 2,
                    slot_generation: 2,
                    address: SECOND,
                    length: 4,
                    checksum: Vec::new(),
                },
            ],
            checksum: if file_write {
                CHECKSUM.digest(b"abcdefgh")
            } else {
                Vec::new()
            },
            kill_suidgid: file_write,
            timeout_ms: 1000,
        }
    }

    async fn call(
        &self,
        request: OwnerReverseHixlRequest,
    ) -> Result<OwnerReverseHixlReply, Status> {
        self.home
            .reverse_io(PEER.into(), request)
            .await
            .map(tonic::Response::into_inner)
    }
}

#[tokio::test]
async fn reverse_write_replays_short_append_at_most_once() {
    let f = Fixture::new(b"file:", 3).await;
    f.source.append_writes.store(true, Ordering::SeqCst);
    *f.peer_memory.windows.lock().unwrap() = [*b"abcd", *b"efgh"];
    let request = f.request("write-short", true);
    let first = f.call(request.clone()).await.unwrap();
    assert_eq!(first.operation_id, request.operation_id);
    assert_eq!(first.engine_generation, HOME_GENERATION);
    assert_eq!(first.count, 3);

    // The caller retries after losing the reply, with the same slots still reserved.
    assert_eq!(f.call(request.clone()).await.unwrap(), first);
    let mut changed = request;
    changed.slots.swap(0, 1);
    assert!(f.call(changed).await.is_err());
    assert_eq!(f.source.data.lock().unwrap().as_slice(), b"file:abc");
    f.peer_memory.assert_dma_counts(1, 0);
}

#[tokio::test]
async fn reverse_requires_file_authority_even_on_terminal_receipt() {
    let f = Fixture::new(b"file:", 8).await;
    f.source.append_writes.store(true, Ordering::SeqCst);
    *f.peer_memory.windows.lock().unwrap() = [*b"abcd", *b"efgh"];
    f.source.deny_writes.store(true, Ordering::SeqCst);
    let denied = f.request("write-denied", true);
    assert_eq!(
        f.call(denied).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    f.source.deny_reads.store(true, Ordering::SeqCst);
    assert_eq!(
        f.call(f.request("read-denied", false))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied,
    );
    assert_eq!(f.source.reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.source.data.lock().unwrap().as_slice(), b"file:");
    f.peer_memory.assert_dma_counts(0, 0);

    f.source.deny_writes.store(false, Ordering::SeqCst);
    let request = f.request("write-then-revoke", true);
    assert_eq!(f.call(request.clone()).await.unwrap().count, 8);
    assert_eq!(
        f.home
            .reverse_io("node-c".into(), request.clone())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied,
    );
    f.source.deny_writes.store(true, Ordering::SeqCst);
    assert_eq!(
        f.call(request).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(f.source.data.lock().unwrap().as_slice(), b"file:abcdefgh");
    f.peer_memory.assert_dma_counts(1, 0);
}

#[tokio::test]
async fn reverse_rejects_invalid_ranges_and_aliased_slots_before_io() {
    let f = Fixture::new(b"contents", 8).await;
    let mut outside = f.request("file-range-overflow", false);
    outside.offset = u64::MAX - 1;
    let mut address_overflow = f.request("address-range-overflow", false);
    address_overflow.slots[0].address = u64::MAX - 1;
    let mut overlapping = f.request("overlap", false);
    overlapping.slots[1].address = FIRST + 2;
    let mut duplicate = f.request("duplicate-slot-id", false);
    duplicate.slots[1].slot_id = duplicate.slots[0].slot_id;
    let mut stale = f.request("wrong-engine-generation", false);
    stale.client_engine_generation += 1;
    let mut bad_slot_generation = f.request("missing-slot-generation", false);
    bad_slot_generation.slots[0].slot_generation = 0;
    let mut length_mismatch = f.request("slot-sum-exceeds-request", false);
    length_mismatch.length -= 1;
    for invalid in [
        outside,
        address_overflow,
        overlapping,
        duplicate,
        stale,
        bad_slot_generation,
        length_mismatch,
    ] {
        let id = invalid.operation_id.clone();
        assert!(f.call(invalid).await.is_err(), "accepted {id}");
    }
    assert_eq!(f.source.reads.load(Ordering::SeqCst), 0);
    f.peer_memory.assert_dma_counts(0, 0);
}

#[tokio::test]
async fn reverse_read_reports_eof_prefix_and_replays_without_touching_destination() {
    let f = Fixture::new(b"abcde", 8).await;
    *f.peer_memory.windows.lock().unwrap() = [*b"----", *b"----"];
    let request = f.request("read-short", false);
    let first = f.call(request.clone()).await.unwrap();
    assert_eq!(first.operation_id, request.operation_id);
    assert_eq!(first.engine_generation, HOME_GENERATION);
    assert_eq!(first.count, 5);
    assert_eq!(first.checksum, CHECKSUM.digest(b"abcde"));
    assert_eq!(*f.peer_memory.windows.lock().unwrap(), [*b"abcd", *b"e---"]);
    let source_reads = f.source.reads.load(Ordering::SeqCst);
    assert_ne!(source_reads, 0);

    *f.source.data.lock().unwrap() = b"CHANGED!".to_vec();
    assert_eq!(f.call(request).await.unwrap(), first);
    assert_eq!(f.source.reads.load(Ordering::SeqCst), source_reads);
    assert_eq!(*f.peer_memory.windows.lock().unwrap(), [*b"abcd", *b"e---"]);
    f.peer_memory.assert_dma_counts(0, 1);

    let mut at_eof = f.request("read-at-eof", false);
    at_eof.offset = 8;
    let empty = f.call(at_eof).await.unwrap();
    assert_eq!(empty.count, 0);
    assert_eq!(empty.checksum, CHECKSUM.digest(b""));
    assert_eq!(*f.peer_memory.windows.lock().unwrap(), [*b"abcd", *b"e---"]);
    f.peer_memory.assert_dma_counts(0, 1);
}

#[tokio::test]
async fn reverse_write_rejects_corrupted_dma_before_mutating_file() {
    let f = Fixture::new(b"contents", 8).await;
    *f.peer_memory.windows.lock().unwrap() = [*b"abcd", *b"eXgh"];
    let request = f.request("write-corrupt", true);
    assert!(f.call(request.clone()).await.is_err());
    assert_eq!(f.source.data.lock().unwrap().as_slice(), b"contents");
    f.peer_memory.assert_dma_counts(1, 0);

    // Reusing the operation ID after fixing peer bytes cannot start it again.
    *f.peer_memory.windows.lock().unwrap() = [*b"abcd", *b"efgh"];
    assert!(f.call(request).await.is_err());
    assert_eq!(f.source.data.lock().unwrap().as_slice(), b"contents");
    f.peer_memory.assert_dma_counts(1, 0);
}

#[tokio::test]
async fn reverse_sessions_bind_lane_endpoint_and_generation_before_dma_or_replay() {
    let (home, source, lanes, _) = reverse_home(b"contents", 8, 2);
    let mut invalid = hello(2, 1);
    invalid.lane_id = 2;
    assert_eq!(
        home.negotiate(PEER.into(), invalid)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(lanes[0].connects.load(Ordering::SeqCst), 0);
    assert_eq!(lanes[1].connects.load(Ordering::SeqCst), 0);
    let negotiated = home
        .negotiate(PEER.into(), hello(2, 1))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        negotiated.lanes[1].engine_generation,
        SECOND_HOME_GENERATION
    );
    assert_eq!(lanes[0].connects.load(Ordering::SeqCst), 0);
    assert_eq!(lanes[1].connects.load(Ordering::SeqCst), 1);
    let f = Fixture {
        home,
        source,
        peer_memory: lanes[1].clone(),
        session_id: negotiated.session_id,
    };
    let mut request = f.request("lane-one", false);
    request.lane_id = 1;
    request.client_engine_generation = SECOND_PEER_GENERATION;
    let mut wrong_lane = request.clone();
    wrong_lane.lane_id = 0;
    let mut stale = request.clone();
    stale.client_engine_generation = PEER_GENERATION;
    for invalid in [wrong_lane.clone(), stale.clone()] {
        assert_eq!(
            f.call(invalid).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    assert_eq!(f.source.reads.load(Ordering::SeqCst), 0);
    let reply = f.call(request.clone()).await.unwrap();
    assert_eq!(
        (reply.lane_id, reply.engine_generation),
        (1, SECOND_HOME_GENERATION)
    );
    assert_eq!(reply.checksum, CHECKSUM.digest(b"contents"));
    assert_eq!(*lanes[1].windows.lock().unwrap(), [*b"cont", *b"ents"]);
    for invalid in [wrong_lane, stale] {
        assert_eq!(
            f.call(invalid).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    assert_eq!(f.call(request).await.unwrap(), reply);
    lanes[0].assert_dma_counts(0, 0);
    lanes[1].assert_dma_counts(0, 1);
}

#[tokio::test]
async fn uncertain_reverse_write_only_fences_the_selected_lane() {
    let (home, source, lanes, exports) = reverse_home(b"contents", 8, 2);
    let session_id = home
        .negotiate(PEER.into(), hello(2, 1))
        .await
        .unwrap()
        .into_inner()
        .session_id;
    let mut f = Fixture {
        home,
        source,
        peer_memory: lanes[1].clone(),
        session_id,
    };
    lanes[1].writes_in_flight.store(true, Ordering::SeqCst);
    let mut request = f.request("uncertain", false);
    request.lane_id = 1;
    request.client_engine_generation = SECOND_PEER_GENERATION;
    assert!(f.call(request.clone()).await.is_err());
    assert_eq!(exports.quarantined_lanes.lock().unwrap().as_slice(), &[1]);
    request.operation_id = "fenced".into();
    assert_eq!(f.call(request).await.unwrap_err().code(), Code::Unavailable);
    assert_eq!(
        f.home
            .negotiate(PEER.into(), hello(2, 1))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(lanes[1].connects.load(Ordering::SeqCst), 1);
    lanes[1].assert_dma_counts(0, 1);
    f.session_id = f
        .home
        .negotiate(PEER.into(), hello(2, 0))
        .await
        .unwrap()
        .into_inner()
        .session_id;
    let reply = f.call(f.request("healthy", false)).await.unwrap();
    assert_eq!(
        (reply.lane_id, reply.engine_generation),
        (0, HOME_GENERATION)
    );
    lanes[0].assert_dma_counts(0, 1);
}
#[tokio::test]
async fn pending_reverse_connect_allows_other_lanes_and_rechecks_fence() {
    let (home, source, lanes, exports) = reverse_home(b"contents", 8, 2);
    let healthy = home
        .negotiate(PEER.into(), hello(2, 0))
        .await
        .unwrap()
        .into_inner();
    let f = Fixture {
        home: home.clone(),
        source,
        peer_memory: lanes[0].clone(),
        session_id: healthy.session_id,
    };
    let (entered, connecting) = tokio::sync::oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    *lanes[1].pause_connect.lock().unwrap() = Some((entered, paused));
    let pending = tokio::spawn({
        let home = home.clone();
        async move { home.negotiate(PEER.into(), hello(2, 1)).await }
    });
    let wait = std::time::Duration::from_secs(3);
    tokio::time::timeout(wait, connecting)
        .await
        .unwrap()
        .unwrap();
    let reply = tokio::time::timeout(wait, f.call(f.request("lane-zero-while-connecting", false)))
        .await
        .expect("lane zero should complete while lane one is connecting")
        .unwrap();
    assert_eq!(reply.lane_id, 0);
    {
        let mut registry = home.transfers.registry.try_lock().unwrap();
        home.quarantine_lane(&mut registry, 1).unwrap();
    }
    resume.send(()).unwrap();
    assert_eq!(
        pending.await.unwrap().unwrap_err().code(),
        Code::Unavailable
    );
    assert_eq!(home.lock_registry().unwrap().sessions.len(), 1);
    assert_eq!(exports.quarantined_lanes.lock().unwrap().as_slice(), &[1]);
}

fn fabric_offer() -> OwnerNegotiateHixlRequest {
    OwnerNegotiateHixlRequest {
        transport: HixlTransport::Hccs as i32,
        memory_kind: HixlMemoryKind::FabricHost as i32,
        hccs_domain_id: Some(7),
        ..hello(1, 0)
    }
}

async fn fabric_fixture(data: &[u8]) -> (Fixture, Arc<MemoryExports>, u64) {
    let (home, source, lanes, exports) =
        reverse_home_with_transport(data, 2, 1, ReadTransport::HccsFabric);
    let home = home.with_snapshot_profile(true);
    let mut offer = fabric_offer();
    let ordinary = home
        .negotiate(PEER.into(), offer.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(!ordinary.snapshot_profile);
    offer.snapshot_profile = true;
    let profile = home
        .negotiate(PEER.into(), offer)
        .await
        .unwrap()
        .into_inner();
    assert!(profile.snapshot_profile);
    let fixture = Fixture {
        home,
        source,
        peer_memory: lanes[0].clone(),
        session_id: profile.session_id,
    };
    (fixture, exports, ordinary.session_id)
}

#[tokio::test]
async fn snapshot_profile_uses_direct_write_only_for_marked_negotiated_reads() {
    let (f, exports, ordinary_session) = fabric_fixture(b"abcde").await;
    let mut unnegotiated = f.request("no-profile", false);
    unnegotiated.session_id = ordinary_session;
    unnegotiated.snapshot_profile = true;
    assert!(f.call(unnegotiated).await.is_err());
    f.peer_memory.assert_dma_counts(0, 0);

    let mut request = f.request("profile", false);
    request.snapshot_profile = true;
    let reply = f.call(request.clone()).await.unwrap();
    assert_eq!(reply.count, 5);
    assert_eq!(reply.checksum, CHECKSUM.digest(b"abcde"));
    assert_eq!(f.call(request).await.unwrap(), reply);
    f.peer_memory.assert_export_write_counts(0, 1);
    assert_eq!(exports.active(), 0);

    let reply = f.call(f.request("ordinary", false)).await.unwrap();
    assert_eq!(reply.count, 5);
    f.peer_memory.assert_export_write_counts(0, 1);
    f.peer_memory.assert_dma_counts(0, 2);
}

#[tokio::test]
async fn snapshot_profile_is_not_advertised_on_roce() {
    let (home, _, _, _) = reverse_home(b"abcde", 2, 1);
    let mut offer = hello(1, 0);
    offer.snapshot_profile = true;
    let reply = home
        .with_snapshot_profile(true)
        .negotiate(PEER.into(), offer)
        .await
        .unwrap()
        .into_inner();
    assert!(!reply.snapshot_profile);
}

#[tokio::test]
async fn snapshot_profile_submits_and_checksums_only_the_initialized_prefix() {
    for (data, requested_slots, single, multi) in [
        (&b""[..], 2, 0, 0),
        (&b"abc"[..], 1, 1, 0),
        (&b"abc"[..], 2, 1, 0),
        (&b"abcde"[..], 2, 0, 1),
        (&b"abcdefgh"[..], 2, 0, 1),
    ] {
        let (f, exports, _) = fabric_fixture(data).await;
        *f.peer_memory.expected_write_lengths.lock().unwrap() =
            data.chunks(4).map(<[u8]>::len).collect();
        let mut request = f.request("profile-prefix", false);
        request.snapshot_profile = true;
        if requested_slots == 1 {
            request.length = 4;
            request.slots.truncate(1);
        }
        let reply = f.call(request.clone()).await.unwrap();
        assert_eq!(reply.count, data.len() as u64);
        assert_eq!(reply.checksum, CHECKSUM.digest(data));
        assert_eq!(f.call(request).await.unwrap(), reply);
        f.peer_memory.assert_export_write_counts(single, multi);
        f.peer_memory.assert_dma_counts(0, single + multi);
        assert_eq!(exports.active(), 0);
    }
}

#[tokio::test]
async fn snapshot_profile_quarantines_uncertain_dma_without_releasing_exports() {
    for (data, single, multi) in [(&b"abc"[..], 1, 0), (&b"abcde"[..], 0, 1)] {
        let (f, exports, _) = fabric_fixture(data).await;
        *f.peer_memory.expected_write_lengths.lock().unwrap() =
            data.chunks(4).map(<[u8]>::len).collect();
        f.peer_memory.writes_in_flight.store(true, Ordering::SeqCst);
        let mut request = f.request("profile-uncertain", false);
        request.snapshot_profile = true;
        assert!(f.call(request.clone()).await.is_err());
        assert!(f.call(request).await.is_err());
        f.peer_memory.assert_export_write_counts(single, multi);
        f.peer_memory.assert_dma_counts(0, 1);
        assert_eq!(exports.quarantines.load(Ordering::SeqCst), 1);
        assert_eq!(exports.releases.load(Ordering::SeqCst), 0);
        assert_eq!(exports.active(), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_batch_submits_home_write_once_and_replays_the_receipt() {
    use afs_protocol::node_data::OwnerPushBatchHixlRequest;

    let fixture = Fixture::new(b"abcde", WINDOW).await;
    fixture.source.tree.insert_directory("batch");
    fixture.source.tree.insert("batch/a", b"abcd".to_vec());
    fixture.source.tree.insert("batch/b", b"x".to_vec());
    fixture.source.tree.fail_open("batch/b");
    fixture.source.tree.insert("batch/c", b"e".to_vec());
    let read = fixture.request("batch-push", false);
    let request = OwnerPushBatchHixlRequest {
        session_id: read.session_id,
        operation_id: read.operation_id,
        access: read.access,
        lane_id: read.lane_id,
        client_engine_generation: read.client_engine_generation,
        timeout_ms: read.timeout_ms,
        slots: read.slots,
        parent_path: b"batch".to_vec(),
        anchor_name: b"a".to_vec(),
        max_file_bytes: 4,
        ..Default::default()
    };
    let mut invalid = request.clone();
    invalid.slots[1].address = invalid.slots[0].address;
    assert!(
        fixture
            .home
            .push_batch(PEER.to_owned(), invalid)
            .await
            .is_err()
    );
    let mut invalid = request.clone();
    invalid.lane_id = 1;
    assert!(
        fixture
            .home
            .push_batch(PEER.to_owned(), invalid)
            .await
            .is_err()
    );
    assert_eq!(fixture.peer_memory.writes.load(Ordering::SeqCst), 0);

    let call = || fixture.home.push_batch(PEER.to_owned(), request.clone());
    let reply = call().await.unwrap().into_inner();
    assert_eq!(reply.files.len(), 2);
    assert_eq!(reply.files[0].checksum, CHECKSUM.digest(b"abcd"));
    assert_eq!(reply.files[1].name, b"c");
    assert_eq!(reply.files[1].offset_in_slot, 1);
    assert_eq!(reply.files[1].checksum, CHECKSUM.digest(b"e"));
    assert_eq!(reply, call().await.unwrap().into_inner());
    assert_eq!(fixture.peer_memory.writes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.peer_memory.reads.load(Ordering::SeqCst), 0);
}
