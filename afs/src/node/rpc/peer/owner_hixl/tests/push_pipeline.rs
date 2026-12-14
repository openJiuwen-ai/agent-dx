use super::*;
use afs_protocol::node_data::{
    HixlMemoryKind, HixlTransport, OwnerNegotiateHixlRequest, OwnerReverseHixlReply,
    OwnerReverseHixlRequest,
};
use prost::Message;

// Keep the production Reader RPC, negotiated slot guards and validation. The
// loopback inline Home writes into the published Reader slots before replying.
pub(super) struct PushProbe {
    exports: Arc<MemoryExports>,
    native: Arc<MemoryReader>,
    offer_profile: bool,
    acknowledge_profile: bool,
    source: Arc<MemorySource>,
    requests: StdMutex<Vec<(u64, usize)>>,
    next_pause: StdMutex<Option<OpenReplyPause>>,
}

impl PushProbe {
    pub(super) async fn respond(
        &self,
        request: axum::http::Request<tonic::body::Body>,
    ) -> axum::http::Response<tonic::body::Body> {
        let negotiate = request.uri().path().ends_with("/NegotiateHixl");
        let wire = axum::body::to_bytes(axum::body::Body::new(request.into_body()), 4096)
            .await
            .unwrap();
        assert_eq!(wire[0], 0, "uncompressed unary gRPC frame");
        assert_eq!(
            u32::from_be_bytes(wire[1..5].try_into().unwrap()) as usize,
            wire.len() - 5
        );
        if negotiate {
            let hello = OwnerNegotiateHixlRequest::decode(&wire[5..]).unwrap();
            assert!(hello.reverse_reads);
            assert_eq!(hello.snapshot_profile, self.offer_profile);
            assert_eq!(hello.protocol_version, 1);
            assert_eq!(hello.transport, HixlTransport::Hccs as i32);
            assert_eq!(hello.memory_kind, HixlMemoryKind::FabricHost as i32);
            assert_eq!(hello.hccs_domain_id, Some(7));
            assert!(
                hello
                    .slot_checksum_algorithms
                    .contains(&(SlotChecksum::Crc32c.wire() as i32))
            );
            return grpc_reply(OwnerNegotiateHixlReply {
                session_id: 1,
                home_session_id: hello.access.unwrap().home_session_id,
                protocol_version: hello.protocol_version,
                transport: hello.transport,
                memory_kind: hello.memory_kind,
                hccs_domain_id: hello.hccs_domain_id,
                slot_checksum_algorithm: SlotChecksum::Crc32c.wire() as i32,
                lanes: vec![HixlLane {
                    lane_id: 0,
                    engine_id: HOME_ENGINE.to_owned(),
                    engine_generation: 7,
                    window_bytes: SLOT as u64,
                    export_slots: 16,
                }],
                reverse_reads: true,
                snapshot_profile: self.acknowledge_profile,
                ..Default::default()
            });
        }
        let request = OwnerReverseHixlRequest::decode(&wire[5..]).unwrap();
        assert!(!request.file_write);
        assert_eq!(request.snapshot_profile, self.acknowledge_profile);
        assert_eq!(request.session_id, 1);
        let offset = usize::try_from(request.offset).unwrap();
        let length = usize::try_from(request.length).unwrap();
        let bytes = {
            let data = self.source.data.lock().unwrap();
            let begin = offset.min(data.len());
            data[begin..offset.saturating_add(length).min(data.len())].to_vec()
        };
        self.requests.lock().unwrap().push((request.offset, length));
        let pause = self.next_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause.resume.await.unwrap();
        }
        let mut left = bytes.as_slice();
        for slot in request.slots {
            let count = left.len().min(usize::try_from(slot.length).unwrap());
            self.exports.write(slot.address, &left[..count]);
            left = &left[count..];
        }
        assert!(left.is_empty());
        grpc_reply(OwnerReverseHixlReply {
            operation_id: request.operation_id,
            engine_generation: 7,
            lane_id: request.lane_id,
            count: bytes.len() as u64,
            checksum: SlotChecksum::Crc32c.digest(&bytes),
        })
    }
}

pub(super) fn grpc_reply(message: impl Message) -> axum::http::Response<tonic::body::Body> {
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.encoded_len()).unwrap().to_be_bytes());
    message.encode(&mut frame).unwrap();
    axum::http::Response::builder()
        .header("content-type", "application/grpc")
        .header("grpc-status", "0")
        .body(tonic::body::Body::new(axum::body::Body::from(frame)))
        .unwrap()
}

fn client(fixture: &Fixture, acknowledge_profile: bool) -> (Arc<OwnerPeerClient>, Arc<PushProbe>) {
    push_client(fixture, true, acknowledge_profile)
}

fn push_client(
    fixture: &Fixture,
    offer_profile: bool,
    acknowledge_profile: bool,
) -> (Arc<OwnerPeerClient>, Arc<PushProbe>) {
    // Use a loopback Home acknowledgement; the Reader negotiates and validates it
    // through the production RPC instead of seeding a session or forcing flags.
    let policy = fixture.reader.policy;
    let mut info = engine("127.0.0.1:7940", 3, SLOT);
    info.transport = afs_transport::hixl::ReadTransport::HccsFabric;
    info.hccs_domain_id = Some(7);
    let native = memory_reader(fixture.exports.clone(), info, HOME_ENGINE);
    let mut reader = OwnerHixlReader::from_runtime(
        Arc::new(MemoryRuntime(native.clone())),
        "node-b".to_owned(),
        policy,
        Duration::from_secs(5),
    )
    .unwrap()
    .with_reverse_policy(true, false)
    .with_snapshot_profile(offer_profile);
    let exports = Arc::new(MemoryExports::new(SLOT, 16));
    reader.reverse_exports = Some(exports.clone());
    let probe = Arc::new(PushProbe {
        exports,
        native,
        offer_profile,
        acknowledge_profile,
        source: fixture.source.clone(),
        requests: StdMutex::default(),
        next_pause: StdMutex::default(),
    });
    *fixture.push_probe.lock().unwrap() = Some(probe.clone());
    let client = owner_files_client_from_channel_with_runtime_and_metrics(
        fixture.channel.clone(),
        tokio::runtime::Handle::current(),
        None,
    )
    .with_data_transport(policy.mode, None, Duration::from_secs(5))
    .with_hixl(Arc::new(reader), "node-a".to_owned());
    (Arc::new(client), probe)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_and_prefetch_use_basic_home_push_without_a_negotiated_profile() {
    for offer_profile in [false, true] {
        let mut policy = policy(DataMode::Hixl);
        policy.max_inflight = 2;
        let fixture = fixture(policy, true).await;
        let (client, probe) = push_client(&fixture, offer_profile, false);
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
            .wait_until("basic Home push filled both windows", |_| {
                probe.requests.lock().unwrap().len() == 2 && probe.exports.active() == 0
            })
            .await;
        let next = probe.requests.lock().unwrap()[1].0;
        tokio::task::spawn_blocking(move || {
            let begin = usize::try_from(next).unwrap();
            assert_eq!(
                read(&client, &file, next, 100).unwrap(),
                content()[begin..begin + 100]
            );
        })
        .await
        .unwrap();
        assert_eq!(probe.native.batches.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.grpc_reads(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hot_slice_starts_one_negotiated_profile_prefetch() {
    let mut policy = policy(DataMode::Hixl);
    policy.max_inflight = 2;
    let fixture = fixture(policy, true).await;
    let (client, probe) = client(&fixture, true);
    let (entered, arrived) = oneshot::channel();
    let (resume, wait) = oneshot::channel();
    let file = tokio::task::spawn_blocking({
        let client = client.clone();
        let probe = probe.clone();
        move || {
            let file = open(&client, libc::O_RDONLY);
            assert_initial_window(&client, &file);
            *probe.next_pause.lock().unwrap() = Some(OpenReplyPause {
                entered,
                resume: wait,
            });
            // Replay cached slices: exactly one slot of sequential progress is
            // insufficient, even though the next window could be prefetched.
            for cursor in (0..=SLOT).step_by(SLOT / 4) {
                assert_hot(&client, &file, cursor);
            }
            let session = client.hixl_read_session().unwrap();
            let entry = session.opens().get(&file.handle).cloned().unwrap();
            assert!(entry.state.lock().unwrap().pending.is_none());
            assert_hot(&client, &file, SLOT + SLOT / 4);
            file
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), arrived)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        *probe.requests.lock().unwrap(),
        [(0, 2 * SLOT), ((2 * SLOT) as u64, 4 * SLOT)]
    );
    assert_eq!(probe.exports.active(), 4);
    resume.send(()).unwrap();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            read(&client, &file, (2 * SLOT) as u64 + 100, SLOT - 100).unwrap(),
            content()[2 * SLOT + 100..3 * SLOT]
        );
        client.hixl_read_session().unwrap().released(&file.handle);
    })
    .await
    .unwrap();
    assert_eq!(
        *probe.requests.lock().unwrap(),
        [(0, 2 * SLOT), ((2 * SLOT) as u64, 4 * SLOT)]
    );
    assert_eq!(probe.exports.active(), 0);
    assert_eq!(probe.native.batches.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.grpc_reads(), 0);
}

fn assert_initial_window(client: &OwnerPeerClient, file: &RemoteFile) {
    assert_eq!(
        read(client, file, 0, 2 * SLOT).unwrap(),
        content()[..2 * SLOT]
    );
}

fn replay_beyond_one_slot(client: &OwnerPeerClient, file: &RemoteFile) {
    for cursor in (0..=SLOT + SLOT / 4).step_by(SLOT / 4) {
        assert_hot(client, file, cursor);
    }
}

fn assert_hot(client: &OwnerPeerClient, file: &RemoteFile, offset: usize) {
    assert_eq!(
        client
            .try_hixl_reply(&grant(), file, offset as u64, SLOT / 4)
            .unwrap()
            .as_ref(),
        &content()[offset..offset + SLOT / 4]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn profile_prefetch_skips_short_random_and_over_budget_reads() {
    for (file_size, host_budget, offset, read_size, inflight) in [
        (2 * SLOT, 1024 * 1024, 0, 2 * SLOT, 2),
        (FILE_BYTES, 2 * SLOT, 0, 2 * SLOT, 2),
        (FILE_BYTES, 1024 * 1024, 2 * SLOT, 100, 2),
        (FILE_BYTES, 1024 * 1024, 0, 2 * SLOT, 1),
    ] {
        let mut policy = policy(DataMode::Hixl);
        policy.host_budget_bytes = host_budget as u64;
        policy.max_inflight = inflight;
        let fixture = fixture(policy, true).await;
        fixture.source.data.lock().unwrap().truncate(file_size);
        let (client, probe) = client(&fixture, true);
        tokio::task::spawn_blocking(move || {
            let file = open(&client, libc::O_RDONLY);
            let session = client.hixl_read_session().unwrap();
            assert_eq!(
                read(&client, &file, offset as u64, read_size).unwrap(),
                content()[offset..offset + read_size]
            );
            if offset == 0 {
                replay_beyond_one_slot(&client, &file);
            }
            let entry = session.opens().get(&file.handle).cloned().unwrap();
            assert!(entry.state.lock().unwrap().pending.is_none());
        })
        .await
        .unwrap();
        assert_eq!(
            *probe.requests.lock().unwrap(),
            [(offset as u64, read_size)]
        );
        assert_eq!(probe.exports.active(), 0);
        assert_eq!(probe.native.batches.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalidation_discards_completed_profile_prefetch_and_reads_the_new_epoch() {
    let mut policy = policy(DataMode::Hixl);
    policy.max_inflight = 2;
    let fixture = fixture(policy, true).await;
    let (client, probe) = client(&fixture, true);
    let file = tokio::task::spawn_blocking({
        let client = client.clone();
        move || {
            let file = open(&client, libc::O_RDONLY);
            assert_initial_window(&client, &file);
            replay_beyond_one_slot(&client, &file);
            file
        }
    })
    .await
    .unwrap();
    fixture
        .wait_until("profile prefetch completed and returned its slots", |_| {
            probe.requests.lock().unwrap().len() == 2 && probe.exports.active() == 0
        })
        .await;
    fixture.source.data.lock().unwrap()[2 * SLOT..2 * SLOT + 100].fill(0xA7);
    client
        .hixl_read_session()
        .unwrap()
        .invalidate(&file.identity.0);
    tokio::task::spawn_blocking(move || {
        assert!(
            client
                .try_hixl_reply(&grant(), &file, (SLOT / 2) as u64, 100)
                .is_none()
        );
        assert_eq!(
            read(&client, &file, (2 * SLOT) as u64, 100).unwrap(),
            vec![0xA7; 100]
        );
    })
    .await
    .unwrap();
    assert_eq!(
        *probe.requests.lock().unwrap(),
        [
            (0, 2 * SLOT),
            ((2 * SLOT) as u64, 4 * SLOT),
            ((2 * SLOT) as u64, 100)
        ]
    );
    assert_eq!(probe.native.batches.load(Ordering::SeqCst), 0);
    assert_eq!(probe.exports.active(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_profile_prefetch_is_eof_without_another_transfer() {
    let mut policy = policy(DataMode::Hixl);
    policy.max_inflight = 2;
    let fixture = fixture(policy, true).await;
    let (client, probe) = client(&fixture, true);
    let source = fixture.source.clone();
    tokio::task::spawn_blocking(move || {
        let file = open(&client, libc::O_RDONLY);
        assert_initial_window(&client, &file);
        // Shrink Home behind the open; only the actual short WRITE is EOF.
        source.data.lock().unwrap().truncate(2 * SLOT + 100);
        replay_beyond_one_slot(&client, &file);
        assert_eq!(
            read(&client, &file, (2 * SLOT) as u64, SLOT).unwrap(),
            content()[2 * SLOT..2 * SLOT + 100]
        );
        assert!(
            read(&client, &file, (2 * SLOT) as u64 + 100, SLOT)
                .unwrap()
                .is_empty()
        );
    })
    .await
    .unwrap();
    assert_eq!(
        *probe.requests.lock().unwrap(),
        [(0, 2 * SLOT), ((2 * SLOT) as u64, 4 * SLOT)]
    );
    assert_eq!(probe.exports.active(), 0);
    assert_eq!(probe.native.batches.load(Ordering::SeqCst), 0);
}
