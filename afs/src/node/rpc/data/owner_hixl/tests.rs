use super::test_support::{MemoryExports, MemorySource, memory_home};
use super::*;
use crate::node::rpc::hixl::HIXL_PROTOCOL_VERSION;
use afs_protocol::node_data::{HixlSlotChecksumAlgorithm, RootAccess};
use std::sync::atomic::Ordering;

fn patterned(length: usize, seed: u8) -> Vec<u8> {
    (0..length)
        .map(|index| (index % 251) as u8 ^ seed)
        .collect()
}

const SLOT: usize = 4096;

fn access(root: &str) -> RootAccess {
    RootAccess {
        root_id: root.to_owned(),
        root_epoch: 1,
        access_generation: 1,
        holder_node_id: "node-b".to_owned(),
        home_node_id: "node-a".to_owned(),
        session_id: "grant-session-b".to_owned(),
        fencing_token: "fence-a".to_owned(),
        home_session_id: "home-session-a".to_owned(),
    }
}

fn fixture(
    file_bytes: usize,
    slots: usize,
) -> (OwnerHixlService, Arc<MemoryExports>, Arc<MemorySource>) {
    memory_home(
        SLOT,
        slots,
        MemorySource::new(patterned(file_bytes, 0), 3000),
    )
}

fn negotiate_request(root: &str) -> OwnerNegotiateHixlRequest {
    OwnerNegotiateHixlRequest {
        access: Some(access(root)),
        client_engine_id: "127.0.0.1:7940".to_owned(),
        client_engine_generation: 3,
        protocol_version: HIXL_PROTOCOL_VERSION,
        memory_kind: afs_protocol::node_data::HixlMemoryKind::ClassicHost as i32,
        transport: afs_protocol::node_data::HixlTransport::Roce as i32,
        buffer_pool_count: 0,
        buffer_pool_size_mib: 0,
        hccs_domain_id: None,
        lane_count: 1,
        lane_id: 0,
        slot_checksum_algorithms: Vec::new(),
        reverse_reads: false,
        reverse_writes: false,
        snapshot_profile: false,
    }
}

fn session(service: &OwnerHixlService) -> u64 {
    service
        .negotiate_blocking("node-b", negotiate_request("root-a"))
        .unwrap()
        .session_id
}

fn negotiate_from_peer(
    service: &OwnerHixlService,
    peer: &str,
) -> Result<OwnerNegotiateHixlReply, Status> {
    let mut request = negotiate_request("root-a");
    request.access.as_mut().unwrap().holder_node_id = peer.to_owned();
    service.negotiate_blocking(peer, request)
}

#[test]
fn session32_home_limits_live_sessions_per_peer_and_keeps_global_limit() {
    let (service, exports, _) = fixture(SLOT, 128);
    let mut ids = Vec::new();
    for _ in 0..32 {
        let lease = negotiate_from_peer(&service, "node-b").unwrap();
        assert_eq!(lease.lanes[0].export_slots, 128);
        ids.push(lease.session_id);
    }
    assert_eq!(exports.active(), 0);
    assert_eq!(
        negotiate_from_peer(&service, "node-b").unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    for _ in 0..32 {
        negotiate_from_peer(&service, "node-c").unwrap();
    }
    assert_eq!(
        negotiate_from_peer(&service, "node-d").unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert!(
        service
            .close_blocking(
                "node-b",
                OwnerCloseHixlRequest {
                    session_id: ids[0],
                    home_session_id: "home-session-a".to_owned(),
                },
            )
            .unwrap()
            .drained
    );
    assert!(negotiate_from_peer(&service, "node-b").unwrap().session_id > ids[31]);
}

#[test]
fn negotiation_reports_the_full_export_pool() {
    use crate::config::MAX_OWNERFS_HIXL_SLOTS_PER_POOL;

    for slots in [256, MAX_OWNERFS_HIXL_SLOTS_PER_POOL] {
        let (service, _, _) = fixture(SLOT, slots);
        let reply = service
            .negotiate_blocking("node-b", negotiate_request("root-a"))
            .unwrap();
        assert_eq!(usize::try_from(reply.lanes[0].export_slots).unwrap(), slots);
    }
    let (service, _, _) = fixture(SLOT, MAX_OWNERFS_HIXL_SLOTS_PER_POOL + 1);
    let error = service
        .negotiate_blocking("node-b", negotiate_request("root-a"))
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
}

#[test]
fn negotiate_authorizes_the_presented_grant_and_reports_lanes() {
    let (service, _, _) = fixture(SLOT, 4);
    let reply = service
        .negotiate_blocking("node-b", negotiate_request("root-a"))
        .unwrap();
    assert_ne!(reply.session_id, 0);
    assert_eq!(reply.home_session_id, "home-session-a");
    assert_eq!(reply.lanes.len(), 1);
    assert_eq!(reply.lanes[0].export_slots, 4);
    assert_eq!(reply.lanes[0].window_bytes, SLOT as u64);

    let denied = service
        .negotiate_blocking("node-b", negotiate_request("root-x"))
        .unwrap_err();
    assert!(denied.message().contains("unknown root"));
    for version in [0, 2, 3] {
        let mut unknown = negotiate_request("root-a");
        unknown.protocol_version = version;
        let error = service.negotiate_blocking("node-b", unknown).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
    }
    let mut unspecified = negotiate_request("root-a");
    unspecified.memory_kind = 0;
    let error = service
        .negotiate_blocking("node-b", unspecified)
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let mut lanes = negotiate_request("root-a");
    lanes.lane_count = 2;
    assert!(service.negotiate_blocking("node-b", lanes).is_err());
}

#[test]
fn fabric_home_admits_only_authorized_v1_hccs_in_its_verified_domain() {
    use afs_protocol::node_data::{HixlMemoryKind, HixlTransport};
    use afs_transport::hixl::ReadTransport;

    let mut info = crate::node::rpc::hixl::test_support::engine("127.0.0.1:7930", 7, SLOT);
    info.transport = ReadTransport::HccsFabric;
    info.hccs_domain_id = Some(7);
    let exports = Arc::new(MemoryExports::with_info(info, 4));
    let service = OwnerHixlService::from_parts(
        exports.clone(),
        Arc::new(MemorySource::new(patterned(SLOT, 0), 3000)),
    );
    let mut request = negotiate_request("root-a");
    request.memory_kind = HixlMemoryKind::FabricHost as i32;
    request.transport = HixlTransport::Hccs as i32;
    request.hccs_domain_id = Some(7);

    for invalid in [
        OwnerNegotiateHixlRequest {
            memory_kind: HixlMemoryKind::ClassicHost as i32,
            buffer_pool_count: 4,
            buffer_pool_size_mib: 8,
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            memory_kind: 0,
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            memory_kind: i32::MAX,
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            transport: HixlTransport::Roce as i32,
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            buffer_pool_count: 4,
            buffer_pool_size_mib: 8,
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            hccs_domain_id: None,
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            hccs_domain_id: Some(8),
            ..request.clone()
        },
        OwnerNegotiateHixlRequest {
            client_engine_generation: 0,
            ..request.clone()
        },
    ] {
        let error = service.negotiate_blocking("node-b", invalid).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    let denied = OwnerNegotiateHixlRequest {
        access: Some(access("root-x")),
        ..request.clone()
    };
    let error = service.negotiate_blocking("node-b", denied).unwrap_err();
    assert!(error.message().contains("unknown root"));
    assert!(service.lock_registry().unwrap().sessions.is_empty());
    assert_eq!(exports.active(), 0);

    let (classic, _, _) = fixture(SLOT, 4);
    let error = classic
        .negotiate_blocking("node-b", request.clone())
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let reply = service.negotiate_blocking("node-b", request).unwrap();
    assert_eq!(reply.protocol_version, 1);
    assert_eq!(reply.memory_kind, HixlMemoryKind::FabricHost as i32);
    assert_eq!(reply.transport, HixlTransport::Hccs as i32);
    assert_eq!(reply.buffer_pool_count, 0);
    assert_eq!(reply.buffer_pool_size_mib, 0);
    assert_eq!(reply.hccs_domain_id, Some(7));
    assert_eq!(reply.lanes[0].engine_generation, 7);
}

#[test]
fn a_late_close_cannot_close_a_reused_session_id() {
    let (previous, _, _) = fixture(SLOT, 2);
    let previous_id = session(&previous);
    let (home, exports, _) = fixture(SLOT, 2);
    let mut negotiation = negotiate_request("root-a");
    negotiation.access.as_mut().unwrap().home_session_id = "new-home".to_owned();
    let current = home.negotiate_blocking("node-b", negotiation).unwrap();
    assert_eq!(current.session_id, previous_id);

    for old_generation in ["home-session-a", ""] {
        assert!(
            home.close_blocking(
                "node-b",
                OwnerCloseHixlRequest {
                    session_id: previous_id,
                    home_session_id: old_generation.to_owned(),
                }
            )
            .is_err()
        );
    }
    assert_eq!(exports.quarantines.load(Ordering::SeqCst), 0);
    assert!(!home.lock_registry().unwrap().sessions[&previous_id].closed);
    assert!(
        home.close_blocking(
            "node-b",
            OwnerCloseHixlRequest {
                session_id: current.session_id,
                home_session_id: current.home_session_id,
            }
        )
        .unwrap()
        .drained
    );
}

#[test]
fn negotiation_picks_crc32c_slot_checksums_when_the_reader_offers_them() {
    let (service, _, _) = fixture(SLOT, 4);
    let mut offered = negotiate_request("root-a");
    offered.slot_checksum_algorithms = vec![
        HixlSlotChecksumAlgorithm::Crc32c as i32,
        HixlSlotChecksumAlgorithm::Blake3 as i32,
    ];
    let reply = service.negotiate_blocking("node-b", offered).unwrap();
    assert_eq!(
        reply.slot_checksum_algorithm,
        HixlSlotChecksumAlgorithm::Crc32c as i32
    );

    // A reader that offers nothing keeps BLAKE3.
    let reply = service
        .negotiate_blocking("node-b", negotiate_request("root-a"))
        .unwrap();
    assert_eq!(
        reply.slot_checksum_algorithm,
        HixlSlotChecksumAlgorithm::Blake3 as i32
    );
}

#[test]
fn slot_checksum_negotiation_falls_back_to_blake3() {
    use afs_protocol::node_data::HixlSlotChecksumAlgorithm;
    assert_eq!(
        SlotChecksum::negotiate(&[HixlSlotChecksumAlgorithm::Blake3 as i32]),
        SlotChecksum::Blake3
    );
    assert_eq!(SlotChecksum::negotiate(&[]), SlotChecksum::Blake3);
    assert_eq!(
        SlotChecksum::from_reply(HixlSlotChecksumAlgorithm::Blake3 as i32),
        Some(SlotChecksum::Blake3)
    );
    assert_eq!(
        SlotChecksum::from_reply(HixlSlotChecksumAlgorithm::Unspecified as i32),
        None
    );
    assert_eq!(
        SlotChecksum::from_reply(2),
        None,
        "only BLAKE3 and plain CRC32C are slot algorithms"
    );
    assert_eq!(
        SlotChecksum::Crc32c.digest(b"abc").len(),
        SlotChecksum::Crc32c.len()
    );
    assert_eq!(
        SlotChecksum::Blake3.digest(b"abc").len(),
        SlotChecksum::Blake3.len()
    );
}

#[test]
fn drained_sessions_leave_room_for_new_clients_but_live_sessions_remain_bounded() {
    let (service, _, _) = fixture(SLOT, 1);
    let mut previous = 0;
    for _ in 0..3 * MAX_OWNER_HIXL_SESSIONS {
        let id = session(&service);
        assert!(id > previous);
        previous = id;
        assert!(
            service
                .close_blocking(
                    "node-b",
                    OwnerCloseHixlRequest {
                        session_id: id,
                        home_session_id: "home-session-a".to_owned()
                    }
                )
                .unwrap()
                .drained
        );
    }
    assert!(service.lock_registry().unwrap().sessions.len() <= 2 * MAX_OWNER_HIXL_SESSIONS);
    for peer in ["node-b", "node-c"] {
        for _ in 0..(MAX_OWNER_HIXL_SESSIONS / 2) {
            negotiate_from_peer(&service, peer).unwrap();
        }
    }
    assert_eq!(
        service
            .negotiate_blocking("node-d", negotiate_request("root-a"))
            .unwrap_err()
            .code(),
        tonic::Code::ResourceExhausted
    );
}
