//! One disposable export per probe. No file handle, file operation or payload accounting.

use super::*;
use afs_protocol::node_data::OwnerProbeHixlRequest;

pub(crate) const PROBE_BYTES: usize = 4096;

/// Both endpoints derive the challenge independently, including the direction.
pub(crate) fn probe_payload(request: &OwnerProbeHixlRequest) -> Vec<u8> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"afs-owner-hixl-probe-v1");
    hasher.update(&request.session_id.to_le_bytes());
    hasher.update(&request.lane_id.to_le_bytes());
    hasher.update(&[u8::from(request.write)]);
    hasher.update(request.read_id.as_bytes());
    let mut bytes = vec![0; PROBE_BYTES];
    hasher.finalize_xof().fill(&mut bytes);
    bytes
}

impl OwnerHixlService {
    pub(in crate::node::rpc::data) async fn probe(
        &self,
        peer: String,
        request: OwnerProbeHixlRequest,
    ) -> Result<Response<OwnerPrepareReadHixlReply>, Status> {
        let service = self.clone();
        tokio::task::spawn_blocking(move || service.probe_blocking(&peer, request))
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .map(Response::new)
    }

    fn probe_blocking(
        &self,
        peer: &str,
        mut request: OwnerProbeHixlRequest,
    ) -> Result<OwnerPrepareReadHixlReply, Status> {
        self.check_peer(peer)?;
        if request.session_id == 0
            || request.read_id.is_empty()
            || request.read_id.len() > MAX_OWNER_HIXL_READ_ID_BYTES
        {
            return Err(prepare_replay_mismatch());
        }
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        self.source
            .authorize_transport(peer, &access)
            .map_err(error_to_status)?;
        if let Some(finish) = request.finish.take() {
            return self.finish_probe(peer, request, finish);
        }
        let lane = usize::try_from(request.lane_id).map_err(|_| prepare_replay_mismatch())?;
        let (checksum, _preparing) = {
            let mut registry = self.prepare_registry(
                peer,
                request.session_id,
                Some((&access.home_session_id, None)),
            )?;
            registry.ensure_lane_unfenced(lane)?;
            let session = registry.admitting_session(request.session_id, peer)?;
            session.prepare_slot_bytes(lane, PROBE_BYTES as u64)?;
            if session.reads.contains_key(&request.read_id) {
                return Err(prepare_replay_mismatch());
            }
            let checksum = session.checksum;
            self.check_prepare_capacity(&registry, lane, 1, "HIXL probe requires one export")?;
            let guard =
                self.track_read_prepare(&mut registry, peer, request.session_id, &request.read_id)?;
            (checksum, guard)
        };
        let rollback_failed = Cell::new(false);
        let result = self.export_probe(peer, request, lane, checksum, &rollback_failed);
        if rollback_failed.get() {
            let mut registry = self.lock_registry()?;
            self.quarantine_lane(&mut registry, lane)?;
        }
        result
    }

    fn export_probe(
        &self,
        peer: &str,
        request: OwnerProbeHixlRequest,
        lane: usize,
        checksum: SlotChecksum,
        rollback_failed: &Cell<bool>,
    ) -> Result<OwnerPrepareReadHixlReply, Status> {
        let mut export = self
            .reserve_exports(lane, std::iter::once(PROBE_BYTES), rollback_failed)?
            .pop()
            .ok_or_else(|| Status::internal("missing HIXL probe export"))?;
        let expected = probe_payload(&request);
        let bytes = export.as_mut_slice();
        if request.write {
            bytes.fill(0);
        } else {
            bytes.copy_from_slice(&expected);
        }
        let local_address = bytes.as_mut_ptr().expose_provenance();
        let mut registry = self.prepare_registry(peer, request.session_id, None)?;
        registry.ensure_lane_unfenced(lane)?;
        let session = registry.admitting_session(request.session_id, peer)?;
        session.check_preparing_read(&request.read_id)?;
        if session.reads.contains_key(&request.read_id) {
            return Err(prepare_replay_mismatch());
        }
        // Concurrent preparations can both pass admission before reserving.
        // Serialize publication under the registry lock, including other IDs.
        if session
            .reads
            .values()
            .any(|record| matches!(&record.admitted, Admitted::Probe { .. }))
        {
            return Err(exhausted("HIXL session already has a probe export"));
        }
        let engine = session
            .lanes
            .get(lane)
            .ok_or_else(prepare_replay_mismatch)?;
        let reply = OwnerPrepareReadHixlReply {
            session_id: request.session_id,
            read_id: request.read_id.clone(),
            lane_id: request.lane_id,
            engine_id: engine.engine_id.clone(),
            engine_generation: engine.generation,
            read: PROBE_BYTES as u64,
            eof: false,
            slots: vec![export_descriptor(
                &export,
                PROBE_BYTES,
                checksum.digest(&expected),
            )],
        };
        export.disarm();
        session.last_used = Instant::now();
        session.reads.insert(
            request.read_id.clone(),
            ReadRecord {
                admitted: Admitted::Probe {
                    request,
                    reply: reply.clone(),
                    local_address,
                },
                lane_id: lane,
                native_outcome_unknown: false,
            },
        );
        Ok(reply)
    }

    fn finish_probe(
        &self,
        peer: &str,
        request: OwnerProbeHixlRequest,
        finish: OwnerReleaseHixlReadRequest,
    ) -> Result<OwnerPrepareReadHixlReply, Status> {
        let outcome = release_outcome(&finish)?;
        let mut registry = self.lock_registry()?;
        registry.expire_sessions();
        self.quarantine_pending(&mut registry, false)?;
        let lane = usize::try_from(request.lane_id).map_err(|_| prepare_replay_mismatch())?;
        registry.ensure_lane_unfenced(lane)?;
        let session = registry.admitting_session(finish.session_id, peer)?;
        if finish.session_id != request.session_id || finish.read_id != request.read_id {
            return Err(prepare_replay_mismatch());
        }
        let record = session
            .reads
            .get(&finish.read_id)
            .ok_or_else(prepare_replay_mismatch)?;
        let Admitted::Probe {
            request: admitted,
            reply,
            local_address,
        } = &record.admitted
        else {
            return Err(prepare_replay_mismatch());
        };
        if admitted != &request
            || finish.engine_generation != reply.engine_generation
            || record.native_outcome_unknown
        {
            return Err(prepare_replay_mismatch());
        }
        let validated = if outcome != HixlReleaseOutcome::Completed {
            false
        } else if request.write {
            // SAFETY: the trusted peer confirmed terminal DMA for this exact generation.
            // The registry lock pins this initialized export until release below.
            let actual = unsafe {
                std::slice::from_raw_parts(
                    std::ptr::with_exposed_provenance::<u8>(*local_address),
                    PROBE_BYTES,
                )
            };
            actual == probe_payload(&request)
        } else {
            finish.content_validated
        };
        let released = self.release_locked(&mut registry, peer, &finish, outcome)?;
        if !released.consumed || !validated {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "HIXL probe not verified",
            ));
        }
        Ok(OwnerPrepareReadHixlReply::default())
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{MemoryExports, MemorySource, memory_home};
    use super::*;
    use crate::node::rpc::hixl::HIXL_PROTOCOL_VERSION;
    use afs_protocol::node_data::{HixlMemoryKind, HixlTransport, RootAccess};

    fn fixture(
        write: bool,
    ) -> (
        OwnerHixlService,
        Arc<MemoryExports>,
        Arc<MemorySource>,
        OwnerProbeHixlRequest,
    ) {
        let (service, exports, source) = memory_home(PROBE_BYTES, 1, MemorySource::new(vec![7], 1));
        let service = service.with_trusted_peers(&["node-b".into()]);
        let access = Some(RootAccess {
            root_id: "root-a".into(),
            root_epoch: 1,
            access_generation: 1,
            holder_node_id: "node-b".into(),
            home_node_id: "node-a".into(),
            session_id: "grant-session-b".into(),
            fencing_token: "fence-a".into(),
            home_session_id: "home-session-a".into(),
        });
        let session = service
            .negotiate_blocking(
                "node-b",
                OwnerNegotiateHixlRequest {
                    access: access.clone(),
                    client_engine_id: "127.0.0.1:7940".into(),
                    client_engine_generation: 3,
                    protocol_version: HIXL_PROTOCOL_VERSION,
                    memory_kind: HixlMemoryKind::ClassicHost as i32,
                    transport: HixlTransport::Roce as i32,
                    lane_count: 1,
                    ..Default::default()
                },
            )
            .unwrap();
        let request = OwnerProbeHixlRequest {
            session_id: session.session_id,
            read_id: "probe-1".into(),
            access,
            write,
            ..Default::default()
        };
        (service, exports, source, request)
    }

    fn finish(request: &mut OwnerProbeHixlRequest, reply: &OwnerPrepareReadHixlReply) {
        request.finish = Some(OwnerReleaseHixlReadRequest {
            session_id: reply.session_id,
            read_id: reply.read_id.clone(),
            engine_generation: reply.engine_generation,
            outcome: HixlReleaseOutcome::Completed as i32,
            content_validated: !request.write,
        });
    }

    #[test]
    fn probe_uses_only_session_memory_and_requires_matching_finish() {
        for write in [false, true] {
            let (service, exports, source, mut request) = fixture(write);
            assert!(service.probe_blocking("foreign", request.clone()).is_err());
            let mut stale = request.clone();
            stale.access.as_mut().unwrap().home_session_id.clear();
            assert!(service.probe_blocking("node-b", stale).is_err());
            let reply = service.probe_blocking("node-b", request.clone()).unwrap();
            let address = reply.slots[0].address;
            let expected = probe_payload(&request);
            if write {
                assert_eq!(
                    exports.read(address, PROBE_BYTES).unwrap(),
                    vec![0; PROBE_BYTES]
                );
                exports.write(address, &expected);
            } else {
                assert_eq!(exports.read(address, PROBE_BYTES).unwrap(), expected);
            }
            finish(&mut request, &reply);
            request.write = !write;
            assert!(service.probe_blocking("node-b", request.clone()).is_err());
            assert_eq!(exports.active(), 1);
            request.write = write;
            service.probe_blocking("node-b", request).unwrap();
            assert_eq!(exports.active(), 0);
            assert_eq!(source.reads.load(Ordering::SeqCst), 0);
            assert_eq!(*source.data.lock().unwrap(), vec![7]);
        }
    }

    #[test]
    fn lost_prepare_can_be_cancelled_before_or_after_publication() {
        for published in [false, true] {
            let (service, exports, _, request) = fixture(false);
            let generation =
                service.lock_registry().unwrap().sessions[&request.session_id].lanes[0].generation;
            if published {
                service.probe_blocking("node-b", request.clone()).unwrap();
            }
            let cancel = OwnerReleaseHixlReadRequest {
                session_id: request.session_id,
                read_id: request.read_id.clone(),
                engine_generation: generation,
                outcome: HixlReleaseOutcome::NotSubmitted as i32,
                content_validated: false,
            };
            assert!(service.release_blocking("node-b", cancel).unwrap().consumed);
            assert!(service.probe_blocking("node-b", request).is_err());
            assert_eq!(exports.active(), 0);
        }
    }

    #[test]
    fn missing_write_fails_verification_but_unknown_dma_stays_pinned() {
        for unknown in [false, true] {
            let (service, exports, _, mut request) = fixture(true);
            let reply = service.probe_blocking("node-b", request.clone()).unwrap();
            finish(&mut request, &reply);
            if unknown {
                request.finish.as_mut().unwrap().outcome = HixlReleaseOutcome::Unknown as i32;
            }
            assert!(service.probe_blocking("node-b", request.clone()).is_err());
            assert_eq!(exports.active(), usize::from(unknown));
            if unknown {
                finish(&mut request, &reply);
                assert!(service.probe_blocking("node-b", request).is_err());
                assert_eq!(exports.active(), 1);
                assert_eq!(exports.quarantines.load(Ordering::SeqCst), 1);
            }
        }
    }
}
