//! Authenticated Home-initiated I/O. Only terminal native results can become file receipts.
use super::*;
use crate::node::data_plane::checksum::checksum;
use crate::node::data_plane::hixl::TransferLane;
use crate::node::storage::MAX_TRANSFER_BYTES;
use crate::node::vfs::types::WriteOptions;
use afs_protocol::node_data::{OwnerReverseHixlReply, OwnerReverseHixlRequest};
use afs_transport::hixl::{MAX_BATCH_WINDOWS, TransferRole};
use prost::Message;

pub(super) struct ReversePeer {
    pub(super) lane: usize,
    pub(super) engine: String,
    pub(super) generation: u64,
    pub(super) home: EngineInfo,
    pub(super) snapshot_profile: bool,
    pub(super) buffered_write: bool,
    pub(super) native: Arc<dyn TransferLane>,
}

/// Never evict a receipt from a live session: a late RPC must not repeat DMA or a file write.
pub(super) struct ReverseReceipt {
    fingerprint: blake3::Hash,
    result: Option<Result<OwnerReverseHixlReply, Status>>,
}

impl ReverseReceipt {
    pub(super) fn pending(&self) -> bool {
        self.result.is_none()
    }
}

pub(super) const MAX_RECEIPTS: usize = 4096;

/// Cluster node IDs are derived from the accepted socket's IPv4 address after
/// certificate verification, never from the reverse request or its headers.
pub(in crate::node::rpc::data) fn validate_reverse_endpoint(
    endpoint: &str,
    verified_peer: Option<&str>,
) -> Result<(), Status> {
    let addr = endpoint
        .parse::<std::net::SocketAddr>()
        .map_err(|_| Status::invalid_argument("reverse HIXL requires a literal peer endpoint"))?;
    if let std::net::IpAddr::V4(ip) = addr.ip().to_canonical()
        && addr.port() != 0
        && verified_peer.is_some_and(|id| afs_transport::grpc::node_id_for_ipv4(ip) == id)
    {
        return Ok(());
    }
    Err(Status::permission_denied(
        "reverse HIXL endpoint must belong to the TLS peer",
    ))
}

impl OwnerHixlService {
    pub(super) fn reverse_peer(
        &self,
        request: &OwnerNegotiateHixlRequest,
        lanes: &[EngineInfo],
    ) -> Result<Option<Arc<ReversePeer>>, Status> {
        if self.reverse_reads != request.reverse_reads {
            return Err(super::super::hixl::unsupported_status(
                "OwnerFs HIXL directions differ",
            ));
        }
        if !request.reverse_reads && !request.reverse_writes {
            if request.lane_id != 0 {
                return Err(invalid("forward HIXL negotiation does not select a lane"));
            }
            return Ok(None);
        }
        let lane =
            usize::try_from(request.lane_id).map_err(|_| invalid("reverse lane overflow"))?;
        let home = lanes
            .get(lane)
            .ok_or_else(|| invalid("reverse HIXL lane is not negotiated"))?;
        let runtime = self.reverse_native.as_ref().ok_or_else(unavailable)?;
        if runtime.infos().get(lane) != Some(home) {
            return Err(unavailable());
        }
        let native = runtime.lane(lane).ok_or_else(unavailable)?;
        Ok(Some(Arc::new(ReversePeer {
            lane,
            engine: request.client_engine_id.clone(),
            generation: request.client_engine_generation,
            home: home.clone(),
            snapshot_profile: self.snapshot_profile
                && request.snapshot_profile
                && self.reverse_reads
                && home.transport.is_fabric_mem()
                && self.provider.export_slots(lane) != 0
                && SlotChecksum::negotiate(&request.slot_checksum_algorithms)
                    == SlotChecksum::Crc32c,
            buffered_write: request.reverse_writes && self.reverse_writes && self.buffered_writes,
            native,
        })))
    }

    pub(super) fn connect_reverse_peer(&self, peer: &ReversePeer) -> Result<(), Status> {
        let started = Instant::now();
        let result = peer
            .native
            .connect(&peer.engine, started + OWNER_HIXL_EXPORT_DEADLINE);
        self.observe(Operation::Connect, started, result.is_ok());
        result.map_err(runtime_status)
    }

    pub(in crate::node::rpc) async fn reverse_io(
        &self,
        peer: String,
        request: OwnerReverseHixlRequest,
    ) -> Result<Response<OwnerReverseHixlReply>, Status> {
        let started = Instant::now();
        let service = self.clone();
        let reply = self
            .spawn_phase(Operation::Prepare, move || {
                service.reverse_blocking(&peer, request, started)
            })
            .await?;
        Ok(Response::new(reply))
    }

    fn reverse_blocking(
        &self,
        peer: &str,
        request: OwnerReverseHixlRequest,
        started: Instant,
    ) -> Result<OwnerReverseHixlReply, Status> {
        self.check_peer(peer)?;
        if (request.file_write && (!self.reverse_writes || !self.buffered_writes))
            || (!request.file_write && !self.reverse_reads)
        {
            return Err(super::super::hixl::unsupported_status(
                "Home initiated operation disabled",
            ));
        }
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        let handle = request
            .handle
            .as_ref()
            .ok_or_else(|| invalid("missing reverse I/O handle"))?;
        let file = remote_file_for_handle(&access, handle.opaque.clone());
        let lane =
            usize::try_from(request.lane_id).map_err(|_| invalid("reverse lane overflow"))?;
        // Bound the requested timeout before computing an admission deadline.
        if !(1..=300_000).contains(&request.timeout_ms) {
            return Err(invalid("invalid reverse timeout"));
        }
        if request.file_write {
            self.source
                .authorize_write(peer, &access, &file)
                .map_err(error_to_status)?;
        } else {
            self.authorize_read(peer, &access, &file)?;
        }
        let deadline = started + Duration::from_millis(u64::from(request.timeout_ms));
        if Instant::now() >= deadline {
            return Err(Status::deadline_exceeded(
                "reverse I/O expired before admission",
            ));
        }
        let fingerprint = blake3::hash(&request.encode_to_vec());
        let (endpoint, algorithm, windows, _active) = {
            let mut registry = self.lock_registry()?;
            registry.admitting_session(request.session_id, peer)?;
            let session =
                registry.bound_session(request.session_id, peer, &access.home_session_id)?;
            let endpoint = session
                .reverse
                .as_ref()
                .ok_or_else(|| invalid("not a reverse session"))?;
            if request.file_write && !endpoint.buffered_write {
                return Err(super::super::hixl::unsupported_status(
                    "buffered write was not negotiated",
                ));
            }
            if endpoint.lane != lane
                || endpoint.generation != request.client_engine_generation
                || (request.file_write && request.checksum.len() != session.checksum.len())
            {
                return Err(invalid("reverse I/O lane, generation or checksum mismatch"));
            }
            let limit = profile_operation_limit(
                &request,
                endpoint.snapshot_profile,
                endpoint.home.window_bytes,
                self.provider.export_slots(lane),
            )?;
            let windows = checked_windows(&request, endpoint.home.window_bytes, limit)?;
            if session.batch_receipts.contains_key(&request.operation_id) {
                return Err(invalid(
                    "reverse I/O identity already used for directory batch",
                ));
            }
            if let Some(old) = session.reverse_receipts.get(&request.operation_id) {
                if old.fingerprint != fingerprint {
                    return Err(invalid(
                        "reverse I/O identity reused with different request",
                    ));
                }
                return old
                    .result
                    .clone()
                    .unwrap_or_else(|| Err(Status::unavailable("reverse I/O still in flight")));
            }
            if session.reverse_receipts.len() + session.batch_receipts.len() >= MAX_RECEIPTS {
                return Err(exhausted("reverse HIXL session receipt budget exhausted"));
            }
            // The runtime group does not replace lanes or their generations.
            let endpoint = Arc::clone(endpoint);
            let algorithm = session.checksum;
            registry.ensure_lane_unfenced(lane)?;
            let session =
                registry.bound_session(request.session_id, peer, &access.home_session_id)?;
            session.reverse_receipts.insert(
                request.operation_id.clone(),
                ReverseReceipt {
                    fingerprint,
                    result: None,
                },
            );
            session.last_used = Instant::now();
            (endpoint, algorithm, windows, self.track_prepare(&registry))
        };
        let result = (|| {
            let mut io = ReverseIo {
                service: self,
                peer,
                access: &access,
                file: &file,
                request: &request,
                native: endpoint.native.as_ref(),
                lane,
                engine: &endpoint.engine,
                checksum: algorithm,
                deadline,
            };
            let (count, digest) = io.execute(&windows)?;
            if let Some(metrics) = &self.metrics {
                metrics.record_home_initiated(lane, request.file_write);
            }
            if let Some(metrics) = &self.owner_metrics {
                metrics.record_payload(
                    "server",
                    if request.file_write { "write" } else { "read" },
                    "hixl",
                    count as u64,
                );
            }
            Ok(OwnerReverseHixlReply {
                operation_id: request.operation_id.clone(),
                engine_generation: endpoint.home.generation,
                lane_id: request.lane_id,
                count: count as u64,
                checksum: digest,
            })
        })();
        let mut registry = self.lock_registry()?;
        let session = registry.bound_session(request.session_id, peer, &access.home_session_id)?;
        let record = session
            .reverse_receipts
            .get_mut(&request.operation_id)
            .ok_or_else(|| Status::internal("reverse receipt disappeared"))?;
        record.result = Some(result.clone());
        session.last_used = Instant::now();
        result
    }
}

fn invalid(message: &'static str) -> Status {
    coded_status(afs_error::NODE_TRANSFER_INVALID, message)
}

#[cfg(test)]
#[test]
fn owner_hixl_snapshot_profile_admission_requires_negotiation_and_a_read() {
    let mut request = OwnerReverseHixlRequest {
        snapshot_profile: true,
        ..Default::default()
    };
    assert!(profile_operation_limit(&request, false, 1 << 20, 8).is_err());
    assert_eq!(
        profile_operation_limit(&request, true, 1 << 20, 8).unwrap(),
        8 << 20
    );
    request.file_write = true;
    assert!(profile_operation_limit(&request, true, 1 << 20, 8).is_err());
    request.snapshot_profile = false;
    assert_eq!(
        profile_operation_limit(&request, true, 1 << 20, 8).unwrap(),
        MAX_TRANSFER_BYTES
    );
}

fn profile_operation_limit(
    request: &OwnerReverseHixlRequest,
    negotiated: bool,
    slot_bytes: usize,
    export_slots: usize,
) -> Result<usize, Status> {
    if !request.snapshot_profile {
        return Ok(MAX_TRANSFER_BYTES);
    }
    if !negotiated || request.file_write || request.slots.len() > export_slots.min(8) {
        return Err(invalid("invalid or unnegotiated HIXL snapshot profile"));
    }
    Ok(crate::node::data_plane::hixl::snapshot_profile_limit(
        slot_bytes,
        export_slots,
    ))
}

fn checked_windows(
    request: &OwnerReverseHixlRequest,
    slot_bytes: usize,
    limit: usize,
) -> Result<Vec<(u64, usize)>, Status> {
    if request.operation_id.is_empty()
        || request.operation_id.len() > 256
        || request.client_engine_generation == 0
        || request.session_id == 0
        || !(1..=300_000).contains(&request.timeout_ms)
        || request.length == 0
        || request.length > limit as u64
        || request.offset.checked_add(request.length).is_none()
        || request.slots.is_empty()
        || request.slots.len() > MAX_BATCH_WINDOWS
        || (!request.file_write && !request.checksum.is_empty())
    {
        return Err(invalid("invalid reverse operation"));
    }
    let mut out = Vec::new();
    let mut ids = HashSet::new();
    let mut total = 0u64;
    for s in &request.slots {
        let end = s
            .address
            .checked_add(s.length)
            .ok_or_else(|| invalid("reverse slot address overflow"))?;
        let len = usize::try_from(s.length).map_err(|_| invalid("reverse slot length overflow"))?;
        if s.address == 0
            || s.slot_generation == 0
            || len == 0
            || len > slot_bytes
            || !s.checksum.is_empty()
            || !ids.insert(s.slot_id)
            || out
                .iter()
                .any(|&(address, length)| address < end && s.address < address + length as u64)
        {
            return Err(invalid("invalid or overlapping reverse slots"));
        }
        out.push((s.address, len));
        total = total
            .checked_add(s.length)
            .ok_or_else(|| invalid("reverse size overflow"))?;
    }
    if total != request.length {
        return Err(invalid("reverse slot sizes differ from file request"));
    }
    Ok(out)
}

struct ReverseIo<'a> {
    service: &'a OwnerHixlService,
    peer: &'a str,
    access: &'a PresentedRootAccess,
    file: &'a RemoteFile,
    request: &'a OwnerReverseHixlRequest,
    native: &'a dyn TransferLane,
    lane: usize,
    engine: &'a str,
    checksum: SlotChecksum,
    deadline: Instant,
}
impl ReverseIo<'_> {
    fn native_error(&self, error: afs_transport::hixl::HixlError) -> Status {
        if error.read_may_be_in_flight
            && let Ok(mut registry) = self.service.lock_registry()
        {
            let _ = self.service.quarantine_lane(&mut registry, self.lane);
        }
        runtime_status(error)
    }
    fn execute(&mut self, windows: &[(u64, usize)]) -> Result<(usize, Vec<u8>), Status> {
        let length =
            usize::try_from(self.request.length).map_err(|_| invalid("reverse size overflow"))?;
        if self.request.file_write {
            let out = self
                .native
                .prepare_read_batch_buffer(length)
                .map_err(runtime_status)?;
            let result = self
                .native
                .read_batch_timed_into(
                    TransferRole::HomeDemand,
                    self.engine,
                    windows,
                    out,
                    self.deadline,
                )
                .map_err(|e| self.native_error(e))?;
            if result.bytes.len() != length
                || self.checksum.digest(&result.bytes) != self.request.checksum
            {
                return Err(coded_status(
                    afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM,
                    "reverse write digest mismatch",
                ));
            }
            let count = self
                .service
                .source
                .write(
                    self.peer,
                    self.access,
                    self.file,
                    self.request.offset,
                    &result.bytes,
                    WriteOptions {
                        kill_suidgid: self.request.kill_suidgid,
                    },
                )
                .map_err(error_to_status)?;
            if count > length {
                return Err(Status::internal("reverse file write exceeded its input"));
            }
            return Ok((count, Vec::new()));
        }
        if self.request.snapshot_profile {
            return self.push_exports(windows);
        }
        let mut out = Vec::new();
        out.try_reserve_exact(length)
            .map_err(|_| exhausted("reverse read staging allocation failed"))?;
        out.resize(length, 0);
        let started = Instant::now();
        let mut count = 0usize;
        while count < length {
            let n = self
                .service
                .source
                .read_positional(
                    self.peer,
                    self.access,
                    self.file,
                    self.request.offset + count as u64,
                    &mut out[count..],
                )
                .map_err(error_to_status)?;
            if n > length - count {
                return Err(Status::internal("reverse source returned too many bytes"));
            }
            if n == 0 {
                break;
            }
            count += n;
        }
        self.service.observe(Operation::SourceRead, started, true);
        out.truncate(count);
        let digest = self.checksum.digest(&out);
        if count != 0 {
            let mut left = count;
            let prefix: Vec<_> = windows
                .iter()
                .map_while(|&(address, len)| {
                    let n = left.min(len);
                    left -= n;
                    (n != 0).then_some((address, n))
                })
                .collect();
            let result = self.native.write_batch(
                TransferRole::HomeDemand,
                self.engine,
                &prefix,
                out,
                self.deadline,
            );
            result.map_err(|e| self.native_error(e))?;
        }
        Ok((count, digest))
    }

    fn push_exports(&self, windows: &[(u64, usize)]) -> Result<(usize, Vec<u8>), Status> {
        let failed = Cell::new(false);
        let result = self.push_exports_inner(windows, &failed);
        if failed.get() {
            self.service
                .quarantine_lane(&mut *self.service.lock_registry()?, self.lane)?;
            if result.is_ok() {
                return Err(Status::unavailable("registered source rollback failed"));
            }
        }
        result
    }

    fn push_exports_inner(
        &self,
        windows: &[(u64, usize)],
        failed: &Cell<bool>,
    ) -> Result<(usize, Vec<u8>), Status> {
        let lengths: Vec<_> = windows.iter().map(|&(_, length)| length).collect();
        let slots = self
            .service
            .provider
            .reserve_exports(self.lane, &lengths, self.deadline)
            .map_err(|error| {
                if error.read_may_be_in_flight
                    || error.kind == afs_transport::hixl::HixlErrorKind::EnginePoisoned
                {
                    failed.set(true);
                }
                runtime_status(error)
            })?;
        let mut guards: Vec<_> = slots
            .into_iter()
            .map(|slot| PendingExport::new(self.service.provider.as_ref(), self.lane, slot, failed))
            .collect();
        if guards.len() != lengths.len()
            || guards.iter().zip(&lengths).any(|(slot, &length)| {
                let window = slot.window();
                window.length != length || window.generation == 0 || window.address == 0
            })
        {
            return Err(Status::internal("invalid registered source reservation"));
        }

        // Admission checked offset + length. Workers fill disjoint slots and
        // hash only initialized bytes while the data is still in their caches.
        let mut offset = self.request.offset;
        let offsets: Vec<_> = lengths
            .iter()
            .map(|&length| {
                let start = offset;
                offset += length as u64;
                start
            })
            .collect();
        let started = Instant::now();
        let buffers = guards.iter_mut().map(PendingExport::as_mut_slice).collect();
        let results = map_source_slots(buffers, |index, out| {
            let mut used = 0;
            while used < out.len() {
                let read = self
                    .service
                    .source
                    .read_positional(
                        self.peer,
                        self.access,
                        self.file,
                        offsets[index] + used as u64,
                        &mut out[used..],
                    )
                    .map_err(error_to_status)?;
                if read > out.len() - used {
                    return Err(Status::internal("registered source read exceeded its slot"));
                }
                if read == 0 {
                    break;
                }
                used += read;
            }
            Ok((used, checksum(&out[..used])))
        });
        let mut descriptors = Vec::with_capacity(guards.len());
        let mut total = 0;
        let mut prefix_crc = 0u32;
        for ((slot, &(remote, length)), result) in guards.iter().zip(windows).zip(results) {
            let (used, crc) = result.ok_or_else(|| Status::internal("source result missing"))??;
            if used != 0 {
                let window = slot.window();
                descriptors.push((window.slot_id, window.generation, remote, used));
                prefix_crc = crc32c::crc32c_combine(prefix_crc, crc, used);
                total += used;
            }
            if used < length {
                break;
            }
        }
        self.service.observe(Operation::SourceRead, started, true);
        let digest = prefix_crc.to_le_bytes().to_vec();
        if total == 0 {
            return Ok((0, digest));
        }

        let ids = guards
            .iter()
            .map(|slot| (slot.window().slot_id, slot.window().generation))
            .collect();
        // An uncertain or unwound submission must leave these exports pinned.
        for guard in guards {
            guard.disarm();
        }
        // SAFETY: every descriptor names an exclusive, initialized reservation
        // from this lane, with no remaining Rust borrow. On uncertain completion
        // the reservations stay pinned and the lane is quarantined.
        let sent = unsafe {
            match descriptors.as_slice() {
                &[(id, generation, address, length)] => self.native.write_export(
                    self.engine,
                    id,
                    generation,
                    (address, length),
                    self.deadline,
                ),
                _ => self
                    .native
                    .write_exports(self.engine, &descriptors, self.deadline),
            }
        };
        if let Err(error) = &sent
            && error.read_may_be_in_flight
        {
            failed.set(true);
            return Err(runtime_status(error.clone()));
        }
        // SAFETY: DMA has completed or never started; the guards were disarmed
        // before submission and no Rust borrow remains.
        unsafe { self.service.provider.release_exports(self.lane, ids) }.map_err(|error| {
            failed.set(true);
            runtime_status(error)
        })?;
        sent.map_err(runtime_status)?;
        Ok((total, digest))
    }
}
