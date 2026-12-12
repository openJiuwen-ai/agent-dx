//! Home-side directory packing and terminal batch push receipts.
use super::*;
use crate::config::MAX_OWNERFS_HIXL_READ_GROUP_BYTES;
use afs_protocol::node_data::{
    FileIdentity, OwnerBatchFile, OwnerPushBatchHixlReply, OwnerPushBatchHixlRequest,
};
use afs_transport::hixl::{MAX_BATCH_WINDOWS, TransferRole};
use prost::Message;

pub(super) struct BatchReceipt {
    fingerprint: blake3::Hash,
    result: Option<Result<OwnerPushBatchHixlReply, Status>>,
}

impl BatchReceipt {
    pub(super) fn pending(&self) -> bool {
        self.result.is_none()
    }
}

impl OwnerHixlService {
    pub(in crate::node::rpc) async fn push_batch(
        &self,
        peer: String,
        request: OwnerPushBatchHixlRequest,
    ) -> Result<Response<OwnerPushBatchHixlReply>, Status> {
        let started = Instant::now();
        let service = self.clone();
        let reply = self
            .spawn_phase(Operation::Prepare, move || {
                service.push_batch_blocking(&peer, request, started)
            })
            .await?;
        if let Some(metrics) = &self.owner_metrics {
            metrics.observe("server", "OwnerFiles.PushBatchHixl", started.elapsed());
        }
        Ok(Response::new(reply))
    }

    fn push_batch_blocking(
        &self,
        peer: &str,
        request: OwnerPushBatchHixlRequest,
        started: Instant,
    ) -> Result<OwnerPushBatchHixlReply, Status> {
        self.check_peer(peer)?;
        if !self.reverse_reads {
            return Err(super::super::hixl::unsupported_status(
                "Home initiated reads are disabled",
            ));
        }
        if request.session_id == 0
            || request.operation_id.is_empty()
            || request.operation_id.len() > 256
            || request.parent_path.len() > MAX_OWNER_HIXL_BATCH_PATH_BYTES
            || request.anchor_name.len() > MAX_OWNER_HIXL_BATCH_PATH_BYTES
            || request.min_file_bytes >= request.max_file_bytes
            || !(1..=300_000).contains(&request.timeout_ms)
        {
            return Err(invalid("invalid directory batch identity or limits"));
        }
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        let parent = OsStr::from_bytes(&request.parent_path);
        let directory = match self.batch_directory(peer, &access, parent) {
            Ok(directory) => Some(directory),
            Err(error)
                if matches!(
                    error.code(),
                    afs_error::IO_NOT_FOUND
                        | afs_error::IO_NOT_DIRECTORY
                        | afs_error::NODE_VFS_NOT_FOUND
                ) =>
            {
                None
            }
            Err(error) => return Err(error_to_status(error)),
        };
        let deadline = started + Duration::from_millis(u64::from(request.timeout_ms));
        if Instant::now() >= deadline {
            return Err(Status::deadline_exceeded(
                "directory batch expired before admission",
            ));
        }
        let fingerprint = blake3::hash(&request.encode_to_vec());
        let lane = usize::try_from(request.lane_id).map_err(|_| invalid("batch lane overflow"))?;
        let (endpoint, algorithm, slot_bytes, _active) = {
            let mut registry = self.lock_registry()?;
            registry.admitting_session(request.session_id, peer)?;
            registry.ensure_lane_unfenced(lane)?;
            let session =
                registry.bound_session(request.session_id, peer, &access.home_session_id)?;
            let endpoint = session
                .reverse
                .as_ref()
                .ok_or_else(|| invalid("not a reverse session"))?;
            if endpoint.lane != lane || endpoint.generation != request.client_engine_generation {
                return Err(invalid("directory batch lane or generation mismatch"));
            }
            let slot_bytes = checked_batch_slots(&request, endpoint.home.window_bytes)?;
            if session.reverse_receipts.contains_key(&request.operation_id) {
                return Err(invalid(
                    "directory batch identity already used for reverse I/O",
                ));
            }
            if let Some(old) = session.batch_receipts.get(&request.operation_id) {
                if old.fingerprint != fingerprint {
                    return Err(invalid(
                        "directory batch identity reused with different request",
                    ));
                }
                // Revalidate the grant above and never repeat a submitted WRITE.
                return old.result.clone().unwrap_or_else(|| {
                    Err(Status::unavailable("directory batch still in flight"))
                });
            }
            if session.batch_receipts.len() + session.reverse_receipts.len()
                >= reverse::MAX_RECEIPTS
            {
                return Err(exhausted("reverse HIXL session receipt budget exhausted"));
            }
            let endpoint = Arc::clone(endpoint);
            let algorithm = session.checksum;
            session.batch_receipts.insert(
                request.operation_id.clone(),
                BatchReceipt {
                    fingerprint,
                    result: None,
                },
            );
            session.last_used = Instant::now();
            (
                endpoint,
                algorithm,
                slot_bytes,
                self.track_prepare(&registry),
            )
        };
        let result = (|| {
            let mut reply = OwnerPushBatchHixlReply {
                session_id: request.session_id,
                lane_id: request.lane_id,
                operation_id: request.operation_id.clone(),
                engine_generation: endpoint.home.generation,
                ..Default::default()
            };
            let Some(directory) = directory else {
                return Ok(reply);
            };
            let Some(names) = self
                .batch_directory_names(directory.as_ref(), &access, parent)
                .map_err(error_to_status)?
            else {
                return Ok(reply);
            };
            let plan = plan_batch(
                directory.as_ref(),
                &names,
                &request.anchor_name,
                request.min_file_bytes,
                request.max_file_bytes,
                slot_bytes,
                request.slots.len(),
            );
            let packed = pack_batch(directory.as_ref(), plan, algorithm)?;
            if !packed.bytes.is_empty() {
                if Instant::now() >= deadline {
                    return Err(Status::deadline_exceeded(
                        "directory batch expired before WRITE",
                    ));
                }
                let destinations: Vec<_> = request
                    .slots
                    .iter()
                    .zip(&packed.used_lengths)
                    .map(|(slot, &len)| (slot.address, len))
                    .collect();
                let bytes = packed.bytes.len() as u64;
                if let Err(error) = endpoint.native.write_batch(
                    TransferRole::HomeDemand,
                    &endpoint.engine,
                    &destinations,
                    packed.bytes,
                    deadline,
                ) {
                    if (error.read_may_be_in_flight
                        || error.kind == afs_transport::hixl::HixlErrorKind::EnginePoisoned)
                        && let Ok(mut registry) = self.lock_registry()
                    {
                        let _ = self.quarantine_lane(&mut registry, lane);
                    }
                    return Err(runtime_status(error));
                }
                if let Some(metrics) = &self.metrics {
                    for _ in &packed.files {
                        metrics.record_home_initiated(lane, false);
                    }
                }
                if let Some(metrics) = &self.owner_metrics {
                    metrics.record_payload("server", "read", "hixl", bytes);
                }
            }
            reply.used_lengths = packed
                .used_lengths
                .into_iter()
                .map(|len| len as u64)
                .collect();
            reply.files = packed.files;
            reply.next_name = packed.next_name;
            Ok(reply)
        })();
        let mut registry = self.lock_registry()?;
        let session = registry.bound_session(request.session_id, peer, &access.home_session_id)?;
        let receipt = session
            .batch_receipts
            .get_mut(&request.operation_id)
            .ok_or_else(|| Status::internal("directory batch receipt disappeared"))?;
        receipt.result = Some(result.clone());
        session.last_used = Instant::now();
        result
    }
}

fn checked_batch_slots(
    request: &OwnerPushBatchHixlRequest,
    window_bytes: usize,
) -> Result<usize, Status> {
    let Some(first) = request.slots.first() else {
        return Err(invalid("directory batch has no slots"));
    };
    let capacity =
        usize::try_from(first.length).map_err(|_| invalid("directory batch slot overflows"))?;
    if request.slots.len() > MAX_BATCH_WINDOWS
        || capacity > window_bytes
        || first.length < request.max_file_bytes
        || capacity.saturating_mul(request.slots.len()) > MAX_OWNERFS_HIXL_READ_GROUP_BYTES
    {
        return Err(invalid("directory batch slots exceed negotiated limits"));
    }
    let mut ids = HashSet::new();
    let mut ranges = Vec::with_capacity(request.slots.len());
    for slot in &request.slots {
        let end = slot
            .address
            .checked_add(slot.length)
            .ok_or_else(|| invalid("directory batch slot address overflows"))?;
        if slot.length != first.length
            || slot.address == 0
            || slot.slot_generation == 0
            || !slot.checksum.is_empty()
            || !ids.insert(slot.slot_id)
            || ranges
                .iter()
                .any(|&(start, stop)| start < end && slot.address < stop)
        {
            return Err(invalid("invalid or overlapping directory batch slots"));
        }
        ranges.push((slot.address, end));
    }
    Ok(capacity)
}

struct PackedBatch {
    bytes: Vec<u8>,
    used_lengths: Vec<usize>,
    files: Vec<OwnerBatchFile>,
    next_name: Vec<u8>,
}

fn pack_batch(
    directory: &dyn OwnerBatchDirectory,
    plan: BatchPlan,
    algorithm: SlotChecksum,
) -> Result<PackedBatch, Status> {
    let used_lengths: Vec<_> = plan.slots.iter().map(|slot| slot.used).collect();
    let total = used_lengths.iter().sum();
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(total)
        .map_err(|_| exhausted("directory batch staging allocation failed"))?;
    bytes.resize(total, 0);
    let mut tail = bytes.as_mut_slice();
    let buffers = used_lengths
        .iter()
        .map(|&length| {
            let (slot, rest) = std::mem::take(&mut tail).split_at_mut(length);
            tail = rest;
            slot
        })
        .collect();
    let completed = map_source_slots(buffers, |index, out| {
        plan.slots[index]
            .files
            .iter()
            .filter_map(|file| {
                let region = &mut out[file.offset..file.offset + file.length];
                if read_batch_file(directory, file, region).is_none() {
                    region.fill(0);
                    return None;
                }
                Some(OwnerBatchFile {
                    name: file.name.as_bytes().to_vec(),
                    identity: Some(FileIdentity {
                        opaque: file.entry.identity.clone(),
                    }),
                    size: file.entry.size,
                    mtime_ns: file.entry.mtime_ns,
                    ctime_ns: file.entry.ctime_ns,
                    slot_index: index as u32,
                    offset_in_slot: file.offset as u64,
                    checksum: algorithm.digest(region),
                })
            })
            .collect::<Vec<_>>()
    });
    let files: Vec<_> = completed.into_iter().flatten().flatten().collect();
    if files.is_empty() {
        bytes.clear();
        return Ok(PackedBatch {
            bytes,
            used_lengths: Vec::new(),
            files,
            next_name: plan.next,
        });
    }
    Ok(PackedBatch {
        bytes,
        used_lengths,
        files,
        next_name: plan.next,
    })
}

fn invalid(message: &'static str) -> Status {
    coded_status(afs_error::NODE_TRANSFER_INVALID, message)
}
