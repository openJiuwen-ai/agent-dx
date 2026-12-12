//! Exported windows for Home-initiated buffered operations on the negotiated lane.
use super::write::WriteDispatch;
use super::*;
use crate::node::data_plane::hixl::{ExportProvider, runtime_error};
use crate::node::vfs::ownerfs::remote::write_was_not_executed;
use afs_protocol::node_data::{OwnerReverseHixlReply, OwnerReverseHixlRequest};
use afs_transport::hixl::ReservedExport;

/// The reservation pointers are used only by the exclusive lease owner, on one task at a time.
pub(super) struct RemoteSlots {
    provider: Arc<dyn ExportProvider>,
    slots: Vec<ReservedExport>,
    pub(super) published: bool,
    session: Arc<HomeSession>,
}
// SAFETY: Registered host allocations are stable across threads. This private guard owns the
// reservations exclusively. It never exposes a Rust reference during the peer's DMA interval;
// a dropped pending guard quarantines the lane instead of freeing the underlying allocations.
unsafe impl Send for RemoteSlots {}
impl RemoteSlots {
    pub(super) fn new(
        provider: Arc<dyn ExportProvider>,
        session: Arc<HomeSession>,
        lengths: &[usize],
        deadline: Instant,
    ) -> afs_error::Result<Self> {
        let slots = provider
            .reserve_exports(session.lane, lengths, deadline)
            .map_err(runtime_error)?;
        let lease = Self {
            provider,
            slots,
            published: false,
            session,
        };
        if lease.slots.len() != lengths.len()
            || lease.slots.iter().zip(lengths).any(|(s, n)| {
                let w = s.window();
                w.length != *n
                    || w.generation == 0
                    || w.address == 0
                    || w.address.checked_add(w.length as u64).is_none()
            })
        {
            return Err(protocol_error("invalid local reverse HIXL reservation"));
        }
        Ok(lease)
    }
    pub(super) fn descriptors(&self) -> Vec<OwnerHixlSlot> {
        self.slots
            .iter()
            .map(|s| {
                let w = s.window();
                OwnerHixlSlot {
                    slot_id: w.slot_id,
                    slot_generation: w.generation,
                    address: w.address,
                    length: w.length as u64,
                    checksum: Vec::new(),
                }
            })
            .collect()
    }
    fn copy_out(&mut self, count: usize) -> afs_error::Result<Vec<u8>> {
        copy_slot_prefix(
            self.slots.iter_mut().map(|slot| &*slot.as_mut_slice()),
            count,
        )
    }
    pub(super) fn copy_prefixes(&mut self, lengths: &[usize]) -> afs_error::Result<Vec<u8>> {
        let mut out = reserve_reverse_output(lengths.iter().sum())?;
        for (slot, &length) in self.slots.iter_mut().zip(lengths) {
            let prefix = slot
                .as_mut_slice()
                .get(..length)
                .ok_or_else(|| protocol_error("directory batch slot prefix exceeds capacity"))?;
            out.extend_from_slice(prefix);
        }
        Ok(out)
    }

    fn fill(&mut self, mut bytes: &[u8]) {
        for slot in &mut self.slots {
            let len = slot.window().length;
            let (part, rest) = bytes.split_at(len);
            slot.as_mut_slice().copy_from_slice(part);
            bytes = rest;
        }
    }
}
impl Drop for RemoteSlots {
    fn drop(&mut self) {
        if !self.published {
            let ids = self
                .slots
                .iter()
                .map(|s| (s.window().slot_id, s.window().generation))
                .collect::<Vec<_>>();
            self.slots.clear();
            // SAFETY: Slots are unpublished or Home confirmed DMA completion via the
            // matching reply or the terminal write checksum error. Local handles are cleared.
            if unsafe { self.provider.release_exports(self.session.lane, ids) }.is_ok() {
                return;
            }
        }
        self.session.unresolved_io.store(true, Ordering::Release);
        self.session.poisoned.store(true, Ordering::Release);
        let _ = self.provider.quarantine_lane(self.session.lane);
    }
}

pub(super) struct ReverseWrite<'a> {
    pub(super) data: &'a [u8],
    pub(super) kill_suidgid: bool,
    pub(super) dispatch: &'a WriteDispatch,
}

pub(super) struct ReverseRequest<'a> {
    pub(super) access: &'a RootAccess,
    pub(super) handle: OwnerHandle,
    pub(super) offset: u64,
    pub(super) length: usize,
    pub(super) snapshot_profile: bool,
    pub(super) write: Option<ReverseWrite<'a>>,
    pub(super) deadline: Instant,
}
impl OwnerHixlReader {
    pub(super) async fn fetch_reverse(
        &self,
        request: &FetchRequest,
        lane_limited_length: usize,
        budget: Option<BudgetLease>,
        mut lease: HomeLease,
    ) -> afs_error::Result<Fetched> {
        let profile = if request.purpose == FetchPurpose::ProfileSnapshot
            && lease.session.reply.snapshot_profile
        {
            let (_, _, slot, slots) = self.read_lane(&lease.session)?;
            Some(SnapshotCapacity {
                slot,
                limit: crate::node::data_plane::hixl::snapshot_profile_limit(slot, slots),
            })
        } else {
            None
        };
        let limit = profile.map_or(crate::node::storage::MAX_TRANSFER_BYTES, |profile| {
            profile.limit
        });
        let length = lane_limited_length.min(limit);
        let started = Instant::now();
        let (count, bytes) = self
            .reverse_transfer(
                &mut lease,
                ReverseRequest {
                    access: &request.access,
                    handle: OwnerHandle {
                        opaque: request.handle.clone(),
                    },
                    offset: request.offset,
                    length,
                    write: None,
                    snapshot_profile: profile.is_some(),
                    deadline: request.deadline,
                },
            )
            .await?;
        if profile.is_some() {
            self.observe(Operation::SnapshotProfileFetch, started.elapsed(), true);
        }
        if let Some(m) = &self.metrics {
            m.record_validated_bytes(count as u64);
            m.record_lane_validated_bytes(lease.session.lane, count as u64);
        }
        let bytes = match budget {
            Some(b) => b.into_bytes(bytes),
            None => bytes.into(),
        };
        Ok(Fetched::Window(FetchedWindow {
            profile,
            ..reverse_read_window(request.offset, length, bytes)
        }))
    }

    pub(super) async fn reverse_transfer(
        &self,
        lease: &mut HomeLease,
        input: ReverseRequest<'_>,
    ) -> afs_error::Result<(usize, Vec<u8>)> {
        let (lane_id, remote, slot_bytes, num_slots) = self.read_lane(&lease.session)?;
        let length = input.length;
        if length == 0
            || length
                > if input.snapshot_profile {
                    crate::node::data_plane::hixl::snapshot_profile_limit(slot_bytes, num_slots)
                } else {
                    crate::node::storage::MAX_TRANSFER_BYTES
                }
            || length.div_ceil(slot_bytes) > num_slots
            || input
                .write
                .as_ref()
                .is_some_and(|write| write.data.len() != length)
        {
            return Err(protocol_error("reverse transfer exceeds lane limits"));
        }
        let checksum = SlotChecksum::from_reply(lease.session.reply.slot_checksum_algorithm)
            .ok_or_else(|| protocol_error("reverse checksum was not negotiated"))?;
        let provider = self
            .reverse_exports
            .clone()
            .ok_or_else(|| protocol_error("reverse export provider is absent"))?;
        let lengths = (0..length.div_ceil(slot_bytes))
            .map(|i| (length - i * slot_bytes).min(slot_bytes))
            .collect::<Vec<_>>();
        let reserve = Instant::now();
        let mut slots =
            RemoteSlots::new(provider, lease.session.clone(), &lengths, input.deadline)?;
        self.observe(Operation::ReaderReserve, reserve.elapsed(), true);
        if let Some(write) = &input.write {
            slots.fill(write.data);
        }
        let request = OwnerReverseHixlRequest {
            session_id: lease.session.reply.session_id,
            lane_id: u32::try_from(lane_id)
                .map_err(|_| protocol_error("OwnerFs HIXL lane ID overflow"))?,
            operation_id: self.next_read_id()?,
            access: Some(input.access.clone()),
            handle: Some(input.handle),
            offset: input.offset,
            file_write: input.write.is_some(),
            snapshot_profile: input.snapshot_profile,
            length: length as u64,
            client_engine_generation: lease.session.local_generation,
            slots: slots.descriptors(),
            checksum: input
                .write
                .as_ref()
                .map_or_else(Vec::new, |write| checksum.digest(write.data)),
            kill_suidgid: input.write.as_ref().is_some_and(|write| write.kill_suidgid),
            timeout_ms: u32::try_from(remaining(input.deadline)?.as_millis())
                .unwrap_or(300_000)
                .clamp(1, 300_000),
        };
        let started = Instant::now();
        let mut credit = lease
            .reverse_credit
            .take()
            .ok_or_else(|| protocol_error("missing reverse HIXL receipt reservation"))?;
        if let Some(write) = &input.write {
            write.dispatch.begin_reverse(input.deadline)?;
        }
        credit.mark_sent();
        slots.published = true;
        let result = reverse_rpc(&lease.session, &request, input.deadline).await;
        if let Some(m) = &self.metrics {
            m.observe(
                if request.file_write {
                    Operation::Prepare
                } else {
                    Operation::Read
                },
                started.elapsed(),
                result.is_ok(),
            );
        }
        if request.file_write
            && result.as_ref().is_err_and(|error| {
                error.code() == afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM
            })
        {
            // Home emits this code only after READ completion and before file I/O.
            slots.published = false;
        }
        let reply = result?;
        let count =
            usize::try_from(reply.count).map_err(|_| protocol_error("reverse count overflow"))?;
        if reply.operation_id != request.operation_id
            || reply.lane_id != request.lane_id
            || reply.engine_generation != remote.engine_generation
            || count > length
            || (!request.file_write && reply.checksum.len() != checksum.len())
            || (request.file_write && !reply.checksum.is_empty())
        {
            return Err(protocol_error(
                "reverse completion identity, lane, count or digest mismatch",
            ));
        }
        slots.published = false;
        lease.session.record_home_activity(started);
        let bytes = if request.file_write {
            Vec::new()
        } else {
            let metrics = self.metrics.clone();
            let finish = move || {
                let copy = Instant::now();
                let out = slots.copy_out(count)?;
                observe_optional(
                    metrics.as_ref(),
                    Operation::ReaderCopy,
                    copy.elapsed(),
                    true,
                );
                let hash = Instant::now();
                let verified = checksum.digest(&out) == reply.checksum;
                observe_optional(
                    metrics.as_ref(),
                    Operation::Validate,
                    hash.elapsed(),
                    verified,
                );
                if !verified {
                    return Err(reverse_checksum_mismatch());
                }
                drop(slots);
                Ok(out)
            };
            if input.snapshot_profile && length >= 1024 * 1024 {
                let start = Instant::now();
                let result = tokio::task::spawn_blocking(finish).await.map_err(|e| {
                    afs_error::Error::coded(afs_error::CLIENT_WORKER_FAILED, e.to_string())
                })?;
                self.observe(
                    Operation::ReaderFinishOffload,
                    start.elapsed(),
                    result.is_ok(),
                );
                result?
            } else {
                finish()?
            }
        };
        Ok((count, bytes))
    }
}

fn copy_slot_prefix<'a>(
    slots: impl IntoIterator<Item = &'a [u8]>,
    count: usize,
) -> afs_error::Result<Vec<u8>> {
    let mut output = reserve_reverse_output(count)?;
    let mut slots = slots.into_iter();
    while output.len() < count {
        let slot = slots
            .next()
            .ok_or_else(|| protocol_error("reverse completion exceeds reserved slots"))?;
        let take = (count - output.len()).min(slot.len());
        output.extend_from_slice(&slot[..take]);
    }
    Ok(output)
}

fn reserve_reverse_output(count: usize) -> afs_error::Result<Vec<u8>> {
    let mut output = Vec::new();
    output.try_reserve_exact(count).map_err(|_| {
        afs_error::Error::coded(
            afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
            "reverse output allocation failed",
        )
    })?;
    Ok(output)
}

pub(super) fn reverse_checksum_mismatch() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_CORRUPT_DATA,
        "reverse read checksum mismatch",
    )
}

fn reverse_read_window(offset: u64, length: usize, bytes: Bytes) -> FetchedWindow {
    FetchedWindow {
        offset,
        eof: bytes.len() < length,
        profile: None,
        bytes,
    }
}

pub(super) fn reverse_write_reply_error(error: afs_error::Error) -> afs_error::Error {
    if write_was_not_executed(&error) || error.code() == afs_error::NODE_OWNER_WRITE_UNKNOWN {
        return error;
    }
    // A retry may fail before Home can look up the first attempt's receipt.
    afs_error::Error::coded(
        afs_error::NODE_OWNER_WRITE_UNKNOWN,
        format!("OwnerFs reverse HIXL write outcome is unknown: {error}"),
    )
}

async fn reverse_rpc(
    session: &HomeSession,
    request: &OwnerReverseHixlRequest,
    deadline: Instant,
) -> afs_error::Result<OwnerReverseHixlReply> {
    retry_reverse_rpc(
        session,
        request,
        deadline,
        |mut client, command| async move { client.reverse_hixl(command).await },
    )
    .await
}

pub(super) async fn retry_reverse_rpc<Req, Reply, Call, Fut>(
    session: &HomeSession,
    request: &Req,
    deadline: Instant,
    call: Call,
) -> afs_error::Result<Reply>
where
    Req: Clone,
    Call: Fn(OwnerFilesClient<Channel>, tonic::Request<Req>) -> Fut,
    Fut: std::future::Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    let client = session.client.clone();
    for attempt in 0..3 {
        let left = remaining(deadline)?;
        let slice = if attempt == 0 { left / 2 } else { left };
        let mut command = afs_tracing::request_with_current_context(request.clone());
        command.set_timeout(slice);
        match tokio::time::timeout(slice, call(client.clone(), command)).await {
            Ok(Ok(reply)) => return Ok(reply.into_inner()),
            Ok(Err(e))
                if attempt == 2
                    || !matches!(
                        e.code(),
                        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                    ) =>
            {
                return Err(status_to_error(e));
            }
            Err(_) if attempt == 2 => {
                return Err(afs_error::Error::coded(
                    afs_error::IO_TIMEOUT,
                    "reverse completion unavailable",
                ));
            }
            _ => tokio::time::sleep(Duration::from_millis(1).min(remaining(deadline)?)).await,
        }
    }
    Err(unresolved_session())
}

#[cfg(test)]
#[path = "reverse_copy_tests.rs"]
mod reverse_copy_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_capacity_limited_reverse_window_is_not_eof() {
        let wanted = 9;
        let capacity = 4;
        let length = wanted.min(capacity);
        let window = reverse_read_window(0, length, vec![1; capacity].into());
        assert_eq!(window.bytes.len(), capacity);
        assert!(!window.eof);

        let length = (wanted - capacity).min(capacity);
        let tail = reverse_read_window(capacity as u64, length, vec![2; 2].into());
        assert_eq!(tail.offset, capacity as u64);
        assert!(tail.eof);
    }

    #[test]
    fn dispatched_reverse_write_requires_execution_evidence() {
        for code in [
            afs_error::CLIENT_PROTOCOL_VIOLATION,
            afs_error::NODE_OWNER_STALE_HANDLE,
            afs_error::CLIENT_DEADLINE_EXCEEDED,
            afs_error::NODE_TRANSFER_UNSUPPORTED,
            afs_error::NODE_TRANSFER_UNAVAILABLE,
        ] {
            let error = reverse_write_reply_error(afs_error::Error::coded(code, "no receipt"));
            assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_UNKNOWN);
        }
        let code = afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM;
        let error = reverse_write_reply_error(afs_error::Error::coded(code, "checksum rejected"));
        assert_eq!(error.code(), code);
    }
}
