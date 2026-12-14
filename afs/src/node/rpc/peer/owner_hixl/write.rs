//! Writer-side orchestration of one Home file write per HIXL ticket.

use super::reverse::{ReverseRequest, ReverseWrite, reverse_write_reply_error};
use super::{
    HixlLane, HomeLease, HomeSession, HomeSlot, LeaseUse, OwnerHixlReader, OwnerHixlSlot,
    OwnerReadSession, PREPARE_ATTEMPTS, ParkedFlush, SlotChecksum, protocol_error, remaining,
    retries_prepare, write_budget::WriteTicketReservation,
};
use crate::config::DataMode;
use crate::node::data_plane::hixl::runtime_error;
use crate::node::rpc::peer::{
    OwnerRuntime, file_handle, owner_dispatched_write_error, root_access,
};
use crate::node::vfs::ownerfs::{
    files::RemoteFile,
    remote::{write_status_requires_execution_evidence, write_was_not_executed},
    root::RootGrant,
};
use crate::node::vfs::types::WriteOptions;
use afs_protocol::node_data::{
    OwnerAbortWriteHixlReply, OwnerAbortWriteHixlRequest, OwnerFinishWriteHixlRequest, OwnerHandle,
    OwnerPrepareWriteHixlReply, OwnerPrepareWriteHixlRequest, RootAccess,
    owner_abort_write_hixl_reply::Recovery, owner_files_client::OwnerFilesClient,
};
use afs_tracing::Instrument;
use afs_transport::grpc::error_status::status_to_error;
use afs_transport::hixl::TransferRole;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tonic::transport::Channel;

const CLOSE_WRITE_WINDOW_BUDGET: Duration = Duration::from_millis(100);
const BACKGROUND_WRITE_RECOVERY_BUDGET: Duration = Duration::from_secs(2);
const WRITE_RECOVERY_RPC_TIMEOUT: Duration = Duration::from_millis(500);
const WRITE_RECOVERY_BACKOFF: Duration = Duration::from_millis(250);

impl OwnerReadSession {
    /// Confirms a usable session before sending a potentially truncating Open.
    pub(in crate::node::rpc::peer) fn ensure_session_for_open(
        &self,
        runtime: &OwnerRuntime,
        client: &OwnerFilesClient<Channel>,
        grant: &RootGrant,
    ) -> afs_error::Result<()> {
        if !self.reader.policy.buffered_writes {
            return Err(crate::node::rpc::peer::owner_hixl_write_unsupported());
        }
        let access = root_access(grant);
        let deadline = self.reader.operation_deadline()?;
        runtime.block_on(async {
            self.reader
                .acquire_for(&self.home, client, &access, deadline, LeaseUse::Write(None))
                .await?
                .filter(|lease| lease.session.reply.buffered_write_supported)
                .map(|_| ())
                .ok_or_else(crate::node::rpc::peer::owner_hixl_write_unsupported)
        })
    }

    /// Returns an unused grant before the corresponding Home file is closed.
    pub(in crate::node::rpc::peer) fn release_write_window(
        &self,
        runtime: &OwnerRuntime,
        handle: &[u8],
    ) {
        let reader = &self.reader;
        let _ = runtime.block_on(async {
            let pool = reader
                .homes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&self.home)
                .cloned();
            if let Some(pool) = pool {
                let cleanup = async {
                    for slot in &pool.slots {
                        let Ok(mut guard) = slot.try_lock() else {
                            continue;
                        };
                        if let Some(session) = guard.session.clone()
                            && guard
                                .write_window
                                .as_ref()
                                .is_some_and(|window| window.handle.opaque == handle)
                        {
                            let _ = guard.return_write_window(&session, reader.timeout).await;
                            guard.clear_write_session_if_idle();
                        }
                    }
                };
                // The parked idle task still owns cleanup for a busy slot or a
                // window whose return RPC exceeded this shared Close budget.
                let budget = reader.timeout.min(CLOSE_WRITE_WINDOW_BUDGET);
                let _ = tokio::time::timeout(budget, cleanup).await;
            }
            Ok::<(), afs_error::Error>(())
        });
    }

    /// `None` permits another body transport. Once Prepare is sent or a
    /// granted window is used for DMA, every failure is terminal for this call.
    // Keep the peer call aligned with RemoteFiles::write_with_options.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::node::rpc::peer) fn write(
        &self,
        runtime: &OwnerRuntime,
        client: &OwnerFilesClient<Channel>,
        grant: &RootGrant,
        file: &RemoteFile,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> afs_error::Result<Option<usize>> {
        let policy = &self.reader.policy;
        if !policy.buffered_writes
            || data.is_empty()
            || (policy.mode == DataMode::Auto && data.len() < policy.min_write_bytes)
        {
            return Ok(None);
        }
        let reader = self.reader.clone();
        let request = WriteRequest {
            home: self.home.clone(),
            client: client.clone(),
            access: root_access(grant),
            handle: file_handle(file),
            offset,
            bytes: data.to_vec(),
            options,
            keep_next: runtime.handle().is_some(),
            deadline: reader.operation_deadline()?,
        };
        // The owned task holds the lease and the payload until native completion
        // and Commit or Abort, even if the caller stops waiting on the join.
        let span = afs_tracing::tracing::Span::current();
        let deadline = request.deadline;
        let dispatch = Arc::new(WriteDispatch::default());
        let reverse = reader.reverse_writes;
        let result = runtime.block_on(async {
            remaining(deadline)?;
            let worker = tokio::spawn(
                reader
                    .write_inner(request, dispatch.clone())
                    .instrument(span),
            );
            match tokio::time::timeout_at(deadline.into(), worker).await {
                Ok(result) => result.map_err(write_worker_error)?,
                Err(_) => Err(write_deadline_expired()),
            }
        });
        result.map_err(|error| {
            if dispatch.stop_or_committing() {
                if reverse {
                    reverse_write_reply_error(error)
                } else {
                    owner_dispatched_write_error(error)
                }
            } else {
                before_commit_error(error)
            }
        })
    }
}

/// Serializes caller timeout with the only point that can dispatch file I/O.
#[derive(Default)]
pub(super) struct WriteDispatch(AtomicU8);

impl WriteDispatch {
    const PENDING: u8 = 0;
    const COMMITTING: u8 = 1;
    const STOPPED: u8 = 2;

    fn begin_commit(&self, deadline: Instant) -> afs_error::Result<Instant> {
        // Stage the immutable Commit retries within half the time still
        // available. The rest belongs to receipt recovery or fencing.
        let commit_deadline = deadline - remaining(deadline)? / 2;
        self.begin_dispatch()?;
        Ok(commit_deadline)
    }

    pub(super) fn begin_reverse(&self, deadline: Instant) -> afs_error::Result<()> {
        remaining(deadline)?;
        self.begin_dispatch()
    }

    fn begin_dispatch(&self) -> afs_error::Result<()> {
        self.0
            .compare_exchange(
                Self::PENDING,
                Self::COMMITTING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|_| write_deadline_expired())
    }

    fn stop_or_committing(&self) -> bool {
        self.0.compare_exchange(
            Self::PENDING,
            Self::STOPPED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) == Err(Self::COMMITTING)
    }
}

fn write_deadline_expired() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::CLIENT_DEADLINE_EXCEEDED,
        "OwnerFs HIXL write deadline expired",
    )
}

struct WriteRequest {
    home: String,
    client: OwnerFilesClient<Channel>,
    access: RootAccess,
    handle: OwnerHandle,
    offset: u64,
    bytes: Vec<u8>,
    options: WriteOptions,
    keep_next: bool,
    deadline: Instant,
}

impl OwnerHixlReader {
    fn write_deadline(&self) -> afs_error::Result<Instant> {
        Instant::now().checked_add(self.timeout).ok_or_else(|| {
            afs_error::Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "OwnerFs HIXL write deadline overflows",
            )
        })
    }

    async fn write_inner(
        self: Arc<Self>,
        request: WriteRequest,
        dispatch: Arc<WriteDispatch>,
    ) -> afs_error::Result<Option<usize>> {
        let Some(mut lease) = self
            .acquire_for(
                &request.home,
                &request.client,
                &request.access,
                request.deadline,
                if self.reverse_writes {
                    LeaseUse::Reverse
                } else {
                    LeaseUse::Write(Some(&request.handle))
                },
            )
            .await?
        else {
            return Ok(None);
        };
        if !lease.session.reply.buffered_write_supported {
            return Ok(None);
        }
        let (lane_id, remote, slot_bytes, slots) = self.read_lane(&lease.session)?;
        let capacity = slot_bytes.saturating_mul(slots);
        let capacity = if self.reverse_writes {
            capacity.min(crate::node::storage::MAX_TRANSFER_BYTES)
        } else {
            capacity
        };
        if request.bytes.len() > capacity {
            lease
                .guard
                .return_write_window(&lease.session, self.timeout)
                .await?;
            // Splitting a logical write could interleave appends or turn a
            // failed write into a partial side effect. Auto may choose gRPC.
            return if self.policy.mode == DataMode::Auto {
                Ok(None)
            } else {
                Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                    "OwnerFs HIXL write exceeds one ticket's lane capacity",
                ))
            };
        }
        if self.reverse_writes {
            let (count, _) = self
                .reverse_transfer(
                    &mut lease,
                    ReverseRequest {
                        access: &request.access,
                        handle: request.handle,
                        offset: request.offset,
                        length: request.bytes.len(),
                        snapshot_profile: false,
                        write: Some(ReverseWrite {
                            data: &request.bytes,
                            kill_suidgid: request.options.kill_suidgid,
                            dispatch: &dispatch,
                        }),
                        deadline: request.deadline,
                    },
                )
                .await?;
            return Ok(Some(count));
        }
        let lane = self
            .native
            .lane(lane_id)
            .ok_or_else(|| protocol_error("OwnerFs HIXL local write lane is absent"))?;
        let length = u32::try_from(request.bytes.len())
            .map_err(|_| protocol_error("OwnerFs HIXL write length overflow"))?;
        let (algorithm, digest) = body_checksum(&lease.session.reply, &request.bytes)?;
        let prepare = OwnerPrepareWriteHixlRequest {
            session_id: lease.session.reply.session_id,
            write_id: self.next_read_id()?,
            access: Some(request.access),
            handle: Some(request.handle),
            offset: request.offset,
            length,
            kill_suidgid: request.options.kill_suidgid,
            data_checksum: digest,
            data_checksum_algorithm: algorithm,
            lane_id: u32::try_from(lane_id)
                .map_err(|_| protocol_error("OwnerFs HIXL lane overflow"))?,
            slot_bytes: u64::try_from(slot_bytes)
                .map_err(|_| protocol_error("OwnerFs HIXL window length overflow"))?,
        };
        // A writer cannot piggyback a release on Prepare. Drain a parked read
        // before the write reserves from the same Home export pool.
        if lease.guard.has_pending_read_release() {
            lease
                .guard
                .flush_parked(&lease.session, self.timeout, self.metrics.as_ref())
                .await?;
            if lease.session.retired.load(Ordering::Acquire) {
                return Err(super::unresolved_session());
            }
        }
        if lease.guard.write_window.as_ref().is_some_and(|window| {
            !window.matches_lane(&prepare, &remote)
                || prepare.access.as_ref() != Some(&window.access)
                || prepare.handle.as_ref() != Some(&window.handle)
                || window.capacity < request.bytes.len()
                || Instant::now() >= window.expires
        }) {
            lease
                .guard
                .return_write_window(&lease.session, self.timeout)
                .await?;
        }
        let (current, token, windows) = if let Some(mut window) = lease.guard.write_window.take() {
            let windows = window.prefix(request.bytes.len());
            (
                window.reservation,
                Some(window.descriptor.write_id),
                Some(windows),
            )
        } else {
            // Another slot may have spent the final credit after admission.
            // No Prepare, DMA or Commit has been attempted for this write.
            let Some(current) = lease.session.write_budget.try_reserve() else {
                return Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                    "OwnerFs HIXL control session write ticket budget is full",
                ));
            };
            (current, None, None)
        };
        let mut ticket = PendingWrite::new(lease, &prepare, &remote, current, token);
        let windows = if let Some(windows) = windows {
            windows
        } else {
            ticket.current.mark_sent();
            let started = Instant::now();
            let reply = write_rpc_with_retry(
                &ticket.lease.session.client,
                &prepare,
                request.deadline,
                |mut client, command| async move { client.prepare_write_hixl(command).await },
            )
            .await;
            match reply.and_then(|reply| validate_write_slots(&prepare, &reply, &remote, slots)) {
                Ok(windows) => {
                    ticket.lease.session.record_home_activity(started);
                    windows
                }
                Err(error) => {
                    // The reply may have been lost or malformed. Clean up with
                    // only the locally selected session, write ID and generation.
                    let _ = ticket.abort(false, self.write_deadline()?).await;
                    // Preserve the Prepare-failure fence even if Abort replied.
                    ticket.resolved = false;
                    return Err(error);
                }
            }
        };
        let deadline = request.deadline;
        let remote_engine = remote.engine_id.clone();
        let transfer = tokio::task::spawn_blocking(move || {
            lane.write_batch(
                TransferRole::Accessor,
                &remote_engine,
                &windows,
                request.bytes,
                deadline,
            )
        })
        .await;
        let (error, unknown) = match transfer {
            Ok(Ok(())) => {
                // Every retry carries the same Commit. Once an attempt is
                // ambiguous, only Home's receipt or fence resolves the write.
                // A successor can coexist with the current write's receipt.
                // Reserve it before fixing the immutable Commit request.
                if request.keep_next {
                    ticket.reserve_successor();
                }
                let commit_deadline = match dispatch.begin_commit(deadline) {
                    Ok(commit_deadline) => commit_deadline,
                    Err(error) => {
                        let _ = ticket.abort(false, self.write_deadline()?).await;
                        return Err(error);
                    }
                };
                if let Some(successor) = &mut ticket.successor {
                    successor.mark_sent();
                }
                let mut ambiguous = false;
                let started = Instant::now();
                let reply = write_rpc_with_retry_observing(
                    &ticket.lease.session.client,
                    &ticket.finish,
                    commit_deadline,
                    |error| ambiguous |= commit_needs_recovery(error),
                    |mut client, command| async move { client.commit_write_hixl(command).await },
                )
                .await;
                let reply = match reply {
                    Ok(reply) if reply.written <= length => reply,
                    Err(error) if !ambiguous => {
                        if write_was_not_executed(&error) {
                            ticket.resolved = true;
                            ticket.release_successor();
                        } else {
                            ticket.cancel_successor(self.timeout);
                        }
                        return Err(error);
                    }
                    result => {
                        let cause = match result {
                            Ok(_) => {
                                protocol_error("OwnerFs HIXL written count exceeds request length")
                            }
                            Err(error) => error,
                        };
                        if let Ok(outcome) = ticket.recover(deadline, length).await {
                            return outcome.and_then(written_count);
                        }
                        ticket.recover_in_background(length, self.timeout);
                        return Err(afs_error::Error::coded(
                            afs_error::NODE_OWNER_WRITE_UNKNOWN,
                            format!("OwnerFs HIXL write outcome is unknown: {cause}"),
                        ));
                    }
                };
                ticket.lease.session.record_home_activity(started);
                ticket.resolved = true;
                if let Some(next) = reply.next_window {
                    // Commit is already done. An unusable successor cannot
                    // turn the acknowledged file write into a failed write.
                    if let Ok(window) = WriteWindow::new(
                        &prepare,
                        &ticket.finish,
                        &remote,
                        slots,
                        next,
                        self.release_park,
                        &mut ticket.successor,
                    ) {
                        ticket.lease.guard.write_window = Some(window);
                    } else {
                        if !ticket.finish.request_next {
                            ticket.lease.session.poisoned.store(true, Ordering::Release);
                        }
                        ticket.cancel_successor(self.timeout);
                    }
                } else {
                    ticket.release_successor();
                }
                return written_count(reply.written);
            }
            // The native API uses the same in-flight bit for READ and WRITE.
            Ok(Err(error)) => {
                let unknown = error.read_may_be_in_flight;
                (runtime_error(error), unknown)
            }
            Err(error) => (write_worker_error(error), true),
        };
        if unknown {
            ticket
                .lease
                .session
                .unresolved_io
                .store(true, Ordering::Release);
        }
        let _ = ticket.abort(unknown, self.write_deadline()?).await;
        if unknown {
            let _ = tokio::task::spawn_blocking(move || self.native.quarantine()).await;
        }
        Err(error)
    }
}

fn written_count(written: u32) -> afs_error::Result<Option<usize>> {
    usize::try_from(written)
        .map(Some)
        .map_err(|_| protocol_error("OwnerFs HIXL written count overflow"))
}

fn commit_needs_recovery(error: &afs_error::Error) -> bool {
    !write_was_not_executed(error)
        && (write_status_requires_execution_evidence(error)
            || error.code() == afs_error::NODE_OWNER_WRITE_UNKNOWN)
}

fn body_checksum(
    reply: &super::OwnerNegotiateHixlReply,
    data: &[u8],
) -> afs_error::Result<(i32, Vec<u8>)> {
    let algorithm = SlotChecksum::from_reply(reply.slot_checksum_algorithm)
        .ok_or_else(|| protocol_error("OwnerFs HIXL write checksum is unsupported"))?;
    Ok((algorithm.wire() as i32, algorithm.digest(data)))
}

/// Single-use export grant received over the authenticated session. The
/// session lease serializes consumption and return, including idle cleanup.
pub(super) struct WriteWindow {
    access: RootAccess,
    handle: OwnerHandle,
    descriptor: OwnerPrepareWriteHixlReply,
    windows: Vec<(u64, usize)>,
    capacity: usize,
    expires: Instant,
    reservation: WriteTicketReservation,
}

impl WriteWindow {
    fn new(
        request: &OwnerPrepareWriteHixlRequest,
        finish: &OwnerFinishWriteHixlRequest,
        lane: &HixlLane,
        max_slots: usize,
        descriptor: OwnerPrepareWriteHixlReply,
        park: Duration,
        successor: &mut Option<WriteTicketReservation>,
    ) -> afs_error::Result<Self> {
        if !finish.request_next
            || descriptor.write_id.is_empty()
            || descriptor.write_id.len() > 256
            || descriptor.write_id == request.write_id
            || descriptor.write_id == finish.window_token
        {
            return Err(protocol_error("OwnerFs HIXL successor token is invalid"));
        }
        let access = request
            .access
            .clone()
            .ok_or_else(|| protocol_error("OwnerFs HIXL write access is absent"))?;
        let handle = request
            .handle
            .clone()
            .ok_or_else(|| protocol_error("OwnerFs HIXL write handle is absent"))?;
        let windows =
            checked_write_slots(request, &descriptor, lane, max_slots, &descriptor.write_id)?;
        let capacity = windows
            .iter()
            .try_fold(0_usize, |total, (_, len)| total.checked_add(*len))
            .ok_or_else(|| protocol_error("OwnerFs HIXL write window capacity overflows"))?;
        let expires = Instant::now()
            .checked_add(park)
            .ok_or_else(|| protocol_error("OwnerFs HIXL write window expiry overflows"))?;
        Ok(Self {
            access,
            handle,
            descriptor,
            windows,
            capacity,
            expires,
            reservation: successor
                .take()
                .ok_or_else(|| protocol_error("OwnerFs HIXL successor has no ticket credit"))?,
        })
    }

    pub(super) fn can_reuse(&self, access: &RootAccess, handle: &OwnerHandle) -> bool {
        self.access == *access && self.handle == *handle && Instant::now() < self.expires
    }

    fn matches_lane(&self, request: &OwnerPrepareWriteHixlRequest, lane: &HixlLane) -> bool {
        self.descriptor.session_id == request.session_id
            && self.descriptor.lane_id == request.lane_id
            && self.descriptor.engine_id == lane.engine_id
            && self.descriptor.engine_generation == lane.engine_generation
    }

    pub(super) fn token(&self) -> &str {
        &self.descriptor.write_id
    }

    pub(super) fn expires(&self) -> Instant {
        self.expires
    }

    fn prefix(&mut self, mut remaining: usize) -> Vec<(u64, usize)> {
        let mut windows = std::mem::take(&mut self.windows);
        windows.retain_mut(|(_, length)| {
            *length = (*length).min(remaining);
            remaining -= *length;
            *length != 0
        });
        windows
    }
}

impl HomeSlot {
    fn clear_write_session_if_idle(&mut self) {
        if self.write_window.is_none() && !self.has_pending_read_release() {
            self.session = None;
        }
    }

    pub(super) async fn return_write_window(
        &mut self,
        session: &HomeSession,
        timeout: Duration,
    ) -> afs_error::Result<()> {
        let Some(window) = self.write_window.as_ref() else {
            return Ok(());
        };
        // Keep the original token and slot's session reference through an RPC
        // failure or cancellation by the caller's Close budget.
        let fence = WindowReturnFence::new(&session.poisoned);
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| protocol_error("OwnerFs HIXL write return deadline overflows"))?;
        abort_write(
            session,
            window.descriptor.engine_generation,
            window.token(),
            false,
            deadline,
        )
        .await?;
        if let Some(window) = self.write_window.take() {
            window.reservation.release();
        }
        fence.acknowledge();
        Ok(())
    }
}

struct WindowReturnFence<'a> {
    poisoned: &'a AtomicBool,
    acknowledged: bool,
}

impl<'a> WindowReturnFence<'a> {
    fn new(poisoned: &'a AtomicBool) -> Self {
        Self {
            poisoned,
            acknowledged: false,
        }
    }

    fn acknowledge(mut self) {
        self.acknowledged = true;
    }
}

impl Drop for WindowReturnFence<'_> {
    fn drop(&mut self) {
        if !self.acknowledged {
            self.poisoned.store(true, Ordering::Release);
        }
    }
}

impl ParkedFlush {
    pub(super) async fn run_write(
        self,
        slot: Arc<Mutex<HomeSlot>>,
        token: String,
        expires: Instant,
    ) {
        tokio::time::sleep_until(expires.into()).await;
        let Ok(_permit) = self.pool.permits.clone().acquire_owned().await else {
            return;
        };
        let mut guard = slot.lock_owned().await;
        if let Some(session) = guard.session.clone()
            && guard
                .write_window
                .as_ref()
                .is_some_and(|window| window.token() == token && window.expires == expires)
        {
            let _ = guard.return_write_window(&session, self.timeout).await;
            guard.clear_write_session_if_idle();
        }
    }
}

async fn abort_write(
    session: &HomeSession,
    engine_generation: u64,
    write_id: &str,
    unknown: bool,
    deadline: Instant,
) -> afs_error::Result<()> {
    let abort = OwnerAbortWriteHixlRequest {
        session_id: session.reply.session_id,
        write_id: write_id.to_owned(),
        engine_generation,
        unknown,
        cancel_next: false,
        recover_commit: None,
    };
    send_abort(session, &abort, deadline).await.map(|_| ())
}

async fn send_abort(
    session: &HomeSession,
    abort: &OwnerAbortWriteHixlRequest,
    deadline: Instant,
) -> afs_error::Result<OwnerAbortWriteHixlReply> {
    let started = Instant::now();
    let reply = write_rpc_with_retry(
        &session.client,
        abort,
        deadline,
        |mut client, command| async move { client.abort_write_hixl(command).await },
    )
    .await?;
    session.record_home_activity(started);
    Ok(reply)
}

/// An unresolved transaction fences the session before dropping its lease.
/// Home must retain prepared slots on session close or expiry when native
/// completion was never reported.
struct PendingWrite {
    finish: OwnerFinishWriteHixlRequest,
    current: WriteTicketReservation,
    successor: Option<WriteTicketReservation>,
    resolved: bool,
    // Settle refundable credits before releasing the slot and admission permit.
    lease: HomeLease,
}

impl PendingWrite {
    fn new(
        lease: HomeLease,
        request: &OwnerPrepareWriteHixlRequest,
        lane: &HixlLane,
        current: WriteTicketReservation,
        token: Option<String>,
    ) -> Self {
        Self {
            finish: OwnerFinishWriteHixlRequest {
                session_id: request.session_id,
                write_id: request.write_id.clone(),
                engine_generation: lane.engine_generation,
                request_next: false,
                reused: token.as_ref().map(|_| request.clone()),
                window_token: token.unwrap_or_default(),
            },
            current,
            successor: None,
            resolved: false,
            lease,
        }
    }

    fn reserve_successor(&mut self) {
        self.successor = self.lease.session.write_budget.try_reserve();
        self.finish.request_next = self.successor.is_some();
    }

    fn release_successor(&mut self) {
        if let Some(successor) = self.successor.take() {
            successor.release();
        }
    }

    /// Only a typed receipt can establish execution or non-execution.
    async fn recover(
        &mut self,
        deadline: Instant,
        length: u32,
    ) -> afs_error::Result<afs_error::Result<u32>> {
        let request = OwnerAbortWriteHixlRequest {
            session_id: self.finish.session_id,
            write_id: self.finish.write_id.clone(),
            engine_generation: self.finish.engine_generation,
            unknown: false,
            cancel_next: true,
            recover_commit: Some(self.finish.clone()),
        };
        // Home returns promptly while Commit runs. Poll on the client without
        // occupying a server worker, within the caller's chosen deadline.
        let reply = loop {
            let timeout = remaining(deadline)?.min(WRITE_RECOVERY_RPC_TIMEOUT);
            let started = Instant::now();
            match write_rpc_once(
                &self.lease.session.client,
                request.clone(),
                timeout,
                |mut client, command| async move { client.abort_write_hixl(command).await },
            )
            .await
            {
                Ok(reply) => {
                    self.lease.session.record_home_activity(started);
                    break reply;
                }
                Err(error) if retries_prepare(&error) || transport_cancelled(&error) => {
                    let next = (Instant::now() + WRITE_RECOVERY_BACKOFF).min(deadline);
                    tokio::time::sleep_until(next.into()).await;
                }
                Err(error) => return Err(error),
            }
        };
        let outcome = match reply.recovery {
            Some(Recovery::Written(written)) if written <= length => Ok(written),
            Some(Recovery::Failure(failure)) => {
                let code = tonic::Code::from_i32(failure.grpc_code);
                if code == tonic::Code::Ok || code as i32 != failure.grpc_code {
                    return Err(protocol_error("OwnerFs HIXL invalid recovery status"));
                }
                let status =
                    tonic::Status::with_details(code, failure.message, failure.details.into());
                Err(status_to_error(status))
            }
            _ => return Err(protocol_error("OwnerFs HIXL recovery has no valid receipt")),
        };
        self.resolved = true;
        // Home can return a successful write receipt even if releasing its
        // successor failed and left that record quarantined. Home only grants
        // a successor after writing the entire body.
        if !matches!(outcome, Ok(written) if written == length) {
            self.release_successor();
        }
        Ok(outcome)
    }

    /// Resolve the original ticket while its lease still prevents session
    /// replacement. Home returns its receipt or fences the Commit before I/O.
    fn recover_in_background(self, length: u32, timeout: Duration) {
        // A follow-up request may need this same pool to observe the write.
        // Leave at least half of its I/O budget for admission and file I/O.
        let budget = BACKGROUND_WRITE_RECOVERY_BUDGET.min(timeout / 2);
        let deadline = Instant::now() + budget;
        tokio::spawn(
            async move {
                let mut ticket = self;
                let _ = ticket.recover(deadline, length).await;
                // Dropping an unresolved ticket still poisons the session.
            }
            .in_current_span(),
        );
    }

    /// Keep the lease while returning an unused successor in the background.
    /// The cancellation cannot cancel or replay the immutable file operation.
    fn cancel_successor(self, timeout: Duration) {
        if !self.finish.request_next {
            return;
        }
        tokio::spawn(
            async move {
                let mut ticket = self;
                let Some(deadline) = Instant::now().checked_add(timeout) else {
                    ticket.lease.session.poisoned.store(true, Ordering::Release);
                    return;
                };
                let request = OwnerAbortWriteHixlRequest {
                    session_id: ticket.finish.session_id,
                    write_id: ticket.finish.write_id.clone(),
                    engine_generation: ticket.finish.engine_generation,
                    unknown: false,
                    cancel_next: true,
                    recover_commit: None,
                };
                let started = Instant::now();
                let mut retry = false;
                let result = write_rpc_with_retry_observing(
                    &ticket.lease.session.client,
                    &request,
                    deadline,
                    |_| retry = true,
                    |mut client, command| async move { client.abort_write_hixl(command).await },
                )
                .await;
                if result.is_ok() {
                    ticket.lease.session.record_home_activity(started);
                    // Home removes the descriptor before releasing the grant. An
                    // acknowledged retry can hide an earlier failed release.
                    if !retry {
                        ticket.release_successor();
                    }
                } else {
                    ticket.lease.session.poisoned.store(true, Ordering::Release);
                }
            }
            .in_current_span(),
        );
    }

    async fn abort(&mut self, unknown: bool, deadline: Instant) -> afs_error::Result<()> {
        let used_cached_window = !self.finish.window_token.is_empty();
        let id = if !used_cached_window {
            &self.finish.write_id
        } else {
            &self.finish.window_token
        };
        abort_write(
            &self.lease.session,
            self.finish.engine_generation,
            id,
            unknown,
            deadline,
        )
        .await?;
        if !unknown {
            if used_cached_window {
                // Home deletes returned grants, but keeps fresh Abort tombstones.
                self.current.refund();
            }
            self.resolved = true;
        }
        Ok(())
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        if !self.resolved {
            self.lease.session.poisoned.store(true, Ordering::Release);
        }
    }
}

fn validate_write_slots(
    request: &OwnerPrepareWriteHixlRequest,
    reply: &OwnerPrepareWriteHixlReply,
    lane: &HixlLane,
    max_slots: usize,
) -> afs_error::Result<Vec<(u64, usize)>> {
    let windows = checked_write_slots(request, reply, lane, max_slots, &request.write_id)?;
    let length = usize::try_from(request.length)
        .map_err(|_| protocol_error("OwnerFs HIXL write length overflow"))?;
    if windows
        .iter()
        .try_fold(0_usize, |total, (_, len)| total.checked_add(*len))
        != Some(length)
    {
        return Err(protocol_error(
            "OwnerFs HIXL write slots do not cover the body",
        ));
    }
    Ok(windows)
}

fn checked_write_slots(
    request: &OwnerPrepareWriteHixlRequest,
    reply: &OwnerPrepareWriteHixlReply,
    lane: &HixlLane,
    max_slots: usize,
    expected_id: &str,
) -> afs_error::Result<Vec<(u64, usize)>> {
    if reply.session_id != request.session_id
        || reply.write_id != expected_id
        || reply.lane_id != request.lane_id
        || reply.engine_id != lane.engine_id
        || reply.engine_generation != lane.engine_generation
        || reply.slots.is_empty()
        || reply.slots.len() > max_slots
    {
        return Err(protocol_error(
            "OwnerFs HIXL write prepare reply identity or slot count differs",
        ));
    }
    let mut slot_ids = HashSet::with_capacity(reply.slots.len());
    let mut address_ranges = Vec::with_capacity(reply.slots.len());
    let mut windows = Vec::with_capacity(reply.slots.len());
    for OwnerHixlSlot {
        slot_id,
        slot_generation,
        address,
        length,
        checksum,
    } in &reply.slots
    {
        let end = address
            .checked_add(*length)
            .ok_or_else(|| protocol_error("OwnerFs HIXL write slot address overflow"))?;
        if *slot_id >= u64::from(lane.export_slots)
            || !slot_ids.insert(*slot_id)
            || *slot_generation == 0
            || *address == 0
            || *length == 0
            || *length > request.slot_bytes
            || !checksum.is_empty()
        {
            return Err(protocol_error("OwnerFs HIXL write slot is invalid"));
        }
        address_ranges.push((*address, end));
        windows.push((
            *address,
            usize::try_from(*length)
                .map_err(|_| protocol_error("OwnerFs HIXL write slot length overflow"))?,
        ));
    }
    address_ranges.sort_unstable();
    if address_ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
        return Err(protocol_error("OwnerFs HIXL write slots overlap"));
    }
    Ok(windows)
}

/// Replays the same immutable request under a shared stage deadline. Reserve
/// time for another attempt even when the first RPC times out.
async fn write_rpc_with_retry<Req: Clone, Reply, SendReply>(
    client: &OwnerFilesClient<Channel>,
    request: &Req,
    deadline: Instant,
    send: impl Fn(OwnerFilesClient<Channel>, tonic::Request<Req>) -> SendReply,
) -> afs_error::Result<Reply>
where
    SendReply: std::future::Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    write_rpc_with_retry_observing(client, request, deadline, |_| {}, send).await
}

async fn write_rpc_with_retry_observing<Req: Clone, Reply, SendReply>(
    client: &OwnerFilesClient<Channel>,
    request: &Req,
    deadline: Instant,
    mut observe_error: impl FnMut(&afs_error::Error),
    send: impl Fn(OwnerFilesClient<Channel>, tonic::Request<Req>) -> SendReply,
) -> afs_error::Result<Reply>
where
    SendReply: std::future::Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    const ATTEMPTS: u32 = PREPARE_ATTEMPTS as u32;
    for left in (1..=ATTEMPTS).rev() {
        let timeout = remaining(deadline)? / left;
        let error = match write_rpc_once(client, request.clone(), timeout, &send).await {
            Ok(reply) => return Ok(reply),
            Err(error) => error,
        };
        observe_error(&error);
        if left == 1
            || write_was_not_executed(&error)
            || !(retries_prepare(&error) || transport_cancelled(&error))
        {
            return Err(error);
        }
    }
    Err(protocol_error("OwnerFs HIXL write RPC produced no result"))
}

async fn write_rpc_once<Req, Reply, SendReply>(
    client: &OwnerFilesClient<Channel>,
    request: Req,
    timeout: Duration,
    send: impl FnOnce(OwnerFilesClient<Channel>, tonic::Request<Req>) -> SendReply,
) -> afs_error::Result<Reply>
where
    SendReply: std::future::Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    let mut command = afs_tracing::request_with_current_context(request);
    command.set_timeout(timeout);
    match tokio::time::timeout(timeout, send(client.clone(), command)).await {
        Ok(Ok(reply)) => Ok(reply.into_inner()),
        Ok(Err(status)) => Err(status_to_error(status)),
        Err(_) => Err(afs_error::Error::coded(
            afs_error::CLIENT_DEADLINE_EXCEEDED,
            "OwnerFs HIXL write RPC timed out",
        )),
    }
}

fn transport_cancelled(error: &afs_error::Error) -> bool {
    error.code() == afs_error::CLIENT_REMOTE_STATUS
        && error.kind() == afs_error::ErrorKind::Cancelled
}

/// No file mutation can happen before Commit, even if native DMA completion
/// is unknown. Keep these failures from poisoning the VFS file handle.
fn before_commit_error(error: afs_error::Error) -> afs_error::Error {
    use afs_error::ErrorKind;

    if write_was_not_executed(&error) {
        return error;
    }
    let code = match error.kind() {
        ErrorKind::DeadlineExceeded => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_TIMEOUT,
        ErrorKind::Unavailable if error.code() != afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_UNAVAILABLE
        }
        ErrorKind::Cancelled => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_INTERRUPTED,
        ErrorKind::Internal | ErrorKind::DataLoss | ErrorKind::Unknown => {
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO
        }
        _ => return error,
    };
    afs_error::Error::coded(
        code,
        format!("OwnerFs HIXL write failed before Commit: {error}"),
    )
}

fn write_worker_error(error: tokio::task::JoinError) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_WORKER_FAILED, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reverse_dispatch_cannot_publish_after_the_waiter_stops() {
        let deadline = Instant::now() + Duration::from_secs(1);
        let stopped = WriteDispatch::default();
        assert!(!stopped.stop_or_committing());
        assert!(stopped.begin_reverse(deadline).is_err());

        let dispatched = WriteDispatch::default();
        dispatched.begin_reverse(deadline).unwrap();
        assert!(dispatched.stop_or_committing());

        let expired = WriteDispatch::default();
        assert!(expired.begin_reverse(Instant::now()).is_err());
        assert!(!expired.stop_or_committing());
    }

    #[test]
    fn staging_failure_does_not_fence_the_file_handle() {
        let error = afs_error::Error::coded(
            afs_error::CLIENT_PROTOCOL_VIOLATION,
            "Prepare returned a malformed descriptor",
        );
        let error = before_commit_error(error);
        assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO);
        assert_eq!(crate::error::errno(&error), libc::EIO);
    }

    #[test]
    fn write_body_checksum_requires_a_negotiated_algorithm() {
        use afs_protocol::node_data::HixlSlotChecksumAlgorithm;

        let body = b"123456789";
        let mut reply = super::super::OwnerNegotiateHixlReply {
            buffered_write_supported: true,
            slot_checksum_algorithm: HixlSlotChecksumAlgorithm::Crc32c as i32,
            ..Default::default()
        };
        assert_eq!(
            body_checksum(&reply, body).unwrap(),
            (
                HixlSlotChecksumAlgorithm::Crc32c as i32,
                0xe306_9283_u32.to_le_bytes().to_vec()
            )
        );
        reply.slot_checksum_algorithm = HixlSlotChecksumAlgorithm::Blake3 as i32;
        let blake = blake3::hash(body).as_bytes().to_vec();
        assert_eq!(
            body_checksum(&reply, body).unwrap(),
            (HixlSlotChecksumAlgorithm::Blake3 as i32, blake)
        );
        for algorithm in [HixlSlotChecksumAlgorithm::Unspecified as i32, i32::MAX] {
            reply.slot_checksum_algorithm = algorithm;
            assert!(body_checksum(&reply, body).is_err());
        }
    }

    #[test]
    fn interrupted_window_return_fences_the_original_session() {
        let poisoned = AtomicBool::new(false);
        drop(WindowReturnFence::new(&poisoned));
        assert!(poisoned.load(Ordering::Acquire));

        let poisoned = AtomicBool::new(false);
        WindowReturnFence::new(&poisoned).acknowledge();
        assert!(!poisoned.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn failed_window_abort_keeps_the_original_slot_session_and_credit() {
        let session = Arc::new(HomeSession {
            last_home_activity: Instant::now().into(),
            local_generation: 1,
            lane: 0,
            reply: super::super::OwnerNegotiateHixlReply {
                session_id: 9,
                ..Default::default()
            },
            client: OwnerFilesClient::new(
                Channel::from_static("http://127.0.0.1:1").connect_lazy(),
            ),
            write_budget: Default::default(),
            poisoned: Default::default(),
            release_fenced: Default::default(),
            unresolved_io: Default::default(),
            retired: Default::default(),
        });
        let mut reservation = session.write_budget.try_reserve().unwrap();
        reservation.mark_sent();
        let mut slot = HomeSlot {
            session: Some(session.clone()),
            write_window: Some(WriteWindow {
                access: RootAccess::default(),
                handle: OwnerHandle::default(),
                descriptor: OwnerPrepareWriteHixlReply {
                    session_id: session.reply.session_id,
                    write_id: "window-original".into(),
                    engine_generation: 6,
                    ..Default::default()
                },
                windows: vec![(64, 8)],
                capacity: 8,
                expires: Instant::now(),
                reservation,
            }),
            ..Default::default()
        };
        assert!(
            slot.return_write_window(&session, Duration::ZERO)
                .await
                .is_err()
        );
        slot.clear_write_session_if_idle();
        assert!(Arc::ptr_eq(slot.session.as_ref().unwrap(), &session));
        assert_eq!(
            slot.write_window.as_ref().unwrap().token(),
            "window-original"
        );
        assert!(session.write_budget.has_tickets());
        assert!(session.poisoned.load(Ordering::Acquire));
    }

    #[test]
    fn cached_window_moves_the_last_credit_into_the_next_write() {
        use super::super::write_budget::{MAX_SESSION_WRITE_TICKETS, WriteTicketBudget};

        let budget = WriteTicketBudget::default();
        for _ in 1..MAX_SESSION_WRITE_TICKETS {
            budget.try_reserve().unwrap().mark_sent();
        }
        let mut successor = budget.try_reserve();
        successor.as_mut().unwrap().mark_sent();
        let lane = HixlLane {
            lane_id: 0,
            engine_id: "127.0.0.1:7930".into(),
            engine_generation: 6,
            window_bytes: 8,
            export_slots: 1,
        };
        let request = OwnerPrepareWriteHixlRequest {
            session_id: 9,
            write_id: "write-1".into(),
            access: Some(RootAccess::default()),
            handle: Some(OwnerHandle::default()),
            length: 4,
            slot_bytes: 8,
            ..Default::default()
        };
        let finish = OwnerFinishWriteHixlRequest {
            request_next: true,
            ..Default::default()
        };
        let descriptor = OwnerPrepareWriteHixlReply {
            session_id: request.session_id,
            write_id: "window-successor".into(),
            engine_id: lane.engine_id.clone(),
            engine_generation: lane.engine_generation,
            slots: vec![OwnerHixlSlot {
                slot_generation: 1,
                address: 64,
                length: 8,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut malformed = descriptor.clone();
        malformed.engine_generation += 1;
        assert!(
            WriteWindow::new(
                &request,
                &finish,
                &lane,
                1,
                malformed,
                Duration::from_secs(1),
                &mut successor,
            )
            .is_err()
        );
        assert!(successor.is_some(), "keep credit until Abort is confirmed");

        let mut window = WriteWindow::new(
            &request,
            &finish,
            &lane,
            1,
            descriptor,
            Duration::from_secs(1),
            &mut successor,
        )
        .unwrap();
        assert!(successor.is_none());
        assert_eq!(window.prefix(4), [(64, 4)]);
        let current = window.reservation;
        assert!(budget.try_reserve().is_none());
        drop(current);
        assert!(budget.is_full(), "the next Commit leaves a receipt");
    }

    #[test]
    fn validates_all_write_windows_before_native_transfer() {
        let lane = HixlLane {
            lane_id: 1,
            engine_id: "127.0.0.1:7930".into(),
            engine_generation: 6,
            window_bytes: 8,
            export_slots: 2,
        };
        let request = OwnerPrepareWriteHixlRequest {
            session_id: 9,
            write_id: "write-1".into(),
            lane_id: lane.lane_id,
            length: 10,
            slot_bytes: 8,
            ..Default::default()
        };
        let reply = OwnerPrepareWriteHixlReply {
            session_id: request.session_id,
            write_id: request.write_id.clone(),
            lane_id: lane.lane_id,
            engine_id: lane.engine_id.clone(),
            engine_generation: lane.engine_generation,
            slots: vec![
                OwnerHixlSlot {
                    slot_id: 1,
                    slot_generation: 2,
                    address: 128,
                    length: 8,
                    checksum: vec![],
                },
                OwnerHixlSlot {
                    slot_id: 0,
                    slot_generation: 1,
                    address: 64,
                    length: 2,
                    checksum: vec![],
                },
            ],
        };
        assert_eq!(
            validate_write_slots(&request, &reply, &lane, 2).unwrap(),
            [(128, 8), (64, 2)],
            "wire order determines each slot's slice of the body",
        );
        let mutations: [fn(&mut OwnerPrepareWriteHixlReply); 9] = [
            |reply| reply.session_id += 1,
            |reply| reply.engine_generation += 1,
            |reply| reply.write_id.push('x'),
            |reply| reply.slots[1].slot_generation = 0,
            |reply| reply.slots[1].slot_id = 1,
            |reply| reply.slots[1].address = 127,
            |reply| reply.slots[1].address = u64::MAX,
            |reply| reply.slots[1].length = 1,
            |reply| reply.slots[1].length = 9,
        ];
        for mutate in mutations {
            let mut bad = reply.clone();
            mutate(&mut bad);
            assert_eq!(
                validate_write_slots(&request, &bad, &lane, 2)
                    .unwrap_err()
                    .code(),
                afs_error::CLIENT_PROTOCOL_VIOLATION,
            );
        }
    }
}
