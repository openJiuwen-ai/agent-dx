//! Directional, disposable data-plane checks independent of file windows.

use super::*;
use crate::node::data_plane::hixl::runtime_error;
use crate::node::rpc::data::owner_hixl::probe::{PROBE_BYTES, probe_payload};
use afs_protocol::node_data::OwnerProbeHixlRequest;

/// A caller can disappear before its native worker. Keep the pool pinned and
/// exclude another probe on that Home until terminal cleanup or fencing.
struct ActiveProbe(Arc<HomePool>);

impl ActiveProbe {
    fn enter(pool: Arc<HomePool>) -> afs_error::Result<Self> {
        if pool.probe_active.swap(true, Ordering::AcqRel) {
            return Err(afs_error::Error::coded(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "HIXL probe still active for this Home",
            ));
        }
        Ok(Self(pool))
    }
}

impl Drop for ActiveProbe {
    fn drop(&mut self) {
        self.0.probe_active.store(false, Ordering::Release);
    }
}

impl OwnerHixlReader {
    pub(super) async fn probe(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        write: bool,
        deadline: Instant,
    ) -> afs_error::Result<()> {
        let pool = self.home_pool(home).ok_or_else(unresolved_session)?;
        let active = ActiveProbe::enter(pool)?;
        let purpose = if write {
            LeaseUse::Write(None)
        } else {
            LeaseUse::ReadProbe
        };
        let lease = self
            .acquire_probe(home, client, access, deadline, purpose)
            .await?
            .ok_or_else(probe_unsupported)?;
        if write && !lease.session.reply.buffered_write_supported {
            return Err(probe_unsupported());
        }
        let (lane, remote, capacity, slots) = self.read_lane(&lease.session)?;
        if capacity < PROBE_BYTES || slots == 0 || self.native.lane(lane).is_none() {
            return Err(probe_unsupported());
        }
        if lease.guard.has_pending_read_release() || lease.guard.write_window.is_some() {
            return Err(unresolved_session());
        }
        let checksum = SlotChecksum::from_reply(lease.session.reply.slot_checksum_algorithm)
            .ok_or_else(|| protocol_error("HIXL probe checksum not negotiated"))?;
        let request = OwnerProbeHixlRequest {
            session_id: lease.session.reply.session_id,
            read_id: self.next_read_id()?,
            access: Some(access.clone()),
            lane_id: remote.lane_id,
            write,
            finish: None,
        };
        let (waiter, _waiting) = tokio::sync::oneshot::channel::<()>();
        let probe = Probe {
            active,
            waiter,
            lease,
            request,
            remote,
            checksum,
            native: self.native.clone(),
            permits: self.receive_permits.clone(),
            deadline,
        };
        // Keep the receiver alive only while the caller is waiting. Cancellation
        // stops preparation, but a dispatched DMA must run to a known outcome.
        tokio::time::timeout_at(deadline.into(), tokio::spawn(probe.run()))
            .await
            .map_err(|_| probe_timeout())?
            .map_err(|error| {
                afs_error::Error::coded(afs_error::NODE_TRANSFER_INTERNAL, error.to_string())
            })?
    }
}

fn probe_unsupported() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_UNSUPPORTED,
        "HIXL probe unsupported",
    )
}

fn probe_timeout() -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_DEADLINE_EXCEEDED, "HIXL probe timed out")
}

struct Probe {
    waiter: tokio::sync::oneshot::Sender<()>,
    lease: HomeLease,
    request: OwnerProbeHixlRequest,
    remote: HixlLane,
    checksum: SlotChecksum,
    native: Arc<dyn TransferRuntime>,
    permits: Vec<Arc<tokio::sync::Semaphore>>,
    deadline: Instant,
    // Drop the exclusion guard after the lease has returned its permit.
    active: ActiveProbe,
}

impl Probe {
    async fn rpc(&self) -> afs_error::Result<OwnerPrepareReadHixlReply> {
        let mut command = afs_tracing::request_with_current_context(self.request.clone());
        command.set_timeout(remaining(self.deadline)?);
        let mut client = self.lease.session.client.clone();
        let started = Instant::now();
        let reply = tokio::time::timeout_at(self.deadline.into(), client.probe_hixl(command))
            .await
            .map_err(|_| probe_timeout())?
            .map_err(|status| {
                if status.code() == tonic::Code::Unimplemented {
                    probe_unsupported()
                } else {
                    status_to_error(status)
                }
            })?;
        self.lease.session.record_home_activity(started);
        Ok(reply.into_inner())
    }

    async fn run(mut self) -> afs_error::Result<()> {
        let result = self.transfer().await;
        if let Some(cleanup) = self.lease.guard.cleanup.as_ref() {
            // Cleanup has its own bounded budget even after the caller timed out.
            // Failed acknowledgements stay attached to the original lease for
            // HomeLease's retry path. Never free an unknown native transfer.
            let session = &self.lease.session;
            if release_slots(session, cleanup, RELEASE_RETRY_RPC_TIMEOUT)
                .await
                .is_ok()
            {
                self.lease.guard.cleanup = None;
            } else {
                session.release_fenced.store(true, Ordering::Release);
                session.poisoned.store(true, Ordering::Release);
            }
        }
        result
    }

    async fn transfer(&mut self) -> afs_error::Result<()> {
        if self.waiter.is_closed() {
            return Err(probe_timeout());
        }
        let ticket =
            ReadTicket::for_prepare(&self.lease.session, &self.request.read_id, &self.remote);
        // A lost Prepare can still publish. The ordinary release path tombstones
        // our locally selected ID even if the release beats the preparation.
        self.lease.guard.cleanup = Some(ticket.release(HixlReleaseOutcome::NotSubmitted, false));
        let reply = match self.rpc().await {
            Ok(reply) => reply,
            Err(error) if is_unsupported(&error) => {
                self.lease.guard.cleanup = None;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let slot = validate_probe(&self.request, &reply, &self.remote, self.checksum)?;
        if self.waiter.is_closed() {
            return Err(probe_timeout());
        }
        if !self
            .active
            .0
            .health()
            .current(&self.lease.session.reply.home_session_id)
        {
            return Err(unresolved_session());
        }
        remaining(self.deadline)?;
        self.lease.guard.cleanup = Some(ticket.release(HixlReleaseOutcome::Unknown, false));
        let transfer = if self.request.write {
            self.push(slot.address).await
        } else {
            self.pull(slot).await
        };
        if let Err((error, outcome)) = transfer {
            self.lease.guard.cleanup = Some(ticket.release(outcome, false));
            self.lease.session.poisoned.store(true, Ordering::Release);
            if outcome == HixlReleaseOutcome::Unknown {
                self.lease
                    .session
                    .unresolved_io
                    .store(true, Ordering::Release);
                if self.request.write {
                    let runtime = self.native.clone();
                    let lane = self.lease.session.lane;
                    let _ =
                        tokio::task::spawn_blocking(move || runtime.quarantine_lane(lane)).await;
                }
            }
            return Err(error);
        }
        let finish = ticket.release(HixlReleaseOutcome::Completed, !self.request.write);
        // A lost verification reply cannot prove success. It is safe to retry
        // just resource cleanup because DMA has already completed.
        self.lease.guard.cleanup = Some(finish.clone());
        self.request.finish = Some(finish);
        let ack = self.rpc().await?;
        if ack != OwnerPrepareReadHixlReply::default() {
            return Err(protocol_error("unexpected HIXL probe acknowledgement"));
        }
        self.lease.guard.cleanup = None;
        let session = &self.lease.session;
        if !self
            .active
            .0
            .health()
            .current(&session.reply.home_session_id)
            || session.poisoned.load(Ordering::Acquire)
            || session.retired.load(Ordering::Acquire)
            || session.unresolved_io.load(Ordering::Acquire)
            || session.release_fenced.load(Ordering::Acquire)
        {
            return Err(unresolved_session());
        }
        remaining(self.deadline)?;
        Ok(())
    }

    async fn push(&self, address: u64) -> Result<(), (afs_error::Error, HixlReleaseOutcome)> {
        let lane = self
            .native
            .lane(self.lease.session.lane)
            .ok_or_else(|| (unresolved_session(), HixlReleaseOutcome::NotSubmitted))?;
        let payload = probe_payload(&self.request);
        let engine = self.remote.engine_id.clone();
        let deadline = self.deadline;
        match tokio::task::spawn_blocking(move || {
            lane.write_batch(&engine, &[(address, PROBE_BYTES)], payload, deadline)
        })
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                let outcome = if error.read_may_be_in_flight {
                    HixlReleaseOutcome::Unknown
                } else {
                    HixlReleaseOutcome::NotSubmitted
                };
                Err((runtime_error(error), outcome))
            }
            Err(_) => Err((unresolved_session(), HixlReleaseOutcome::Unknown)),
        }
    }

    async fn pull(
        &self,
        slot: &OwnerHixlSlot,
    ) -> Result<(), (afs_error::Error, HixlReleaseOutcome)> {
        let window = ReadWindow {
            address: slot.address,
            length: slot.length,
            checksum: slot.checksum.clone(),
        };
        match read_batch(
            &self.native,
            &self.permits,
            None,
            None,
            self.lease.session.lane,
            self.remote.engine_id.clone(),
            vec![window],
            self.checksum,
            self.deadline,
        )
        .await
        {
            Ok(ReadBody::Copied(bytes)) if bytes == probe_payload(&self.request) => Ok(()),
            Ok(_) => Err((
                protocol_error("HIXL probe data differs"),
                HixlReleaseOutcome::Completed,
            )),
            Err(failure) => {
                let outcome = match failure.completion {
                    Completion::NotSubmitted => HixlReleaseOutcome::NotSubmitted,
                    Completion::Completed => HixlReleaseOutcome::Completed,
                    Completion::Unknown => HixlReleaseOutcome::Unknown,
                };
                Err((failure.error, outcome))
            }
        }
    }
}

fn validate_probe<'a>(
    request: &OwnerProbeHixlRequest,
    reply: &'a OwnerPrepareReadHixlReply,
    lane: &HixlLane,
    checksum: SlotChecksum,
) -> afs_error::Result<&'a OwnerHixlSlot> {
    let [slot] = reply.slots.as_slice() else {
        return Err(protocol_error("HIXL probe requires one slot"));
    };
    if reply.session_id != request.session_id
        || reply.read_id != request.read_id
        || reply.lane_id != request.lane_id
        || reply.engine_id != lane.engine_id
        || reply.engine_generation != lane.engine_generation
        || reply.read != PROBE_BYTES as u64
        || reply.eof
        || slot.length != reply.read
        || slot.checksum != checksum.digest(&probe_payload(request))
    {
        return Err(protocol_error("HIXL probe identity or payload mismatch"));
    }
    checked_slot_length(
        slot.address,
        slot.slot_generation,
        slot.length,
        slot.checksum.len(),
        PROBE_BYTES,
        checksum,
    )?;
    Ok(slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_stale_content_and_overflow_before_dma() {
        let mut request = OwnerProbeHixlRequest {
            session_id: 3,
            read_id: "fresh".into(),
            ..Default::default()
        };
        let lane = HixlLane {
            engine_id: "home".into(),
            engine_generation: 9,
            ..Default::default()
        };
        let checksum = SlotChecksum::Blake3;
        let mut reply = OwnerPrepareReadHixlReply {
            session_id: 3,
            read_id: request.read_id.clone(),
            engine_id: lane.engine_id.clone(),
            engine_generation: 9,
            read: PROBE_BYTES as u64,
            slots: vec![OwnerHixlSlot {
                slot_generation: 2,
                address: 4096,
                length: PROBE_BYTES as u64,
                checksum: checksum.digest(&probe_payload(&request)),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(validate_probe(&request, &reply, &lane, checksum).is_ok());
        reply.slots[0].address = u64::MAX;
        assert!(validate_probe(&request, &reply, &lane, checksum).is_err());
        reply.slots[0].address = 4096;
        request.write = true;
        assert!(validate_probe(&request, &reply, &lane, checksum).is_err());
        request.write = false;
        request.read_id = "next".into();
        reply.read_id = request.read_id.clone();
        assert!(validate_probe(&request, &reply, &lane, checksum).is_err());
    }
}
