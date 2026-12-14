//! Bounded direct READs on the thread that owns the ACL context.
use super::{
    HIXL_TIMEOUT, HixlError, HixlErrorKind, HixlPhase, NativeBackend, NativeCallError, PinnedRead,
    QueuedRead, ReadPlan, RuntimeCore, RuntimeState, RuntimeStatus, update_status,
};
use std::sync::RwLock;
use std::sync::mpsc::SyncSender;
use std::time::Instant;

struct InFlight {
    id: u64,
    plan: ReadPlan,
    deadline: Instant,
    reply: SyncSender<Result<PinnedRead, HixlError>>,
}

pub(super) struct ReadPipeline {
    pending: Vec<InFlight>,
}

impl ReadPipeline {
    pub(super) fn new(depth: usize) -> Self {
        Self {
            pending: Vec::with_capacity(depth),
        }
    }

    pub(super) fn pending(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn submit<B: NativeBackend>(&mut self, core: &mut RuntimeCore<B>, read: QueuedRead) {
        let QueuedRead {
            role: _,
            peer,
            windows,
            output,
            queued_at,
            deadline,
            reply,
        } = read;
        let phase = HixlPhase::SubmitRead;
        let result = (|| {
            let plan = core.prepare_read(&peer, &windows, output, queued_at.elapsed())?;
            let timeout = core.transfer_timeout(deadline, phase, &plan.slots)?;
            let id = core
                .backend
                .submit_read(&plan.windows, &peer, timeout)
                .map_err(|error| core.transfer_failure(&plan.slots, phase, error))?;
            Ok((id, plan))
        })();
        match result {
            Ok((id, plan)) => {
                self.pending.push(InFlight {
                    id,
                    plan,
                    deadline,
                    reply,
                });
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }

    pub(super) fn poll<B: NativeBackend>(
        &mut self,
        core: &mut RuntimeCore<B>,
        status: &RwLock<RuntimeStatus>,
    ) {
        let mut index = 0;
        while index < self.pending.len() {
            if core.state != RuntimeState::Running {
                // A different request or an explicit quarantine fenced this generation.
                core.quarantine_generation();
                update_status(status, core.status());
                for read in self.pending.drain(..) {
                    let error = HixlError::new(
                        HixlPhase::CompleteRead,
                        HixlErrorKind::EnginePoisoned,
                        None,
                        "HIXL generation fenced with an outstanding async READ",
                    )
                    .with_read_in_flight();
                    let _ = read.reply.send(Err(error));
                }
                break;
            }
            let read = &mut self.pending[index];
            let terminal = match core.backend.poll_read(read.id, &mut read.plan.addresses) {
                Ok(None) if Instant::now() < read.deadline => {
                    index += 1;
                    continue;
                }
                Ok(None) => Err(NativeCallError {
                    status: Some(HIXL_TIMEOUT),
                    accepted: true,
                    message: "HIXL async READ still pending at deadline".into(),
                }),
                Ok(Some(timing)) => Ok(timing),
                Err(error) => Err(error),
            };
            let InFlight { plan, reply, .. } = self.pending.swap_remove(index);
            let result = match terminal {
                Ok(timing) => plan.finish(core, timing),
                Err(error) => {
                    // Submission succeeded. No poll failure can be a pre-dispatch refusal.
                    let error = core.transfer_failure(
                        &plan.slots,
                        HixlPhase::CompleteRead,
                        NativeCallError {
                            accepted: true,
                            ..error
                        },
                    );
                    core.quarantine_generation();
                    Err(error)
                }
            };
            update_status(status, core.status());
            if let Err(std::sync::mpsc::SendError(Ok(pinned))) = reply.send(result) {
                // The consumer disappeared after DMA completed. No one else can release its slots.
                let _ = core.release_receives(&pinned.slot_ids());
                update_status(status, core.status());
            }
        }
    }
}
