//! Home-initiated direct WRITEs retain their native staging slots until completion.
use super::{
    HIXL_TIMEOUT, HixlError, HixlErrorKind, HixlPhase, NativeBackend, NativeCallError, RuntimeCore,
    RuntimeState, RuntimeStatus, update_status,
};
use std::sync::{RwLock, mpsc::SyncSender};
use std::time::Instant;

type Reply = SyncSender<Result<(), HixlError>>;
struct Pending {
    id: u64,
    slots: Vec<usize>,
    deadline: Instant,
    reply: Reply,
}

pub(super) struct Pipeline {
    pending: Vec<Pending>,
}
impl Pipeline {
    pub(super) fn new(depth: usize) -> Self {
        Self {
            pending: Vec::with_capacity(depth),
        }
    }
    pub(super) fn submit<B: NativeBackend>(
        &mut self,
        core: &mut RuntimeCore<B>,
        windows: &[(u64, usize)],
        peer: &str,
        data: &[u8],
        deadline: Instant,
        reply: Reply,
    ) -> Result<(), (Reply, HixlError)> {
        let phase = HixlPhase::WriteBatch;
        let result = (|| {
            if core.validate_transfer(peer, windows, phase)? != data.len() {
                return Err(HixlError::new(
                    phase,
                    HixlErrorKind::InvalidArgument,
                    None,
                    "batch WRITE payload length mismatch",
                ));
            }
            let (slots, descriptors) = core.reserve_transfer_slots(windows, phase)?;
            let timeout = core.transfer_timeout(deadline, phase, &slots)?;
            let id = core
                .backend
                .submit_write(&descriptors, peer, data, timeout)
                .map_err(|e| core.transfer_failure(&slots, phase, e))?;
            Ok((id, slots))
        })();
        let (id, slots) = match result {
            Ok(admitted) => admitted,
            Err(error) => return Err((reply, error)),
        };
        self.pending.push(Pending {
            id,
            slots,
            deadline,
            reply,
        });
        Ok(())
    }
    pub(super) fn poll<B: NativeBackend>(
        &mut self,
        core: &mut RuntimeCore<B>,
        status: &RwLock<RuntimeStatus>,
    ) {
        let mut i = 0;
        while i < self.pending.len() {
            let p = &self.pending[i];
            let result = if core.state != RuntimeState::Running {
                Err(NativeCallError {
                    status: None,
                    message: "async WRITE lane quarantined".into(),
                    accepted: true,
                })
            } else {
                core.backend.poll_write(p.id)
            };
            let result = match result {
                Ok(false) if Instant::now() < p.deadline => {
                    i += 1;
                    continue;
                }
                Ok(false) => Err(NativeCallError {
                    status: Some(HIXL_TIMEOUT),
                    message: "async WRITE deadline elapsed; outcome unknown".into(),
                    accepted: true,
                }),
                result => result,
            };
            let p = self.pending.swap_remove(i);
            let reply = match result {
                Ok(_) => {
                    core.free_receives(&p.slots);
                    Ok(())
                }
                Err(mut e) => {
                    e.accepted = true;
                    Err(core.transfer_failure(&p.slots, HixlPhase::WriteBatch, e))
                }
            };
            update_status(status, core.status());
            let _ = p.reply.send(reply);
        }
    }
    pub(super) fn pending(&self) -> usize {
        self.pending.len()
    }
}
