//! Bounded direct READs on the thread that owns the ACL context.
use super::{
    Command, HIXL_TIMEOUT, HixlError, HixlErrorKind, HixlPhase, NativeBackend, NativeCallError,
    PinnedRead, ReadPlan, ReadTarget, RuntimeCore, RuntimeState, RuntimeStatus, update_status,
};
use std::sync::RwLock;
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};
use std::time::{Duration, Instant};

// Keep the serial path responsive. When several DMA batches overlap, let
// the owner wait briefly instead of continuously querying every request.
// This bounds the requested wait, not the OS scheduler's wakeup latency.
pub(super) fn poll_wait(
    now: Instant,
    deadlines: impl ExactSizeIterator<Item = Instant>,
) -> Duration {
    if deadlines.len() < 2 {
        return Duration::ZERO;
    }
    deadlines
        .map(|d| d.saturating_duration_since(now))
        .fold(Duration::from_micros(20), Duration::min)
}

pub(super) struct QueuedRead {
    pub(super) peer: String,
    pub(super) windows: Vec<(u64, usize)>,
    pub(super) target: ReadTarget,
    pub(super) queued_at: Instant,
    pub(super) deadline: Instant,
    pub(super) reply: SyncSender<Result<PinnedRead, HixlError>>,
}

struct InFlight {
    id: u64,
    submit: Duration,
    inflight: usize,
    plan: ReadPlan,
    deadline: Instant,
    reply: SyncSender<Result<PinnedRead, HixlError>>,
}

pub(super) struct ReadPipeline {
    pending: Vec<InFlight>,
    deferred: Option<Command>,
}

impl ReadPipeline {
    pub(super) fn new(depth: usize) -> Self {
        Self {
            pending: Vec::with_capacity(depth),
            deferred: None,
        }
    }

    /// Poll on the ACL owner only. Keep FIFO order across connection changes
    /// and writes; release commands don't need another DMA admission. At most
    /// one command is staged outside the bounded command channel.
    pub(super) fn next<B: NativeBackend>(
        &mut self,
        core: &mut RuntimeCore<B>,
        receiver: &Receiver<Command>,
        status: &RwLock<RuntimeStatus>,
    ) -> Option<Command> {
        loop {
            if self.pending.is_empty() {
                return self.deferred.take().or_else(|| receiver.recv().ok());
            }
            self.poll(core, status);
            if self.pending.is_empty() {
                continue;
            }
            if self.deferred.is_none() {
                match receiver.try_recv() {
                    Ok(command) => self.deferred = Some(command),
                    Err(TryRecvError::Disconnected | TryRecvError::Empty) => {}
                }
            }
            let ready = match &self.deferred {
                Some(Command::ReadBatch { .. }) => {
                    self.pending.len() < core.options.reader_async_depth
                }
                Some(
                    Command::RecycleReceives { .. }
                    | Command::ReleaseReceives { .. }
                    | Command::ReleaseExports { .. }
                    | Command::Quarantine { .. }
                    | Command::Shutdown { .. },
                ) => true,
                _ => false,
            };
            if ready {
                return self.deferred.take();
            }
            let wait = poll_wait(
                Instant::now(),
                self.pending.iter().map(|read| read.deadline),
            );
            if wait.is_zero() {
                std::thread::yield_now();
            } else if self.deferred.is_some() {
                // A full pipeline or a barrier blocks the FIFO head. Never
                // dequeue a second command while the first is deferred.
                std::thread::sleep(wait);
            } else {
                // New commands wake the owner early, including releases. Poll
                // again before dispatch in case completion changed admission.
                match receiver.recv_timeout(wait) {
                    Ok(command) => self.deferred = Some(command),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        std::thread::sleep(wait)
                    }
                }
            }
        }
    }

    /// Only consume the adjacent FIFO prefix. Each return contains 1..=MAX_BATCH_WINDOWS
    /// slots, so even the last whole batch leaves at most two native calls before polling.
    pub(super) fn collect_recycles(
        &mut self,
        receiver: &Receiver<Command>,
        slots: &mut Vec<usize>,
    ) {
        debug_assert!(self.deferred.is_none());
        while slots.len() < super::MAX_BATCH_WINDOWS {
            match receiver.try_recv() {
                Ok(Command::RecycleReceives { slots: next }) => slots.extend(next),
                Ok(other) => {
                    self.deferred = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
    }

    pub(super) fn submit<B: NativeBackend>(&mut self, core: &mut RuntimeCore<B>, read: QueuedRead) {
        let QueuedRead {
            peer,
            windows,
            target,
            queued_at,
            deadline,
            reply,
        } = read;
        let phase = HixlPhase::SubmitRead;
        let result = (|| {
            let plan = core.prepare_read(&peer, &windows, target, queued_at.elapsed())?;
            let timeout = core.transfer_timeout(deadline, phase, &plan.slots)?;
            let started = Instant::now();
            let id = core
                .backend
                .submit_read(&plan.windows, &peer, timeout)
                .map_err(|error| core.transfer_failure(&plan.slots, phase, error))?;
            Ok((id, plan, started.elapsed()))
        })();
        match result {
            Ok((id, plan, submit)) => {
                self.pending.push(InFlight {
                    id,
                    submit,
                    inflight: self.pending.len() + 1,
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

    fn poll<B: NativeBackend>(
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
            let InFlight {
                plan,
                reply,
                submit,
                inflight,
                ..
            } = self.pending.swap_remove(index);
            let result = match terminal {
                Ok(timing) => plan.finish(core, timing).map(|mut pinned| {
                    pinned.timing.async_submit = Some(submit);
                    pinned.timing.async_inflight = Some(inflight);
                    pinned
                }),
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
