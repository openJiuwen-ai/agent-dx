//! Serialize changes of DMA direction on the ACL owner. Both verbs spend the
//! same local slot budget; control and release commands do not consume DMA depth.
use super::{
    Command, NativeBackend, RuntimeCore, RuntimeOptions, RuntimeState, RuntimeStatus, SlotState,
    TransferRole, async_reads::ReadPipeline, async_writes::Pipeline,
};
use std::sync::{RwLock, mpsc::Receiver};
use std::time::Duration;

pub(super) struct Scheduler {
    pub(super) reads: ReadPipeline,
    pub(super) writes: Pipeline,
    pub(super) home_depth: usize,
    accessor_depth: usize,
    deferred: Option<Command>,
}

impl Scheduler {
    pub(super) fn new(options: &RuntimeOptions) -> Self {
        let home_depth = options.ownerfs_demand_async_depth;
        let accessor_depth = options.fabric_mem_async_read_depth;
        Self {
            reads: ReadPipeline::new(home_depth.max(accessor_depth)),
            writes: Pipeline::new(home_depth),
            home_depth,
            accessor_depth,
            deferred: None,
        }
    }

    pub(super) fn read_depth(&self, role: TransferRole) -> usize {
        match role {
            TransferRole::Accessor => self.accessor_depth,
            TransferRole::HomeDemand => self.home_depth,
        }
    }

    fn admissible<B: NativeBackend>(&self, core: &RuntimeCore<B>, cmd: &Command) -> bool {
        let free = || {
            core.receives
                .iter()
                .filter(|s| s.state == SlotState::Free)
                .count()
        };
        match cmd {
            Command::ReadBatch(read) => {
                self.writes.pending() == 0
                    && self.reads.pending() < self.read_depth(read.role)
                    && read.windows.len() <= free()
            }
            Command::WriteBatch { role, windows, .. } => {
                *role == TransferRole::HomeDemand
                    && self.reads.pending() == 0
                    && self.writes.pending() < self.home_depth
                    && windows.len() <= free()
            }
            Command::WriteExport { .. }
            | Command::WriteExports { .. }
            | Command::Connect { .. }
            | Command::Shutdown { .. } => false,
            Command::Quarantine { .. }
            | Command::ReleaseReceives { .. }
            | Command::ReserveExports { .. }
            | Command::ReleaseExports { .. } => true,
        }
    }

    pub(super) fn next<B: NativeBackend>(
        &mut self,
        core: &mut RuntimeCore<B>,
        status: &RwLock<RuntimeStatus>,
        rx: &Receiver<Command>,
    ) -> Option<Command> {
        const POLL: Duration = Duration::from_micros(25);
        loop {
            if self.reads.pending() + self.writes.pending() == 0 {
                return self.deferred.take().or_else(|| rx.recv().ok());
            }
            if self.deferred.is_none() {
                self.deferred = rx.try_recv().ok();
            }
            if matches!(self.deferred, Some(Command::Quarantine { .. })) {
                return self.deferred.take();
            }
            self.reads.poll(core, status);
            self.writes.poll(core, status);
            if self.reads.pending() + self.writes.pending() == 0 {
                continue;
            }
            if core.state == RuntimeState::Running
                && self
                    .deferred
                    .as_ref()
                    .is_some_and(|cmd| self.admissible(core, cmd))
            {
                return self.deferred.take();
            }
            if self.deferred.is_some() {
                std::thread::sleep(POLL);
            } else {
                match rx.recv_timeout(POLL) {
                    Ok(cmd) => self.deferred = Some(cmd),
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        std::thread::sleep(POLL)
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
        }
    }
}
