//! Bounded catalog reads, cooperative filtering, and no discarded page tail.
use super::*;

#[derive(Clone, Copy)]
pub(super) enum Cursor {
    RecoveryAdmission,
    RecoveryExecution,
    Resume,
}

/// Each page holds only this small cursor mutex and one catalog shard at a
/// time. No filter, yield, State acquisition or I/O runs under the cursor lock.
#[derive(Default)]
pub(super) struct Cursors(std::sync::Mutex<[lifecycle::ScanCursor; 3]>);

#[cfg(test)]
impl Cursors {
    pub(super) fn reset(&self, cursor: Cursor) {
        let index = match cursor {
            Cursor::RecoveryAdmission => 0,
            Cursor::RecoveryExecution => 1,
            Cursor::Resume => 2,
        };
        self.0.lock().unwrap()[index] = lifecycle::ScanCursor::default();
    }
}

impl CoordinatorRpc {
    pub(super) async fn maintenance_candidates(
        &self,
        cursor: Cursor,
        epoch: u64,
        recovery_generation: u64,
        mut eligible: impl FnMut(&StoredEnvironment) -> bool,
    ) -> Result<Vec<Arc<StoredEnvironment>>> {
        let mut selected = Vec::with_capacity(16);
        loop {
            let check = || -> Result<()> {
                let view = self.0.lifecycle.recovery_view()?;
                if !view.healthy {
                    return Err(Error::Unavailable("Coordinator recovery pending".into()));
                }
                if view.epoch != epoch || view.generation != recovery_generation {
                    return Err(Error::Conflict);
                }
                Ok(())
            };
            check()?;
            let page = {
                let mut cursors = self.0.maintenance_cursors.0.lock().map_err(|_| {
                    Error::Unavailable("Coordinator maintenance cursor poisoned".into())
                })?;
                let index = match cursor {
                    Cursor::RecoveryAdmission => 0,
                    Cursor::RecoveryExecution => 1,
                    Cursor::Resume => 2,
                };
                // Never advance past candidates that cannot fit this pass.
                self.0
                    .lifecycle
                    .environments
                    .scan(&mut cursors[index], 16 - selected.len())
            };
            selected.extend(page.values.into_iter().filter(|record| eligible(record)));
            if selected.len() == 16 || page.complete {
                check()?;
                return Ok(selected);
            }
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
#[path = "maintenance_tests.rs"]
mod tests;
