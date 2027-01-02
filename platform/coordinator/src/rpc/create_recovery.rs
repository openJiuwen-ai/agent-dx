//! Reconcile incomplete startup against durable publication before releasing or retrying ownership.
use super::*;

// Keep identity evidence across Redis awaits. Heartbeat timestamps and sequence
// counters deliberately do not participate: an ordinary heartbeat may advance.
pub(super) struct ReconciliationEvidence {
    epoch: u64,
    recovery_generation: u64,
    environment: Option<Arc<StoredEnvironment>>,
    absent_generation: Option<u64>,
    nodes: BTreeMap<String, WorkerEvidence>,
}

#[derive(Clone, PartialEq, Eq)]
struct LiveEvidence {
    session: String,
    expired: bool,
    inspected: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct WorkerEvidence {
    session: Option<(String, bool)>,
    shard_id: usize,
    retiring: bool,
    available: bool,
    gc_fenced: bool,
    live: Option<LiveEvidence>,
}

impl WorkerEvidence {
    pub(super) fn matches_local_inspection_fence(&self, current: &Self) -> bool {
        if !self.live.as_ref().is_some_and(|live| live.inspected)
            || current.live.as_ref().is_none_or(|live| live.inspected)
        {
            return false;
        }
        let mut expected = self.clone();
        if let Some(live) = &mut expected.live {
            live.inspected = false;
        }
        expected == *current
    }

    pub(super) fn capture(state: &State, id: &str) -> Option<Self> {
        let node = state.nodes.get(id)?;
        Some(Self {
            session: node.session.as_ref().map(|s| (s.id.clone(), s.routable)),
            shard_id: node.shard_id,
            retiring: node.retirement.is_some(),
            available: node.node.available && state.scale_open(id),
            gc_fenced: node.checkpoint_gc_fenced,
            live: state.live.get(id).map(|live| LiveEvidence {
                session: live.session.clone(),
                expired: live.expired,
                inspected: live.inspected,
            }),
        })
    }
}

impl ReconciliationEvidence {
    pub(super) fn capture(state: &State, id: &str) -> Result<Self> {
        state.healthy()?;
        let environment = state.lifecycle.environments.get(id);
        Ok(Self {
            epoch: state.session.epoch(),
            recovery_generation: state.recovery_generation,
            absent_generation: environment.is_none().then_some(state.scheduler.generation),
            environment,
            nodes: state
                .nodes
                .keys()
                .filter_map(|id| {
                    WorkerEvidence::capture(state, id).map(|worker| (id.clone(), worker))
                })
                .collect(),
        })
    }

    pub(super) fn valid(
        &self,
        state: &State,
        id: &str,
        stored: Option<&StoredEnvironment>,
    ) -> bool {
        if state.needs_recovery
            || state.session.epoch() != self.epoch
            || state.recovery_generation != self.recovery_generation
            || self
                .absent_generation
                .is_some_and(|generation| state.scheduler.generation != generation)
        {
            return false;
        }
        match (&self.environment, state.lifecycle.environments.get(id)) {
            (None, None) => (),
            (Some(previous), Some(current)) if Arc::ptr_eq(previous, &current) => (),
            _ => return false,
        }
        // Validate both the previous owner and any owner discovered in Redis.
        self.environment
            .iter()
            .map(|record| &record.assignment.node_id)
            .chain(stored.map(|record| &record.assignment.node_id))
            .all(|node_id| {
                self.nodes.get(node_id) == WorkerEvidence::capture(state, node_id).as_ref()
            })
    }
}

fn stale_reconciliation() -> Status {
    Status::unavailable("environment or worker changed during initial reconciliation")
}

impl CoordinatorRpc {
    pub(super) async fn discard_unconfirmed(&self, spec: &EnvironmentSpec) {
        let _publication = self.create_guard(format!("publication:{}", spec.id)).await;
        self.discard_unconfirmed_locked(spec).await;
    }

    pub(super) async fn discard_unconfirmed_locked(&self, spec: &EnvironmentSpec) {
        let (session, evidence) = {
            let state = self.0.state.lock().await;
            let Ok(evidence) = ReconciliationEvidence::capture(&state, &spec.id) else {
                return;
            };
            (state.session.clone(), evidence)
        };
        if !session.inspection_ready().await {
            return;
        }
        let stored = session.get(&spec.id).await;
        let mut state = self.0.state.lock().await;
        if !evidence.valid(&state, &spec.id, stored.as_ref().ok()) {
            return;
        }
        match stored {
            Ok(stored) => {
                let _ = state.accept_stored_claim(stored);
                return;
            }
            Err(Error::NotFound) => (),
            Err(_) => {
                state.set_recovery(true);
                return;
            }
        }
        if state
            .specs
            .get(&spec.id)
            .is_some_and(|current| current != spec)
            || state.lifecycle.environments.get(&spec.id).is_some_and(|e| {
                e.spec != *spec
                    || e.result
                        .as_ref()
                        .is_some_and(|r| r.state == EnvironmentState::Running)
            })
        {
            return;
        }
        if state.scheduler.retire_claim(&spec.id).is_err() {
            state.set_recovery(true);
            return;
        }
        if state.scheduler.forget_deleted(&spec.id).is_err() {
            state.set_recovery(true);
            return;
        }
        state.lifecycle.environments.remove(&spec.id);
        state.specs.remove(&spec.id);
        state.scheduling_deadlines.remove(&spec.id);
        state.lifecycle.requests.remove(&spec.id);
        state.lifecycle.deadlines.remove(&spec.id);
        drop(state);
        if let Some(snapshot_id) = &spec.snapshot_id {
            let _ = session
                .release_snapshot(
                    snapshot_id,
                    adx_core::snapshots::Reference::Restore {
                        environment_id: spec.id.clone(),
                    },
                )
                .await;
        }
        self.0.changed.notify_waiters();
    }

    pub(super) async fn retry_initial(
        &self,
        id: &str,
        assignment: &adx_core::Assignment,
    ) -> std::result::Result<(), Status> {
        let _publication = self.create_guard(format!("publication:{id}")).await;
        let (session, evidence) = {
            let state = self.0.state.lock().await;
            let evidence = ReconciliationEvidence::capture(&state, id).map_err(status)?;
            (state.session.clone(), evidence)
        };
        if !session.inspection_ready().await {
            return Err(Status::unavailable(
                "scheduler inspection requires recovery",
            ));
        }
        // A timed-out Redis write may have succeeded before its reply was lost.
        let stored = session.get(id).await;
        let mut state = self.0.state.lock().await;
        if !evidence.valid(&state, id, stored.as_ref().ok()) {
            return Err(stale_reconciliation());
        }
        match stored {
            Ok(stored) if stored.result.is_some() => {
                state.accept_stored_claim(stored).map_err(status)?;
                self.0.changed.notify_waiters();
                return Ok(());
            }
            Ok(stored) => {
                if stored.assignment != *assignment
                    || stored.invalidated
                    || stored.recovery.is_some()
                {
                    state.accept_stored_claim(stored).map_err(status)?;
                    self.0.changed.notify_waiters();
                    return Ok(());
                }
                // The storage CAS retires only this exact pending assignment.
                // Revalidate again before installing its post-CAS durable read.
                drop(state);
                let abandoned = session.abandon_initial(assignment).await;
                let current = if abandoned.is_ok() {
                    Some(session.get(id).await)
                } else {
                    None
                };
                state = self.0.state.lock().await;
                if !evidence.valid(
                    &state,
                    id,
                    current.as_ref().and_then(|result| result.as_ref().ok()),
                ) {
                    return Err(stale_reconciliation());
                }
                if let Err(error) = abandoned {
                    state.set_recovery(true);
                    return Err(status(error));
                }
                match current {
                    Some(Ok(current)) => {
                        state.accept_stored_claim(current).map_err(status)?;
                        self.0.changed.notify_waiters();
                        return Ok(());
                    }
                    Some(Err(Error::NotFound)) => (),
                    Some(Err(error)) => {
                        state.set_recovery(true);
                        return Err(status(error));
                    }
                    None => return Err(stale_reconciliation()),
                }
            }
            Err(Error::NotFound) => (),
            Err(error) => return Err(status(error)),
        }
        if let Some(pending) = state
            .lifecycle
            .environments
            .get(id)
            .filter(|e| e.assignment == *assignment && e.result.is_none())
        {
            state.scheduler.retry(assignment).map_err(status)?;
            state
                .specs
                .set_queued_creation(id, pending.creation.clone());
            state.lifecycle.environments.remove(id);
            state.lifecycle.deadlines.remove(id);
            self.0.changed.notify_waiters();
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "create_recovery_tests.rs"]
mod tests;
