//! Reconcile incomplete startup against durable publication before releasing or retrying ownership.
use super::*;
use lifecycle::ReservationDeadline;

pub(super) fn ordinary_create(spec: &EnvironmentSpec) -> bool {
    spec.snapshot_id.is_none() && !crate::storage::has_volumes(spec)
}

fn unconfirmed_ordinary(owner: &StoredEnvironment) -> bool {
    ordinary_create(&owner.spec)
        && owner.result.is_none()
        && !owner.invalidated
        && owner.recovery.is_none()
        && owner.resume.is_none()
        && owner.volume_execution.is_none()
}

impl State {
    pub(super) fn track_central_assignment(&self, assignment: &adx_core::Assignment) {
        if let Some(session) = self
            .nodes
            .get(&assignment.node_id)
            .and_then(|node| node.session.as_ref())
        {
            self.lifecycle
                .track_central_deadline(assignment, &session.id);
        }
    }

    pub(super) fn fail_ordinary_create(
        &mut self,
        spec: &EnvironmentSpec,
    ) -> Option<Arc<ReservationDeadline>> {
        let id = &spec.id;
        if let Some(owner) = self.lifecycle.environments.get(id) {
            if owner.spec == *spec && unconfirmed_ordinary(&owner) {
                self.lifecycle
                    .mark_central_create_failed(&owner.assignment, None);
                return self.lifecycle.deadlines.get(id);
            }
        } else if !self.ordinary_queue_blocked(id) {
            let Some((_, queued)) = self.scheduler.requests.get(id) else {
                if !self.specs.contains_key(id) && !self.scheduling_deadlines.contains_key(id) {
                    // The generic Create path registers its request ID before submitting.
                    self.lifecycle.requests.remove(id);
                }
                return None;
            };
            if queued != spec {
                return None;
            }
            // Recovery may already have taken the spec. The queue deadline
            // stays with State and is rechecked when recovery installs it.
            self.scheduling_deadlines.insert(id.clone(), None);
            let cancelled = self.remove_pending_create(id);
            if !self.needs_recovery {
                if cancelled {
                    self.scheduling_deadlines.remove(id);
                } else {
                    // A reservation staged off State cannot become a
                    // dispatchable owner after its Create has failed.
                    self.recover_scheduler();
                }
            }
        }
        None
    }

    pub(super) fn cancel_ordinary_queue(&mut self, id: &str) -> bool {
        !self.lifecycle.environments.contains_key(id)
            && !self.ordinary_queue_blocked(id)
            && self
                .scheduler
                .requests
                .get(id)
                .is_some_and(|(_, spec)| ordinary_create(spec))
            && self.remove_pending_create(id)
    }

    fn ordinary_queue_blocked(&self, id: &str) -> bool {
        self.claims_in_flight.contains_key(id)
            || self.scheduler.recovery_requests.contains(id)
            || self.scheduler.volume_placement.contains_key(id)
    }

    fn remove_pending_create(&mut self, id: &str) -> bool {
        if !self.scheduler.cancel_pending(id) {
            return false;
        }
        self.specs.remove(id);
        self.lifecycle.requests.remove(id);
        true
    }
}

// Keep identity evidence across Redis awaits. Heartbeat timestamps and sequence
// counters deliberately do not participate: an ordinary heartbeat may advance.
pub(super) struct ReconciliationEvidence {
    epoch: u64,
    recovery_generation: u64,
    transport_generation: u64,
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
            available: node.node.available,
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
        Self::capture_nodes(state, id, state.nodes.keys().map(String::as_str))
    }

    fn capture_nodes<'a>(
        state: &State,
        id: &str,
        nodes: impl Iterator<Item = &'a str>,
    ) -> Result<Self> {
        state.healthy()?;
        let environment = state.lifecycle.environments.get(id);
        Ok(Self {
            epoch: state.session.epoch(),
            recovery_generation: state.recovery_generation,
            transport_generation: state.session.transport_generation(),
            absent_generation: environment.is_none().then_some(state.scheduler.generation),
            environment,
            nodes: nodes
                .filter_map(|id| {
                    WorkerEvidence::capture(state, id).map(|worker| (id.to_owned(), worker))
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
            || state.session.transport_generation() != self.transport_generation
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
        self.discard_with_evidence(spec, &session, &evidence).await;
    }

    async fn discard_with_evidence(
        &self,
        spec: &EnvironmentSpec,
        session: &Session,
        evidence: &ReconciliationEvidence,
    ) {
        if !session.inspection_ready().await {
            return;
        }
        let stored = session.get(&spec.id).await;
        let mut state = self.0.state.lock().await;
        if state.claims_in_flight.contains_key(&spec.id) || !evidence.valid(&state, &spec.id, None)
        {
            return;
        }
        match stored {
            Ok(stored) => {
                if evidence.valid(&state, &spec.id, Some(&stored)) {
                    let _ = state.accept_stored_claim(stored);
                } else if !evidence.nodes.contains_key(&stored.assignment.node_id) {
                    // A different owner requires a fresh authoritative view,
                    // rather than applying a record with uncaptured node evidence.
                    state.set_recovery(true);
                }
                self.0.changed.notify_waiters();
                return;
            }
            Err(Error::NotFound) => (),
            Err(_) => {
                state.set_recovery(true);
                return;
            }
        }
        if state.lifecycle.environments.get(&spec.id).is_some_and(|e| {
            e.result
                .as_ref()
                .is_some_and(|r| r.state == EnvironmentState::Running)
        }) {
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

    pub(super) async fn expire_central_reservation(&self, deadline: &Arc<ReservationDeadline>) {
        if let Ok(_create) = self
            .create_lock(format!("environment:{}", deadline.0.environment_id))
            .try_lock_owned()
        {
            self.withdraw_failed_central_reservation(deadline).await;
        }
        self.0
            .lifecycle
            .defer_central_check(&deadline.0.environment_id, deadline);
    }

    /// Called under the per-Environment Create guard, at failure or on the sweep.
    pub(super) async fn withdraw_failed_central_reservation(
        &self,
        deadline: &Arc<ReservationDeadline>,
    ) {
        if !matches!(
            deadline.2,
            lifecycle::ReservationKind::Central { failed: true, .. }
        ) || deadline.1 > tokio::time::Instant::now()
        {
            return;
        }
        let assignment = &deadline.0;
        let id = &assignment.environment_id;
        // Serialize revocation and its Redis read with Commit. Whichever wins
        // either installs the durable result or removes the old owner's right to publish.
        let Ok(_publication) = self
            .create_lock(format!("publication:{id}"))
            .try_lock_owned()
        else {
            return;
        };
        let (session, evidence, owner) = {
            let state = self.0.state.lock().await;
            if state.claims_in_flight.contains_key(id)
                || state
                    .lifecycle
                    .deadlines
                    .get(id)
                    .is_none_or(|current| !Arc::ptr_eq(&current, deadline))
            {
                return;
            }
            let Ok(evidence) = ReconciliationEvidence::capture_nodes(
                &state,
                id,
                std::iter::once(assignment.node_id.as_str()),
            ) else {
                return;
            };
            let Some(owner) = evidence
                .environment
                .as_ref()
                .filter(|owner| owner.assignment == *assignment && unconfirmed_ordinary(owner))
                .cloned()
            else {
                state.lifecycle.clear_central_deadline(assignment);
                return;
            };
            (state.session.clone(), evidence, owner)
        };
        // The worker retires executions whose assignment disappears from authority.
        self.discard_with_evidence(&owner.spec, &session, &evidence)
            .await;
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
        // Preserve a central assignment when retrying delivery or replaying
        // an uncertain response. Only terminal failure can withdraw it.
        let central = state.lifecycle.tracks_central_assignment(assignment);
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
                if central {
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
            Err(Error::NotFound) if central => return Ok(()),
            Err(Error::NotFound) => (),
            Err(error) => return Err(status(error)),
        }
        if state
            .lifecycle
            .environments
            .get(id)
            .is_some_and(|e| e.assignment == *assignment && e.result.is_none())
        {
            state.scheduler.retry(assignment).map_err(status)?;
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
