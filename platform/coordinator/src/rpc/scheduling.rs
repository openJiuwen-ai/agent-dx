//! Stage capacity under State, persist outside it, then revalidate the exact owner.
use super::*;
use crate::storage::{scoped_migration_receiver, UpgradeOperation, UpgradeTask};
use futures_util::{stream, StreamExt};
use std::sync::atomic::AtomicBool;

#[cfg(test)]
#[path = "scheduling_tests.rs"]
mod tests;

struct Reservation {
    spec: EnvironmentSpec,
    assignment: adx_core::Assignment,
    previous: Option<Arc<StoredEnvironment>>,
    creation: CreationSummary,
    epoch: u64,
    recovery_generation: u64,
    target: Option<create_recovery::WorkerEvidence>,
    source: Option<create_recovery::WorkerEvidence>,
}

struct PublishedReservation {
    record: StoredEnvironment,
    fence_source: bool,
}

struct Round {
    reservations: Vec<Reservation>,
    progress: bool,
    error: Option<Error>,
}

impl Reservation {
    async fn persist_migration(
        &self,
        session: &Session,
        operation: &UpgradeOperation,
        now: u64,
    ) -> Result<PublishedReservation> {
        Box::pin(session.reserve_migration(
            &self.previous.as_ref().ok_or(Error::Conflict)?.assignment,
            self.assignment.clone(),
            now,
            operation.was_running,
            &operation.source_session_id,
            &operation.target_session_id,
        ))
        .await
        .map(|record| PublishedReservation {
            record,
            fence_source: false,
        })
    }

    fn valid(&self, state: &State, fenced: &BTreeSet<String>) -> bool {
        if state.needs_recovery
            || state.session.epoch() != self.epoch
            || state.recovery_generation != self.recovery_generation
            || state.specs.get(&self.spec.id) != Some(&self.spec)
            || state
                .scheduler
                .shards
                .get(self.assignment.shard_id)
                .and_then(|shard| shard.assignment(&self.spec.id))
                != Some(&self.assignment)
            || create_recovery::WorkerEvidence::capture(state, &self.assignment.node_id)
                != self.target
        {
            return false;
        }
        match (
            &self.previous,
            state.lifecycle.environments.get(&self.spec.id),
        ) {
            (None, None) => (),
            (Some(old), Some(current)) if Arc::ptr_eq(old, &current) => (),
            _ => return false,
        }
        self.previous.as_ref().is_none_or(|old| {
            let current = create_recovery::WorkerEvidence::capture(state, &old.assignment.node_id);
            current == self.source
                || (fenced.contains(&old.assignment.node_id)
                    && self
                        .source
                        .as_ref()
                        .zip(current.as_ref())
                        .is_some_and(|(before, after)| {
                            before.matches_local_inspection_fence(after)
                        }))
        })
    }

    async fn persist(&self, session: &Session) -> Result<PublishedReservation> {
        let now = recovery::now()?;
        let recovery = self
            .previous
            .as_ref()
            .filter(|old| old.invalidated || old.resume_point(now).is_some());
        let upgrade = if self.previous.as_ref().is_some_and(|old| {
            !old.invalidated
                && old.resume.is_none()
                && old
                    .result
                    .as_ref()
                    .is_some_and(|record| record.state == EnvironmentState::Paused)
        }) {
            session.upgrade_task().await?
        } else {
            None
        };
        let migration = self.previous.as_ref().and_then(|old| {
            upgrade
                .as_ref()?
                .migration_operation(&old.assignment, &self.assignment)
        });
        if let Some(operation) = migration {
            return self.persist_migration(session, operation, now).await;
        }
        if let Some(old) = recovery {
            return session
                .reserve_recovery(&old.assignment, self.assignment.clone(), now)
                .await
                .map(|record| PublishedReservation {
                    record,
                    fence_source: true,
                });
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|old| old.result.is_some())
        {
            return Err(Error::Conflict);
        }
        if crate::storage::has_volumes(&self.spec) {
            return Box::pin(session.reserve_observed(
                self.spec.clone(),
                self.assignment.clone(),
                self.creation.clone(),
            ))
            .await
            .map(|record| PublishedReservation {
                record,
                fence_source: false,
            });
        }
        Ok(PublishedReservation {
            record: StoredEnvironment {
                creation_generation: self.assignment.generation,
                creation: Some(self.creation.clone()),
                last_interruption: None,
                volume_execution: None,
                resume: None,
                failed_since_unix_seconds: None,
                recovery: None,
                invalidated: false,
                access: crate::storage::initial_access(
                    self.spec.policy_access.as_ref(),
                    &self.request_id,
                )?,
                spec: self.spec.clone(),
                assignment: self.assignment.clone(),
                result: None,
            },
            fence_source: false,
        })
    }

    fn apply(
        self,
        state: &mut State,
        result: Result<PublishedReservation>,
        fenced: &mut BTreeSet<String>,
    ) -> Result<()> {
        if !self.valid(state, fenced) {
            // A durable reserve may already have succeeded. Do not release a
            // new owner's capacity or install an old session; rebuild authority.
            state.recover_scheduler();
            return Err(Error::Conflict);
        }
        match result {
            Ok(PublishedReservation {
                record,
                fence_source,
            }) => {
                if record.recovery.is_some() {
                    if let Err(error) = state.scheduler.finish_recovery_placement(
                        &record.spec,
                        &record.assignment,
                        record.resources_held(),
                    ) {
                        state.set_recovery(true);
                        return Err(error);
                    }
                }
                // Ordinary recovery revokes the former owner; planned transfer
                // already fenced its exact source without invalidating other work.
                if let Some(recovery) = record
                    .recovery
                    .as_ref()
                    .filter(|r| fence_source && r.source.node_id != record.assignment.node_id)
                {
                    fenced.insert(recovery.source.node_id.clone());
                    state.lifecycle.revoke(&recovery.source.node_id);
                    if let Some(source) = state.live.get_mut(&recovery.source.node_id) {
                        source.inspected = false;
                    }
                }
                state.remember_environment(record);
                Ok(())
            }
            Err(Error::VolumeBusy(uid)) => {
                let queued = state
                    .scheduler
                    .requests
                    .get(&self.spec.id)
                    .ok_or(Error::Conflict)?
                    .1
                    .clone();
                let mut placement = state
                    .scheduler
                    .volume_placement
                    .get(&self.spec.id)
                    .ok_or(Error::Conflict)?
                    .clone();
                state.scheduler.release(&self.assignment)?;
                state.scheduler.submit(queued)?;
                placement.waiting_for = Some(uid.clone());
                state
                    .scheduler
                    .set_volume_placement(&self.spec.id, placement);
                state
                    .volume_waiters
                    .entry(uid)
                    .or_default()
                    .insert(self.spec.id);
                Ok(())
            }
            Err(error) => {
                state.set_recovery(true);
                Err(error)
            }
        }
    }
}

impl State {
    fn staged_reservation(&self, assignment: adx_core::Assignment) -> Result<Reservation> {
        let spec = self
            .specs
            .get(&assignment.environment_id)
            .ok_or(Error::Conflict)?
            .clone();
        let previous = self.lifecycle.environments.get(&spec.id);
        let source = previous.as_ref().and_then(|old| {
            create_recovery::WorkerEvidence::capture(self, &old.assignment.node_id)
        });
        let creation = match self.specs.queued_creation(&spec.id) {
            Some(creation) => creation.clone(),
            None => CreationSummary::new(
                &self
                    .lifecycle
                    .requests
                    .get(&spec.id)
                    .and_then(|ids| ids.iter().next().cloned())
                    .unwrap_or_default(),
            )?,
        };
        Ok(Reservation {
            target: create_recovery::WorkerEvidence::capture(self, &assignment.node_id),
            creation,
            epoch: self.session.epoch(),
            recovery_generation: self.recovery_generation,
            spec,
            assignment,
            previous,
            source,
        })
    }

    fn stage_scheduling_round(&mut self) -> Result<Option<Round>> {
        self.healthy()?;
        let Some(shard) = self.scheduler.take_ready_shard() else {
            return Ok(None);
        };
        let round = self.scheduler.schedule_round(shard)?;
        let progress =
            round.yielded || !round.assignments.is_empty() || !self.scheduler.ready.is_empty();
        let reservations = round
            .assignments
            .into_iter()
            .map(|assignment| self.staged_reservation(assignment))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(Round {
            reservations,
            progress,
            error: round.error,
        }))
    }

    // Fixture-only adapter. Production callers use drive_scheduling below so
    // this borrowed State can never remain locked across storage operations.
    #[cfg(test)]
    pub(super) async fn drive(&mut self) -> Result<bool> {
        let Some(round) = self.stage_scheduling_round()? else {
            return Ok(false);
        };
        let mut fenced = BTreeSet::new();
        for reservation in round.reservations {
            let result = Box::pin(reservation.persist(&self.session)).await;
            reservation.apply(self, result, &mut fenced)?;
        }
        if let Some(error) = round.error {
            return Err(error);
        }
        Ok(round.progress)
    }
}

impl CoordinatorRpc {
    fn scoped_migration_target<'a>(
        &self,
        state: &'a State,
        task: &UpgradeTask,
        operation: &UpgradeOperation,
        spec: &EnvironmentSpec,
    ) -> Result<&'a StoredNode> {
        state.healthy()?;
        let target = state
            .nodes
            .get(&operation.target_node_id)
            .ok_or(Error::NoCapacity)?;
        if !scoped_migration_receiver(task, target)
            || target
                .session
                .as_ref()
                .is_none_or(|s| s.id != operation.target_session_id)
            || state.live.get(&target.node.id).is_none_or(|live| {
                live.session != operation.target_session_id
                    || !live.inspected
                    || live.expired
                    || live.report.reconciling
                    || live.last_seen.elapsed() >= self.0.heartbeat_timeout
            })
            || !state.scheduler.migration_candidate(spec, &target.node.id)?
        {
            return Err(Error::NoCapacity);
        }
        Ok(target)
    }

    /// Reserve the selected V1 receiver via the same ledger and publication
    /// path as ordinary scheduling, without exposing it to the public queue.
    /// `Ok(None)` means the receiver's local admission needs to be retried.
    pub(super) fn reserve_scoped_migration<'a>(
        &'a self,
        mut state: tokio::sync::MutexGuard<'a, State>,
        task: &'a UpgradeTask,
        operation: &'a UpgradeOperation,
        stored: &'a StoredEnvironment,
        spec: &'a EnvironmentSpec,
    ) -> RpcFuture<'a, Option<StoredEnvironment>> {
        Box::pin(async move {
            let mut target = self
                .scoped_migration_target(&state, task, operation, spec)?
                .clone();
            if operation.was_running {
                let authority = (state.session.epoch(), state.recovery_generation);
                drop(state);
                if !self
                    .check_migration_admission(&target, task, operation, spec)
                    .await?
                {
                    return Ok(None);
                }
                state = self.0.state.lock().await;
                if authority != (state.session.epoch(), state.recovery_generation) {
                    return Err(Error::Conflict);
                }
                let current = self.scoped_migration_target(&state, task, operation, spec)?;
                if current.address != target.address {
                    return Err(Error::NoCapacity);
                }
                target = current.clone();
            }
            let now = recovery::now()?;
            let assignment = adx_core::Assignment {
                environment_id: stored.spec.id.clone(),
                node_id: target.node.id.clone(),
                shard_id: target.shard_id,
                generation: state.session.next_generation()?,
                devices: Vec::new(),
            };
            let reservation = state.staged_reservation(assignment.clone())?;
            // The claim spec is stable, but a user update can change the
            // catalog spec. Commit and capacity use the fenced catalog record.
            if reservation.previous.as_deref() != Some(stored) {
                return Err(Error::Conflict);
            }
            state
                .scheduler
                .restore_assignment(&stored.spec, &assignment)?;
            let session = state.session.clone();
            let operation = operation.clone();
            let service = self.clone();
            drop(state);
            let publish = tokio::spawn(async move {
                let outcome = reservation
                    .persist_migration(&session, &operation, now)
                    .await;
                let mut state = service.0.state.lock().await;
                let result = reservation.apply(&mut state, outcome, &mut BTreeSet::new());
                service.0.changed.notify_waiters();
                result?;
                state
                    .lifecycle
                    .environments
                    .get(&assignment.environment_id)
                    .map(|record| record.as_ref().clone())
                    .ok_or(Error::Conflict)
            });
            match publish.await {
                Ok(result) => result.map(Some),
                Err(_) => {
                    self.0.state.lock().await.set_recovery(true);
                    self.0.changed.notify_waiters();
                    Err(Error::Unavailable(
                        "migration publication task failed".into(),
                    ))
                }
            }
        })
    }

    pub(super) async fn drive_scheduling(&self) -> Result<bool> {
        // Preserve serial scheduling rounds without retaining State during I/O.
        // A later round must capture source inspection evidence after this
        // round's recovery fencing, including when its caller is cancelled.
        let round_guard = self.create_guard("scheduling:round".into()).await;
        let (round, session) = {
            let mut state = self.0.state.lock().await;
            let Some(round) = state.stage_scheduling_round()? else {
                return Ok(false);
            };
            (round, state.session.clone())
        };
        let service = self.clone();
        // The capacity ledger is already reserved. Detached completion owns
        // each pending result even when the originating RPC is cancelled.
        let task = tokio::spawn(async move {
            let _round_guard = round_guard;
            let mut error = round.error;
            let fenced = Arc::new(StdMutex::new(BTreeSet::new()));
            let rejected_reserve = Arc::new(AtomicBool::new(false));
            let results = stream::iter(round.reservations.into_iter().map(|reservation| {
                let service = service.clone();
                let session = session.clone();
                let fenced = Arc::clone(&fenced);
                let rejected_reserve = Arc::clone(&rejected_reserve);
                async move {
                    let _publication = service
                        .create_guard(format!("publication:{}", reservation.spec.id))
                        .await;
                    {
                        let mut state = service.0.state.lock().await;
                        let fenced = fenced.lock().map_err(|_| {
                            Error::Unavailable("scheduling fence state poisoned".into())
                        })?;
                        if !reservation.valid(&state, &fenced) {
                            state.recover_scheduler();
                            return Err(Error::Conflict);
                        }
                    }
                    let result = Box::pin(reservation.persist(&session)).await;
                    let mut state = service.0.state.lock().await;
                    let mut fenced = fenced.lock().map_err(|_| {
                        Error::Unavailable("scheduling fence state poisoned".into())
                    })?;
                    if matches!(&result, Err(Error::Conflict)) && reservation.valid(&state, &fenced)
                    {
                        rejected_reserve.store(true, Ordering::Relaxed);
                    }
                    reservation.apply(&mut state, result, &mut fenced)
                }
            }))
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
            for result in results {
                if let Err(failure) = result {
                    error.get_or_insert(failure);
                }
            }
            // A no-progress round must not wake its own capacity waiter:
            // an already-ready Notify wins even against an expired timeout.
            if round.progress || error.is_some() {
                service.0.changed.notify_waiters();
            }
            match error {
                Some(Error::Conflict) if rejected_reserve.load(Ordering::Relaxed) => {
                    // Preserve the original rejected-reserve recovery contract.
                    // Ordinary persistence never retains State; only this
                    // recovery owner rebuilds outside State, with the lifecycle
                    // recovery fence rejecting independent stale commits.
                    drop(service.0.recovered_state().await?);
                    service.0.changed.notify_waiters();
                    Ok(true)
                }
                Some(error) => Err(error),
                None => Ok(round.progress),
            }
        });
        match task.await {
            Ok(result) => result,
            Err(_) => {
                self.0.state.lock().await.set_recovery(true);
                self.0.changed.notify_waiters();
                Err(Error::Unavailable(
                    "scheduling publication task failed".into(),
                ))
            }
        }
    }
}
