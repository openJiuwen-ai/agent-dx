//! Stage capacity under State, persist outside it, then revalidate the exact owner.
use super::*;
use crate::storage::{
    scoped_migration_receiver, CreationSummary, PreparedExecd, UpgradeOperation, UpgradeTask,
};
use futures_util::{stream, StreamExt};
use std::sync::atomic::AtomicBool;

#[cfg(test)]
#[path = "scheduling_tests.rs"]
mod tests;

struct Reservation {
    spec: EnvironmentSpec,
    assignment: adx_core::Assignment,
    previous: Option<Arc<StoredEnvironment>>,
    cold_target: Option<StoredNode>,
    request_id: String,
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
    async fn prepare_history(
        &self,
        service: &CoordinatorRpc,
        session: &Session,
    ) -> Result<Option<PreparedExecd>> {
        let Some(node) = self.cold_target.as_ref() else {
            return Ok(None);
        };
        tokio::time::timeout(service.0.timeout, self.prepare_on(service, session, node))
            .await
            .map_err(|_| Error::Unavailable("Execd dependency preparation timed out".into()))?
            .map(Some)
    }

    async fn prepare_on(
        &self,
        service: &CoordinatorRpc,
        session: &Session,
        node: &StoredNode,
    ) -> Result<PreparedExecd> {
        let bind = self.spec.execd_bind().ok_or(Error::Conflict)?;
        let sha256 = bind.execd_digest().ok_or(Error::Conflict)?;
        let snapshot;
        let (artifact, evidence, checkpoint_id, source_generation) =
            if let Some(old) = &self.previous {
                let record = old.result.as_ref().ok_or(Error::Conflict)?;
                let point = record
                    .checkpoint
                    .as_ref()
                    .or(record.snapshot_source.as_ref())
                    .ok_or(Error::Conflict)?;
                if point.artifact.storage == "local" {
                    return Err(Error::Conflict);
                }
                let origin = point
                    .origin
                    .as_ref()
                    .map_or(old.assignment.generation, |o| o.ownership_generation);
                (&point.artifact, &point.recovery_profile, &point.id, origin)
            } else {
                let id = self.spec.snapshot_id.as_deref().ok_or(Error::Conflict)?;
                snapshot = session.get_snapshot(id).await?;
                if snapshot.artifact.storage == "local" && snapshot.source_node_id != node.node.id {
                    return Err(Error::Conflict);
                }
                let origin = snapshot.origin()?.ownership_generation;
                (
                    &snapshot.artifact,
                    &snapshot.recovery_profile,
                    &snapshot.id,
                    origin,
                )
            };
        if artifact.storage != "local" {
            if artifact.scope.is_empty() || !node.checkpoint_scopes.contains(&artifact.scope) {
                return Err(Error::Conflict);
            }
            crate::storage::checkpoint_requirements(&self.spec, evidence)?;
        }
        let target = &node.session.as_ref().ok_or(Error::Conflict)?.id;
        let mut client = service.node_rpc_client(node, service.0.timeout).await?;
        let policy = service.0.execd_policy.borrow().clone();
        let request = pb::PrepareExecdRequest {
            policy_revision: policy.as_ref().map_or(0, |p| p.revision),
            checkpoint_id: checkpoint_id.clone(),
            source_generation,
            bind_root: bind.root.clone(),
            node_session_id: target.clone(),
            coordinator_epoch: self.epoch,
            storage: artifact.storage.clone(),
            scope: artifact.scope.clone(),
            sha256: sha256.into(),
            environment_id: self.spec.id.clone(),
            generation: self.assignment.generation,
        };
        let reply = client
            .prepare_execd(request)
            .await
            .map_err(adx_protocol::dependency_status)?
            .into_inner();
        let prepared = PreparedExecd {
            policy,
            session: target.clone(),
            until: reply.valid_until_unix_seconds,
        };
        prepared.check(node)?;
        Ok(prepared)
    }

    async fn persist_transfer(
        &self,
        session: &Session,
        operation: Option<&UpgradeOperation>,
        now: u64,
        prepared: Option<&PreparedExecd>,
    ) -> Result<PublishedReservation> {
        Box::pin(session.transfer_checkpoint(
            &self.previous.as_ref().ok_or(Error::Conflict)?.assignment,
            self.assignment.clone(),
            now,
            operation.map(|op| op.was_running),
            operation.map(|op| (op.source_session_id.as_str(), op.target_session_id.as_str())),
            prepared,
        ))
        .await
        .map(|record| PublishedReservation {
            record,
            fence_source: operation.is_none(),
        })
    }

    fn owns_reservation(&self, state: &State) -> bool {
        state.session.epoch() == self.epoch
            && state.recovery_generation == self.recovery_generation
            && state
                .scheduler
                .shards
                .get(self.assignment.shard_id)
                .and_then(|shard| shard.assignment(&self.spec.id))
                == Some(&self.assignment)
    }

    // Preparation has no durable side effects. Never unwind a replacement placement.
    fn finish_preparation(
        &self,
        state: &mut State,
        fenced: &BTreeSet<String>,
        prepared: &Result<Option<PreparedExecd>>,
        retry: bool,
    ) -> Result<bool> {
        if !self.owns_reservation(state) {
            return Ok(false);
        }
        let valid = self.valid_owner(state, fenced);
        if valid && prepared.is_ok() {
            return Ok(true);
        }
        if valid && retry {
            state.scheduler.retry(&self.assignment)?;
        } else {
            state.scheduler.release(&self.assignment)?;
        }
        Ok(false)
    }

    fn valid(&self, state: &State, fenced: &BTreeSet<String>) -> bool {
        self.owns_reservation(state) && self.valid_owner(state, fenced)
    }

    fn valid_owner(&self, state: &State, fenced: &BTreeSet<String>) -> bool {
        if state.needs_recovery
            || state.specs.get(&self.spec.id) != Some(&self.spec)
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

    async fn persist(
        &self,
        session: &Session,
        prepared: Option<&PreparedExecd>,
    ) -> Result<PublishedReservation> {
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
        if migration.is_some() || recovery.is_some() {
            return self
                .persist_transfer(session, migration, now, prepared)
                .await;
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|old| old.result.is_some())
        {
            return Err(Error::Conflict);
        }
        if prepared.is_some() || crate::storage::has_volumes(&self.spec) {
            return Box::pin(session.reserve_prepared(
                self.spec.clone(),
                self.assignment.clone(),
                &self.request_id,
                prepared,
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
                creation: Some(CreationSummary::new(&self.request_id)?),
                last_interruption: None,
                volume_execution: None,
                resume: None,
                failed_since_unix_seconds: None,
                recovery: None,
                invalidated: false,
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
            state.set_recovery(true);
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
        let cold_target = spec.execd_bind().and_then(|bind| {
            let node = self.nodes.get(&assignment.node_id)?;
            let labels = &node.node.labels;
            if (previous.is_some() || spec.snapshot_id.is_some())
                && bind.history_compatible(labels)
                && !bind.matches_execd(labels)
            {
                Some(node.clone())
            } else {
                None
            }
        });
        Ok(Reservation {
            cold_target,
            target: create_recovery::WorkerEvidence::capture(self, &assignment.node_id),
            request_id: self
                .lifecycle
                .requests
                .get(&spec.id)
                .and_then(|ids| ids.iter().next().cloned())
                .unwrap_or_default(),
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
            let result = Box::pin(reservation.persist(&self.session, None)).await;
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
                let prepared = reservation.prepare_history(&service, &session).await;
                {
                    let mut state = service.0.state.lock().await;
                    if !reservation.finish_preparation(
                        &mut state,
                        &BTreeSet::new(),
                        &prepared,
                        false,
                    )? {
                        service.0.changed.notify_waiters();
                        return Err(prepared.err().unwrap_or(Error::Conflict));
                    }
                }
                let outcome = reservation
                    .persist_transfer(
                        &session,
                        Some(&operation),
                        recovery::now()?,
                        prepared?.as_ref(),
                    )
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
            let (cold, hot): (Vec<_>, Vec<_>) = round
                .reservations
                .into_iter()
                .partition(|r| r.cold_target.is_some());
            let mut error = round.error;
            let fenced = StdMutex::new(BTreeSet::new());
            let rejected_reserve = AtomicBool::new(false);
            let results = stream::iter(hot.into_iter().map(|reservation| {
                let (service, session) = (&service, &session);
                let (fenced, rejected_reserve) = (&fenced, &rejected_reserve);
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
                            state.set_recovery(true);
                            return Err(Error::Conflict);
                        }
                    }
                    let result = Box::pin(reservation.persist(session, None)).await;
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
            // Staged cold assignments already hold capacity. Do not block unrelated
            // scheduling rounds or environment publication during remote I/O.
            drop(round_guard);
            if !cold.is_empty() {
                service.0.changed.notify_waiters();
            }
            // The parallel hot publications have joined. Cold commits run serially.
            let mut fenced = fenced.into_inner().map_err(|_| Error::Conflict)?;
            let mut preparations = stream::iter(cold.into_iter().map(|reservation| {
                let service = &service;
                let session = &session;
                async move {
                    let result = reservation.prepare_history(service, session).await;
                    (reservation, result)
                }
            }))
            .buffer_unordered(4);
            while let Some((reservation, prepared)) = preparations.next().await {
                let _round = service.create_guard("scheduling:round".into()).await;
                let _publication = service
                    .create_guard(format!("publication:{}", reservation.spec.id))
                    .await;
                {
                    let mut state = service.0.state.lock().await;
                    if !reservation.finish_preparation(&mut state, &fenced, &prepared, true)? {
                        service.0.changed.notify_waiters();
                        continue;
                    }
                }
                let result = Box::pin(reservation.persist(&session, prepared?.as_ref())).await;
                let mut state = service.0.state.lock().await;
                if let Err(e) = reservation.apply(&mut state, result, &mut fenced) {
                    error.get_or_insert(e);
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
