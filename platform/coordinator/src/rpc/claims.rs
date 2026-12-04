//! Local-first ownership coordination; the same mutex guards center scheduling.
use super::*;
use crate::storage::{ClaimOutcome, LocalClaim};
use adx_core::snapshots::Reference;
use pb::claim_environment_response::Outcome;

#[derive(Default)]
pub(super) struct RecoveryBackoff {
    failures: usize,
    retry_at: Option<tokio::time::Instant>,
}

impl RecoveryBackoff {
    fn check(&self) -> Result<()> {
        if self
            .retry_at
            .is_some_and(|retry_at| tokio::time::Instant::now() < retry_at)
        {
            return Err(Error::Unavailable(
                "scheduler recovery retry is deferred".into(),
            ));
        }
        Ok(())
    }

    // Arm before the first await so cancellation also leaves a cooldown.
    fn start(&mut self) {
        self.failures = (self.failures + 1).min(4);
        self.defer();
    }

    fn defer(&mut self) {
        let delay = [200, 500, 1000, 2000][self.failures - 1];
        self.retry_at = Some(tokio::time::Instant::now() + Duration::from_millis(delay));
    }
}

pub(super) enum LocalReplayRefresh {
    Current(Option<Arc<StoredEnvironment>>),
    Changed,
}

impl CoordinatorRpc {
    /// Caller holds this Environment's publication guard. Redis reads and
    /// response cloning must not hold the global scheduler state mutex.
    pub(super) async fn refresh_local_replay(
        &self,
        id: &str,
        expected: &adx_core::Assignment,
    ) -> std::result::Result<LocalReplayRefresh, Status> {
        let (session, evidence, transport) =
            {
                let mut state = self.0.state.lock().await;
                state.recover_authoritative_state().await.map_err(status)?;
                state.healthy().map_err(status)?;
                if state.lifecycle.environments.get(id).is_none_or(|current| {
                    current.assignment != *expected || current.result.is_none()
                }) {
                    return Ok(LocalReplayRefresh::Changed);
                }
                (
                    state.session.clone(),
                    create_recovery::ReconciliationEvidence::capture(&state, id).map_err(status)?,
                    state.session.transport_generation(),
                )
            };
        let current = session.get(id).await;
        let response = current.as_ref().ok().map(|stored| Arc::new(stored.clone()));
        let mut retired = None;
        let result = {
            let mut state = self.0.state.lock().await;
            if session.transport_generation() != transport
                || !evidence.valid(&state, id, current.as_ref().ok())
            {
                return Ok(LocalReplayRefresh::Changed);
            }
            match current {
                Ok(current) => {
                    state.accept_stored_claim(current).map_err(status)?;
                    LocalReplayRefresh::Current(response)
                }
                Err(Error::NotFound) => {
                    state.scheduler.retire_claim(id).map_err(status)?;
                    state.scheduler.forget_deleted(id).map_err(status)?;
                    retired = Some(state.forget_committed_delete(id));
                    LocalReplayRefresh::Current(None)
                }
                Err(error) => return Err(status(error)),
            }
        };
        drop(retired);
        Ok(result)
    }
}

impl State {
    pub(super) async fn recover_authoritative_state(&mut self) -> Result<()> {
        if !self.needs_recovery && self.session.inspection_ready().await {
            return Ok(());
        }
        self.set_recovery(true);
        self.recovery_backoff.check()?;
        self.recovery_backoff.start();
        if let Err(error) = self.load_authoritative_state().await {
            self.recovery_backoff.defer();
            return Err(error);
        }
        self.recovery_backoff = RecoveryBackoff::default();
        self.set_recovery(false);
        Ok(())
    }

    async fn load_authoritative_state(&mut self) -> Result<()> {
        // The failed writer has returned. Fence only optional claims before
        // loading their authoritative outcomes; lifecycle objects are independent.
        self.session.claim_barrier().await?;
        self.session.refresh_inspection_inventory().await?;
        let mut saved = self.session.recovered_publication_snapshot().await?;
        // Both local and central assignments may already be executing before
        // first-result publication. Preserve them during in-process repair;
        // requeuing loses their owner and makes the node's commit NotFound.
        // Never override durable ownership or retain a replaced/retired node
        // session. Deadlines are not renewed, and a new process has no such
        // volatile assignments to recover.
        for (id, record) in self.lifecycle.environments.snapshot() {
            if saved.environments.contains_key(&id)
                || record.result.is_some()
                || record.invalidated
                || record.recovery.is_some()
            {
                continue;
            }
            let node_id = &record.assignment.node_id;
            let same_session = saved.nodes.get(node_id).is_some_and(|saved_node| {
                saved_node.retirement.is_none()
                    && saved_node.shard_id == record.assignment.shard_id
                    && saved_node.session.as_ref().is_some_and(|session| {
                        self.nodes
                            .get(node_id)
                            .and_then(|node| node.session.as_ref())
                            .is_some_and(|previous| previous.id == session.id)
                            && self
                                .live
                                .get(node_id)
                                .is_some_and(|live| !live.expired && live.session == session.id)
                    })
            });
            if same_session {
                saved.generation = saved.generation.max(record.assignment.generation);
                saved.environments.insert(id, record.as_ref().clone());
            }
        }
        let pending: Vec<_> = self
            .specs
            .values()
            .filter(|s| {
                !saved.environments.contains_key(&s.id)
                    && self
                        .lifecycle
                        .environments
                        .get(&s.id)
                        .is_none_or(|e| e.result.is_none())
            })
            .cloned()
            .collect();
        let mut scheduler = Coordinator::restore(&saved, self.placement)?;
        scheduler.use_generation_source(self.session.clone());
        for node in saved.nodes.values() {
            let mut candidate = node.node.clone();
            candidate.available &= self.live.get(&candidate.id).is_some_and(|live| {
                !live.expired
                    && live.inspected
                    && node
                        .session
                        .as_ref()
                        .is_some_and(|s| s.id == live.session && s.routable)
            });
            scheduler.register(candidate)?;
        }
        self.specs.clear();
        for spec in pending {
            if let Some(placement) = self.scheduler.volume_placement.get(&spec.id).cloned() {
                scheduler.set_volume_placement(&spec.id, placement);
            }
            scheduler.submit(spec.clone())?;
            self.specs.insert(spec.id.clone(), spec);
        }
        if let Err(error) = self.metrics.replace_scheduler(&scheduler) {
            // Observability failure must not prevent authoritative repair.
            adx_observability::warn!("scheduler metrics publication unavailable: {error}");
        }
        self.scheduler = scheduler;
        let previous_nodes = std::mem::replace(&mut self.nodes, saved.nodes);
        for id in previous_nodes.keys() {
            if !self.nodes.contains_key(id) {
                self.metrics.remove_node(id);
            }
        }
        // This follows the existing authority rebuild, not a scrape or timer.
        // Ordinary updates publish only their single changed node.
        for id in self.nodes.keys() {
            self.observe_metric_node(id);
        }
        self.lifecycle.environments.replace(saved.environments);
        self.failed_environments = self
            .lifecycle
            .environments
            .snapshot()
            .into_iter()
            .filter(|(_, i)| {
                i.result
                    .as_ref()
                    .is_some_and(|r| r.state == EnvironmentState::Failed)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for (id, record) in self.lifecycle.environments.snapshot() {
            self.specs.insert(id.clone(), record.spec.clone());
        }
        self.refresh_volume_waiters().await?;
        Ok(())
    }
    pub(super) fn accept_stored_claim(&mut self, record: StoredEnvironment) -> Result<()> {
        let synchronized = if record.resources_held() && !record.invalidated {
            self.scheduler
                .accept_claim(&record.spec, &record.assignment)
        } else {
            self.scheduler.retire_claim(&record.spec.id)
        };
        if let Err(error) = synchronized {
            self.set_recovery(true);
            return Err(error);
        }
        self.scheduler.generation = self.scheduler.generation.max(record.assignment.generation);
        self.specs
            .insert(record.spec.id.clone(), record.spec.clone());
        self.remember_environment(record);
        Ok(())
    }
    pub(super) fn live_claimant(&self, id: &str, session: &str, timeout: Duration) -> Result<()> {
        if session.is_empty()
            || self.live.get(id).is_none_or(|live| {
                live.expired
                    || !live.inspected
                    || live.session != session
                    || live.last_seen.elapsed() >= timeout
            })
            || self
                .nodes
                .get(id)
                .and_then(|n| n.session.as_ref())
                .is_none_or(|s| s.id != session || !s.routable)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub(super) fn environment_response(
        &self,
        stored: &StoredEnvironment,
    ) -> Result<pb::GetEnvironmentResponse> {
        let node = self
            .nodes
            .get(&stored.assignment.node_id)
            .ok_or(Error::NotFound)?;
        Ok(pb::GetEnvironmentResponse {
            record: Some(stored.try_into()?),
            node_address: node.address.clone(),
            relay_address: node.proxy_address.clone(),
        })
    }
}
impl CoordinatorRpc {
    pub(super) async fn prepare_local(
        &self,
        node: &str,
        request: pb::LocalEnvironmentCreateRequest,
    ) -> std::result::Result<pb::PreparedEnvironment, Status> {
        let create = request
            .create
            .ok_or_else(|| Status::invalid_argument("create required"))?;
        let raw = create
            .spec
            .ok_or_else(|| Status::invalid_argument("spec required"))?;
        tenant(create.caller.as_ref(), &raw.tenant_id)?;
        let mut state = self.0.state.lock().await;
        state.recover_authoritative_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        state
            .live_claimant(node, &request.node_session_id, self.0.heartbeat_timeout)
            .map_err(status)?;
        let spec = cloning::normalize(&state.session, raw)
            .await
            .map_err(status)?;
        let snapshot = match &spec.snapshot_id {
            Some(id) => Some(
                state
                    .session
                    .get_snapshot(id)
                    .await
                    .map_err(status)?
                    .try_into()
                    .map_err(status)?,
            ),
            None => None,
        };
        Ok(pb::PreparedEnvironment {
            spec: Some(spec.into()),
            snapshot,
        })
    }
    pub(super) async fn claim_local(
        &self,
        node: String,
        request: pb::ClaimEnvironmentRequest,
        persistent: bool,
    ) -> std::result::Result<pb::ClaimEnvironmentResponse, Status> {
        let deadline = if persistent && request.create_deadline_unix_millis == 0 {
            None
        } else {
            Some(adx_transport::deadline::Deadline::from_unix_millis(
                request.create_deadline_unix_millis,
            )?)
        };
        let request_id = request.request_id.clone();
        let spec: EnvironmentSpec = request
            .spec
            .ok_or_else(|| Status::invalid_argument("spec required"))?
            .try_into()
            .map_err(status)?;
        tenant(request.caller.as_ref(), &spec.tenant_id)?;
        let _publication = self.create_guard(format!("publication:{}", spec.id)).await;
        let fresh_transport = if !persistent
            && spec.allocation_owner.is_none()
            && spec.snapshot_id.is_none()
            && !crate::storage::has_volumes(&spec)
            && self.0.session.inspection_ready().await
        {
            self.0.session.missing_publication_hint(&spec.id)
        } else {
            None
        };
        let (session, cached) = if fresh_transport.is_some() {
            (self.0.session.clone(), None)
        } else {
            let mut state = self.0.state.lock().await;
            state.recover_authoritative_state().await.map_err(status)?;
            state.healthy().map_err(status)?;
            (
                state.session.clone(),
                state.lifecycle.environments.get(&spec.id),
            )
        };
        let mut cached =
            if let Some(expected) = cached.as_ref().filter(|stored| stored.result.is_some()) {
                match self
                    .refresh_local_replay(&spec.id, &expected.assignment)
                    .await?
                {
                    LocalReplayRefresh::Current(current) => current,
                    LocalReplayRefresh::Changed => {
                        return Ok(pb::ClaimEnvironmentResponse {
                            outcome: Some(Outcome::Fallback(true)),
                        });
                    }
                }
            } else {
                cached
            };
        let inspected = session
            .inspect_create_batch(&[crate::storage::CreateIdentity {
                tenant: &spec.tenant_id,
                request: &request_id,
                environment: &spec.id,
                allocation_owner: spec.allocation_owner.as_deref(),
                cached_absence: false,
            }])
            .await
            .map_err(status)?
            .pop()
            .ok_or_else(|| Status::internal("missing create inspection"))?
            .map_err(status)?;
        let receipt = match inspected {
            crate::storage::CreateInspection::Replay(stored) => Some(stored),
            crate::storage::CreateInspection::Current(current) => {
                if cached.is_none() {
                    cached = current.map(Arc::new);
                }
                None
            }
        };
        let published = match receipt {
            Some(_) if fresh_transport.is_some() => {
                // Receipt replay may refer to another ID. Re-enter the center's
                // authoritative replay path before publishing an Existing result.
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                });
            }
            Some(record) => Some(Arc::new(
                session.resolve_receipt(record).await.map_err(status)?,
            )),
            None => match cached {
                Some(stored) if stored.spec.tenant_id != spec.tenant_id => {
                    return Err(Status::not_found("environment not found"));
                }
                Some(stored) => stored.result.is_some().then_some(stored),
                None => None,
            },
        };
        if let Some(stored) = published {
            let record = stored.effective_record();
            let stored = if record.state == EnvironmentState::Running {
                Arc::new(
                    session
                        .publish_existing(record, &request_id)
                        .await
                        .map_err(status)?,
                )
            } else {
                stored
            };
            let state = self.0.state.lock().await;
            let owner = state
                .nodes
                .get(&stored.assignment.node_id)
                .ok_or_else(|| Status::unavailable("confirmed owner is unavailable"))?;
            return Ok(pb::ClaimEnvironmentResponse {
                outcome: Some(Outcome::Existing(Box::new(pb::GetEnvironmentResponse {
                    record: Some(stored.as_ref().try_into().map_err(status)?),
                    node_address: owner.address.clone(),
                    relay_address: owner.proxy_address.clone(),
                }))),
            });
        }
        let candidate = LocalClaim {
            request_id: request.request_id,
            node_id: node.clone(),
            node_session_id: request.node_session_id,
            devices: request
                .devices
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_>>()
                .map_err(status)?,
        };
        let mut state = self.0.state.lock().await;
        let recovery_required = state.needs_recovery || !state.session.inspection_ready().await;
        state.recover_authoritative_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        state
            .live_claimant(&node, &candidate.node_session_id, self.0.heartbeat_timeout)
            .map_err(status)?;
        if let Some(transport) = fresh_transport {
            if recovery_required
                || state.session.missing_publication_hint(&spec.id) != Some(transport)
                || state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .is_some_and(|owner| {
                        owner.result.is_some() || owner.invalidated || owner.recovery.is_some()
                    })
            {
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                });
            }
        }
        if let Some(existing) = state.specs.get(&spec.id) {
            if existing != &spec {
                return Err(Status::already_exists("environment specification conflict"));
            }
            if !state.lifecycle.environments.contains_key(&spec.id) {
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                });
            }
        }
        // While healthy, the in-memory catalog is synchronized after every
        // successful write and rebuilt before `needs_recovery` is cleared. The
        // storage claim below still performs the authoritative atomic read/CAS;
        // avoid a redundant Redis round trip only used to choose admission.
        // A known owner remains authoritative even when this candidate no
        // longer fits the current placement snapshot.
        let existing = state.lifecycle.environments.get(&spec.id);
        if let Some(record) = &existing {
            if record.spec != spec {
                return Err(Status::already_exists("environment specification conflict"));
            }
        } else {
            if crate::storage::has_volumes(&spec) {
                drop(state);
                let prepared = self
                    .prepare_volumes_locked(&spec, &_publication)
                    .await
                    .map_err(status)?;
                state = self.0.state.lock().await;
                prepared.validate(&state).map_err(status)?;
                state
                    .live_claimant(&node, &candidate.node_session_id, self.0.heartbeat_timeout)
                    .map_err(status)?;
            }
            if !state
                .scheduler
                .local_candidate(&spec, &node, &candidate.devices)
                .map_err(status)?
            {
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                });
            }
        }
        if let Some(record) = &existing {
            // A center-selected assignment is memory-only. A competing optional
            // Claim must reuse it rather than install a second durable owner.
            // Forwarding through the center also replays a durable pending Claim.
            if record.result.is_none() && !record.invalidated && record.recovery.is_none() {
                state.lifecycle.requests.upsert(&spec.id, |ids| {
                    ids.insert(request_id);
                });
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Existing(Box::new(
                        state.environment_response(record).map_err(status)?,
                    ))),
                });
            }
        }
        let snapshot = if let Some(id) = &spec.snapshot_id {
            if existing.is_none() {
                let normalized = cloning::normalize(&state.session, spec.clone().into())
                    .await
                    .map_err(status)?;
                if normalized != spec {
                    return Err(Status::invalid_argument(
                        "snapshot specification must be normalized",
                    ));
                }
                state
                    .session
                    .acquire_snapshot(
                        id,
                        &spec.tenant_id,
                        Reference::Restore {
                            environment_id: spec.id.clone(),
                        },
                    )
                    .await
                    .map_err(status)?;
            }
            Some(state.session.get_snapshot(id).await.map_err(status)?)
        } else {
            None
        };
        if let Some(deadline) = deadline {
            deadline.remaining()?;
        }
        state.lifecycle.requests.upsert(&spec.id, |ids| {
            ids.insert(request_id);
        });
        if !persistent && spec.allocation_owner.is_none() && !crate::storage::has_volumes(&spec) {
            let deadline = deadline
                .ok_or_else(|| Status::invalid_argument("local reservation deadline required"))?;
            let generation = state.session.next_generation().map_err(status)?;
            let shard_id = state
                .nodes
                .get(&node)
                .ok_or_else(|| Status::unavailable("local node disappeared"))?
                .shard_id;
            let assignment = adx_core::Assignment {
                environment_id: spec.id.clone(),
                node_id: node.clone(),
                shard_id,
                generation,
                devices: candidate.devices.clone(),
            };
            let record = StoredEnvironment {
                expiring_checkpoint: None,
                creation_generation: generation,
                creation: Some(
                    crate::storage::CreationSummary::new(&candidate.request_id).map_err(status)?,
                ),
                last_interruption: None,
                volume_execution: None,
                spec: spec.clone(),
                assignment: assignment.clone(),
                result: None,
                resume: None,
                recovery: None,
                invalidated: false,
                failed_since_unix_seconds: None,
            };
            state.accept_stored_claim(record).map_err(status)?;
            state
                .lifecycle
                .deadlines
                .insert(spec.id.clone(), (assignment.clone(), deadline.instant()));
            let coordinator_epoch = state.session.epoch();
            drop(state);
            self.0.changed.notify_waiters();
            adx_observability::info!(event="local_environment_reservation", environment_id=%spec.id,
                node_id=%node, generation, "local execution reserved in memory");
            return Ok(pb::ClaimEnvironmentResponse {
                outcome: Some(Outcome::Owned(Box::new(
                    pb::StartAssignedEnvironmentRequest {
                        creation_request_id: candidate.request_id.clone(),
                        create_deadline_unix_millis: deadline.unix_millis(),
                        spec: Some(spec.into()),
                        assignment: Some(assignment.try_into().map_err(status)?),
                        node_session_id: candidate.node_session_id,
                        coordinator_epoch,
                        snapshot: snapshot
                            .map(TryInto::try_into)
                            .transpose()
                            .map_err(status)?,
                    },
                ))),
            });
        }
        *state.claims_in_flight.entry(spec.id.clone()).or_default() += 1;
        drop(state);
        let outcome = self.0.claim(spec.clone(), candidate.clone()).await;
        let mut state = self.0.state.lock().await;
        let in_flight = state
            .claims_in_flight
            .get_mut(&spec.id)
            .expect("claim registered before releasing the state lock");
        *in_flight -= 1;
        if *in_flight == 0 {
            state.claims_in_flight.remove(&spec.id);
        }
        self.0.changed.notify_waiters();
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(Error::VolumeBusy(_)) => {
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                })
            }
            Err(e @ Error::Unavailable(_)) => {
                state.set_recovery(true);
                self.0.changed.notify_waiters();
                return Err(status(e));
            }
            Err(e) => return Err(status(e)),
        };
        state.recover_authoritative_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        let record = outcome.record().clone();
        state.accept_stored_claim(record.clone()).map_err(status)?;
        if let Some(deadline) = deadline.filter(|_| matches!(outcome, ClaimOutcome::Owned(_))) {
            state.lifecycle.deadlines.insert_if_absent(
                spec.id.clone(),
                (record.assignment.clone(), deadline.instant()),
            );
        }
        state
            .live_claimant(&node, &candidate.node_session_id, self.0.heartbeat_timeout)
            .map_err(status)?;
        if matches!(outcome, ClaimOutcome::Owned(_)) {
            adx_observability::info!(event="local_environment_claim", environment_id=%record.spec.id,
                node_id=%record.assignment.node_id, generation=record.assignment.generation,
                "local ownership persisted and scheduler ledger synchronized");
        }
        let outcome = match outcome {
            ClaimOutcome::Owned(_) => {
                Outcome::Owned(Box::new(pb::StartAssignedEnvironmentRequest {
                    creation_request_id: record
                        .creation
                        .as_ref()
                        .map(|creation| creation.request_id.clone())
                        .unwrap_or_default(),
                    create_deadline_unix_millis: deadline
                        .map_or(0, |deadline| deadline.unix_millis()),
                    spec: Some(record.spec.into()),
                    assignment: Some(record.assignment.try_into().map_err(status)?),
                    node_session_id: candidate.node_session_id,
                    coordinator_epoch: state.session.epoch(),
                    snapshot: snapshot
                        .map(TryInto::try_into)
                        .transpose()
                        .map_err(status)?,
                }))
            }
            ClaimOutcome::Existing(_) => Outcome::Existing(Box::new(
                state.environment_response(&record).map_err(status)?,
            )),
        };
        self.0.changed.notify_waiters();
        Ok(pb::ClaimEnvironmentResponse {
            outcome: Some(outcome),
        })
    }
}

#[cfg(test)]
#[path = "claims_replay_tests.rs"]
mod tests;
