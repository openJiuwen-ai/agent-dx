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
    pub(super) fn check(&self) -> Result<()> {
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
    pub(super) fn start(&mut self) {
        self.failures = (self.failures + 1).min(4);
        self.defer();
    }

    pub(super) fn defer(&mut self) {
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
                let state = self.0.recovered_state().await.map_err(status)?;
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
        let request_id = create.request_id.clone();
        let raw = create
            .spec
            .ok_or_else(|| Status::invalid_argument("spec required"))?;
        tenant(create.caller.as_ref(), &raw.tenant_id)?;
        let state = self.0.recovered_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        state
            .live_claimant(node, &request.node_session_id, self.0.heartbeat_timeout)
            .map_err(status)?;
        let mut spec = cloning::normalize(&state.session, raw)
            .await
            .map_err(status)?;
        super::apply_egress_default(
            &mut spec,
            self.0
                .egress_default_managed
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        spec.validate().map_err(status)?;
        if spec.policy_access.is_some() && !request_id.is_empty() {
            adx_core::access_control::validate_access_request_id(&request_id).map_err(status)?;
        }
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
        let mut spec: EnvironmentSpec = request
            .spec
            .ok_or_else(|| Status::invalid_argument("spec required"))?
            .try_into()
            .map_err(status)?;
        spec.validate().map_err(status)?;
        tenant(request.caller.as_ref(), &spec.tenant_id)?;
        // The cluster-level egress switch cannot be applied locally by
        // rewriting the spec: the node checks the returned identity against
        // the spec it asked for. Route unmanaged creates through the central
        // path so the switch's default policy access is materialized there.
        if self
            .0
            .egress_default_managed
            .load(std::sync::atomic::Ordering::Relaxed)
            && !spec.access_managed()
        {
            return Ok(pb::ClaimEnvironmentResponse {
                outcome: Some(Outcome::Fallback(true)),
            });
        }
        let _publication = self.create_guard(format!("publication:{}", spec.id)).await;
        let fresh_transport = if !persistent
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
            let state = self.0.recovered_state().await.map_err(status)?;
            state.healthy().map_err(status)?;
            (
                state.session.clone(),
                state.lifecycle.environments.get(&spec.id),
            )
        };
        // Local-first admission runs the same create-time access check as the
        // central path: referenced policy versions must be published in the
        // tenant's own artifacts. The resolved immutable definitions are kept
        // here so start-time assembly does not read Redis again under the
        // Coordinator state lock. Versions are permanent, so replays of an
        // already-admitted spec reuse the same definitions.
        let admitted = match spec.policy_access.as_ref() {
            Some(access) => {
                super::access_control::resolve_create_access(&session, &spec.tenant_id, access)
                    .await?
            }
            None => super::access_control::ResolvedPolicies::default(),
        };
        let cached =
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
        let published = match session
            .published_request_stored(&spec.tenant_id, &request_id)
            .await
            .map_err(status)?
        {
            Some(_) if fresh_transport.is_some() => {
                // Receipt replay may refer to another ID. Re-enter the center's
                // authoritative replay path before publishing an Existing result.
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                });
            }
            Some(record) => Some(Arc::new(record)),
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
        let state = self.0.state.lock().await;
        let recovery_required = state.needs_recovery || !state.session.inspection_ready().await;
        drop(state);
        let mut state = self.0.recovered_state().await.map_err(status)?;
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
            let _ = state.normalize_create_retry(&mut spec, &request_id);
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
            // The publication guard protects this ID, but node capacity,
            // session and scheduler ownership can change while a writer waits.
            let generation = state.recovery_generation;
            drop(state);
            let snapshot = if existing.is_none() {
                let normalized = cloning::normalize(&session, spec.clone().into())
                    .await
                    .map_err(status)?;
                if normalized != spec {
                    return Err(Status::invalid_argument(
                        "snapshot specification must be normalized",
                    ));
                }
                session
                    .acquire_snapshot(
                        id,
                        &spec.tenant_id,
                        Reference::Restore {
                            environment_id: spec.id.clone(),
                        },
                    )
                    .await
                    .map_err(status)?
            } else {
                session.get_snapshot(id).await.map_err(status)?
            };
            state = self.0.recovered_state().await.map_err(status)?;
            state
                .live_claimant(&node, &candidate.node_session_id, self.0.heartbeat_timeout)
                .map_err(status)?;
            let same_owner = match (&existing, state.lifecycle.environments.get(&spec.id)) {
                (Some(old), Some(current)) => Arc::ptr_eq(old, &current),
                (None, None) => {
                    !state.specs.contains_key(&spec.id)
                        && state
                            .scheduler
                            .local_candidate(&spec, &node, &candidate.devices)
                            .map_err(status)?
                }
                _ => false,
            };
            if state.recovery_generation != generation || !same_owner {
                return Ok(pb::ClaimEnvironmentResponse {
                    outcome: Some(Outcome::Fallback(true)),
                });
            }
            Some(snapshot)
        } else {
            None
        };
        if let Some(deadline) = deadline {
            deadline.remaining()?;
        }
        state.lifecycle.requests.upsert(&spec.id, |ids| {
            ids.insert(request_id);
        });
        if !persistent && !crate::storage::has_volumes(&spec) {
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
                creation_generation: generation,
                creation: Some(CreationSummary::new(&candidate.request_id).map_err(status)?),
                last_interruption: None,
                volume_execution: None,
                spec: spec.clone(),
                assignment: assignment.clone(),
                result: None,
                resume: None,
                recovery: None,
                invalidated: false,
                failed_since_unix_seconds: None,
                access: crate::storage::initial_access(spec.policy_access.as_ref())
                    .map_err(status)?,
            };
            // The in-memory reservation carries the same resolved access
            // attachment as the durable claim path, assembled purely from the
            // admission-time immutable definitions without Redis I/O.
            let creation_request_id = record
                .creation
                .as_ref()
                .map(|creation| creation.request_id.clone())
                .unwrap_or_default();
            let start_access = match record.access.as_ref() {
                Some(access) => Some(super::access_control::assemble_resolved_access_config(
                    &spec.id,
                    record.creation_generation,
                    &creation_request_id,
                    access,
                    &admitted,
                )?),
                None => None,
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
                        access_config: start_access,
                    },
                ))),
            });
        }
        // The publication guard and in-flight marker exclude deletion while
        // this await is pending. Fence only this owner and its Workers: normal
        // heartbeats and unrelated placements must not invalidate the result.
        let previous = state.lifecycle.environments.get(&spec.id);
        let authority = (state.session.epoch(), state.recovery_generation);
        let workers: BTreeMap<_, _> = std::iter::once(node.as_str())
            .chain(
                previous
                    .iter()
                    .map(|record| record.assignment.node_id.as_str()),
            )
            .map(|id| {
                (
                    id.to_owned(),
                    (
                        create_recovery::WorkerEvidence::capture(&state, id),
                        state
                            .live
                            .get(id)
                            .map(|live| Arc::clone(&live.create_channel)),
                    ),
                )
            })
            .collect();
        *state
            .claims_in_flight
            .entry(spec.id.clone())
            .or_default()
            .entry(node.clone())
            .or_default() += 1;
        *state.claims_by_node.entry(node.clone()).or_default() += 1;
        drop(state);
        let outcome = self.0.claim(spec.clone(), candidate.clone()).await;
        let mut state = self.0.state.lock().await;
        let in_flight = state
            .claims_in_flight
            .get_mut(&spec.id)
            .ok_or_else(|| Status::internal("missing in-flight claim registration"))?;
        let count = in_flight
            .get_mut(&node)
            .ok_or_else(|| Status::internal("missing in-flight candidate node"))?;
        *count -= 1;
        if *count == 0 {
            in_flight.remove(&node);
        }
        if in_flight.is_empty() {
            state.claims_in_flight.remove(&spec.id);
        }
        let count = state
            .claims_by_node
            .get_mut(&node)
            .ok_or_else(|| Status::internal("missing in-flight node count"))?;
        *count -= 1;
        if *count == 0 {
            state.claims_by_node.remove(&node);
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
        drop(state);
        let mut state = self.0.recovered_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        let current = state.lifecycle.environments.get(&spec.id);
        let same_owner = match (&previous, &current) {
            (None, None) => true,
            (Some(previous), Some(current)) => Arc::ptr_eq(previous, current),
            _ => false,
        };
        let same_workers = workers.iter().all(|(id, (before, channel))| {
            create_recovery::WorkerEvidence::capture(&state, id).as_ref() == before.as_ref()
                && state
                    .live
                    .get(id)
                    .zip(channel.as_ref())
                    .is_some_and(|(live, channel)| Arc::ptr_eq(&live.create_channel, channel))
        });
        if authority != (state.session.epoch(), state.recovery_generation)
            || !same_owner
            || !same_workers
            || !workers.contains_key(&outcome.record().assignment.node_id)
            || state
                .live_claimant(&node, &candidate.node_session_id, self.0.heartbeat_timeout)
                .is_err()
        {
            // Reject obsolete responses without invalidating an ownership
            // assignment already covered by the healthy catalog. A Claim may
            // still finish its durable write after a recovery barrier, so a
            // changed recovery generation alone does not establish coverage.
            if current.is_none_or(|stored| stored.assignment != outcome.record().assignment) {
                state.set_recovery(true);
            }
            return Err(Status::unavailable("environment or worker changed during ownership claim; retry the same Environment ID"));
        }
        let record = outcome.record().clone();
        state.accept_stored_claim(record.clone()).map_err(status)?;
        // A Worker may have tentatively reserved different resources before
        // this durable pending owner was discovered. Route it through central
        // dispatch so it starts with the admitted specification and reservation.
        let owned = matches!(outcome, ClaimOutcome::Owned(_)) && record.spec == spec;
        if let Some(deadline) = deadline.filter(|_| owned) {
            state.lifecycle.deadlines.insert_if_absent(
                spec.id.clone(),
                (record.assignment.clone(), deadline.instant()),
            );
        }
        if owned {
            adx_observability::info!(event="local_environment_claim", environment_id=%record.spec.id,
                node_id=%record.assignment.node_id, generation=record.assignment.generation,
                "local ownership persisted and scheduler ledger synchronized");
        }
        // The durable claim's start request carries the same resolved access
        // attachment as the in-memory reservation path. Admission-time
        // definitions cover the normal create; a replay whose references grew
        // since admission resolves the missing ones outside the state lock and
        // re-verifies the claimed lifetime and revision before assembling.
        let mut resolved = admitted.clone();
        let start_access = if owned {
            let missing = record
                .access
                .as_ref()
                .map(|access| super::access_control::missing_policy_refs(access, &resolved))
                .unwrap_or_default();
            if !missing.is_empty() {
                let session_store = state.session.clone();
                let tenant_id = record.spec.tenant_id.clone();
                drop(state);
                let extra = Box::pin(super::access_control::resolve_policy_versions(
                    &session_store,
                    &tenant_id,
                    &missing,
                ))
                .await?;
                resolved.extend(extra);
                state = self.0.state.lock().await;
                state.healthy().map_err(status)?;
                let record_creation = record
                    .creation
                    .as_ref()
                    .map(|creation| creation.request_id.as_str())
                    .unwrap_or("");
                let same = state
                    .lifecycle
                    .environments
                    .get(&record.spec.id)
                    .is_some_and(|current| {
                        current.assignment == record.assignment
                            && current.spec.tenant_id == record.spec.tenant_id
                            && current.creation_generation == record.creation_generation
                            && current
                                .creation
                                .as_ref()
                                .map(|creation| creation.request_id.as_str())
                                .unwrap_or("")
                                == record_creation
                            && current.access.as_ref().map(|access| access.revision)
                                == record.access.as_ref().map(|access| access.revision)
                    });
                if !same {
                    return Ok(pb::ClaimEnvironmentResponse {
                        outcome: Some(Outcome::Fallback(true)),
                    });
                }
            }
            let creation_request_id = record
                .creation
                .as_ref()
                .map(|creation| creation.request_id.as_str())
                .unwrap_or("");
            match record.access.as_ref() {
                Some(access) => Some(super::access_control::assemble_resolved_access_config(
                    &record.spec.id,
                    record.creation_generation,
                    creation_request_id,
                    access,
                    &resolved,
                )?),
                None => None,
            }
        } else {
            None
        };
        let outcome = if owned {
            Outcome::Owned(Box::new(pb::StartAssignedEnvironmentRequest {
                creation_request_id: record
                    .creation
                    .as_ref()
                    .map(|creation| creation.request_id.clone())
                    .unwrap_or_default(),
                create_deadline_unix_millis: deadline.map_or(0, |deadline| deadline.unix_millis()),
                spec: Some(record.spec.into()),
                assignment: Some(record.assignment.try_into().map_err(status)?),
                node_session_id: candidate.node_session_id,
                coordinator_epoch: state.session.epoch(),
                snapshot: snapshot
                    .map(TryInto::try_into)
                    .transpose()
                    .map_err(status)?,
                access_config: start_access,
            }))
        } else {
            Outcome::Existing(Box::new(
                state.environment_response(&record).map_err(status)?,
            ))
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
