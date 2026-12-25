//! One durable on-demand restore path for public resume and Ingress demand.
use super::create_recovery::ReconciliationEvidence;
use super::*;
use crate::storage::ResumeAdmission;

/// Read-only authorization to deliver one sealed reply after a *completed*
/// shared-storage transfer. It can neither reserve a target nor start it.
/// The carried pause ID is published only by a source-stopped planned transfer.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CompletedDelivery {
    lineage_id: String,
    tenant_id: String,
    flight_key: String,
    turn_id: String,
    origin_generation: u64,
    source_generation: u64,
    source_node: String,
    target_node: String,
    target_generation: u64,
    runtime_id: String,
}

impl CompletedDelivery {
    fn matches(&self, env: &crate::storage::StoredEnvironment) -> bool {
        let (Some(transfer), Some(r)) = (&env.recovery, &env.result) else {
            return false;
        };
        let Some((prefix, nonce)) = self.turn_id.split_once('.') else {
            return false;
        };
        let pause = format!(
            "pause-llm-{prefix}-{}-{}",
            self.origin_generation, self.flight_key
        );
        !nonce.is_empty()
            && prefix == env.creation_generation.to_string()
            && env.creation_generation != 0
            && self.flight_key.len() == 64
            && self
                .flight_key
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            && !self.tenant_id.is_empty()
            && self.tenant_id == env.spec.tenant_id
            && env.spec.metered()
            && !env.invalidated
            && env.detached_storage.is_none()
            && env.resume.is_none()
            && transfer.stopped_source
            && !transfer.pending
            && transfer.model_pause_id.as_deref() == Some(&pause)
            && self.origin_generation != 0
            && self.source_generation > 0
            && transfer.source.generation == self.source_generation
            && transfer.source.environment_id == self.lineage_id
            && env.spec.id == self.lineage_id
            && transfer.source.node_id == self.source_node
            && self.source_node != self.target_node
            && env.assignment.environment_id == self.lineage_id
            && env.assignment.node_id == self.target_node
            && env.assignment.generation == self.target_generation
            && self.target_generation > self.source_generation
            && r.assignment == env.assignment
            && !self.runtime_id.is_empty()
            && r.runtime.id == self.runtime_id
            && r.state == EnvironmentState::Running
            && r.resources_held
            && !r.restart_pending
            && r.last_operation.as_ref().is_some_and(|op| {
                op.kind == adx_core::LifecycleKind::Resume && op.id == format!("wake-{pause}")
            })
    }
}

impl CoordinatorRpc {
    pub(crate) async fn completed_model_delivery(
        &self,
        body: &[u8],
    ) -> std::result::Result<String, Status> {
        let request: CompletedDelivery = serde_json::from_slice(body)
            .map_err(|_| Status::invalid_argument("invalid delivery claim"))?;
        let state = self.0.state.lock().await;
        state.healthy().map_err(status)?;
        let deny = || Status::failed_precondition("delivery owner not confirmed");
        let env = state
            .lifecycle
            .environments
            .get(&request.lineage_id)
            .ok_or_else(deny)?;
        if !request.matches(&env) {
            return Err(deny());
        }
        let session = state
            .nodes
            .get(&request.target_node)
            .and_then(|node| node.session.as_ref())
            .ok_or_else(deny)?;
        state
            .live_claimant(&request.target_node, &session.id, self.0.heartbeat_timeout)
            .map_err(status)?;
        Ok(session.id.clone())
    }
}

#[derive(Debug)]
enum ResumeDrive {
    Running(Box<pb::GetEnvironmentResponse>),
    Idle,
}

// Own the complete publication interval independently of the caller's timeout.
// A cancelled caller must not leave an acknowledged resume CAS unsynchronized.
enum ResumeMutation {
    ModelWake {
        pause_id: String,
        lifetime: u64,
    },
    Admit {
        expected_runtime_id: String,
        run_timeout_seconds: Option<u64>,
        only_pending: bool,
    },
    Reject {
        assignment: adx_core::Assignment,
        operation_id: String,
    },
}

/// The failure record rides in the status details so callers can classify the
/// rejection as a quota termination without a follow-up read.
fn recovery_blocked_status(record: &EnvironmentRecord) -> Status {
    let failure = record
        .failure
        .clone()
        .expect("quota-terminated record carries failure");
    match serde_json::to_vec(&failure) {
        Ok(details) => Status::with_details(
            tonic::Code::FailedPrecondition,
            "environment recovery is blocked by a WorkspaceQuotaExceeded termination",
            details.into(),
        ),
        Err(_) => Status::internal("quota termination encoding failed"),
    }
}

#[derive(Clone, serde::Deserialize)]
struct Waiting {
    lineage_id: String,
    creation_generation: u64,
    generation: u64,
    runtime_id: String,
    flight_key: String,
    remaining_ms: u64,
    state: String,
}

impl Waiting {
    fn same_flight(&self, next: &Self) -> bool {
        self.lineage_id == next.lineage_id
            && self.creation_generation == next.creation_generation
            && self.generation == next.generation
            && self.runtime_id == next.runtime_id
            && self.flight_key == next.flight_key
    }
}

/// Short-lived evidence for one live node session. No payload, credentials
/// or restore intent. Missing evidence delays a park until another sample.
#[derive(Default)]
pub(super) struct PressureSample {
    session: String,
    stamp: u64,
    last_activity: u64,
    last_sweep: u64,
    offered: bool,
    waiters: BTreeMap<String, (u64, Waiting)>,
    selected: Option<(u64, Waiting)>,
    candidates: BTreeMap<String, u64>,
    saving: Option<(String, u64, u64)>,
}

impl PressureSample {
    // The gateway polls every 100 ms. The deadline is an upper bound on the
    // lifetime of this signal, never an estimate of time to first token.
    const FRESH_MS: u64 = 300;

    fn bind(&mut self, session: &str, now: u64) {
        if self.session != session {
            *self = Self {
                session: session.to_owned(),
                ..Default::default()
            };
        }
        self.last_activity = now;
        // Keep the registry bounded even during a telemetry outage.
        if now.saturating_sub(self.last_sweep) >= Self::FRESH_MS {
            self.waiters.retain(|_, (until, _)| now < *until);
            self.last_sweep = now;
        }
    }

    fn update(
        &mut self,
        session: &str,
        stamp: u64,
        offered: bool,
        observed: &[(String, u64, u64)],
        now: u64,
    ) {
        self.bind(session, now);
        if stamp < self.stamp {
            return;
        }
        if stamp > self.stamp {
            self.stamp = stamp;
            self.candidates.clear();
            self.offered = offered;
            self.selected = None;
        }
        if !offered {
            self.offered = false;
            self.selected = None;
        }
        if !self.offered {
            return;
        }
        // Rank previously reported waits, not the first poll after pressure.
        // The node reports current usage, not guaranteed reclaimable bytes.
        // A retransmission cannot reopen a consumed sample.
        for (id, generation, bytes) in observed {
            let Some((until, waiter)) = self.waiters.get(id) else {
                continue;
            };
            if *until <= now || *bytes == 0 || waiter.generation != *generation {
                continue;
            }
            self.candidates.insert(id.clone(), *bytes);
            if self
                .selected
                .as_ref()
                .is_none_or(|(size, best)| bytes > size || (bytes == size && id < &best.lineage_id))
            {
                self.selected = Some((*bytes, waiter.clone()));
            }
        }
    }

    fn poll(&mut self, session: &str, now: u64, w: Waiting) -> bool {
        self.bind(session, now);
        let grant = self.offered
            && now.abs_diff(self.stamp) <= 500
            && self
                .selected
                .as_ref()
                .is_some_and(|(_, selected)| selected.same_flight(&w))
            && self
                .waiters
                .get(&w.lineage_id)
                .is_some_and(|(until, old)| now < *until && old.same_flight(&w));
        // A stale winner cannot refresh its old permission on the next poll.
        if self
            .selected
            .as_ref()
            .is_some_and(|(_, best)| best.lineage_id == w.lineage_id)
        {
            self.offered = false;
            self.selected = None;
        }
        if grant {
            self.waiters.remove(&w.lineage_id);
        } else {
            let until = now.saturating_add(Self::FRESH_MS.min(w.remaining_ms));
            self.waiters.insert(w.lineage_id.clone(), (until, w));
        }
        grant
    }
}

impl CoordinatorRpc {
    pub(super) fn record_model_pressure(
        &self,
        node: &str,
        session: &str,
        stamp: u64,
        offered: bool,
        observed: &[(String, u64, u64)],
        now: u64,
    ) {
        let mut map = self
            .0
            .model_pressure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !offered && !map.contains_key(node) {
            return;
        }
        map.retain(|_, v| now.saturating_sub(v.last_activity) < 2000);
        if offered || map.contains_key(node) {
            map.entry(node.into())
                .or_default()
                .update(session, stamp, offered, observed, now);
        }
    }

    /// The trusted gateway asks while a call is uncommitted. Never dispatch a
    /// lifecycle mutation from a heartbeat. Harbor must still seal the flight,
    /// prove quiescence and use the authenticated public Pause API.
    pub(crate) async fn model_waiting(&self, body: &[u8]) -> std::result::Result<bool, Status> {
        let w: Waiting = serde_json::from_slice(body)
            .map_err(|_| Status::invalid_argument("invalid waiting flight"))?;
        if w.flight_key.len() != 64
            || !w
                .flight_key
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            || w.runtime_id.is_empty()
            || w.lineage_id.is_empty()
            || w.creation_generation == 0
        {
            return Err(Status::invalid_argument("invalid waiting flight"));
        }
        if w.state != "WAITING_MODEL" || w.remaining_ms == 0 {
            return Ok(false);
        }
        let state = self.0.state.lock().await;
        state.healthy().map_err(status)?;
        let env = state
            .lifecycle
            .environments
            .get(&w.lineage_id)
            .ok_or_else(|| Status::not_found("unknown execution"))?;
        if env.creation_generation != w.creation_generation
            || env.assignment.generation != w.generation
            || env.invalidated
            || !env.spec.metered()
            || env.resume.is_some()
            || env.result.as_ref().is_none_or(|r| {
                r.state != EnvironmentState::Running
                    || !r.resources_held
                    || r.runtime.id != w.runtime_id
                    || r.restart_pending
            })
        {
            return Err(Status::failed_precondition("stale waiting execution"));
        }
        let node = &env.assignment.node_id;
        let Some(session) = state
            .nodes
            .get(node)
            .filter(|n| !n.scheduling_paused && n.process_maintenance.is_none())
            .and_then(|n| n.session.as_ref())
            .filter(|s| s.routable)
        else {
            return Ok(false);
        };
        if state
            .live_claimant(node, &session.id, self.0.heartbeat_timeout)
            .is_err()
        {
            return Ok(false);
        }
        let now = crate::rpc::elasticity::now_unix_millis().map_err(status)?;
        let mut map = self
            .0
            .model_pressure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pressure = map.entry(node.clone()).or_default();
        // A repeated pressure sample while a save is in flight must not
        // evict a second sandbox before the first one has released memory.
        pressure.bind(&session.id, now);
        if let Some((id, generation, until)) = &pressure.saving {
            if now < *until
                && state.lifecycle.environments.get(id).is_some_and(|old| {
                    old.assignment.generation == *generation
                        && old.assignment.node_id == *node
                        && old.resources_held()
                })
            {
                pressure.offered = false;
                pressure.selected = None;
            } else {
                pressure.saving = None;
            }
        }
        let size = pressure.selected.as_ref().map(|(size, _)| *size);
        let granted = pressure.poll(&session.id, now, w);
        if granted {
            pressure.saving = Some((
                env.spec.id.clone(),
                env.assignment.generation,
                now.saturating_add(30_000),
            ));
            adx_observability::info!(node = %node, environment_id = %env.spec.id, candidates = ?pressure.candidates, waiters = pressure.candidates.len(), selected_bytes = size.unwrap_or_default(), "model pressure grant");
        }
        Ok(granted)
    }

    async fn resume_publication(
        &self,
        id: &str,
        wait: bool,
    ) -> std::result::Result<tokio::sync::OwnedMutexGuard<()>, Status> {
        let lock = self.create_lock(format!("publication:{id}"));
        if wait {
            Ok(lock.lock_owned().await)
        } else {
            lock.try_lock_owned()
                .map_err(|_| Status::unavailable("resume publication busy"))
        }
    }

    async fn resume_mutation(
        &self,
        id: &str,
        mutation: ResumeMutation,
        wait_for_publication: bool,
        caller: Option<&pb::CallerContext>,
    ) -> std::result::Result<(ResumeAdmission, ReconciliationEvidence), Status> {
        let service = self.clone();
        let id = id.to_owned();
        let caller = caller.cloned();
        let completion = tokio::spawn(async move {
            let _publication = service
                .resume_publication(&id, wait_for_publication)
                .await?;
            let (session, evidence, lifetime) = {
                let state = service.0.state.lock().await;
                let state = if state.needs_recovery
                    && matches!(
                        mutation,
                        ResumeMutation::Admit {
                            only_pending: true,
                            ..
                        }
                    ) {
                    drop(state);
                    Box::pin(service.0.recovered_state())
                        .await
                        .map_err(status)?
                } else {
                    state
                };
                let evidence = ReconciliationEvidence::capture(&state, &id).map_err(status)?;
                let lifetime = state
                    .lifecycle
                    .environments
                    .get(&id)
                    .map(|stored| stored.creation_generation);
                (state.session.clone(), evidence, lifetime)
            };
            if !session.inspection_ready().await {
                service.0.state.lock().await.set_recovery(true);
                service.0.changed.notify_waiters();
                return Err(Status::unavailable("resume inspection requires recovery"));
            }
            let before = match session.get(&id).await {
                Ok(stored) => stored,
                Err(error) => {
                    if matches!(error, Error::Unavailable(_)) {
                        service.0.state.lock().await.set_recovery(true);
                        service.0.changed.notify_waiters();
                    }
                    return Err(status(error));
                }
            };
            let inspection_ready = session.inspection_ready().await;
            {
                let mut state = service.0.state.lock().await;
                if !inspection_ready {
                    state.set_recovery(true);
                    service.0.changed.notify_waiters();
                    return Err(Status::unavailable("resume inspection changed during read"));
                }
                if !evidence.valid(&state, &id, Some(&before))
                    || lifetime.is_some_and(|generation| generation != before.creation_generation)
                {
                    return Err(Status::unavailable("resume owner changed before admission"));
                }
                if matches!(
                    &mutation,
                    ResumeMutation::Admit {
                        only_pending: false,
                        ..
                    }
                ) {
                    tenant(caller.as_ref(), &before.spec.tenant_id)?;
                }
                // A quota termination holds the record Failed until an explicit
                // plain delete; recovery must answer as a terminal rejection
                // instead of re-admitting the record and queueing behind the
                // planner. The check lives here so every resume entry point,
                // including background recovery, shares it.
                if let Some(record) = before.result.as_ref() {
                    if record.state == EnvironmentState::Failed
                        && record.failure.as_ref().is_some_and(|failure| {
                            failure.reason == adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded
                        })
                    {
                        return Err(recovery_blocked_status(record));
                    }
                }
                if let ResumeMutation::Reject {
                    assignment,
                    operation_id,
                } = &mutation
                {
                    if before.assignment != *assignment
                        || before
                            .resume
                            .as_ref()
                            .is_none_or(|intent| intent.operation_id != *operation_id)
                    {
                        return Err(status(Error::Conflict));
                    }
                }
            }
            let write_lifetime = before.creation_generation;
            let was_rejected = before
                .resume
                .as_ref()
                .is_some_and(|intent| intent.local_rejected);
            let now = recovery::now().map_err(status)?;
            let result = match mutation {
                ResumeMutation::ModelWake { pause_id, lifetime } => {
                    session
                        .admit_model_wake(&id, now, &pause_id, lifetime)
                        .await
                }
                ResumeMutation::Admit {
                    only_pending: true, ..
                } if before.resume.is_none() => Ok(ResumeAdmission::Demanded(before)),
                ResumeMutation::Admit {
                    only_pending: true, ..
                } => session.admit_existing_resume(&id, now).await,
                ResumeMutation::Admit {
                    expected_runtime_id,
                    run_timeout_seconds,
                    ..
                } => {
                    session
                        .admit_resume(&id, now, &expected_runtime_id, run_timeout_seconds)
                        .await
                }
                ResumeMutation::Reject {
                    assignment,
                    operation_id,
                } => session
                    .reject_local_resume(&assignment, &operation_id, now)
                    .await
                    .map(ResumeAdmission::Demanded),
            };
            let inspection_ready = session.inspection_ready().await;
            let mut state = service.0.state.lock().await;
            let admission = match result {
                Ok(admission) => admission,
                Err(error) => {
                    if matches!(error, Error::Unavailable(_)) {
                        state.set_recovery(true);
                        service.0.changed.notify_waiters();
                    }
                    return Err(status(error));
                }
            };
            let stored = match &admission {
                ResumeAdmission::Demanded(stored) | ResumeAdmission::Running(stored) => {
                    Some(stored)
                }
                ResumeAdmission::Idle | ResumeAdmission::Upgrading => None,
            };
            if !inspection_ready
                || !evidence.valid(&state, &id, stored)
                || stored.is_some_and(|stored| stored.creation_generation != write_lifetime)
            {
                // The Redis mutation may have succeeded. Rebuild rather than
                // overwriting an owner/session installed while it was pending.
                state.set_recovery(true);
                service.0.changed.notify_waiters();
                return Err(Status::unavailable(
                    "resume owner changed during publication",
                ));
            }
            if let Some(stored) = stored {
                let mut changed = false;
                if was_rejected
                    && !stored
                        .resume
                        .as_ref()
                        .is_some_and(|intent| intent.local_rejected)
                {
                    changed = state.scheduler.cancel_pending(&id);
                }
                if state.lifecycle.environments.get(&id).as_deref() != Some(stored) {
                    state.remember_environment(stored.clone());
                    changed = true;
                }
                if changed {
                    service.0.changed.notify_waiters();
                }
            }
            let current = ReconciliationEvidence::capture(&state, &id).map_err(status)?;
            Ok((admission, current))
        });
        match completion.await {
            Ok(result) => result,
            Err(_) => {
                self.0.state.lock().await.set_recovery(true);
                self.0.changed.notify_waiters();
                Err(Status::unavailable("resume publication task failed"))
            }
        }
    }

    fn resume_lock(&self, id: &str) -> Result<Arc<Mutex<()>>> {
        let mut locks = self
            .0
            .resume_locks
            .lock()
            .map_err(|_| Error::Unavailable("resume registry unavailable".into()))?;
        locks.retain(|_, lock| lock.strong_count() > 0);
        Ok(match locks.get(id).and_then(std::sync::Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(Mutex::new(()));
                locks.insert(id.into(), Arc::downgrade(&lock));
                lock
            }
        })
    }
    pub(super) async fn retire_dormant(
        &self,
        request: pb::RetireDormantRequest,
    ) -> std::result::Result<pb::EnvironmentResult, Status> {
        let termination = request
            .termination
            .map(TryInto::try_into)
            .transpose()
            .map_err(status)?;
        let _publication = self
            .create_guard(format!("publication:{}", request.environment_id))
            .await;
        let session = self
            .0
            .recovered_state()
            .await
            .map_err(status)?
            .session
            .clone();
        let stored = session.get(&request.environment_id).await.map_err(status)?;
        tenant(request.caller.as_ref(), &stored.spec.tenant_id)?;
        if !Session::retirable(&stored) {
            return Err(status(Error::Conflict));
        }
        let retired = self
            .retire_locked(&stored, maintenance::Retirement::Requested(termination))
            .await
            .map_err(status)?;
        Ok(pb::EnvironmentResult {
            newly_created: false,
            record: Some(retired.try_into().map_err(status)?),
            durability: pb::Durability::Published as i32,
            ..Default::default()
        })
    }
    pub async fn expire_dormant(&self) -> Result<usize> {
        // Recovery itself is outside State; discovery uses the committed index.
        let (epoch, generation) = {
            let state = self.0.recovered_state().await?;
            (state.session.epoch(), state.recovery_generation)
        };
        let now = recovery::now()?;
        let candidates = self
            .maintenance_candidates(maintenance::Cursor::Dormant, epoch, generation, |stored| {
                Session::retirable(stored)
                    && stored.resume.is_none()
                    && !stored
                        .detached_storage
                        .as_ref()
                        .is_some_and(|detached| detached.active_obligation)
                    && stored
                        .result
                        .as_ref()
                        .is_some_and(|r| r.checkpoint.as_ref().is_some_and(|cp| cp.expired(now)))
            })
            .await?;
        let selected = candidates.len();
        let mut completed = 0;
        let mut failure = None;
        for stored in candidates {
            match self.retire_maintenance(stored, None).await {
                Ok(true) => completed += 1,
                Ok(false) | Err(Error::Conflict | Error::NotFound) => {}
                Err(error) => {
                    failure = Some(error);
                }
            }
        }
        adx_observability::debug!(
            task = "dormant",
            selected,
            completed,
            "maintenance round completed"
        );
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(completed)
    }

    /// Wake the existing bounded resume driver, retaining its periodic crash
    /// recovery scan. A burst coalesces into one notification.
    pub async fn model_ready(&self) {
        self.0.model_ready.notified().await;
    }

    /// P0 wake webhook. The gateway retains WakeIntent in its WAL until
    /// a matching pause is committed AND Redis has accepted this exact wake.
    /// A reply racing checkpoint save gets a retryable non-2xx response.
    pub(crate) async fn accept_model_wake(&self, body: &[u8]) -> std::result::Result<(), Status> {
        #[derive(serde::Deserialize)]
        struct Event {
            lineage_id: String,
            flight_key: String,
            intent_id: String,
            response_sha256: String,
            origin_generation: u64,
            turn_id: String,
            state: String,
        }
        let event: Event = serde_json::from_slice(body)
            .map_err(|_| Status::invalid_argument("invalid flight event"))?;
        let valid_hash = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        };
        let lifetime = event
            .turn_id
            .split_once('.')
            .and_then(|(t, nonce)| (!nonce.is_empty()).then_some(t))
            .and_then(|t| t.parse::<u64>().ok())
            .filter(|t| *t > 0)
            .ok_or_else(|| Status::invalid_argument("turn missing creation generation"))?;
        if !valid_hash(&event.flight_key)
            || !valid_hash(&event.intent_id)
            || !valid_hash(&event.response_sha256)
            || event.origin_generation == 0
            || event.lineage_id.is_empty()
            || event.lineage_id.len() > 256
            || event.state != "READY"
        {
            return Err(Status::failed_precondition(
                "flight not ready for automatic delivery",
            ));
        }
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(format!(
            "wake-intent\n{}\n{}\n{}",
            event.lineage_id, event.flight_key, event.response_sha256
        ));
        if format!("{digest:x}") != event.intent_id {
            return Err(Status::invalid_argument("inconsistent wake intent"));
        }
        let id = event.lineage_id;
        let pause_id = format!(
            "pause-llm-{lifetime}-{}-{}",
            event.origin_generation, event.flight_key
        );
        Box::pin(self.place_model_wake(&id, lifetime, &pause_id))
            .await
            .map_err(status)?;
        let (admission, _) = self
            .resume_mutation(
                &id,
                ResumeMutation::ModelWake { pause_id, lifetime },
                true,
                None,
            )
            .await?;
        match admission {
            ResumeAdmission::Demanded(_) => {
                self.0.model_ready.notify_one();
                Ok(())
            }
            ResumeAdmission::Running(_) => Ok(()),
            _ => Err(Status::unavailable("wake not durably accepted")),
        }
    }

    pub(super) async fn ensure_running(
        &self,
        request: pb::EnsureRunningRequest,
    ) -> std::result::Result<pb::GetEnvironmentResponse, Status> {
        let seconds = if request.timeout_seconds == 0 {
            300
        } else {
            request.timeout_seconds
        };
        if seconds > 3600 {
            return Err(Status::invalid_argument(
                "resume timeout exceeds 3600 seconds",
            ));
        }
        let lock = self.resume_lock(&request.environment_id).map_err(status)?;
        // Keep the restore payload off the caller's poll frame: background
        // recovery also drives this path on the default Tokio test/thread stack.
        tokio::time::timeout(
            Duration::from_secs(seconds),
            Box::pin(async {
                let _guard = lock.lock().await;
                loop {
                    let (admission, evidence) = self
                        .resume_mutation(
                            &request.environment_id,
                            ResumeMutation::Admit {
                                expected_runtime_id: request.expected_runtime_id.clone(),
                                run_timeout_seconds: request.run_timeout_seconds,
                                only_pending: false,
                            },
                            true,
                            request.caller.as_ref(),
                        )
                        .await?;
                    let waiting_for_upgrade = {
                        let state = self.0.state.lock().await;
                        let stored = match &admission {
                            ResumeAdmission::Running(stored)
                            | ResumeAdmission::Demanded(stored) => Some(stored),
                            ResumeAdmission::Idle | ResumeAdmission::Upgrading => None,
                        };
                        if !evidence.valid(&state, &request.environment_id, stored) {
                            continue;
                        }
                        match admission {
                            ResumeAdmission::Idle => {
                                return Err(Status::aborted("resume intent disappeared"))
                            }
                            ResumeAdmission::Upgrading => true,
                            ResumeAdmission::Running(stored) => {
                                let node = state
                                    .nodes
                                    .get(&stored.assignment.node_id)
                                    .ok_or_else(|| Status::unavailable("owner node missing"))?;
                                let node_address = node.address.clone();
                                let relay_address = node.proxy_address.clone();
                                drop(state);
                                return Ok(pb::GetEnvironmentResponse {
                                    record: Some((&stored).try_into().map_err(status)?),
                                    node_address,
                                    relay_address,
                                });
                            }
                            ResumeAdmission::Demanded(_) => false,
                        }
                    };
                    if !waiting_for_upgrade {
                        break;
                    }
                    // Never hold the state mutex while migration/rollback needs it.
                    // Polling also covers durable task updates without a notification;
                    // the single outer deadline bounds every wait and lock acquisition.
                    tokio::select! {
                        _ = self.0.changed.notified() => {},
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {},
                    }
                }
                match self.drive_resume(&request.environment_id, true).await? {
                    ResumeDrive::Running(response) => Ok(*response),
                    ResumeDrive::Idle => Err(Status::aborted("resume intent disappeared")),
                }
            }),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded("resume remains pending; retry the same Environment")
        })?
    }

    async fn wait_for_volume_change(&self, id: &str, evidence: &ReconciliationEvidence) {
        // Registration handles releases during the lookup. Keep a bounded
        // fallback if the watcher cannot refresh occupancy after registration.
        let recheck = tokio::time::sleep(Duration::from_secs(1));
        tokio::pin!(recheck);
        loop {
            // Subscribe before checking state. Unrelated changes must not
            // trigger another Redis admission and volume lookup.
            let changed = self.0.changed.notified();
            let state = self.0.state.lock().await;
            if !evidence.valid(&state, id, None)
                || state
                    .scheduler
                    .volume_placement
                    .get(id)
                    .is_none_or(|placement| placement.waiting_for.is_none())
            {
                return;
            }
            drop(state);
            tokio::select! {
                _ = &mut recheck => return,
                _ = changed => {}
            }
        }
    }

    async fn drive_resume(
        &self,
        id: &str,
        wait_for_ready: bool,
    ) -> std::result::Result<ResumeDrive, Status> {
        let mut rounds = 0;
        loop {
            // Maintenance completes issued mutations before yielding this
            // object. A second pass can observe a just-published Running result.
            if !wait_for_ready {
                if rounds == 2 {
                    return Err(Status::unavailable("resume remains pending"));
                }
                rounds += 1;
            }
            let mut waiting_for_volume = false;
            let (admission, evidence) = self
                .resume_mutation(
                    id,
                    ResumeMutation::Admit {
                        expected_runtime_id: String::new(),
                        run_timeout_seconds: None,
                        only_pending: true,
                    },
                    wait_for_ready,
                    None,
                )
                .await?;
            let work = {
                let mut state = self.0.state.lock().await;
                let mut stored = match admission {
                    ResumeAdmission::Idle => {
                        if evidence.valid(&state, id, None) {
                            return Ok(ResumeDrive::Idle);
                        }
                        continue;
                    }
                    ResumeAdmission::Demanded(stored) | ResumeAdmission::Running(stored) => stored,
                    ResumeAdmission::Upgrading => {
                        drop(state);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                if !evidence.valid(&state, id, Some(&stored)) {
                    continue;
                }
                let coordinator_epoch = state.session.epoch();
                // Orchestrator takeover protection: when a paused environment is unbound
                // with `active_obligation = true`, do NOT let `drive_resume` bypass
                // `MigrationGrantV2` / `adx-response-proxy` by issuing raw `recover_environment`.
                if stored
                    .detached_storage
                    .as_ref()
                    .is_some_and(|d| d.active_obligation)
                {
                    if !wait_for_ready {
                        return Err(Status::unavailable(
                            "detached active_obligation resume awaits elasticity orchestrator MigrationGrantV2",
                        ));
                    }
                    let changed = self.0.changed.notified();
                    drop(state);
                    tokio::select! {
                        _ = changed => {}
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                    continue;
                }
                if stored.resume.is_some()
                    && stored
                        .resume_point(recovery::now().map_err(status)?)
                        .is_some()
                {
                    // Only an absent execution or a definitive admission rejection
                    // permits transfer. An ambiguous RPC never enters this branch.
                    if crate::storage::has_volumes(&stored.spec) {
                        let owner = state
                            .lifecycle
                            .environments
                            .get(id)
                            .ok_or_else(|| status(Error::Conflict))?;
                        let recovery_generation = state.recovery_generation;
                        drop(state);
                        let publication = self.resume_publication(id, wait_for_ready).await?;
                        let prepared = self
                            .prepare_volumes_locked(&stored.spec, &publication)
                            .await
                            .map_err(status)?;
                        state = self.0.state.lock().await;
                        prepared.validate(&state).map_err(status)?;
                        if state.session.epoch() != coordinator_epoch
                            || state.recovery_generation != recovery_generation
                            || state
                                .lifecycle
                                .environments
                                .get(id)
                                .is_none_or(|current| !Arc::ptr_eq(&owner, &current))
                        {
                            continue;
                        }
                        drop(publication);
                    }
                    let point = stored
                        .result
                        .as_ref()
                        .and_then(|record| {
                            record
                                .checkpoint
                                .as_ref()
                                .or(record.snapshot_source.as_ref())
                        })
                        .ok_or_else(|| Status::failed_precondition("resume checkpoint missing"))?;
                    let point = state.session.ordinary_recovery_point(&stored.spec, point);
                    let excluded = stored
                        .resume
                        .as_ref()
                        .map(|intent| intent.rejected_nodes.clone())
                        .unwrap_or_default();
                    let source_id = &stored.assignment.node_id;
                    let source_available = stored.detached_storage.is_none()
                        && stored.invalidated
                        && state.nodes.get(source_id).is_some_and(|node| {
                            node.node.available
                                && !node.scheduling_paused
                                && node.session.as_ref().is_some_and(|session| {
                                    state
                                        .live_claimant(
                                            source_id,
                                            &session.id,
                                            self.0.heartbeat_timeout,
                                        )
                                        .is_ok()
                                })
                                && state
                                    .live
                                    .get(source_id)
                                    .is_some_and(|live| !live.report.reconciling)
                                && crate::storage::validate_checkpoint_target(
                                    &stored.spec,
                                    &point,
                                    node,
                                )
                                .is_ok()
                        });
                    let spec = recovery::checkpoint_resume_spec(
                        &stored,
                        &point,
                        &excluded,
                        source_available,
                    )
                    .map_err(status)?;
                    if state
                        .scheduler
                        .requests
                        .get(id)
                        .is_none_or(|(_, queued)| queued != &spec)
                    {
                        state.scheduler.retire_claim(id).map_err(status)?;
                        state.scheduler.submit_recovery(spec).map_err(status)?;
                    }
                    let rounds = state.scheduler.shards.len();
                    let recovery_generation = state.recovery_generation;
                    let creation_generation = stored.creation_generation;
                    drop(state);
                    for _ in 0..rounds {
                        self.drive_scheduling().await.map_err(status)?;
                    }
                    state = self.0.state.lock().await;
                    state.healthy().map_err(status)?;
                    if state.session.epoch() != coordinator_epoch
                        || state.recovery_generation != recovery_generation
                    {
                        continue;
                    }
                    let current = state
                        .lifecycle
                        .environments
                        .get(id)
                        .ok_or_else(|| status(Error::Conflict))?;
                    if current.creation_generation != creation_generation
                        || current.spec != stored.spec
                    {
                        continue;
                    }
                    // drive_scheduling installs only its confirmed durable result.
                    // Read that current owner rather than reinstalling pre-I/O data.
                    stored = current.as_ref().clone();
                }
                if stored.resume.is_none()
                    && (stored.invalidated
                        || stored.result.as_ref().is_none_or(|record| {
                            record.state != EnvironmentState::Running
                                || !record.resources_held
                                || record.runtime.ip.is_none()
                                || record.restart_pending
                        }))
                {
                    return Ok(ResumeDrive::Idle);
                }
                let record = stored
                    .result
                    .clone()
                    .ok_or_else(|| Status::failed_precondition("execution is not resumable"))?;
                if record.state == EnvironmentState::Paused && !stored.resources_held() {
                    if crate::storage::has_volumes(&stored.spec) {
                        let owner = state
                            .lifecycle
                            .environments
                            .get(id)
                            .ok_or_else(|| status(Error::Conflict))?;
                        let recovery_generation = state.recovery_generation;
                        drop(state);
                        let publication = self.resume_publication(id, wait_for_ready).await?;
                        let prepared = self
                            .prepare_volumes_locked(&stored.spec, &publication)
                            .await
                            .map_err(status)?;
                        state = self.0.state.lock().await;
                        prepared.validate(&state).map_err(status)?;
                        if state.session.epoch() != coordinator_epoch
                            || state.recovery_generation != recovery_generation
                            || state
                                .lifecycle
                                .environments
                                .get(id)
                                .is_none_or(|current| !Arc::ptr_eq(&owner, &current))
                        {
                            continue;
                        }
                        drop(publication);
                    }
                    waiting_for_volume = state
                        .scheduler
                        .volume_placement
                        .get(id)
                        .is_some_and(|placement| placement.waiting_for.is_some());
                }
                if !matches!(
                    record.state,
                    EnvironmentState::Running | EnvironmentState::Paused
                ) {
                    return Err(Status::failed_precondition("execution is not resumable"));
                }
                // DetachedStorage environments have no physical owner node until cross-node
                // scheduling places them on a compatible healthy worker; skip the stale
                // historical node_id lookup instead of failing with "owner node missing".
                let Some(node) = state.nodes.get(&stored.assignment.node_id).cloned() else {
                    if stored.detached_storage.is_some() {
                        drop(state);
                        if !wait_for_ready {
                            return Err(Status::unavailable("resume remains pending"));
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                    return Err(Status::unavailable("owner node missing"));
                };
                if record.state == EnvironmentState::Running
                    && stored.resume.is_none()
                    && !stored.invalidated
                {
                    drop(state);
                    return Ok(ResumeDrive::Running(Box::new(pb::GetEnvironmentResponse {
                        record: Some((&stored).try_into().map_err(status)?),
                        node_address: node.address,
                        relay_address: node.proxy_address,
                    })));
                }
                if stored.invalidated
                    && record
                        .checkpoint
                        .as_ref()
                        .is_some_and(|cp| cp.artifact.storage == "local")
                {
                    return Err(Status::failed_precondition(
                        "local restore point is unavailable on another node",
                    ));
                }
                let resume_allowed = if node.scheduling_paused || node.process_maintenance.is_some()
                {
                    let evidence = ReconciliationEvidence::capture(&state, id).map_err(status)?;
                    let session = state.session.clone();
                    drop(state);
                    let publication = self.resume_publication(id, wait_for_ready).await?;
                    let allowed = session.allows_drain_resume(&node).await.map_err(status)?;
                    state = self.0.state.lock().await;
                    if !evidence.valid(&state, id, Some(&stored))
                        || state.nodes.get(&node.node.id) != Some(&node)
                    {
                        continue;
                    }
                    drop(publication);
                    allowed
                } else {
                    true
                };
                let available = resume_allowed
                    && state.live.get(&node.node.id).is_some_and(|live| {
                        live.inspected
                            && !live.expired
                            && !live.report.reconciling
                            && live.last_seen.elapsed() < self.0.heartbeat_timeout
                    })
                    && node.session.as_ref().is_some_and(|s| s.routable);
                if available
                    && !stored.invalidated
                    && !stored.resume.as_ref().is_some_and(|r| r.local_rejected)
                    && !waiting_for_volume
                {
                    if stored.spec.metered()
                        && !stored.resources_held()
                        && !state
                            .scheduler
                            .start_local_resume(&stored.spec, &node.node.id)
                            .map_err(status)?
                    {
                        None
                    } else {
                        Some((stored, node, record, coordinator_epoch))
                    }
                } else {
                    None
                }
            };
            let Some((stored, node, record, coordinator_epoch)) = work else {
                if !wait_for_ready {
                    return Err(Status::unavailable("resume remains pending"));
                }
                if waiting_for_volume {
                    self.wait_for_volume_change(id, &evidence).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                continue;
            };
            let intent = stored.resume.clone().ok_or_else(|| {
                Status::failed_precondition("resume intent completed without a running execution")
            })?;
            let session = node
                .session
                .as_ref()
                .ok_or_else(|| Status::unavailable("node session missing"))?
                .id
                .clone();
            let endpoint = self
                .0
                .node_tls
                .endpoint(&node.address)
                .map_err(|_| Status::unavailable("invalid resume owner endpoint"))?
                .connect_timeout(self.0.timeout)
                .timeout(self.0.timeout);
            let channel = match endpoint.connect().await {
                Ok(channel) => channel,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let mut client =
                pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel));
            let transferred = stored.recovery.as_ref().is_some_and(|r| r.pending);
            let result = if transferred {
                client
                    .recover_environment(pb::RecoverEnvironmentRequest {
                        run_timeout_seconds: intent.run_timeout_seconds,
                        record: Some(record.try_into().map_err(status)?),
                        node_session_id: session.clone(),
                        coordinator_epoch,
                        booked_memory_bytes: Some(stored.booked_resources().memory_bytes),
                        restore_peak_bytes: None,
                    })
                    .await
            } else {
                client
                    .ensure_environment_running(pb::EnsureEnvironmentRunningRequest {
                        run_timeout_seconds: intent.run_timeout_seconds,
                        assignment: Some(stored.assignment.clone().try_into().map_err(status)?),
                        operation_id: intent.operation_id.clone(),
                        node_session_id: session.clone(),
                        expected_revision: None,
                        coordinator_epoch,
                    })
                    .await
            };
            match result {
                Ok(result) => {
                    let result = result.into_inner();
                    if result.durability != pb::Durability::Published as i32 {
                        return Err(Status::unavailable("resume publication pending"));
                    }
                    let restored: EnvironmentRecord = result
                        .record
                        .ok_or_else(|| Status::data_loss("resume result missing"))?
                        .try_into()
                        .map_err(status)?;
                    self.commit(restored, session).await.map_err(status)?;
                }
                Err(error)
                    if matches!(
                        adx_protocol::dependency_status(error.clone()),
                        Error::VolumeBusy(_)
                    ) =>
                {
                    // A competing claimant won after the preflight. Keep the
                    // existing owner and recheck the same Volume wait condition.
                    continue;
                }
                Err(error)
                    if matches!(
                        error.code(),
                        tonic::Code::ResourceExhausted | tonic::Code::NotFound
                    ) =>
                {
                    let (admission, evidence) = self
                        .resume_mutation(
                            id,
                            ResumeMutation::Reject {
                                assignment: stored.assignment.clone(),
                                operation_id: intent.operation_id.clone(),
                            },
                            // Record a definitive response even when a local writer is busy.
                            true,
                            None,
                        )
                        .await?;
                    let rejected = match admission {
                        ResumeAdmission::Demanded(stored) | ResumeAdmission::Running(stored) => {
                            stored
                        }
                        ResumeAdmission::Idle | ResumeAdmission::Upgrading => {
                            return Err(status(Error::Conflict))
                        }
                    };
                    {
                        let state = self.0.state.lock().await;
                        if !evidence.valid(&state, id, Some(&rejected)) {
                            continue;
                        }
                    }
                    if rejected
                        .result
                        .as_ref()
                        .and_then(|r| r.checkpoint.as_ref().or(r.snapshot_source.as_ref()))
                        .is_some_and(|cp| cp.artifact.storage == "local")
                    {
                        return Err(error);
                    }
                }
                // An owner RPC has a shorter budget than the whole restore.
                // Keep waiting on that owner after an ambiguous transport or
                // publication result; the caller's outer deadline bounds this loop.
                Err(error)
                    if matches!(
                        error.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Cancelled
                            | tonic::Code::Unknown
                    ) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn resume_pending(&self) -> Result<usize> {
        let view = self.0.lifecycle.recovery_view()?;
        if !view.healthy {
            return Err(Error::Unavailable("Coordinator recovery pending".into()));
        }
        let (epoch, generation) = (view.epoch, view.generation);
        let now = recovery::now()?;
        let pending = self
            .maintenance_candidates(maintenance::Cursor::Resume, epoch, generation, |record| {
                !record
                    .detached_storage
                    .as_ref()
                    .is_some_and(|d| d.active_obligation)
                    && record.resume.as_ref().is_some_and(|intent| {
                        intent.retry_after_unix_seconds == 0
                            || now >= intent.retry_after_unix_seconds
                    })
            })
            .await?;
        let selected = pending.len();
        let mut count = 0;
        for stored in pending {
            let lock = self.resume_lock(&stored.spec.id)?;
            let Ok(_guard) = lock.try_lock_owned() else {
                continue;
            };
            // Skip a busy publication before starting. Join issued metadata
            // work so another tick cannot start a duplicate mutation.
            if matches!(
                Box::pin(self.drive_resume(&stored.spec.id, false)).await,
                Ok(ResumeDrive::Running(_))
            ) {
                count += 1;
            }
        }
        adx_observability::debug!(
            task = "resume",
            selected,
            completed = count,
            "maintenance round completed"
        );
        Ok(count)
    }
}

#[cfg(test)]
#[path = "resume_publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (
        crate::rpc::cancellation_test_redis::Redis,
        Session,
        CoordinatorRpc,
    ) {
        fixture_with_park(None).await
    }

    async fn fixture_with_park(
        park: Option<&str>,
    ) -> (
        crate::rpc::cancellation_test_redis::Redis,
        Session,
        CoordinatorRpc,
    ) {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"resume", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
            "priority":0, "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        if park.is_some() {
            spec.resources.memory_bytes = 1 << 30;
            spec.execution.demand_admission = true;
            spec.execution.limits.cpu_millis = spec.resources.cpu_millis;
            spec.execution.limits.memory_bytes = spec.resources.memory_bytes;
        }
        session
            .register_session(
                Node {
                    id: "node".into(),
                    capacity: spec.resources,
                    available: true,
                    labels: Default::default(),
                    devices: vec![],
                    runtime_classes: vec!["runsc".into()],
                },
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let stored = session
            .reserve(
                spec,
                adx_core::Assignment {
                    environment_id: "resume".into(),
                    node_id: "node".into(),
                    shard_id: 0,
                    generation: 1,
                    devices: vec![],
                },
            )
            .await
            .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Paused;
        record.revision = 1;
        if let Some(op) = park {
            record.revision = 2;
            record.last_operation = Some(adx_core::CompletedOperation {
                id: op.into(),
                kind: adx_core::LifecycleKind::Pause,
                expected_revision: 1,
            });
        }
        record.resources_held = false;
        record.checkpoint = Some(adx_core::RestorePoint {
            id: "point".into(),
            source_runtime_id: "resume-1".into(),
            artifact: adx_core::CheckpointArtifact {
                storage: "local".into(),
                scope: String::new(),
                location: "point".into(),
                size_bytes: 1,
            },
            expires_at_unix_seconds: None,
            recovery_profile: Default::default(),
            origin: None,
        });
        session.commit(record).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        (redis, session, rpc)
    }

    fn waiting(id: &str, key: char) -> Waiting {
        Waiting {
            lineage_id: id.into(),
            creation_generation: 1,
            generation: 1,
            runtime_id: format!("runtime-{id}"),
            flight_key: key.to_string().repeat(64),
            remaining_ms: 60000,
            state: "WAITING_MODEL".into(),
        }
    }

    #[test]
    fn pressure_prefers_larger_live_waiter_regardless_of_poll_order() {
        for small_first in [true, false] {
            let mut sample = PressureSample::default();
            let rows = [
                ("small".to_string(), 1, 32),
                ("large".to_string(), 1, 512),
                ("busy".to_string(), 1, 2048),
            ];
            assert!(!sample.poll("s", 50, waiting("large", 'b')));
            assert!(!sample.poll("s", 60, waiting("small", 'a')));
            sample.update("s", 100, true, &rows, 100);
            if small_first {
                assert!(!sample.poll("s", 110, waiting("small", 'a')));
            }
            assert!(sample.poll("s", 120, waiting("large", 'b')));
            sample.update("s", 100, true, &rows, 130);
            assert!(!sample.poll("s", 140, waiting("small", 'a')));
            assert!(!sample.poll("s", 150, waiting("large", 'b')));
        }
    }

    #[test]
    fn pressure_denies_stale_observations_and_replaced_flights() {
        let rows = [("one".to_string(), 1, 100)];
        for change in 0..6 {
            let mut sample = PressureSample::default();
            assert!(!sample.poll("s", 50, waiting("one", 'b')));
            sample.update("s", 100, true, &rows, 100);
            let mut next = waiting("one", 'b');
            match change {
                0 => next.creation_generation += 1,
                1 => next.generation += 1,
                2 => next.runtime_id.push('x'),
                3 => next.flight_key = "c".repeat(64),
                4 => sample.update("new", 110, true, &rows, 110),
                _ => sample.update("s", 110, false, &rows, 110),
            }
            assert!(!sample.poll(if change == 4 { "new" } else { "s" }, 120, next));
        }
        let mut sample = PressureSample::default();
        assert!(!sample.poll("s", 50, waiting("one", 'a')));
        sample.update("s", 900, true, &rows, 900);
        assert!(!sample.poll("s", 920, waiting("one", 'a')));
        sample.update("s", 950, true, &rows, 950);
        assert!(!sample.poll("s", 1600, waiting("one", 'a')));
    }

    #[test]
    fn pressure_expired_winner_cannot_reactivate_old_offer() {
        let rows = [("one".to_string(), 1, 100)];
        let mut sample = PressureSample::default();
        let mut short = waiting("one", 'b');
        short.remaining_ms = 75;
        assert!(!sample.poll("s", 50, short));
        sample.update("s", 100, true, &rows, 100);
        assert!(!sample.poll("s", 130, waiting("one", 'b')));
        sample.update("s", 100, true, &rows, 150);
        assert!(!sample.poll("s", 160, waiting("one", 'b')));
    }

    #[test]
    fn pressure_requires_prior_wait_and_breaks_ties_by_id() {
        let mut sample = PressureSample::default();
        let rows = [("z".to_string(), 1, 128), ("a".to_string(), 1, 128)];
        sample.update("s", 100, true, &rows, 100);
        assert!(!sample.poll("s", 110, waiting("z", 'b')));
        assert!(!sample.poll("s", 110, waiting("a", 'a')));
        sample.update("s", 180, true, &rows[..1], 180);
        sample.update("s", 180, true, &rows[1..], 180);
        sample.update("s", 120, false, &rows, 185);
        assert!(!sample.poll("s", 190, waiting("z", 'b')));
        assert!(sample.poll("s", 191, waiting("a", 'a')));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn model_wake_matches_durable_pause_and_deduplicates() {
        let key = "a".repeat(64);
        let operation = format!("pause-llm-1-3-{key}");
        let (_redis, session, rpc) = fixture_with_park(Some(&operation)).await;
        use sha2::{Digest, Sha256};
        let response = "b".repeat(64);
        let intent = format!(
            "{:x}",
            Sha256::digest(format!("wake-intent\nresume\n{key}\n{response}"))
        );
        let event = |turn: &str, gen: u64, state: &str| {
            serde_json::to_vec(&serde_json::json!({
                "lineage_id":"resume","flight_key":key,"turn_id":turn,
                "origin_generation":gen, "intent_id":intent, "response_sha256":response, "state":state
            }))
            .unwrap()
        };
        for invalid in [
            event("2.other", 3, "READY"),
            event("1.turn", 2, "READY"),
            event("1.turn", 3, "UNKNOWN"),
            event("1.turn", 3, "ERROR"),
        ] {
            assert!(rpc.accept_model_wake(&invalid).await.is_err());
            assert!(session.get("resume").await.unwrap().resume.is_none());
        }
        let ready = event("1.turn", 3, "READY");
        let mut corrupted: serde_json::Value = serde_json::from_slice(&ready).unwrap();
        corrupted["response_sha256"] = "c".repeat(64).into();
        assert!(rpc
            .accept_model_wake(&serde_json::to_vec(&corrupted).unwrap())
            .await
            .is_err());
        let (a, b) = tokio::join!(rpc.accept_model_wake(&ready), rpc.accept_model_wake(&ready));
        tokio::time::timeout(Duration::from_millis(100), rpc.model_ready())
            .await
            .unwrap();
        a.unwrap();
        b.unwrap();
        let stored = session.get("resume").await.unwrap();
        assert_eq!(
            stored.resume.as_ref().unwrap().operation_id,
            format!("wake-{operation}")
        );
        assert_eq!(stored.booked_resources().cpu_millis, 0);
        assert_eq!(stored.booked_resources().memory_bytes, 0);
        let mut target = stored.clone();
        target.resume = None;
        target.recovery = Some(crate::storage::Recovery {
            source: stored.assignment.clone(),
            pending: false,
            stopped_source: true,
            model_pause_id: Some(operation.clone()),
        });
        target.assignment.generation += 1;
        target.assignment.node_id = "different".into();
        let r = target.result.as_mut().unwrap();
        r.assignment = target.assignment.clone();
        r.last_operation = None;
        r.revision = 1;
        assert!(target.model_pause_id().is_none());
        let cp = target.result.as_mut().unwrap().checkpoint.as_mut().unwrap();
        cp.artifact.storage = "shared".into();
        cp.artifact.scope = "qualified".into();
        assert_eq!(target.model_pause_id(), Some(operation.as_str()));
        target.result.as_mut().unwrap().revision = 2;
        assert!(target.model_pause_id().is_none());
        let rec = target.result.as_mut().unwrap();
        rec.state = EnvironmentState::Running;
        rec.resources_held = true;
        rec.runtime.id = "restored".into();
        rec.last_operation = Some(adx_core::CompletedOperation {
            id: format!("wake-{operation}"),
            kind: adx_core::LifecycleKind::Resume,
            expected_revision: 1,
        });
        // This fixture's delivery epoch is three.
        target.assignment.generation = 4;
        rec.assignment = target.assignment.clone();
        let mut claim = CompletedDelivery {
            lineage_id: target.spec.id.clone(),
            tenant_id: target.spec.tenant_id.clone(),
            flight_key: operation.rsplit('-').next().unwrap().into(),
            turn_id: "1.turn".into(),
            origin_generation: 3,
            source_generation: stored.assignment.generation,
            source_node: stored.assignment.node_id.clone(),
            target_node: target.assignment.node_id.clone(),
            target_generation: 4,
            runtime_id: "restored".into(),
        };
        let transfer = target.recovery.as_mut().unwrap();
        transfer.finish(rec);
        transfer.finish(rec);
        assert!(claim.matches(&target));
        let restored = serde_json::to_vec(&target).unwrap();
        assert!(claim.matches(&serde_json::from_slice(&restored).unwrap()));
        claim.target_generation = 3;
        assert!(!claim.matches(&target));
        claim.target_generation = 4;
        target.recovery.as_mut().unwrap().stopped_source = false;
        assert!(!claim.matches(&target));
        target.recovery.as_mut().unwrap().stopped_source = true;
        target.result.as_mut().unwrap().last_operation = None;
        target
            .recovery
            .as_mut()
            .unwrap()
            .finish(target.result.as_ref().unwrap());
        assert!(target.recovery.as_ref().unwrap().model_pause_id.is_none());
        assert!(!claim.matches(&target));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_drive_without_intent_exits_immediately() {
        let (_redis, session, rpc) = fixture().await;
        let result =
            tokio::time::timeout(Duration::from_millis(100), rpc.drive_resume("resume", true))
                .await;
        assert!(
            matches!(result, Ok(Ok(ResumeDrive::Idle))),
            "absent intent must exit Idle, not wait or fail: {result:?}"
        );
        assert!(session.get("resume").await.unwrap().resume.is_none());
        assert!(!rpc.0.state.lock().await.needs_recovery);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_pending_stale_scan_does_not_create_demand() {
        let (_redis, session, rpc) = fixture().await;
        {
            let mut stale = session.get("resume").await.unwrap();
            stale.resume = Some(crate::storage::ResumeIntent {
                operation_id: "stale".into(),
                run_timeout_seconds: None,
                local_rejected: false,
                rejected_nodes: Default::default(),
                retry_after_unix_seconds: 0,
            });
            rpc.0.state.lock().await.remember_environment(stale);
        }
        assert_eq!(rpc.resume_pending().await.unwrap(), 0);
        assert!(
            session.get("resume").await.unwrap().resume.is_none(),
            "background scan created a new wake"
        );
        assert!(!rpc.0.state.lock().await.needs_recovery);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_admission_reread_missing_intent_is_idle_but_new_intent_is_joined() {
        let (_redis, session, rpc) = fixture().await;
        let old = session.request_resume("resume", 1).await.unwrap();
        let mut paused = old.result.clone().unwrap();
        let mut running = paused.clone();
        running.revision += 1;
        running.state = EnvironmentState::Running;
        running.runtime.control_token_hash = Some([1; 32]);
        running.resources_held = true;
        running.runtime.ip = Some("10.0.0.2".parse().unwrap());
        running.runtime.id = "resume-1-r2".into();
        running.last_operation = Some(adx_core::CompletedOperation {
            id: old.resume.as_ref().unwrap().operation_id.clone(),
            kind: adx_core::LifecycleKind::Resume,
            expected_revision: paused.revision,
        });
        session.commit(running).await.unwrap();
        paused.revision += 2;
        // A completed wake followed by pause makes the old driver snapshot stale.
        session.commit(paused).await.unwrap();
        assert!(session.get("resume").await.unwrap().resume.is_none());
        assert!(matches!(
            session.admit_existing_resume("resume", 2).await.unwrap(),
            ResumeAdmission::Idle
        ));
        assert!(session.get("resume").await.unwrap().resume.is_none());
        let new = session.request_resume("resume", 3).await.unwrap();
        assert_ne!(new.resume, old.resume);
        match session.admit_existing_resume("resume", 4).await.unwrap() {
            ResumeAdmission::Demanded(joined) => assert_eq!(joined.resume, new.resume),
            _ => panic!("new legitimate demand must remain admitted"),
        }
        rpc.0.state.lock().await.remember_environment(new.clone());
        let mut running = new.result.clone().unwrap();
        running.revision += 1;
        running.state = EnvironmentState::Running;
        running.runtime.control_token_hash = Some([1; 32]);
        running.resources_held = true;
        running.runtime.ip = Some("10.0.0.2".parse().unwrap());
        running.runtime.id = "resume-1-r4".into();
        running.last_operation = Some(adx_core::CompletedOperation {
            id: new.resume.as_ref().unwrap().operation_id.clone(),
            kind: adx_core::LifecycleKind::Resume,
            expected_revision: new.result.as_ref().unwrap().revision,
        });
        session.commit(running).await.unwrap();
        assert!(matches!(
            rpc.drive_resume("resume", true).await.unwrap(),
            ResumeDrive::Running(_)
        ));
        // A restart recovery reload must also retain the legitimate idle result.
        rpc.0.state.lock().await.set_recovery(true);
        assert!(matches!(
            rpc.drive_resume("resume", true).await.unwrap(),
            ResumeDrive::Running(_)
        ));
        assert!(!rpc.0.state.lock().await.needs_recovery);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_external_ensure_still_creates_demand() {
        let (_redis, session, rpc) = fixture().await;
        let result = rpc
            .ensure_running(pb::EnsureRunningRequest {
                environment_id: "resume".into(),
                timeout_seconds: 1,
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
                ..Default::default()
            })
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert!(session.get("resume").await.unwrap().resume.is_some());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_pending_lock_wait_is_bounded_and_keeps_rotation() {
        let (_redis, session, rpc) = fixture().await;
        let demanded = session.request_resume("resume", 1).await.unwrap();
        rpc.0
            .state
            .lock()
            .await
            .remember_environment(demanded.clone());
        // One more candidate than the scan budget makes cursor rotation observable.
        for n in 0..16 {
            let mut stale = demanded.clone();
            stale.spec.id = format!("stale-{n}");
            stale.assignment.environment_id.clone_from(&stale.spec.id);
            rpc.0.state.lock().await.remember_environment(stale);
        }
        let view = rpc.0.lifecycle.recovery_view().unwrap();
        let page = || {
            rpc.maintenance_candidates(
                maintenance::Cursor::Resume,
                view.epoch,
                view.generation,
                |e| e.resume.is_some(),
            )
        };
        let first = page().await.unwrap();
        assert_eq!(first.len(), 16);
        rpc.0
            .lifecycle
            .environments
            .reset_scan(maintenance::Cursor::Resume);
        let locked_id = first
            .iter()
            .find(|e| e.spec.id == "resume")
            .unwrap_or(&first[0])
            .spec
            .id
            .as_str();
        let lock = rpc.resume_lock(locked_id).unwrap();
        assert!(Arc::ptr_eq(&lock, &rpc.resume_lock(locked_id).unwrap()));
        let _guard = lock.lock().await;
        let count = tokio::time::timeout(Duration::from_secs(2), rpc.resume_pending())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 0);
        let next = page().await.unwrap();
        assert_eq!(next.len(), 1);
        assert!(first.iter().all(|e| e.spec.id != next[0].spec.id));
        assert!(!rpc.0.state.lock().await.needs_recovery);
        assert_eq!(session.get("resume").await.unwrap().resume, demanded.resume);
    }
}
