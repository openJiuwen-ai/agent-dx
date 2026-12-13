//! One durable on-demand restore path for public resume and Ingress demand.
use super::create_recovery::ReconciliationEvidence;
use super::*;
use crate::storage::ResumeAdmission;

// Own the complete publication interval independently of the caller's timeout.
// A cancelled caller must not leave an acknowledged resume CAS unsynchronized.
enum ResumeMutation {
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

impl CoordinatorRpc {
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
                ResumeMutation::Admit {
                    only_pending: true, ..
                } if before.resume.is_none() => Ok(ResumeAdmission::Demanded(before)),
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
                ResumeAdmission::Upgrading => None,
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
                if was_rejected
                    && !stored
                        .resume
                        .as_ref()
                        .is_some_and(|intent| intent.local_rejected)
                {
                    state.scheduler.cancel_pending(&id);
                }
                if state.lifecycle.environments.get(&id).as_deref() != Some(stored) {
                    state.remember_environment(stored.clone());
                }
                service.0.changed.notify_waiters();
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
    fn resume_lock(&self, id: &str) -> Result<Arc<Mutex<()>>> {
        Ok({
            let mut locks = self
                .0
                .resume_locks
                .lock()
                .map_err(|_| Error::Unavailable("resume registry unavailable".into()))?;
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(id).and_then(std::sync::Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(Mutex::new(()));
                    locks.insert(id.to_owned(), Arc::downgrade(&lock));
                    lock
                }
            }
        })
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
        let lock = self
            .resume_lock(&request.environment_id)
            .map_err(|_| Status::internal("resume registry unavailable"))?;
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
                            ResumeAdmission::Upgrading => None,
                        };
                        if !evidence.valid(&state, &request.environment_id, stored) {
                            continue;
                        }
                        match admission {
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
                self.drive_resume(&request.environment_id, true).await
            }),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded("resume remains pending; retry the same Environment")
        })?
    }

    async fn drive_resume(
        &self,
        id: &str,
        wait_for_ready: bool,
    ) -> std::result::Result<pb::GetEnvironmentResponse, Status> {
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
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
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
                if stored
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
                    let source_available = stored.invalidated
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
                let node = state
                    .nodes
                    .get(&stored.assignment.node_id)
                    .cloned()
                    .ok_or_else(|| Status::unavailable("owner node missing"))?;
                if record.state == EnvironmentState::Running
                    && stored.resume.is_none()
                    && !stored.invalidated
                {
                    drop(state);
                    return Ok(pb::GetEnvironmentResponse {
                        record: Some((&stored).try_into().map_err(status)?),
                        node_address: node.address,
                        relay_address: node.proxy_address,
                    });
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
                let resume_allowed = if node.scheduling_paused {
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
                    Some((stored, node, record, coordinator_epoch))
                } else {
                    None
                }
            };
            let Some((stored, node, record, coordinator_epoch)) = work else {
                if !wait_for_ready {
                    return Err(Status::unavailable("resume remains pending"));
                }
                if waiting_for_volume {
                    changed.await;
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
                        ResumeAdmission::Upgrading => return Err(status(Error::Conflict)),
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
                record.resume.as_ref().is_some_and(|intent| {
                    intent.retry_after_unix_seconds == 0 || now >= intent.retry_after_unix_seconds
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
            if Box::pin(self.drive_resume(&stored.spec.id, false))
                .await
                .is_ok()
            {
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
