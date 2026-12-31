use super::*;
use crate::{
    checkpoint::{now, validate_operation},
    upgrade::ExecutionLease,
};
use adx_core::{CompletedOperation, LifecycleKind, RestorePoint};
use std::{path::Path, time::Duration};

// Keep the failing stage local to a resume attempt. Error::Unavailable also
// describes unreadable checkpoints and rejected/failed runtime restores, which
// must not opt an automatic recovery into repeated backend execution.
struct ResumeFailure {
    error: Error,
    retry_admission: bool,
}

impl ResumeFailure {
    fn admission(error: Error) -> Self {
        Self {
            retry_admission: matches!(
                error,
                Error::Unavailable(_) | Error::VolumeBusy(_) | Error::NoCapacity
            ),
            error,
        }
    }
}

impl From<Error> for ResumeFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            retry_admission: false,
        }
    }
}

impl Controller {
    pub(super) async fn auto_pause(
        &mut self,
        request: PauseRequest,
        stamp: (String, u64, u64),
        demand: u64,
        origin: super::PauseOrigin,
    ) -> Result<()> {
        let deadline = Self::checkpoint_deadline(request.timeout_seconds, 0)?;
        let admission = (deadline, self.checkpoint_admission(deadline).await?);
        if !self
            .services
            .routes
            .quiesce(&self.record, &stamp.0, stamp.1)
            .await?
        {
            return Ok(());
        }
        let result = async {
            let activity = self.services.readiness.activity(&self.record).await?;
            if activity != (stamp.2, 0)
                || self.demand.load(std::sync::atomic::Ordering::Acquire) != demand
            {
                return Ok(());
            }
            self.auto_pause_guard = Some(super::AutoPauseGuard {
                stamp,
                demand,
                origin,
            });
            let trace = adx_observability::trace::Trace::child("environment.auto_pause");
            trace.attribute("environment.id", self.record.spec.id.clone());
            trace
                .run_result(self.pause_with_admission(request, Some(admission)))
                .await
                .map(|_| ())
        }
        .await;
        self.auto_pause_guard = None;
        if self.record.state == EnvironmentState::Running {
            if let Err(error) = self.services.reopen_route(&self.record).await {
                // The route stays quiesced while the environment keeps
                // running. Arm the retrying admission recovery: no further
                // high signal may ever ring once the pressure subsides.
                self.events.reopen_idle = true;
                return Err(error);
            }
        }
        result
    }
    pub(super) async fn reload(
        &mut self,
        operation_id: String,
        expected_revision: u64,
    ) -> Result<OperationResult> {
        let services = self.services.clone();
        let mut attempt = services
            .metrics
            .operation_attempt("reload", adx_core::observation::OperationIntent::User);
        let result = self.reload_inner(operation_id, expected_revision).await;
        let cleared = self.clear_operation_intent().await;
        let result = match (result, cleared) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        attempt.finish(&result);
        result
    }
    async fn reload_inner(
        &mut self,
        operation_id: String,
        expected_revision: u64,
    ) -> Result<OperationResult> {
        if self.replay_operation(&operation_id, expected_revision, LifecycleKind::Reload)? {
            return self.replay_or_sync().await;
        }
        if self.record.state != EnvironmentState::Running {
            return Err(Error::Conflict);
        }
        let _execution = self.services.execution(&self.record, "resume").await?;
        let checkpoint = self
            .record
            .checkpoint
            .as_ref()
            .ok_or_else(|| Error::Unavailable("reload recovery point is unavailable".into()))?;
        if checkpoint.expired(now()?) {
            return Err(Error::Invalid("reload recovery point expired".into()));
        }
        self.services
            .checkpoint
            .as_ref()
            .ok_or_else(|| Error::Unavailable("checkpoint storage is unavailable".into()))?
            .store
            .validate_artifact(&checkpoint.artifact)
            .await?;
        self.intent_retry = Some(CompletedOperation {
            id: operation_id.clone(),
            expected_revision,
            kind: LifecycleKind::Reload,
        });
        self.operation_intent(adx_core::observation::OperationIntent::User);
        self.publish_operation_intent().await?;
        self.cleanup(EgressTeardown::RestartPending).await?;
        self.transition(Event::Fail)?;
        self.start_attempt(
            true,
            true,
            Some((operation_id, expected_revision, LifecycleKind::Reload)),
        )
        .await
    }

    pub(super) async fn update_network_policy(
        &mut self,
        policy: Option<adx_core::execution::NetworkPolicy>,
        operation_id: String,
        expected_revision: u64,
    ) -> Result<OperationResult> {
        if self.replay_operation(&operation_id, expected_revision, LifecycleKind::Network)? {
            return self.replay_or_sync().await;
        }
        if self.record.state != EnvironmentState::Running {
            return Err(Error::Conflict);
        }
        if let Some(policy) = &policy {
            policy.validate()?;
        }
        self.record
            .spec
            .execution
            .validate_tunnel_network(policy.as_ref())?;
        let mut proposed = self.record.spec.clone();
        proposed.execution.network = policy.clone();
        crate::sandboxd::validate_protected_ingress(&proposed)?;
        // Publication checks the captured template against the live spec, even
        // when the capture reply or resume notification arrives on a retry.
        if self.snapshot_publication.is_some() && policy != self.record.spec.execution.network {
            return Err(Error::Conflict);
        }
        self.services
            .runtime
            .apply_network(&self.record.runtime.id, &proposed)
            .await?;
        self.record.spec.execution.network = policy;
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.completed(operation_id, expected_revision, LifecycleKind::Network);
        self.durability = None;
        self.sync().await
    }

    pub(super) async fn expire_checkpoint(&mut self, now: u64) -> Result<Option<OperationResult>> {
        let Some(cp) = self.record.checkpoint.clone().filter(|cp| cp.expired(now)) else {
            return Ok(None);
        };
        if !matches!(
            self.record.state,
            EnvironmentState::Paused | EnvironmentState::Running | EnvironmentState::Failed
        ) {
            return Ok(None);
        }
        let trace = adx_observability::trace::Trace::child("environment.checkpoint_expired");
        trace.attribute("environment.id", self.record.spec.id.clone());
        trace.run_result(self.expire_checkpoint_inner(cp)).await
    }

    async fn expire_checkpoint_inner(
        &mut self,
        cp: RestorePoint,
    ) -> Result<Option<OperationResult>> {
        if self.record.state == EnvironmentState::Paused {
            self.operation_intent(adx_core::observation::OperationIntent::Policy);
            return self.delete(DeleteMode::Cleanup).await.map(Some);
        }
        if self.record.state != EnvironmentState::Running
            && self.record.state != EnvironmentState::Failed
        {
            return Ok(None);
        }
        // An expired restore point is no longer usable, but the live execution
        // can still read its state/memory files. Persist that reference until stop.
        self.obsolete_checkpoints.push(cp.artifact);
        self.record.checkpoint = None;
        self.record.last_operation = None;
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.durability = None;
        self.sync().await?;
        Ok(None)
    }

    pub(super) fn replay_operation(
        &self,
        id: &str,
        revision: u64,
        kind: LifecycleKind,
    ) -> Result<bool> {
        validate_operation(id, revision)?;
        // While the reply is unknown, the reservation already fences new
        // captures. Leave unrelated operations on their normal revision checks.
        if let Some(pending) = self
            .snapshot_publication
            .as_ref()
            .filter(|p| p.request.operation_id == id || !p.awaiting_confirmation())
        {
            let request = &pending.request;
            return if request.operation_id == id
                && request.expected_revision == revision
                && kind == LifecycleKind::Snapshot
            {
                Ok(false)
            } else {
                Err(Error::Conflict)
            };
        }
        if let Some((op, _, _)) = &self.capture_preparation {
            return if op.id == id && op.expected_revision == revision && op.kind == kind {
                Ok(false)
            } else {
                Err(Error::Conflict)
            };
        }
        if self
            .record
            .last_operation
            .as_ref()
            .is_some_and(|op| op.id == id && op.kind == kind && op.expected_revision == revision)
        {
            return Ok(true);
        }
        if self
            .intent_retry
            .as_ref()
            .is_some_and(|op| op.id == id && op.expected_revision == revision && op.kind == kind)
        {
            return Ok(false);
        }
        if self.record.revision != revision {
            return Err(Error::Conflict);
        }
        Ok(false)
    }
    pub(super) async fn capture_directory(
        &mut self,
        services: &crate::checkpoint::CheckpointServices,
        id: &str,
        revision: u64,
        kind: LifecycleKind,
        mode: adx_core::checkpoint::CaptureMode,
    ) -> Result<std::path::PathBuf> {
        if let Some((op, path, original_mode)) = &self.capture_preparation {
            if op.id == id
                && op.expected_revision == revision
                && op.kind == kind
                && *original_mode == mode
            {
                return Ok(path.clone());
            }
            return Err(Error::Conflict);
        }
        if self.has_reservation() {
            return Err(Error::Unavailable(
                "prior capture outcome unconfirmed".into(),
            ));
        }
        self.check_capture_turn(services, id).await?;
        let path = services.store.begin_capture().await?;
        self.capture_preparation = Some((
            CompletedOperation {
                id: id.into(),
                expected_revision: revision,
                kind,
            },
            path.clone(),
            mode,
        ));
        Ok(path)
    }
    pub(super) fn completed(&mut self, id: String, expected_revision: u64, kind: LifecycleKind) {
        self.intent_retry = None;
        self.record.last_operation = Some(CompletedOperation {
            id,
            expected_revision,
            kind,
        });
    }
    fn pause_intent(&self) -> adx_core::observation::OperationIntent {
        if self
            .run_timer
            .as_ref()
            .is_some_and(|timer| timer.deadline <= tokio::time::Instant::now())
        {
            adx_core::observation::OperationIntent::Policy
        } else if let Some(guard) = &self.auto_pause_guard {
            match guard.origin {
                super::PauseOrigin::Idle => adx_core::observation::OperationIntent::Idle,
                super::PauseOrigin::Pressure => adx_core::observation::OperationIntent::Pressure,
            }
        } else {
            adx_core::observation::OperationIntent::User
        }
    }
    pub(super) async fn pause(&mut self, request: PauseRequest) -> Result<OperationResult> {
        self.pause_with_admission(request, None).await
    }

    async fn pause_with_admission(
        &mut self,
        request: PauseRequest,
        admission: Option<(tokio::time::Instant, tokio::sync::OwnedSemaphorePermit)>,
    ) -> Result<OperationResult> {
        let intent = self.pause_intent();
        let services = self.services.clone();
        let mut attempt = services.metrics.operation_attempt("pause", intent);
        let result = Box::pin(self.pause_inner(request, admission)).await;
        let cleared = self.clear_operation_intent().await;
        let result = match (result, cleared) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        attempt.finish(&result);
        result
    }
    async fn pause_inner(
        &mut self,
        request: PauseRequest,
        admission: Option<(tokio::time::Instant, tokio::sync::OwnedSemaphorePermit)>,
    ) -> Result<OperationResult> {
        let planned = request.operation_id.starts_with("task:");
        let filesystem = request.mode == adx_core::checkpoint::CaptureMode::Filesystem;
        if filesystem && planned {
            return Err(Error::Invalid("upgrade pause requires full capture".into()));
        }
        if filesystem
            && self
                .record
                .spec
                .lifecycle
                .hooks
                .as_ref()
                .is_some_and(|hooks| !hooks.is_empty())
        {
            return Err(Error::Invalid(
                "pause lifecycle hooks require full capture".into(),
            ));
        }
        if request
            .disconnect_streams_after_seconds
            .is_some_and(|seconds| !planned || seconds > 3600)
        {
            return Err(Error::Invalid(
                "disconnect grace requires an upgrade task and at most 3600 seconds".into(),
            ));
        }
        if planned {
            self.services.upgrade.management_grant(
                &self.record.spec.id,
                self.record.assignment.generation,
                "pause",
                &request.operation_id,
            )?;
        }
        // A retried RPC still carries the pre-capture revision. A revision
        // conflict here would turn an unknown result into "not started".
        if self.record.state == EnvironmentState::Failed && self.has_pause_reservation() {
            return Err(Error::Unavailable("pause outcome unconfirmed".into()));
        }
        if self.replay_operation(
            &request.operation_id,
            request.expected_revision,
            LifecycleKind::Pause,
        )? {
            if self
                .record
                .checkpoint
                .as_ref()
                .is_none_or(|cp| cp.id != request.operation_id || cp.mode != request.mode)
            {
                return Err(Error::Conflict);
            }
            return self.replay_or_sync().await;
        }
        if self.record.state != EnvironmentState::Running {
            return Err(Error::Conflict);
        }
        let execution = self.services.execution(&self.record, "pause").await?;
        request.retention.validate()?;
        let (deadline, permit) = match admission {
            Some(admission) => admission,
            None => {
                let deadline = Self::checkpoint_deadline(
                    request.timeout_seconds,
                    request.disconnect_streams_after_seconds.unwrap_or(0),
                )?;
                (deadline, self.checkpoint_admission(deadline).await?)
            }
        };
        // A failed archive must not quiesce admission or disconnect existing streams.
        let storage = request.resolve_storage(
            self.record
                .spec
                .lifecycle
                .pause
                .clone()
                .unwrap_or_default()
                .storage,
        )?;
        self.services
            .runtime
            .checkpoint_mode_supported(&self.record.spec.runtime_class, request.mode)
            .await?;
        let profile =
            tokio::time::timeout_at(deadline, self.capture_profile(storage, request.mode))
                .await
                .map_err(|_| Error::Unavailable("pause timed out preparing Execd".into()))??;
        let manual_pre_hook = !planned
            && self.auto_pause_guard.is_none()
            && self
                .record
                .spec
                .lifecycle
                .hooks
                .as_ref()
                .is_some_and(|hooks| hooks.pre_pause.is_some());
        let mut manual_pre_closed = false;
        if manual_pre_hook {
            match tokio::time::timeout_at(
                deadline,
                self.services.routes.close_admission(&self.record),
            )
            .await
            {
                Ok(Ok(())) => manual_pre_closed = true,
                Ok(Err(error)) => {
                    if self.record.state == EnvironmentState::Running {
                        self.restore_planned_pause_route(false).await;
                    }
                    return Err(error);
                }
                Err(_) => {
                    if self.record.state == EnvironmentState::Running {
                        self.restore_planned_pause_route(false).await;
                    }
                    return Err(Error::Unavailable(
                        "pause timed out closing stream admission".into(),
                    ));
                }
            }
        }
        // Release the slot during the passive upgrade grace period. Ordinary
        // pauses keep their original admission through capture.
        let permit = (!planned).then_some(permit);
        let mut suspended = false;
        let idle_revision = if planned {
            let idle = async {
                let grace = request.disconnect_streams_after_seconds;
                let grace_deadline = grace.map_or(deadline, |seconds| {
                    (tokio::time::Instant::now() + Duration::from_secs(seconds)).min(deadline)
                });
                if grace != Some(0) {
                    match self
                        .wait_upgrade_idle(grace_deadline, &request.operation_id)
                        .await
                    {
                        Ok(revision) => return Ok(Some(revision)),
                        Err(error)
                            if grace.is_some()
                                && error
                                    == Error::Unavailable(
                                        "upgrade execution did not become idle before deadline"
                                            .into(),
                                    ) => {}
                        Err(error) => return Err(error),
                    }
                }
                self.services.upgrade.management_grant(
                    &self.record.spec.id,
                    self.record.assignment.generation,
                    "pause",
                    &request.operation_id,
                )?;
                // Suspension preserves ownership while closing admission and
                // cancelling CONNECT streams. A lost reply may still apply it.
                suspended = true;
                tokio::time::timeout_at(deadline, async {
                    self.services.routes.suspend(&self.record).await?;
                    loop {
                        self.services.upgrade.management_grant(
                            &self.record.spec.id,
                            self.record.assignment.generation,
                            "pause",
                            &request.operation_id,
                        )?;
                        let (_, _, streams) = self.services.routes.activity(&self.record).await?;
                        if streams == 0 {
                            return Ok(None);
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .map_err(|_| {
                    Error::Unavailable("upgrade streams did not disconnect before deadline".into())
                })?
            }
            .await;
            match idle {
                Ok(revision) => revision,
                Err(error) => {
                    self.restore_planned_pause_route(suspended).await;
                    return Err(error);
                }
            }
        } else {
            None
        };
        let result = async {
            let _permit = match permit {
                Some(permit) => permit,
                None => self.checkpoint_admission(deadline).await?,
            };
            if planned {
                self.services.upgrade.management_grant(
                    &self.record.spec.id,
                    self.record.assignment.generation,
                    "pause",
                    &request.operation_id,
                )?;
            }
            Box::pin(self.pause_checkpoint(
                request,
                &execution,
                deadline,
                idle_revision,
                storage,
                profile,
            ))
            .await
        }
        .await;
        let result = match result {
            Ok(Some(result)) => Ok(result),
            Ok(None) => Box::pin(self.publish_paused_checkpoint()).await,
            Err(error) => Err(error),
        };
        if planned && self.record.state == EnvironmentState::Running {
            self.restore_planned_pause_route(suspended).await;
        }
        if manual_pre_closed && self.record.state == EnvironmentState::Running {
            self.restore_planned_pause_route(false).await;
        }
        result
    }

    async fn restore_planned_pause_route(&mut self, suspended: bool) {
        // A revoked pause can also revoke route admission. Retain the
        // rollback until both the binding and its admission can be restored.
        self.events.reopen_idle = true;
        self.events.reactivate_route |= suspended;
        let result = self.recover_idle_admission().await;
        self.trace_observation_error("upgrade.pause.reopen", &result);
    }

    async fn discard_staged_after_failure(
        &mut self,
        services: &crate::checkpoint::CheckpointServices,
        staged: &Path,
        retain_reference: bool,
    ) -> Option<Error> {
        self.capture_preparation = None;
        match services.store.discard_staged(staged).await {
            Ok(()) => None,
            Err(error) => {
                if retain_reference {
                    let references = services
                        .store
                        .capture_references(staged)
                        .await
                        .unwrap_or_else(|_| {
                            if services.store.storage_alias() == "local" {
                                vec![adx_core::CheckpointArtifact {
                                    storage: "local".into(),
                                    scope: String::new(),
                                    location: staged.to_string_lossy().into_owned(),
                                    size_bytes: 0,
                                }]
                            } else {
                                Vec::new()
                            }
                        });
                    for reference in references {
                        if !self.record.execution_artifacts.contains(&reference) {
                            self.record.execution_artifacts.push(reference);
                        }
                    }
                }
                Some(error)
            }
        }
    }

    async fn fail_aborted_capture(
        &mut self,
        services: &crate::checkpoint::CheckpointServices,
        staged: &Path,
        context: &str,
        abort: Error,
    ) -> Error {
        // Close admission and enter failure handling before collecting any
        // cleanup result; cleanup errors must never bypass this path. The
        // failure transition advances the revision, and retained cleanup
        // references are included in the single following commit.
        let transition = self.transition(Event::Fail).err();
        let retire = self.services.routes.retire(&self.record).await;
        let cleanup = self
            .discard_staged_after_failure(services, staged, true)
            .await;
        let commit = self.sync().await;
        let commit_status = match commit {
            Ok(_) => "accepted".to_string(),
            Err(error) => format!("unavailable ({error})"),
        };
        let mut message = format!(
            "{context}; abort failed: {abort}; route retirement: {retire:?}; state commit: {commit_status}"
        );
        if let Some(error) = transition {
            message.push_str(&format!("; fail transition: {error}"));
        }
        if let Some(cleanup) = cleanup {
            message.push_str(&format!("; staged cleanup failed: {cleanup}"));
        }
        Error::Unavailable(message)
    }

    fn checkpoint_deadline(
        timeout_seconds: u64,
        grace_seconds: u64,
    ) -> Result<tokio::time::Instant> {
        if !(1..=3600).contains(&timeout_seconds) {
            return Err(Error::Invalid(
                "positive checkpoint TTL and timeout (at most 3600 seconds) required".into(),
            ));
        }
        Ok(tokio::time::Instant::now() + Duration::from_secs(timeout_seconds + grace_seconds))
    }

    fn deadline_unix_millis(deadline: tokio::time::Instant) -> u64 {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        now.saturating_add(remaining.as_millis() as u64)
    }

    async fn checkpoint_admission(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<tokio::sync::OwnedSemaphorePermit> {
        tokio::time::timeout_at(
            deadline,
            self.services.checkpoint_slots.clone().acquire_owned(),
        )
        .await
        .map_err(|_| Error::Unavailable("pause timed out waiting for a checkpoint slot".into()))?
        .map_err(|_| Error::Unavailable("checkpoint admission is closed".into()))
    }

    async fn wait_upgrade_idle(
        &mut self,
        deadline: tokio::time::Instant,
        operation_id: &str,
    ) -> Result<u64> {
        tokio::time::timeout_at(deadline, async {
            loop {
                self.services.upgrade.management_grant(
                    &self.record.spec.id,
                    self.record.assignment.generation,
                    "pause",
                    operation_id,
                )?;
                let (runtime_revision, requests) =
                    self.services.readiness.activity(&self.record).await?;
                let (session, revision, streams) =
                    self.services.routes.activity(&self.record).await?;
                if requests == 0
                    && streams == 0
                    && self
                        .services
                        .routes
                        .quiesce(&self.record, &session, revision)
                        .await?
                {
                    return Ok(runtime_revision);
                }
                // Observe without closing admission: long-running clients and
                // reusable CONNECTs must not block unrelated new requests.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| {
            Error::Unavailable("upgrade execution did not become idle before deadline".into())
        })?
    }

    async fn pause_checkpoint(
        &mut self,
        request: PauseRequest,
        execution: &ExecutionLease,
        deadline: tokio::time::Instant,
        idle_revision: Option<u64>,
        storage: adx_core::lifecycle::CheckpointStorage,
        recovery_profile: std::collections::BTreeMap<String, String>,
    ) -> Result<Option<OperationResult>> {
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Unavailable(
                "pause deadline exceeded before capture".into(),
            ));
        }
        let next_revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        let filesystem = request.mode == adx_core::checkpoint::CaptureMode::Filesystem;
        let expires_at = request.retention.expires_at(now()?)?;
        let services = self
            .services
            .checkpoint
            .clone()
            .ok_or_else(|| Error::Invalid("checkpoint storage is not configured".into()))?;
        if let Some(guard) = &self.auto_pause_guard {
            let activity = self.services.readiness.activity(&self.record).await;
            let unchanged = activity
                .is_ok_and(|(revision, active)| revision == guard.stamp.2 && active == 0)
                && self.demand.load(std::sync::atomic::Ordering::Acquire) == guard.demand;
            if !unchanged {
                // A request revoked automatic pause before preparation began;
                // no pre-pause hook has started, so no compensation is needed.
                return self.sync().await.map(Some);
            }
        }
        let staged = self
            .capture_directory(
                &services,
                &request.operation_id,
                request.expected_revision,
                LifecycleKind::Pause,
                request.mode,
            )
            .await?;
        if self.has_pause_reservation() {
            // capture_directory only reopens this exact pre-backend attempt.
            // A previous abort reply was lost. Never prepare the guest again.
            self.abort_rejected_capture(&services, &request.operation_id, &staged)
                .await?;
            return Err(Error::Unavailable("prior pause was aborted".into()));
        }
        // Preparation errors can be ambiguous: abort is valid only before the backend call.
        let idle_revision =
            idle_revision.or_else(|| self.auto_pause_guard.as_ref().map(|guard| guard.stamp.2));
        let hooks = self
            .record
            .spec
            .lifecycle
            .hooks
            .clone()
            .filter(|hooks| !hooks.is_empty());
        let deadline_unix_millis = Self::deadline_unix_millis(deadline);
        let plan = crate::checkpoint::PreparePlan {
            operation_id: request.operation_id.clone(),
            idle_revision,
            hooks,
            preparation_deadline_unix_millis: Some(deadline_unix_millis),
            deadline,
        };
        let preparation = tokio::time::timeout_at(deadline, async {
            if filesystem {
                self.confirm_filesystem_source(true).await
            } else {
                services.cooperation.prepare_plan(&self.record, plan).await
            }
        })
        .await
        .map_err(|_| Error::Unavailable("pause preparation timed out".into()))
        .and_then(|result| result);
        let supports_source_ip_control = match preparation {
            Ok(prepared) => prepared.supports_source_ip_control,
            Err(error) => {
                if filesystem || (idle_revision.is_some() && error == Error::Conflict) {
                    // Filesystem capture has no Prepare to undo. A definitive
                    // idle-barrier rejection also leaves the runtime unchanged.
                    let cleanup = self
                        .discard_staged_after_failure(&services, &staged, false)
                        .await;
                    if let Some(cleanup) = cleanup {
                        if self.auto_pause_guard.is_some() {
                            let _ = self.sync().await;
                        }
                        return Err(Error::Unavailable(format!(
                            "{error}; staged cleanup failed: {cleanup}"
                        )));
                    }
                    return if self.auto_pause_guard.is_some() {
                        self.sync().await.map(Some)
                    } else {
                        Err(error)
                    };
                }
                let abort = services
                    .cooperation
                    .abort_unstarted_until(
                        &self.record,
                        &request.operation_id,
                        crate::checkpoint::abort_deadline(self.services.operation_timeout),
                    )
                    .await;
                if let Err(abort) = abort {
                    let context = format!("prepare failed: {error}");
                    return Err(self
                        .fail_aborted_capture(&services, &staged, &context, abort)
                        .await);
                }
                let cleanup = self
                    .discard_staged_after_failure(&services, &staged, false)
                    .await;
                return Err(match cleanup {
                    Some(cleanup) => {
                        Error::Unavailable(format!("{error}; staged cleanup failed: {cleanup}"))
                    }
                    None => error,
                });
            }
        };
        if let Some(guard) = &self.auto_pause_guard {
            let proxy = self.services.routes.activity(&self.record).await;
            if self.demand.load(std::sync::atomic::Ordering::Acquire) != guard.demand
                || !matches!(proxy, Ok((ref session, revision, 0)) if session == &guard.stamp.0 && revision == guard.stamp.1)
            {
                let abort = services
                    .cooperation
                    .abort_unstarted_until(
                        &self.record,
                        &request.operation_id,
                        crate::checkpoint::abort_deadline(self.services.operation_timeout),
                    )
                    .await;
                if let Err(abort) = abort {
                    return Err(self
                        .fail_aborted_capture(
                            &services,
                            &staged,
                            "pause revoked before capture",
                            abort,
                        )
                        .await);
                }
                let cleanup = self
                    .discard_staged_after_failure(&services, &staged, false)
                    .await;
                let synced = self.sync().await;
                if let Some(cleanup) = cleanup {
                    return Err(Error::Unavailable(format!(
                        "pause revoked before capture; staged cleanup failed: {cleanup}"
                    )));
                }
                return synced.map(Some);
            }
        }
        let references = match services.store.capture_references(&staged).await {
            Ok(references) => references,
            Err(error) => {
                if !filesystem {
                    let abort = services
                        .cooperation
                        .abort_unstarted_until(
                            &self.record,
                            &request.operation_id,
                            crate::checkpoint::abort_deadline(self.services.operation_timeout),
                        )
                        .await;
                    if let Err(abort) = abort {
                        let context = format!("capture references failed: {error}");
                        return Err(self
                            .fail_aborted_capture(&services, &staged, &context, abort)
                            .await);
                    }
                }
                let cleanup = self
                    .discard_staged_after_failure(&services, &staged, false)
                    .await;
                return Err(match cleanup {
                    Some(cleanup) => {
                        Error::Unavailable(format!("{error}; staged cleanup failed: {cleanup}"))
                    }
                    None => error,
                });
            }
        };
        for reference in references.into_iter().filter(|a| {
            storage != adx_core::lifecycle::CheckpointStorage::Local || a.storage == "local"
        }) {
            if !self.record.execution_artifacts.contains(&reference) {
                self.record.execution_artifacts.push(reference);
            }
        }
        self.record_capture()?;
        self.operation_intent(self.pause_intent());
        self.record.revision = next_revision;
        match self.sync().await {
            Ok(result) if result.durability == Durability::Published => {}
            _ => {
                if !filesystem {
                    // No backend call was issued. Only an acknowledged guest
                    // abort permits a different attempt to claim a fresh slot.
                    let abort = services
                        .cooperation
                        .abort_unstarted_until(
                            &self.record,
                            &request.operation_id,
                            crate::checkpoint::abort_deadline(self.services.operation_timeout),
                        )
                        .await;
                    if let Err(abort) = abort {
                        if self.auto_pause_guard.is_some() {
                            return Err(self
                                .fail_aborted_capture(
                                    &services,
                                    &staged,
                                    "capture input reservation publication pending",
                                    abort,
                                )
                                .await);
                        }
                        return Err(abort);
                    }
                }
                self.discard_unstarted_capture(services.store.as_ref(), &staged)
                    .await?;
                // pause_with_admission publishes removal with the cleared intent.
                return Err(Error::Unavailable(
                    "capture input reservation publication pending".into(),
                ));
            }
        }
        self.capture_preparation = None;
        self.transition(Event::Pause)?;
        // Before capture, a failed detach can roll back to this execution. A
        // suspension preserves any runtime gate when that happens.
        let preserve_gate =
            self.services.routes.runtime_admission(&self.record).await == Some(true);
        let detached = if preserve_gate {
            self.services.routes.suspend(&self.record).await
        } else {
            self.services.routes.retire(&self.record).await
        };
        let detached = detached.and_then(|()| {
            if tokio::time::Instant::now() >= deadline {
                Err(Error::Unavailable(
                    "pause deadline exceeded before checkpoint".into(),
                ))
            } else {
                Ok(())
            }
        });
        if let Err(error) = detached {
            let abort = if filesystem {
                Ok(())
            } else {
                services
                    .cooperation
                    .abort_unstarted_until(
                        &self.record,
                        &request.operation_id,
                        crate::checkpoint::abort_deadline(self.services.operation_timeout),
                    )
                    .await
            };
            if let Err(abort) = abort {
                self.transition(Event::Fail)?;
                self.sync().await?;
                return Err(Error::Unavailable(format!(
                    "route retirement failed: {error}; abort failed: {abort}"
                )));
            }
            self.discard_unstarted_capture(services.store.as_ref(), &staged)
                .await?;
            self.transition(Event::Rollback)?;
            if let Err(activate) = self.services.activate_route(&self.record).await {
                self.transition(Event::Fail)?;
                self.sync().await?;
                return Err(activate);
            }
            self.sync().await?;
            return Err(error);
        }
        // This accepted call runs to settlement even if the HTTP caller disconnects.
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let runtime = &self.services.runtime;
        let capture = if filesystem {
            match super::workload_checkpoint::remaining_backend_timeout(Some(deadline)) {
                Ok(timeout) => {
                    runtime
                        .checkpoint_filesystem(&self.record.runtime.id, &staged, timeout, false)
                        .await
                }
                Err(error) => Err(crate::CheckpointFailure {
                    error,
                    source_running: true,
                }),
            }
        } else {
            runtime
                .checkpoint(&self.record.runtime.id, &staged, remaining)
                .await
                .map_err(crate::CheckpointFailure::from)
        };
        if let Err(failure) = capture {
            let error = failure.error;
            if failure.source_running
                && tokio::time::timeout(
                    self.services.operation_timeout,
                    self.confirm_filesystem_source(false),
                )
                .await
                .is_ok_and(|status| status.is_ok())
            {
                self.discard_unstarted_capture(services.store.as_ref(), &staged)
                    .await?;
                self.transition(Event::Rollback)?;
                if let Err(activate) = self.services.activate_route(&self.record).await {
                    self.transition(Event::Fail)?;
                    self.sync().await?;
                    return Err(activate);
                }
                self.sync().await?;
                return Err(error);
            }
            // A lost reply can follow publication and source exit. Removing the
            // writer does not authorize discarding its only recovery image.
            let cleanup = self.cleanup(EgressTeardown::Terminal).await;
            self.transition(Event::Fail)?;
            self.sync().await?;
            cleanup?;
            return Err(error);
        }
        // Keep the stream alive during capture so the guest does not snapshot
        // a reconnect to the old identity. Revoke before Remove returns the
        // backend's address lease, even if the stop outcome remains uncertain.
        self.retire_control();
        // Checkpoint success confirms the artifact, not completion of the backend's
        // asynchronous exit notification. Idempotent remove is the stop barrier.
        // Withdraw the old IP before sandboxd can reuse it. Resume installs
        // the policy from the retained spec for its new execution.
        if self.record.spec.access.is_some() {
            let _ = self.services.drop_egress(&self.record.spec.id).await;
        }
        // Source deletion must be confirmed before releasing local resources.
        if let Err(error) = self.services.runtime.remove(&self.record.runtime.id).await {
            self.transition(Event::Fail)?;
            self.sync().await?;
            return Err(error);
        }
        self.record_stopped_runtime();
        // The stop barrier has completed; pre-pause usage is no longer current.
        self.services.metrics.remove(&self.metrics_registration);
        self.recovery_files = None;
        self.execution_files.clear();
        self.record.execution_artifacts.clear();
        self.clear_capture();
        self.release_capacity()?;
        self.record.runtime.ip = None;
        let artifact = match services.store.publish_with_policy(&staged, storage).await {
            Ok(artifact) => artifact,
            Err(error) => {
                // Staging contains the complete local recovery point, even if upload
                // failed. Restore it with a fresh execution identity before reporting failure.
                let artifact = match services.store.retain_staged(&staged).await {
                    Ok(artifact) => artifact,
                    Err(local_error) => {
                        self.transition(Event::Fail)?;
                        self.sync().await?;
                        return Err(local_error);
                    }
                };
                if let Some(old) = self.record.checkpoint.take() {
                    self.obsolete_checkpoints.push(old.artifact);
                }
                self.record.snapshot_source = None;
                self.record.checkpoint = Some(RestorePoint {
                    supports_source_ip_control,
                    mode: request.mode,
                    recovery_profile: recovery_profile.clone(),
                    origin: None,
                    id: request.operation_id.clone(),
                    artifact,
                    expires_at_unix_seconds: expires_at,
                    source_runtime_id: self.record.runtime.id.clone(),
                });
                self.transition(Event::Checkpointed)?;
                let artifact = self
                    .record
                    .checkpoint
                    .as_ref()
                    .ok_or(Error::Conflict)?
                    .artifact
                    .clone();
                let path = services.store.prepare_restore(&artifact).await?;
                if filesystem {
                    let point = self.record.checkpoint.as_ref().ok_or(Error::Conflict)?;
                    if let Err(incompatible) = self.verify_restore(point).await {
                        self.transition(Event::Fail)?;
                        self.sync().await?;
                        return Err(incompatible);
                    }
                }
                let rollback = self
                    .restore_execution(
                        &path,
                        execution,
                        adx_core::runtime::RestorePurpose::Pause,
                        Some(&request.operation_id),
                    )
                    .await
                    .map_err(|failure| failure.error);
                if self.held
                    && (rollback.is_err()
                        || self
                            .services
                            .runtime
                            .retains_checkpoint_files(&self.record.spec.runtime_class))
                {
                    self.hold_artifact(artifact.clone(), path);
                }
                if rollback.is_err() && self.record.state != EnvironmentState::Failed {
                    self.transition(Event::Fail)?;
                }
                self.sync().await?;
                rollback?;
                return Err(error);
            }
        };
        if let Some(previous) = self.record.checkpoint.take() {
            self.obsolete_checkpoints.push(previous.artifact);
        }
        self.record.snapshot_source = None;
        self.record.checkpoint = Some(RestorePoint {
            supports_source_ip_control,
            mode: request.mode,
            recovery_profile,
            origin: None,
            id: request.operation_id.clone(),
            artifact,
            // Retention starts after the storage publication, including remote upload.
            expires_at_unix_seconds: request.retention.expires_at(now()?)?,
            source_runtime_id: self.record.runtime.id.clone(),
        });
        self.transition(Event::Checkpointed)?;
        self.pause_publication_pending = true;
        self.completed(
            request.operation_id,
            request.expected_revision,
            LifecycleKind::Pause,
        );
        Ok(None)
    }

    async fn publish_paused_checkpoint(&mut self) -> Result<OperationResult> {
        for delay_ms in [200, 500, 1000, 2000] {
            match self.sync().await {
                Err(Error::Unavailable(_)) if self.durability != Some(Durability::Published) => {}
                Ok(result) if result.durability == Durability::Journaled => {}
                result => {
                    if matches!(&result, Ok(res) if res.durability == Durability::Published) {
                        self.pause_publication_pending = false;
                    }
                    return result;
                }
            }
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let result = self.sync().await;
        if matches!(&result, Ok(res) if res.durability == Durability::Published) {
            self.pause_publication_pending = false;
        }
        result
    }
    async fn restore_execution(
        &mut self,
        path: &Path,
        _accepted: &ExecutionLease,
        purpose: adx_core::runtime::RestorePurpose,
        operation_id: Option<&str>,
    ) -> std::result::Result<(), ResumeFailure> {
        // An admitted pause/resume settles under its original lease, including
        // rollback after new execution grants have been revoked.
        let previous_runtime_id = self.record.runtime.id.clone();
        let next_revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        let runtime_id = adx_core::runtime_id_for_revision(
            &self.record.spec.id,
            self.record.assignment.generation,
            next_revision,
        );
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .reserve(&runtime_id, &self.record.spec, &self.record.assignment)
            .map_err(ResumeFailure::admission)?;
        self.record.runtime.id = runtime_id;
        let previous_mode = self.record.runtime.control_auth;
        let previous_hash = self.record.runtime.control_token_hash.take();
        self.held = true;
        self.record.resources_held = true;
        self.transition(Event::Resume)?;
        self.record.failure = None;
        let initialization_timeout = if self.record.spec.execution.init_timeout_seconds > 0 {
            Duration::from_secs(self.record.spec.execution.init_timeout_seconds)
        } else {
            self.services.operation_timeout
        };
        let restore_started = Instant::now();
        let restore_deadline = tokio::time::Instant::now() + initialization_timeout;
        let mut execution_admitted = false;
        let submissions = self.submissions.clone();
        let initialization = async {
            let token = self.prepare_runtime_control(true)?;
            let execution = self
                .services
                .sink
                .prepare_execution(&self.record, &previous_runtime_id)
                .await
                .map_err(ResumeFailure::admission)?;
            execution_admitted = true;
            let launch = crate::RuntimeLaunch {
                spec: &execution,
                control: token
                    .as_deref()
                    .map_or(crate::LaunchControl::SourceIp, crate::LaunchControl::Token),
            };
            let runtime_started = Instant::now();
            let checkpoint = self
                .record
                .checkpoint
                .as_ref()
                .or(self.record.snapshot_source.as_ref())
                .ok_or(Error::Conflict)?;
            self.record.runtime.ip = Some(
                self.services
                    .runtime
                    .restore_from_with_deadline(
                        launch,
                        &self.record.runtime.id,
                        self.record.assignment.generation,
                        &self.record.assignment.devices,
                        crate::RestoreSource {
                            path,
                            mode: checkpoint.mode,
                            origin: checkpoint.origin.as_ref(),
                            purpose,
                            operation_id,
                        },
                        restore_deadline,
                    )
                    .await?,
            );
            self.bind_runtime_control_ip()?;
            let runtime_ms = runtime_started.elapsed().as_secs_f64() * 1_000.0;
            // The resumed runtime is fenced before readiness is observable,
            // mirroring the create path: the start-class directive (resume
            // or transferred recovery) carried the configuration and staged
            // it as the entry's truth before dispatch; the prior install
            // was released with the paused runtime.
            self.services.ensure_egress_ready(&self.record).await?;
            let ready_started = Instant::now();
            self.services.readiness.wait_ready(&self.record).await?;
            let readiness_ms = ready_started.elapsed().as_secs_f64() * 1_000.0;
            let route_started = Instant::now();
            self.services.activate_route(&self.record).await?;
            adx_observability::info!(
                event = "environment_restore_execution_stages",
                environment_id = %self.record.spec.id, runtime_id = %self.record.runtime.id,
                runtime_ms, readiness_ms,
                route_activate_ms = route_started.elapsed().as_secs_f64() * 1_000.0,
                total_ms = restore_started.elapsed().as_secs_f64() * 1_000.0,
                "environment restore execution stages completed"
            );
            Ok(())
        };
        let attempt = tokio::select! {
            biased;
            _ = submissions.cancelled() => Err(ResumeFailure::from(Error::Unavailable(
                "restore interrupted by accepted deletion".into(),
            ))),
            result = tokio::time::timeout_at(restore_deadline, initialization) => result.unwrap_or_else(|_| {
            let error = Error::Unavailable("restore initialization timed out".into());
            Err(if execution_admitted {
                error.into()
            } else {
                ResumeFailure::admission(error)
            })
            }),
        };
        if let Err(failure) = attempt {
            let error = &failure.error;
            if let Error::ProbeFailed(failure) = error {
                self.record.failure = Some(failure.clone().into());
            }
            match self.cleanup(EgressTeardown::Terminal).await {
                Ok(()) => {
                    self.record.runtime.ip = None;
                    if !execution_admitted
                        && matches!(error, Error::VolumeBusy(_) | Error::NoCapacity)
                    {
                        // Admission refused before granting this attempt. Keep
                        // the previous identity for the next Paused retry.
                        self.record.runtime.id = previous_runtime_id;
                        self.record.runtime.control_auth = previous_mode;
                        self.record.runtime.control_token_hash = previous_hash;
                    }
                    self.transition(Event::Rollback)?;
                }
                Err(cleanup) => {
                    self.transition(Event::Fail)?;
                    return Err(Error::Unavailable(format!(
                        "restore failed: {error}; cleanup failed: {cleanup}"
                    ))
                    .into());
                }
            }
            return Err(failure);
        }
        self.transition(Event::Ready)?;
        Ok(())
    }
    pub(super) async fn recover(
        &mut self,
        mut request: ResumeRequest,
        restore_purpose: adx_core::runtime::RestorePurpose,
    ) -> Result<OperationResult> {
        self.services.upgrade.check(
            &self.record.spec.id,
            self.record.assignment.generation,
            "recover",
        )?;
        if matches!(
            self.record.state,
            EnvironmentState::Failed | EnvironmentState::Deleted
        ) {
            return self.replay_or_sync().await;
        }
        // A Coordinator retry can carry a newer published Paused progress
        // revision. This generation's admitted operation keeps its original
        // identity, including while its input hold or Running result awaits ack.
        // Explicit resume still validates the caller's revision unchanged.
        if let Some(operation) = self
            .capture_preparation
            .as_ref()
            .map(|(operation, _, _)| operation)
            .or(self.record.last_operation.as_ref())
            .filter(|operation| {
                operation.id == request.operation_id && operation.kind == LifecycleKind::Resume
            })
        {
            if request.expected_revision != operation.expected_revision {
                let (trace_id, span_id) = adx_observability::trace::log_context();
                let mut event = serde_json::json!({
                    "event": "checkpoint recovery operation reused",
                    "environment_id": self.record.spec.id,
                    "operation_id": request.operation_id,
                    "progress_revision": request.expected_revision,
                    "operation_expected_revision": operation.expected_revision,
                });
                if !trace_id.is_empty() {
                    event["trace_id"] = trace_id.into();
                    event["span_id"] = span_id.into();
                }
                eprintln!("{event}");
            }
            request.expected_revision = operation.expected_revision;
        }
        let attempt = self.resume_attempt(request, restore_purpose).await;
        let retry_admission = attempt
            .as_ref()
            .is_err_and(|failure| failure.retry_admission);
        let result = attempt.map_err(|failure| failure.error);
        if self.submissions.deleting() || self.capture_preparation.is_some() || retry_admission {
            // Retry only local capacity refusal or a temporary execution-admission
            // error before restore_from was called. Input/Running publication and
            // uncertain cleanup retain their existing state/hold protections.
            return result;
        }
        if let Err(error) = &result {
            // Paused plus no local reservation proves this attempt did not leave
            // an execution. A Running result whose publication failed is retried
            // through the operation record, never by starting another runtime.
            if self.record.state == EnvironmentState::Paused
                && !self.held
                && !self.record.resources_held
            {
                let (trace_id, span_id) = adx_observability::trace::log_context();
                if trace_id.is_empty() {
                    eprintln!("checkpoint recovery failed: {error}");
                } else {
                    eprintln!(
                        "checkpoint recovery failed: {error} trace_id={trace_id} span_id={span_id}"
                    );
                }
                self.transition(Event::Fail)?;
                return self.sync().await;
            }
        }
        result
    }
    pub(super) async fn resume(&mut self, request: ResumeRequest) -> Result<OperationResult> {
        self.resume_attempt(request, adx_core::runtime::RestorePurpose::Pause)
            .await
            .map_err(|failure| failure.error)
    }

    async fn resume_attempt(
        &mut self,
        mut request: ResumeRequest,
        purpose: adx_core::runtime::RestorePurpose,
    ) -> std::result::Result<OperationResult, ResumeFailure> {
        // Pinning a restore input advances the record before publication. A
        // retry may confirm that revision while the same resume is still pending.
        if (request.operation_id.starts_with("task:")
            || self
                .record
                .checkpoint
                .as_ref()
                .is_some_and(|cp| cp.mode == adx_core::checkpoint::CaptureMode::Filesystem))
            && request.expected_revision == self.record.revision
        {
            if let Some((op, _, _)) = &self.capture_preparation {
                if op.kind == LifecycleKind::Resume && op.id == request.operation_id {
                    request.expected_revision = op.expected_revision;
                }
            }
        }
        if self.replay_operation(
            &request.operation_id,
            request.expected_revision,
            LifecycleKind::Resume,
        )? {
            return self.replay_or_sync().await.map_err(Into::into);
        }
        if self.record.state != EnvironmentState::Paused {
            return Err(Error::Conflict.into());
        }
        if let Some(seconds) = request.run_timeout_seconds {
            let mut policy =
                self.record.spec.run_policy.clone().ok_or_else(|| {
                    Error::Invalid("run policy required for resume duration".into())
                })?;
            policy.timeout_seconds = seconds;
            policy.validate()?;
        }
        let task = request
            .operation_id
            .starts_with("task:")
            .then_some(request.operation_id.as_str());
        let execution = self.services.upgrade.enter_scoped(
            &self.record.spec.id,
            self.record.assignment.generation,
            "resume",
            task,
        )?;
        let cp = self
            .record
            .checkpoint
            .clone()
            .or_else(|| self.record.snapshot_source.clone())
            .ok_or(Error::Conflict)?;
        if cp.expired(now()?) {
            return Err(Error::Invalid("checkpoint expired".into()).into());
        }
        let resume_started = Instant::now();
        let submissions = self.submissions.clone();
        let prepare = async {
            self.verify_restore(&cp).await.map_err(|error| {
                // Only bind deployments can need a transient Execd fetch. Keep
                // existing checkpoint and runtime failures on their original path.
                if self.record.spec.execd_bind().is_some() {
                    ResumeFailure::admission(error)
                } else {
                    error.into()
                }
            })?;
            let verify_restore_ms = resume_started.elapsed().as_secs_f64() * 1_000.0;
            let services = self.services.checkpoint.clone().ok_or(Error::Conflict)?;
            let prepare_started = Instant::now();
            let path = services
                .store
                .prepare_restore(&cp.artifact)
                .await
                .map_err(|error| ResumeFailure {
                    retry_admission: error == Error::NotFound,
                    error,
                })?;
            Ok::<_, ResumeFailure>((path, verify_restore_ms, prepare_started))
        };
        let (path, verify_restore_ms, prepare_started) = tokio::select! {
            biased;
            _ = submissions.cancelled() => {
                return Err(Error::Unavailable(
                    "restore interrupted by accepted deletion".into(),
                ).into());
            }
            result = prepare => result?,
        };
        let prepare_restore_ms = prepare_started.elapsed().as_secs_f64() * 1_000.0;
        let input_started = Instant::now();
        let already_held = self.record.execution_artifacts.contains(&cp.artifact);
        if !already_held {
            self.capture_preparation = Some((
                CompletedOperation {
                    id: request.operation_id.clone(),
                    expected_revision: request.expected_revision,
                    kind: LifecycleKind::Resume,
                },
                path.to_path_buf(),
                cp.mode,
            ));
            self.record.execution_artifacts.push(cp.artifact.clone());
            self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        }
        if self.capture_preparation.is_some()
            && self.sync().await?.durability != Durability::Published
        {
            return Err(Error::Unavailable("restore input publication pending".into()).into());
        }
        self.capture_preparation = None;
        let input_commit_ms = input_started.elapsed().as_secs_f64() * 1_000.0;
        let execution_started = Instant::now();
        let restored = self
            .restore_execution(&path, &execution, purpose, Some(&request.operation_id))
            .await;
        let restore_execution_ms = execution_started.elapsed().as_secs_f64() * 1_000.0;
        if matches!(&restored, Err(failure) if failure.error == Error::NoCapacity) && !already_held
        {
            self.record
                .execution_artifacts
                .retain(|a| a != &cp.artifact);
            self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        }
        if self.held
            && (restored.is_err()
                || self
                    .services
                    .runtime
                    .retains_checkpoint_files(&self.record.spec.runtime_class))
        {
            self.hold_artifact(cp.artifact.clone(), path);
        }
        if let Err(mut failure) = restored {
            if let Err(commit) = self.sync().await {
                failure.error = Error::Unavailable(format!(
                    "{}; result commit failed: {commit}",
                    failure.error
                ));
            }
            return Err(failure);
        }
        // Install after successful restore, before Running can establish its timer.
        // Replays and failed admissions must not stage a duration for a later run.
        if let Some(seconds) = request.run_timeout_seconds {
            self.next_run_timeout = Some(seconds);
        }
        if !already_held
            && !self
                .services
                .runtime
                .retains_checkpoint_files(&self.record.spec.runtime_class)
        {
            self.record
                .execution_artifacts
                .retain(|a| a != &cp.artifact);
        }
        // Keep the artifact through commit: a lost result must never leave Redis
        // pointing at a deleted recovery point. Expiry/delete performs later cleanup.
        self.completed(
            request.operation_id,
            request.expected_revision,
            LifecycleKind::Resume,
        );
        let commit_started = Instant::now();
        let result = self.sync().await;
        adx_observability::info!(
            event = "environment_resume_stages",
            environment_id = %self.record.spec.id, runtime_id = %self.record.runtime.id,
            verify_restore_ms, prepare_restore_ms, input_commit_ms, restore_execution_ms,
            result_commit_ms = commit_started.elapsed().as_secs_f64() * 1_000.0,
            total_ms = resume_started.elapsed().as_secs_f64() * 1_000.0,
            published = result.as_ref().is_ok_and(|result| result.durability == Durability::Published),
            "environment resume stages completed"
        );
        result.map_err(Into::into)
    }
}
