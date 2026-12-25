//! Confirmed cancellation or a terminal absent current advances the saved attempt.
//! Terminal secondary conflicts propagate for allocation replacement checks.
use super::*;
use adx_agent_core::{
    environment::{CreateEnvironment, ExecutionSpec},
    mounts::{Mount, Parameters},
    volumes::VolumeSpec,
};
use adx_agent_store::ServiceMember;
use std::collections::BTreeMap;

enum CreationStep {
    Observed(EnvironmentObservation),
    Deferred(u64),
    PreviousEnvironmentActive,
    AttemptChanged,
}

pub(super) fn definitions(
    template: &TemplateVersion,
    parameters: &Parameters,
    mounts: &[Mount],
) -> Result<Vec<VolumeSpec>> {
    let volumes = template
        .render_volumes(parameters)
        .map_err(Error::Invalid)?;
    for mount in mounts {
        if let Some(id) = &mount.volume_id {
            if !volumes.iter().any(|volume| &volume.id == id) {
                return Err(Error::Invalid(
                    "mount references an undeclared Volume".into(),
                ));
            }
        }
    }
    Ok(volumes)
}
impl Activator {
    async fn defer_creation(
        &self,
        binding: &AgentBinding,
        environment: &EnvironmentRef,
        attempt: &adx_agent_core::CreationAttempt,
        advance_attempt: bool,
    ) -> Result<EnvironmentObservation> {
        let saved = self
            .state
            .defer_creation(
                binding,
                environment,
                attempt,
                advance_attempt,
                adx_agent_core::unix_time_millis(),
            )
            .await?;
        let retry_after_unix_ms = saved
            .creation_attempts
            .get(&environment.environment_id)
            .ok_or_else(|| Error::Conflict("creation attempt changed".into()))?
            .retry_after_unix_ms;
        Err(Error::CreationDeferred {
            retry_after_unix_ms,
        })
    }

    pub(super) async fn activate_environment(
        &self,
        binding: &AgentBinding,
        (environment, mut prefetched): (&EnvironmentRef, Option<EnvironmentObservation>),
        mut execution: ExecutionSpec,
        volumes: &[VolumeSpec],
        deadline: u64,
        member: Option<&ServiceMember>,
    ) -> Result<(EnvironmentObservation, Option<EnvironmentPhase>)> {
        let deadline_at = Instant::now()
            .checked_add(Duration::from_millis(
                deadline.saturating_sub(adx_agent_core::unix_time_millis()),
            ))
            .ok_or_else(|| Error::Invalid("activation deadline is out of range".into()))?;
        let mut fixed: BTreeMap<String, String> = binding.volumes.clone();
        let mut backoff = 50_u64;
        // 激活前的首个观察（M2-4 启动模式判定）：既有环境给出前态，新建环境为 None。
        let mut pre_phase: Option<EnvironmentPhase> = None;
        loop {
            if !self.reference_is_active(binding, environment).await? {
                return Err(Error::Conflict("binding changed during activation".into()));
            }
            let saved = self
                .state
                .binding(&binding.scope)
                .await?
                .ok_or(Error::NotFound)?;
            let attempt = saved
                .creation_attempts
                .get(&environment.environment_id)
                .cloned()
                .unwrap_or_default();
            let remaining = deadline_at.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::OutcomeUnknown(
                    "activation deadline expired; query the same AgentBinding".into(),
                ));
            }
            let result = tokio::time::timeout(remaining, async {
                // An existing execution belongs to Platform, including startup, restart,
                // recovery and failure. No status of an existing Env authorizes recreation.
                let observed = match prefetched.take() {
                    Some(observed) => Some(observed),
                    None => {
                        self.environment
                            .get(&binding.scope.tenant, &environment.environment_id)
                            .await?
                    }
                };
                if let Some(observed) = observed {
                    if pre_phase.is_none() {
                        pre_phase = Some(observed.phase);
                    }
                    return Ok(CreationStep::Observed(observed));
                }
                if attempt.acknowledged {
                    return Err(EnvironmentError::Conflict(
                        "confirmed allocation is absent".into(),
                    ));
                }
                if attempt.retry_after_unix_ms > adx_agent_core::unix_time_millis() {
                    return Ok(CreationStep::Deferred(attempt.retry_after_unix_ms));
                }
                // Every upgrade waits for the previous execution to pause, before
                // its first creation as well as retries, regardless of Volume mode.
                // Platform remains authoritative for actual resource/Volume admission.
                // Reuses the switch-time dormant check so both gates share one definition.
                if binding.current != *environment
                    && !previous_environment_dormant(
                        &*self.environment,
                        &binding.scope.tenant,
                        &binding.current.environment_id,
                    )
                    .await?
                {
                    return Ok(CreationStep::PreviousEnvironmentActive);
                }
                for volume in volumes {
                    if member.is_none() && fixed.contains_key(&volume.id) {
                        // Platform validates this saved UID when pinning the mount.
                        // Rebuilding must never Ensure a replacement empty volume.
                        continue;
                    }
                    let owner = if member.is_none() {
                        Self::binding_owner(binding)
                    } else {
                        environment.environment_id.clone()
                    };
                    let reference = self
                        .environment
                        .ensure_volume(&binding.scope.tenant, &owner, volume)
                        .await?;
                    if reference.id != volume.id
                        || fixed
                            .get(&reference.id)
                            .is_some_and(|uid| uid != &reference.uid)
                    {
                        return Err(EnvironmentError::Conflict(
                            "fixed Volume identity changed during activation".into(),
                        ));
                    }
                    fixed.insert(reference.id, reference.uid);
                }
                self.state
                    .fix_volumes(binding, &fixed)
                    .await
                    .map_err(|error| EnvironmentError::Conflict(error.to_string()))?;
                let current = self
                    .state
                    .binding(&binding.scope)
                    .await
                    .map_err(|error| EnvironmentError::Unavailable(error.to_string()))?
                    .ok_or(EnvironmentError::NotFound)?;
                if !self
                    .reference_is_active(binding, environment)
                    .await
                    .map_err(|error| EnvironmentError::Unavailable(error.to_string()))?
                {
                    return Err(EnvironmentError::Conflict(
                        "binding changed during activation".into(),
                    ));
                }
                if current
                    .creation_attempts
                    .get(&environment.environment_id)
                    .cloned()
                    .unwrap_or_default()
                    != attempt
                {
                    return Ok(CreationStep::AttemptChanged);
                }
                for mount in &mut execution.mounts {
                    if let Some(id) = &mount.volume_id {
                        mount.volume_uid = Some(
                            fixed
                                .get(id)
                                .ok_or_else(|| {
                                    EnvironmentError::Invalid("Volume reference missing".into())
                                })?
                                .clone(),
                        );
                    }
                }
                if let Some(member) = member {
                    if !self
                        .state
                        .mark_service_creation_started(member, &attempt)
                        .await
                        .map_err(|error| EnvironmentError::Unavailable(error.to_string()))?
                    {
                        return Err(EnvironmentError::Conflict(
                            "service member stopped accepting creates".into(),
                        ));
                    }
                }
                // The Environment API validates cached success before replaying it.
                self.environment
                    .create(&CreateEnvironment {
                        id: environment.environment_id.clone(),
                        tenant: binding.scope.tenant.clone(),
                        execution: execution.clone(),
                        deadline_unix_ms: Some(deadline),
                        creation_attempt: attempt.number,
                    })
                    .await
                    .map(CreationStep::Observed)
            })
            .await
            .map_err(|_| {
                Error::OutcomeUnknown(
                    "activation response deadline expired; query the same AgentBinding".into(),
                )
            })?;
            match result {
                Ok(CreationStep::Observed(observed)) => {
                    Self::validate_observation(binding, environment, &observed)?;
                    if member.is_none()
                        && matches!(
                            observed.phase,
                            EnvironmentPhase::Running
                                | EnvironmentPhase::Paused
                                | EnvironmentPhase::Pausing
                                | EnvironmentPhase::Resuming
                        )
                    {
                        self.state
                            .acknowledge_creation(binding, environment)
                            .await?;
                    }
                    return Ok((observed, pre_phase));
                }
                Ok(CreationStep::AttemptChanged) => continue,
                Ok(CreationStep::Deferred(retry_after_unix_ms)) => {
                    return Err(Error::CreationDeferred {
                        retry_after_unix_ms,
                    });
                }
                Ok(CreationStep::PreviousEnvironmentActive) => {
                    return self
                        .defer_creation(&saved, environment, &attempt, false)
                        .await
                        .map(|observed| (observed, pre_phase))
                }
                Err(EnvironmentError::CreationFailed) => {
                    if let Some(member) = member {
                        self.state.fence_service_member(member).await?;
                    }
                    return Err(EnvironmentError::CreationFailed.into());
                }
                Err(EnvironmentError::SchedulingCancelled(failure)) => {
                    tracing::debug!(
                        environment_id = %environment.environment_id,
                        attempt = attempt.number,
                        ?failure,
                        "creation queue cancelled before assignment; deferring the next attempt"
                    );
                    return self
                        .defer_creation(&saved, environment, &attempt, true)
                        .await
                        .map(|observed| (observed, pre_phase));
                }
                Err(EnvironmentError::Conflict(reason))
                    if environment == &binding.current
                        && reason == adx_error::CREATE_TERMINAL_MESSAGE =>
                {
                    // Neither GET 404 nor an arbitrary 409 permits another request.
                    // The original CREATE must be confirmed terminal, and the
                    // current public identity must still be absent.
                    let confirmation = tokio::time::timeout_at(
                        deadline_at,
                        self.environment
                            .get(&binding.scope.tenant, &environment.environment_id),
                    )
                    .await
                    .map_err(|_| {
                        Error::OutcomeUnknown(
                            "terminal CREATE confirmation timed out; retain request identity"
                                .into(),
                        )
                    })??;
                    if confirmation.is_some() {
                        return Err(Error::Conflict(
                            "terminal CREATE still has an Env; retain request identity".into(),
                        ));
                    }
                    // The persisted number identifies requests across the Env's lifetime,
                    // including queue cancellations; it is not a recovery retry budget.
                    tracing::warn!(
                        environment_id = %environment.environment_id,
                        attempt = attempt.number,
                        "terminal CREATE confirmed and Env absent; advancing request identity"
                    );
                    return self
                        .defer_creation(&saved, environment, &attempt, true)
                        .await
                        .map(|observed| (observed, pre_phase));
                }
                Err(EnvironmentError::Unavailable(_) | EnvironmentError::OutcomeUnknown(_)) => {
                    let remaining = deadline_at.saturating_duration_since(Instant::now());
                    let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0]) % 50;
                    tokio::time::sleep(Duration::from_millis(backoff + jitter).min(remaining))
                        .await;
                    backoff = (backoff * 2).min(1000);
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}
