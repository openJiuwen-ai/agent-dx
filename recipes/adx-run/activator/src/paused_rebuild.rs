//! Request-driven replacement of a previously created, authoritatively absent execution.
//! Runtime health, expiry and volume restoration remain Platform responsibilities.
use super::*;

pub(super) enum DemandTarget {
    Current(Option<EnvironmentObservation>),
    Starting(EnvironmentObservation),
    Deferred,
}

#[derive(Clone, Copy)]
pub(super) struct DemandFence<'a> {
    pub(super) generation: &'a str,
    pub(super) replacement_id: Option<&'a str>,
}

impl DemandFence<'_> {
    pub(super) fn check(self, binding: &AgentBinding) -> Result<()> {
        if binding.generation != self.generation || binding.phase != BindingPhase::Active {
            return Err(Error::Conflict(
                "Binding lifecycle changed during reconstruction".into(),
            ));
        }
        if self.replacement_id.is_some_and(|id| {
            binding.current.environment_id != id
                && binding.secondary.as_ref().is_none_or(|secondary| {
                    secondary.intent != SecondaryIntent::Preparing
                        || secondary.environment.environment_id != id
                })
        }) {
            return Err(Error::Conflict(
                "Replacement Environment changed while waiting".into(),
            ));
        }
        Ok(())
    }
}

impl Activator {
    pub(super) fn binding_owner(binding: &AgentBinding) -> String {
        format!("binding-{}", binding.generation)
    }

    pub(super) async fn prepare_demand_target(
        &self,
        mut binding: AgentBinding,
        deadline: u64,
        explicit_wait_ready: Option<bool>,
    ) -> Result<(AgentBinding, DemandTarget)> {
        let wait_ready = explicit_wait_ready == Some(true);
        let wait_deadline = wait_ready.then(|| {
            Instant::now()
                + adx_agent_core::transport::remaining_time(deadline)
                    .saturating_sub(ACTIVATION_DEADLINE_RESERVE)
        });
        let generation = binding.generation.clone();
        let mut replacement_id = None;
        let mut contention_interval = ACTIVATION_POLL_INTERVAL;
        loop {
            let fence = DemandFence {
                generation: &generation,
                replacement_id: replacement_id.as_deref(),
            };
            fence.check(&binding)?;
            if adx_agent_core::unix_time_millis() >= deadline {
                return Err(Error::OutcomeUnknown(
                    "Binding reconstruction remains pending".into(),
                ));
            }
            let mut retirement_error = None;
            if fence.replacement_id != Some(binding.current.environment_id.as_str())
                && binding.secondary.as_ref().is_some_and(|s| {
                    s.intent == SecondaryIntent::Preparing
                        && s.environment.version == binding.current.version
                })
            {
                let mut rebuild = RebuildBackoff::default();
                let result = self
                    .reconcile_step(&binding.scope, deadline, &mut rebuild, true, Some(fence))
                    .await;
                match &result {
                    Ok(ReconcileStep::Starting(observed))
                        if wait_ready && replacement_id.is_none() =>
                    {
                        replacement_id = Some(observed.id.clone());
                    }
                    Ok(ReconcileStep::Replaced(successor)) => {
                        replacement_id = Some(successor.clone());
                    }
                    _ => (),
                }
                let fence = DemandFence {
                    generation: &generation,
                    replacement_id: replacement_id.as_deref(),
                };
                binding = self
                    .state
                    .binding(&binding.scope)
                    .await?
                    .ok_or_else(|| Error::Conflict("Binding no longer exists".into()))?;
                fence.check(&binding)?;
                let starting = match result {
                    Ok(ReconcileStep::Starting(observed)) => Some(observed),
                    Ok(_) | Err(ReconcileFailure::Store(adx_agent_store::Error::Conflict(_))) => {
                        None
                    }
                    Err(error)
                        if binding
                            .secondary
                            .as_ref()
                            .is_some_and(|s| s.intent == SecondaryIntent::Retiring) =>
                    {
                        retirement_error = Some(error.into_agent());
                        None
                    }
                    Err(error) => return Err(error.into_agent()),
                };
                if let Some(candidate) = binding.secondary.as_ref().filter(|s| {
                    s.intent == SecondaryIntent::Preparing
                        && s.environment.version == binding.current.version
                        && fence
                            .replacement_id
                            .is_none_or(|id| id == s.environment.environment_id)
                }) {
                    if let Some(mut observed) =
                        starting.filter(|value| value.id == candidate.environment.environment_id)
                    {
                        if !wait_ready {
                            observed.ready = false;
                            return Ok((binding, DemandTarget::Starting(*observed)));
                        }
                        let result = self
                            .await_creation(&binding, &candidate.environment, deadline, true)
                            .await?;
                        binding =
                            self.state.binding(&binding.scope).await?.ok_or_else(|| {
                                Error::Conflict("Binding no longer exists".into())
                            })?;
                        fence.check(&binding)?;
                        match result {
                            Polled::TooLate => return Err(not_ready()),
                            Polled::Observed(Some(observed))
                                if !matches!(
                                    observed.phase,
                                    EnvironmentPhase::Failed | EnvironmentPhase::Deleted
                                ) => {}
                            Polled::Observed(None)
                                if fence.replacement_id.is_some_and(|id| {
                                    binding
                                        .creation_attempts
                                        .get(id)
                                        .is_some_and(|attempt| attempt.acknowledged)
                                }) => {}
                            Polled::Observed(_) => {
                                return Err(Error::Conflict(
                                    "Replacement Environment failed or was deleted while waiting"
                                        .into(),
                                ))
                            }
                        }
                        continue;
                    } else if let Some(retry_at) = rebuild.retry_at() {
                        // Wait for this process's retry time, checking the Binding
                        // at the readiness cadence in case another Activator promoted it.
                        if explicit_wait_ready == Some(false) {
                            return Ok((binding, DemandTarget::Deferred));
                        }
                        binding = self
                            .await_rebuild_retry(binding, retry_at, wait_deadline)
                            .await?;
                        continue;
                    } else {
                        // A competing round can be inside Platform I/O. Recheck
                        // at the normal polling cadence without queuing behind DELETE.
                        tokio::time::sleep(contention_interval).await;
                        contention_interval = contention_interval
                            .saturating_mul(2)
                            .min(ACTIVATION_POLL_MAX_INTERVAL);
                    }
                    binding = self
                        .state
                        .binding(&binding.scope)
                        .await?
                        .ok_or_else(|| Error::Conflict("Binding no longer exists".into()))?;
                    continue;
                }
            }
            if !binding
                .creation_attempts
                .get(&binding.current.environment_id)
                .is_some_and(|attempt| attempt.acknowledged)
            {
                return Ok((binding, DemandTarget::Current(None)));
            }
            if let Some(observed) = self
                .environment
                .get(&binding.scope.tenant, &binding.current.environment_id)
                .await?
            {
                if let Some(error) = retirement_error {
                    tracing::warn!(%error, "old Environment cleanup remains pending");
                }
                return Ok((binding, DemandTarget::Current(Some(observed))));
            }
            if replacement_id.is_some() {
                return Err(Error::Conflict(
                    "Replacement Environment disappeared while waiting".into(),
                ));
            }
            // Preparing may have already tried DELETE and left Retiring.
            // A missing current does not authorize a second cleanup this round.
            if let Some(error) = retirement_error {
                return Err(error);
            }
            if binding.secondary.is_some() {
                match self
                    .reconcile_step(
                        &binding.scope,
                        deadline,
                        &mut RebuildBackoff::default(),
                        false,
                        Some(DemandFence {
                            generation: &generation,
                            replacement_id: None,
                        }),
                    )
                    .await
                {
                    Ok(_) | Err(ReconcileFailure::Store(adx_agent_store::Error::Conflict(_))) => (),
                    Err(error) => return Err(error.into_agent()),
                }
            } else {
                match self.state.prepare_paused_rebuild(&binding).await {
                    Ok(_) | Err(adx_agent_store::Error::Conflict(_)) => (),
                    Err(error) => return Err(error.into()),
                }
            }
            let next = self
                .state
                .binding(&binding.scope)
                .await?
                .ok_or(Error::NotFound)?;
            if next.generation == binding.generation
                && next.phase == BindingPhase::Active
                && next.current == binding.current
                && next.secondary == binding.secondary
            {
                return Err(Error::NotReady(
                    "replacement Environment is not ready; retry same Binding".into(),
                ));
            }
            binding = next;
        }
    }

    async fn await_rebuild_retry(
        &self,
        binding: AgentBinding,
        retry_at: Instant,
        wait_deadline: Option<Instant>,
    ) -> Result<AgentBinding> {
        let mut interval = ACTIVATION_POLL_INTERVAL;
        loop {
            let now = Instant::now();
            if wait_deadline.is_some_and(|deadline| now >= deadline) {
                return Err(not_ready());
            }
            let next_check = retry_at.min(now + interval);
            tokio::time::sleep_until(wait_deadline.map_or(next_check, |at| at.min(next_check)))
                .await;
            let read = self.state.binding(&binding.scope);
            let latest = match wait_deadline {
                Some(at) => tokio::time::timeout_at(at, read)
                    .await
                    .map_err(|_| not_ready())?,
                None => read.await,
            }?
            .ok_or_else(|| Error::Conflict("Binding no longer exists".into()))?;
            if latest != binding || Instant::now() >= retry_at {
                return Ok(latest);
            }
            interval = interval.saturating_mul(2).min(ACTIVATION_POLL_MAX_INTERVAL);
        }
    }
}
