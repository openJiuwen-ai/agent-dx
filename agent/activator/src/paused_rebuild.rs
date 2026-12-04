//! Request-driven reallocation after Platform-confirmed retirement.
//! Runtime health, expiry and volume restoration remain Platform responsibilities.
use super::*;
use adx_agent_core::CandidatePurpose;
use adx_core::environment_lifecycle::{Availability, ObservationOperation};

impl Activator {
    pub(super) fn binding_owner(binding: &AgentBinding) -> String {
        format!("binding-{}", binding.generation)
    }

    pub(super) async fn enroll_allocation(
        &self,
        binding: &AgentBinding,
        environment: &EnvironmentRef,
    ) -> Result<AgentBinding> {
        let retain = self.paused_rebuild_enabled
            // Retention belongs to the Binding lifecycle. A later process may
            // disable reconstruction while still upgrading an enrolled Binding.
            || binding.current.observation_retained
            || environment.observation_retained
            || binding.secondary.as_ref().is_some_and(|s| {
                s.purpose == CandidatePurpose::PausedRebuild
                    && s.environment.environment_id == environment.environment_id
            });
        let binding = if retain {
            self.state
                .retain_environment_observation(binding, &environment.environment_id)
                .await?
        } else {
            binding.clone()
        };
        let environment = if binding.current.environment_id == environment.environment_id {
            &binding.current
        } else {
            &binding
                .secondary
                .as_ref()
                .filter(|s| s.environment.environment_id == environment.environment_id)
                .ok_or_else(|| Error::Conflict("allocation changed before enrollment".into()))?
                .environment
        };
        if retain {
            // Enroll pre-existing allocations before acknowledging retention.
            // A live GET bypasses creation, so it cannot establish these owners.
            let template = self
                .template(
                    &binding.scope.tenant,
                    &binding.scope.template,
                    &environment.version,
                )
                .await?;
            for volume in template
                .render_volumes(&binding.parameters)
                .map_err(Error::Invalid)?
            {
                if let Some(uid) = binding.volumes.get(&volume.id) {
                    self.environment
                        .retain_volume(
                            &binding.scope.tenant,
                            &Self::binding_owner(&binding),
                            &volume,
                            uid,
                        )
                        .await?;
                }
            }
            let view = self
                .environment
                .observe_environment(
                    &binding.scope.tenant,
                    &environment.environment_id,
                    &Self::binding_owner(&binding),
                    ObservationOperation::Retain,
                    environment.observation_pending,
                )
                .await?;
            if view.tenant_id != binding.scope.tenant
                || view.environment_id != environment.environment_id
            {
                return Err(Error::Unavailable(
                    "Environment observation identity mismatch".into(),
                ));
            }
        }
        self.state
            .finish_environment_observation(&binding, &environment.environment_id, retain)
            .await
            .map_err(Into::into)
    }

    pub(super) async fn prepare_demand_target(
        &self,
        mut binding: AgentBinding,
        deadline: u64,
    ) -> Result<AgentBinding> {
        let generation = binding.generation.clone();
        loop {
            if binding.generation != generation {
                return Err(Error::Conflict(
                    "Binding lifecycle changed during reconstruction".into(),
                ));
            }
            if binding.phase != BindingPhase::Active {
                return Err(Error::Conflict("binding is deleting".into()));
            }
            if adx_agent_core::unix_time_millis() >= deadline {
                return Err(Error::OutcomeUnknown(
                    "Binding reconstruction remains pending".into(),
                ));
            }
            if binding
                .secondary
                .as_ref()
                .is_some_and(|s| s.purpose == CandidatePurpose::PausedRebuild)
            {
                match self.reconcile_binding(&binding.scope, deadline).await {
                    Ok(_) | Err(Error::Conflict(_)) => (),
                    Err(error) => return Err(error),
                }
                binding = self
                    .state
                    .binding(&binding.scope)
                    .await?
                    .ok_or(Error::NotFound)?;
                if binding
                    .secondary
                    .as_ref()
                    .is_some_and(|s| s.purpose == CandidatePurpose::PausedRebuild)
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            }
            binding = match self.enroll_allocation(&binding, &binding.current).await {
                Ok(enrolled) => enrolled,
                Err(Error::Conflict(_)) => {
                    binding = self
                        .state
                        .binding(&binding.scope)
                        .await?
                        .ok_or(Error::NotFound)?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if !binding.current.observation_retained {
                return Ok(binding);
            }
            let view = self
                .environment
                .observe_environment(
                    &binding.scope.tenant,
                    &binding.current.environment_id,
                    &Self::binding_owner(&binding),
                    ObservationOperation::Query,
                    false,
                )
                .await?;
            if view.tenant_id != binding.scope.tenant
                || view.environment_id != binding.current.environment_id
            {
                return Err(Error::Unavailable(
                    "Environment observation identity mismatch".into(),
                ));
            }
            if view.availability == Availability::Retiring {
                tokio::time::sleep(Duration::from_millis(50)).await;
                binding = self
                    .state
                    .binding(&binding.scope)
                    .await?
                    .ok_or(Error::NotFound)?;
                continue;
            }
            if view.availability != Availability::Retired {
                return Ok(binding);
            }
            if !self.paused_rebuild_enabled || !view.pause_retention_expired {
                return Err(Error::Conflict(
                    "Environment retired; automatic reconstruction is unavailable for this result"
                        .into(),
                ));
            }
            if binding.secondary.is_some() {
                match self.reconcile_binding(&binding.scope, deadline).await {
                    Ok(_) | Err(Error::Conflict(_)) => (),
                    Err(error) => return Err(error),
                }
            } else {
                match self.state.prepare_paused_rebuild(&binding).await {
                    Ok(prepared) => binding = prepared,
                    Err(adx_agent_store::Error::Conflict(_)) => (),
                    Err(error) => return Err(error.into()),
                }
            }
            binding = self
                .state
                .binding(&binding.scope)
                .await?
                .ok_or(Error::NotFound)?;
        }
    }
}
