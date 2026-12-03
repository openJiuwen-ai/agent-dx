//! Request-driven replacement of a previously created, authoritatively absent execution.
//! Runtime health, expiry and volume restoration remain Platform responsibilities.
use super::*;

impl Activator {
    pub(super) fn binding_owner(binding: &AgentBinding) -> String {
        format!("binding-{}", binding.generation)
    }

    pub(super) async fn prepare_demand_target(
        &self,
        mut binding: AgentBinding,
        deadline: u64,
    ) -> Result<(AgentBinding, Option<EnvironmentObservation>)> {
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
                .is_some_and(|s| s.environment.version == binding.current.version)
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
                    .is_some_and(|s| s.environment.version == binding.current.version)
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                continue;
            }
            if !binding
                .creation_attempts
                .get(&binding.current.environment_id)
                .is_some_and(|attempt| attempt.acknowledged)
            {
                return Ok((binding, None));
            }
            if let Some(observed) = self
                .environment
                .get(&binding.scope.tenant, &binding.current.environment_id)
                .await?
            {
                return Ok((binding, Some(observed)));
            }
            if binding.secondary.is_some() {
                match self.reconcile_binding(&binding.scope, deadline).await {
                    Ok(_) | Err(Error::Conflict(_)) => (),
                    Err(error) => return Err(error),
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
}
