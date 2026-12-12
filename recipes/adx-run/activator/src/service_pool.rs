//! Reconcile persisted alias pool members through the public Environment API.
pub mod metrics;
pub mod route_probe;
use super::*;
use adx_agent_store::{PoolIntent, RuntimeFailureEvidence, ServiceMember, ServiceMemberPhase};
use std::collections::HashSet;

const BATCH_SIZE: usize = 32;

#[async_trait::async_trait]
pub trait RouteReadiness: Send + Sync {
    /// True only when the running generation is present in the shared Gateway route table.
    async fn is_ready(&self, tenant: &str, environment: &str, runtime: &str) -> Result<bool>;
}

impl Activator {
    pub fn start_service_pools(
        self: &Arc<Self>,
        routes: Arc<dyn RouteReadiness>,
        metrics: Option<metrics::PrometheusSource>,
    ) {
        let service = Arc::downgrade(self);
        let state = self.state.clone();
        let wake = Arc::new(tokio::sync::Notify::new());
        let reconcile = wake.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {_=ticker.tick()=>{},_=reconcile.notified()=>{}}
                let Some(service) = service.upgrade() else {
                    break;
                };
                if let Err(error) = service.reconcile_service_pools(routes.as_ref()).await {
                    tracing::warn!(%error,"Service pool scan incomplete");
                }
            }
        });
        let service = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut fallback = tokio::time::interval(Duration::from_secs(1));
            fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                let event = tokio::select! {_=state.pool_changed()=>true,_=fallback.tick()=>false};
                if event {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                let Some(service) = service.upgrade() else {
                    break;
                };
                if let Err(error) = service.plan_capacity(event, &wake).await {
                    tracing::warn!(%error,"Service capacity planning failed");
                }
            }
        });
        let service = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut previous = std::collections::BTreeMap::new();
            let mut last_period = None;
            loop {
                let Some(service) = service.upgrade() else {
                    break;
                };
                let period = match service.state.effective_pool_settings().await {
                    Ok(settings) => {
                        if last_period.replace(settings.sample_period_seconds)
                            != Some(settings.sample_period_seconds)
                        {
                            previous.clear();
                        }
                        if let Err(error) = service
                            .sample_service_capacity(metrics.as_ref(), &mut previous, &settings)
                            .await
                        {
                            tracing::warn!(%error,"Service resource sampling failed");
                        }
                        settings.sample_period_seconds
                    }
                    Err(error) => {
                        tracing::warn!(%error,"Settings unavailable");
                        1
                    }
                };
                tokio::time::sleep(Duration::from_secs(u64::from(period))).await;
            }
        });
    }
    async fn plan_capacity(&self, event: bool, wake: &tokio::sync::Notify) -> Result<()> {
        let mut cursor = None;
        loop {
            let page = self
                .state
                .service_pools(cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, pool) in page {
                cursor = Some(key);
                match self.state.plan_service_capacity(&pool).await {
                    Ok(true) => {
                        tracing::info!(tenant=%pool.config.tenant,alias=%pool.config.alias,event,"Service capacity updated");
                        wake.notify_one();
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(tenant=%pool.config.tenant,alias=%pool.config.alias,%error,"Service pool plan failed")
                    }
                }
            }
            if !more {
                return Ok(());
            }
        }
    }

    pub async fn reconcile_service_pools(&self, routes: &dyn RouteReadiness) -> Result<()> {
        let mut cursor = None;
        loop {
            let page = self
                .state
                .service_pools(cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, pool) in page {
                cursor = Some(key);
                if let Err(error) = self.reconcile_service_pool(&pool, routes).await {
                    tracing::warn!(%error, "Service alias reconciliation incomplete");
                }
            }
            if !more {
                return Ok(());
            }
        }
    }

    async fn reconcile_service_pool(
        &self,
        pool: &PoolIntent,
        routes: &dyn RouteReadiness,
    ) -> Result<()> {
        let mut members = self.observed_members(pool).await?;
        let drain_order = |member: &ServiceMember| {
            (
                !member.failed_runtime_stopped(),
                member.sessions,
                member.running_requests,
            )
        };
        members.sort_by(|a, b| {
            drain_order(a)
                .cmp(&drain_order(b))
                .then_with(|| a.binding.binding_id.cmp(&b.binding.binding_id))
        });
        for member in &members {
            let version = member.binding.template_ref.name();
            let target = pool.target_by_version.get(version).copied().unwrap_or(0);
            let active = pool
                .allocated_by_version
                .get(version)
                .copied()
                .unwrap_or(0)
                .saturating_sub(pool.draining_by_version.get(version).copied().unwrap_or(0));
            let replace_failed = member.failed_runtime_stopped();
            if replace_failed || active != target {
                self.state
                    .set_service_member_draining(member, replace_failed || active > target)
                    .await?;
            }
        }
        let mut budget = BATCH_SIZE;
        let mut cursor = None;
        for (version, target) in &pool.target_by_version {
            let allocated = pool
                .allocated_by_version
                .get(version)
                .copied()
                .unwrap_or(0)
                .saturating_sub(pool.draining_by_version.get(version).copied().unwrap_or(0));
            if budget == 0 || *target <= allocated {
                continue;
            }
            let published = self
                .state
                .published_template(&pool.config.tenant, &pool.config.template, version)
                .await?
                .ok_or(Error::NotFound)?;
            let parameters = Default::default();
            let chosen = self
                .select_template_golden(
                    &pool.config.tenant,
                    &published,
                    &parameters,
                    member_deadline(),
                )
                .await?;
            for _ in allocated..*target {
                if budget == 0
                    || self
                        .state
                        .reserve_service_member(
                            &pool.config,
                            &pool.alias_revision,
                            version,
                            chosen.as_deref(),
                        )
                        .await?
                        .is_none()
                {
                    break;
                }
                budget -= 1;
            }
        }
        loop {
            let page = self
                .state
                .service_members(&pool.config, cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, member) in page {
                cursor = Some(key);
                if let Err(error) = self.state.sweep_service_activity(&member).await {
                    tracing::warn!(%error, "Service member activity scan incomplete");
                }
                if let Err(error) = self.reconcile_service_member(&member, routes).await {
                    tracing::warn!(%error, "Service member observation incomplete");
                }
            }
            if !more {
                return self
                    .release_retired_runtime_retentions(pool, &members)
                    .await;
            }
        }
    }

    async fn release_retired_runtime_retentions(
        &self,
        pool: &PoolIntent,
        live: &[ServiceMember],
    ) -> Result<()> {
        let live: HashSet<_> = live
            .iter()
            .map(|member| member.binding.binding_id.as_str())
            .collect();
        let mut cursor = None;
        loop {
            let page = self
                .state
                .service_runtime_retentions(&pool.config, cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, proof) in page {
                cursor = Some(key);
                if !live.contains(proof.binding_id.as_str())
                    && self
                        .state
                        .service_runtime_retention_releasable(&proof)
                        .await?
                {
                    self.environment
                        .release_runtime_deletion(
                            &proof.tenant,
                            &proof.environment_id,
                            &proof.runtime_id,
                        )
                        .await?;
                    self.state.finish_service_runtime_retention(&proof).await?;
                }
            }
            if !more {
                return Ok(());
            }
        }
    }

    async fn observed_members(&self, pool: &PoolIntent) -> Result<Vec<ServiceMember>> {
        let mut cursor = None;
        let mut members = Vec::new();
        loop {
            let page = self
                .state
                .service_members(&pool.config, cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, member) in page {
                cursor = Some(key);
                members.push(member);
            }
            if !more {
                return Ok(members);
            }
        }
    }

    async fn delete_service_member(&self, member: &ServiceMember) -> Result<bool> {
        let Some((binding, member)) = self.state.begin_service_member_delete(member).await? else {
            return Ok(false);
        };
        if member.creation_started {
            match self
                .environment
                .delete(&binding.scope.tenant, &member.environment_id)
                .await
            {
                Ok(outcome) => {
                    Self::validate_observation(&binding, &binding.current, &outcome)?;
                    if outcome.phase != EnvironmentPhase::Deleted {
                        return Err(Error::OutcomeUnknown(
                            "physical member deletion not confirmed".into(),
                        ));
                    }
                }
                Err(EnvironmentError::NotFound)
                    if self.confirm_retiring_member(&member, &binding).await? => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.release_environment_associations(&binding, &binding.current)
            .await?;
        self.state.finish_service_member_delete(&member).await?;
        Ok(true)
    }

    async fn reconcile_service_member(
        &self,
        member: &ServiceMember,
        routes: &dyn RouteReadiness,
    ) -> Result<()> {
        if matches!(
            member.phase,
            ServiceMemberPhase::Draining | ServiceMemberPhase::Deleting
        ) && self.delete_service_member(member).await?
        {
            return Ok(());
        }
        if member.phase == ServiceMemberPhase::Deleting {
            return Ok(());
        }
        let Some(binding) = self.state.binding(&member.binding).await? else {
            return Err(Error::Conflict("service member Binding missing".into()));
        };
        if binding.generation != member.generation
            || binding.current.environment_id != member.environment_id
            || binding.phase != BindingPhase::Active
        {
            return Err(Error::Conflict(
                "service member Binding identity changed".into(),
            ));
        }
        let retry_create = member.runtime_id.is_none()
            && matches!(
                member.phase,
                ServiceMemberPhase::Starting | ServiceMemberPhase::Unknown
            );
        let observed = if retry_create {
            self.activate_service_member(binding.clone(), member)
                .await
                .map(Some)
        } else {
            self.environment
                .get(&member.binding.tenant, &member.environment_id)
                .await
                .map_err(Error::from)
        };
        let observed = match observed {
            Ok(observed) => observed,
            Err(error) => {
                if member.phase != ServiceMemberPhase::Starting {
                    self.state
                        .observe_service_member_route(
                            member,
                            unavailable_phase(member),
                            member.runtime_id.as_deref(),
                            false,
                        )
                        .await?;
                }
                return Err(error);
            }
        };
        let missing = observed.is_none();
        let (phase, runtime_id) = match observed {
            Some(observed) => {
                if let Err(error) =
                    Self::validate_observation(&binding, &binding.current, &observed)
                {
                    self.state
                        .observe_service_member_route(
                            member,
                            unavailable_phase(member),
                            member.runtime_id.as_deref(),
                            false,
                        )
                        .await?;
                    return Err(error);
                }
                if member.runtime_id.is_some()
                    && (matches!(
                        observed.phase,
                        EnvironmentPhase::Failed | EnvironmentPhase::Deleted
                    ) || observed
                        .runtime_id
                        .as_ref()
                        .is_some_and(|runtime| Some(runtime) != member.runtime_id.as_ref()))
                {
                    self.state
                        .mark_service_runtime_failed(member, RuntimeFailureEvidence::Unconfirmed)
                        .await?;
                    if observed.phase == EnvironmentPhase::Deleted
                        && member.runtime_id == observed.runtime_id
                    {
                        self.state
                            .mark_service_runtime_failed(
                                member,
                                RuntimeFailureEvidence::EnvironmentDeleted,
                            )
                            .await?;
                    } else if !member.old_runtime_stopped()
                        && self.confirm_member_deletion(member).await?
                    {
                        self.state
                            .mark_service_runtime_failed(
                                member,
                                RuntimeFailureEvidence::RuntimeStopped,
                            )
                            .await?;
                    }
                    if let Some(current) = self
                        .state
                        .service_member_by_binding(&member.binding)
                        .await?
                    {
                        let (phase, runtime) =
                            project_service_member(&observed, &current, routes).await;
                        self.state
                            .observe_service_member_route(
                                &current,
                                if current.phase == ServiceMemberPhase::Draining {
                                    current.phase
                                } else {
                                    phase
                                },
                                runtime.as_deref(),
                                phase == ServiceMemberPhase::Ready,
                            )
                            .await?;
                    }
                    return Ok(());
                }
                project_service_member(&observed, member, routes).await
            }
            None => (ServiceMemberPhase::Unknown, member.runtime_id.clone()),
        };
        if phase == ServiceMemberPhase::Ready && !member.runtime_deletion_retained {
            let runtime = runtime_id.as_deref().ok_or_else(|| {
                Error::Conflict("routable service member lost its runtime ID".into())
            })?;
            // Persist this identity before the Platform can retain anything for
            // it, so a concurrent retirement knows which retention to release.
            if member.runtime_id.is_none() {
                self.state
                    .observe_service_member_route(
                        member,
                        unavailable_phase(member),
                        Some(runtime),
                        false,
                    )
                    .await?;
                return Ok(());
            }
            if !self
                .state
                .track_service_runtime_deletion(member, runtime)
                .await?
            {
                return Ok(());
            }
            self.environment
                .retain_runtime_deletion(&member.binding.tenant, &member.environment_id, runtime)
                .await?;
        }
        self.state
            .observe_service_member_route(
                member,
                if member.phase == ServiceMemberPhase::Draining {
                    member.phase
                } else {
                    phase
                },
                runtime_id.as_deref(),
                phase == ServiceMemberPhase::Ready,
            )
            .await?;
        if missing && !member.old_runtime_stopped() && self.confirm_member_deletion(member).await? {
            self.state
                .mark_service_runtime_failed(member, RuntimeFailureEvidence::RuntimeStopped)
                .await?;
        }
        Ok(())
    }

    async fn confirm_retiring_member(
        &self,
        member: &ServiceMember,
        binding: &AgentBinding,
    ) -> Result<bool> {
        if member.old_runtime_stopped() {
            return Ok(true);
        }
        if member.runtime_id.is_some() {
            return self.confirm_member_deletion(member).await;
        }
        let attempt = member.creation_attempt.unwrap_or_else(|| {
            binding
                .creation_attempts
                .get(&member.environment_id)
                .map_or(0, |attempt| attempt.number)
        });
        Ok(self
            .environment
            .confirm_failed_creation_cleanup(&binding.scope.tenant, &member.environment_id, attempt)
            .await?)
    }

    pub(crate) async fn confirm_member_deletion(&self, member: &ServiceMember) -> Result<bool> {
        let Some(runtime_id) = &member.runtime_id else {
            return Ok(false);
        };
        Ok(self
            .environment
            .confirm_runtime_deletion(&member.binding.tenant, &member.environment_id, runtime_id)
            .await?)
    }

    async fn activate_service_member(
        &self,
        binding: AgentBinding,
        member: &ServiceMember,
    ) -> Result<EnvironmentObservation> {
        let deadline = member_deadline();
        let binding = self.settle_snapshot(binding, false, deadline).await?;
        let published = self
            .state
            .published_template(
                &binding.scope.tenant,
                &binding.scope.template,
                &binding.current.version,
            )
            .await?
            .ok_or(Error::NotFound)?;
        let execution = Self::binding_execution(&published, &binding.parameters, &binding.current)?;
        self.environment.validate_execution(&execution)?;
        let volumes =
            creation::definitions(&published.template, &binding.parameters, &execution.mounts)?;
        self.activate_environment(
            &binding,
            &binding.current,
            execution,
            &volumes,
            deadline,
            Some(member),
        )
        .await
        .map(|(observed, _)| observed)
    }
}

async fn project_service_member(
    observed: &EnvironmentObservation,
    member: &ServiceMember,
    routes: &dyn RouteReadiness,
) -> (ServiceMemberPhase, Option<String>) {
    if member.runtime_id.is_some() && member.runtime_id != observed.runtime_id {
        return (ServiceMemberPhase::Unknown, member.runtime_id.clone());
    }
    let phase = match observed.phase {
        EnvironmentPhase::Creating => ServiceMemberPhase::Starting,
        EnvironmentPhase::Running if !observed.ready => ServiceMemberPhase::Starting,
        EnvironmentPhase::Running => match &observed.runtime_id {
            Some(runtime)
                if routes
                    .is_ready(&observed.tenant, &observed.id, runtime)
                    .await
                    .unwrap_or(false) =>
            {
                ServiceMemberPhase::Ready
            }
            _ => ServiceMemberPhase::Unknown,
        },
        EnvironmentPhase::Failed | EnvironmentPhase::Deleted => ServiceMemberPhase::Failed,
        _ => ServiceMemberPhase::Unknown,
    };
    (phase, observed.runtime_id.clone())
}

fn unavailable_phase(member: &ServiceMember) -> ServiceMemberPhase {
    if member.phase == ServiceMemberPhase::Draining {
        member.phase
    } else {
        ServiceMemberPhase::Unknown
    }
}

fn member_deadline() -> u64 {
    adx_agent_core::transport::capped_deadline(
        None,
        adx_agent_core::limits::ENVIRONMENT_REQUEST_TIMEOUT,
    )
}
