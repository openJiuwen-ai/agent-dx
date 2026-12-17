//! Reconcile persisted alias pool members through the public Environment API.
pub mod metrics;
use super::*;
use adx_agent_store::{PoolIntent, ServiceMember, ServiceMemberPhase};
use std::collections::BTreeMap;
use tokio::{sync::mpsc, time::Instant};
type PoolKey = [String; 3];

const BATCH_SIZE: usize = 32;

impl Activator {
    pub fn start_service_pools(self: &Arc<Self>, metrics: Option<metrics::PrometheusSource>) {
        let service = Arc::downgrade(self);
        let mut events = self.state.pool_changes();
        let (wake, mut reconcile) = mpsc::channel::<PoolKey>(1024);
        tokio::spawn(async move {
            let mut next_alert = Instant::now();
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                let key =
                    tokio::select! { _=ticker.tick()=>None, Some(key)=reconcile.recv()=>Some(key) };
                let Some(service) = service.upgrade() else {
                    break;
                };
                let mut cutoff = None;
                if key.is_none() && Instant::now() >= next_alert {
                    next_alert = Instant::now() + Duration::from_secs(10);
                    if let (Ok(settings), Ok(now)) = tokio::join!(
                        service.state.effective_pool_settings(),
                        service.state.service_time_ms()
                    ) {
                        cutoff = now.checked_sub(u64::from(settings.drain_alert_seconds) * 1000);
                    }
                }
                if let Err(error) = service.reconcile_pools(key, cutoff).await {
                    tracing::warn!(%error,"Service pool reconciliation incomplete");
                }
            }
        });
        let service = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut fallback = tokio::time::interval(Duration::from_secs(1));
            fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut pending = BTreeMap::<PoolKey, Instant>::new();
            loop {
                let next = pending
                    .iter()
                    .min_by_key(|(_, t)| **t)
                    .map(|(k, t)| (k.clone(), *t));
                let scope = tokio::select! {
                    _=fallback.tick()=>None,
                    _=tokio::time::sleep_until(next.as_ref().map_or_else(Instant::now,|(_,t)|*t)),if next.is_some()=>{
                        let Some((key,_))=next else{continue;};
                        pending.remove(&key);
                        Some(key)
                    }
                    event=events.recv()=>{
                        match event{
                            Ok(key)=>{pending.entry(key).or_insert_with(|| Instant::now()+Duration::from_millis(100));}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_))=>{}
                            Err(_)=>break,
                        }
                        continue;
                    }
                };
                let Some(service) = service.upgrade() else {
                    break;
                };
                if let Err(error) = service.plan_capacity(scope, &wake).await {
                    tracing::warn!(%error,"Service capacity planning failed");
                }
            }
        });
        let Some(source) = metrics else { return };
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
                            .sample_service_capacity(&source, &mut previous, &settings)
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
    async fn plan_capacity(
        &self,
        scope: Option<PoolKey>,
        wake: &mpsc::Sender<PoolKey>,
    ) -> Result<()> {
        let event = scope.is_some();
        self.visit_pools(scope, |pool| async move {
            if self.state.plan_service_capacity(&pool).await? {
                let c = pool.config;
                tracing::info!(tenant=%c.tenant,alias=%c.alias,event,"Service capacity updated");
                // Lifecycle reconciliation has its own periodic scan if its channel is full.
                let _ = wake.try_send([c.tenant, c.template, c.alias]);
            }
            Ok(())
        })
        .await
    }
    pub async fn reconcile_service_pools(&self) -> Result<()> {
        self.reconcile_pools(None, None).await
    }
    async fn reconcile_pools(&self, scope: Option<PoolKey>, cutoff: Option<u64>) -> Result<()> {
        self.visit_pools(scope, |pool| async move {
            self.reconcile_service_pool(&pool, cutoff).await
        })
        .await
    }
    async fn visit_pools<F: std::future::Future<Output = Result<()>>>(
        &self,
        scope: Option<PoolKey>,
        visit: impl Fn(PoolIntent) -> F,
    ) -> Result<()> {
        if let Some([tenant, template, alias]) = scope {
            if let Some(pool) = self.state.service_pool(&tenant, &template, &alias).await? {
                visit(pool).await?;
            }
            return Ok(());
        }
        let mut cursor = None;
        loop {
            let page = self
                .state
                .service_pools(cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, pool) in page {
                cursor = Some(key);
                if let Err(error) = visit(pool).await {
                    tracing::warn!(%error,"Service pool scan incomplete");
                }
            }
            if !more {
                return Ok(());
            }
        }
    }

    async fn reconcile_service_pool(&self, pool: &PoolIntent, cutoff: Option<u64>) -> Result<()> {
        let mut members = self.state.observed_members(pool).await?;
        let drain_order = |member: &ServiceMember| {
            (
                !member.needs_replacement(),
                member.sessions,
                member.running_requests,
            )
        };
        members.sort_by(|a, b| {
            drain_order(a)
                .cmp(&drain_order(b))
                .then_with(|| a.binding.binding_id.cmp(&b.binding.binding_id))
        });
        let mut live = Vec::with_capacity(members.len());
        for member in members {
            if member
                .drain_started_unix_ms
                .zip(cutoff)
                .is_some_and(|(since, limit)| since <= limit)
            {
                tracing::warn!(
                    tenant = %pool.config.tenant, template = %pool.config.template, alias = %pool.config.alias,
                    member = %member.binding.binding_id, phase = ?member.phase,
                    in_flight = member.running_requests, sessions = member.sessions,
                    "Service member drain exceeded its observation threshold"
                );
            }
            let version = member.binding.template_ref.name();
            let target = pool.target_by_version.get(version).copied().unwrap_or(0);
            let active = pool.active_members(version);
            let replace_failed = member.needs_replacement();
            if replace_failed || active != target {
                if let Some(updated) = self
                    .state
                    .set_service_member_draining(&member, replace_failed || active > target)
                    .await?
                {
                    live.push(updated);
                }
            } else {
                live.push(member);
            }
        }
        let mut budget = BATCH_SIZE;
        for (version, target) in &pool.target_by_version {
            let allocated = pool.active_members(version);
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
                if budget == 0 {
                    break;
                }
                let Some(member) = self
                    .state
                    .reserve_service_member(
                        &pool.config,
                        &pool.alias_revision,
                        version,
                        chosen.as_deref(),
                    )
                    .await?
                else {
                    break;
                };
                live.push(member);
                budget -= 1;
            }
        }
        for member in &live {
            if let Err(error) = self.state.sweep_service_activity(member).await {
                tracing::warn!(%error,"Service member activity scan incomplete");
            }
            if let Err(error) = self.reconcile_service_member(member).await {
                tracing::warn!(%error,"Service member observation incomplete");
            }
        }
        Ok(())
    }

    async fn delete_service_member(&self, member: &ServiceMember) -> Result<bool> {
        let Some((binding, member)) = self.state.begin_service_member_delete(member).await? else {
            return Ok(false);
        };
        if member.creation_attempt.is_some() {
            let generation = member.assignment_generation.ok_or_else(|| {
                Error::OutcomeUnknown("retired member has no confirmed assignment".into())
            })?;
            self.environment
                .stop(&binding.scope.tenant, &member.environment_id, generation)
                .await?;
        }
        self.release_environment_associations(&binding, &binding.current)
            .await?;
        self.state.finish_service_member_delete(&member).await?;
        Ok(true)
    }

    async fn reconcile_service_member(&self, member: &ServiceMember) -> Result<()> {
        if matches!(
            member.phase,
            ServiceMemberPhase::Draining | ServiceMemberPhase::Deleting
        ) && self.delete_service_member(member).await?
        {
            return Ok(());
        }
        if member.phase == ServiceMemberPhase::Deleting || member.fenced {
            return Ok(());
        }
        let Some(binding) = self.state.binding(&member.binding).await? else {
            return Err(Error::Conflict("service member Binding missing".into()));
        };
        if !member.matches_binding(&binding) || binding.phase != BindingPhase::Active {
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
                        .observe_service_member(
                            member,
                            ServiceMemberPhase::Unknown,
                            member.runtime_id.as_deref(),
                        )
                        .await?;
                }
                return Err(error);
            }
        };
        let Some(observed) = observed else {
            return Ok(self.state.fence_service_member(member).await?);
        };
        Self::validate_observation(&binding, &binding.current, &observed)?;
        let changed =
            |saved: Option<u64>, new: Option<u64>| matches!((saved,new),(Some(a),Some(b)) if a!=b);
        if matches!(
            observed.phase,
            EnvironmentPhase::Failed | EnvironmentPhase::Deleted
        ) || changed(member.assignment_generation, observed.assignment_generation)
            || changed(member.creation_generation, observed.creation_generation)
            || matches!((&member.runtime_id,&observed.runtime_id),(Some(old),Some(new)) if old!=new)
        {
            return Ok(self.state.fence_service_member(member).await?);
        }
        let (phase, runtime_id) = project_service_member(&observed, member);
        self.state
            .observe_assignment(
                member,
                phase,
                runtime_id.as_deref(),
                observed.assignment_generation,
                observed.creation_generation,
            )
            .await?;
        Ok(())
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

fn project_service_member(
    observed: &EnvironmentObservation,
    member: &ServiceMember,
) -> (ServiceMemberPhase, Option<String>) {
    if member.runtime_id.is_some() && member.runtime_id != observed.runtime_id {
        return (ServiceMemberPhase::Unknown, member.runtime_id.clone());
    }
    let phase = match observed.phase {
        EnvironmentPhase::Creating => ServiceMemberPhase::Starting,
        EnvironmentPhase::Running if !observed.ready => ServiceMemberPhase::Starting,
        EnvironmentPhase::Running
            if observed
                .runtime_id
                .as_deref()
                .is_some_and(|id| !id.is_empty()) =>
        {
            ServiceMemberPhase::Ready
        }
        EnvironmentPhase::Failed | EnvironmentPhase::Deleted => ServiceMemberPhase::Failed,
        _ => ServiceMemberPhase::Unknown,
    };
    (phase, observed.runtime_id.clone())
}

fn member_deadline() -> u64 {
    adx_agent_core::transport::capped_deadline(
        None,
        adx_agent_core::limits::ENVIRONMENT_REQUEST_TIMEOUT,
    )
}
