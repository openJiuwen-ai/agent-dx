//! Reconcile persisted alias pool members through the public Environment API.
pub mod metrics;
use super::*;
use adx_agent_store::{PoolIntent, ServiceMember, ServiceMemberPhase};
use std::collections::{BTreeSet, HashMap};
use tokio::task::JoinSet;
type PoolKey = [String; 3];

const BATCH_SIZE: usize = 32;
const POOL_WORKERS: usize = 8;

/// One index pass, shared with its queued and running visits. A slow pool
/// contributes to the measured duration without holding up the next page.
struct PoolScan {
    started: Instant,
    cutoff: Option<u64>,
}

impl Drop for PoolScan {
    fn drop(&mut self) {
        if self.cutoff.is_some() {
            tracing::info!(
                elapsed_us = self.started.elapsed().as_micros(),
                "Service pool scan completed"
            );
        }
    }
}

impl Activator {
    pub(crate) fn assign_pool_shards(&self, owned: &BTreeSet<usize>) {
        *self.pool_shards.write().unwrap_or_else(|e| e.into_inner()) = Some(owned.clone());
    }

    fn owns_pool(&self, [tenant, template, alias]: &PoolKey) -> bool {
        let owned = self.pool_shards.read().unwrap_or_else(|e| e.into_inner());
        owned.as_ref().is_none_or(|shards| {
            let shard =
                adx_agent_core::alias::version_shard(tenant, template, "service-pool", alias);
            shards.contains(&shard)
        })
    }

    pub fn start_service_pools(self: &Arc<Self>, metrics: Option<metrics::PrometheusSource>) {
        let service = Arc::downgrade(self);
        let mut events = self.state.pool_changes();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut next_scan = Instant::now();
            let mut next_alert = next_scan;
            let mut cursor = None;
            let mut scan = None;
            let mut jobs = JoinSet::new();
            let mut active = HashMap::new();
            // A periodic visit also sweeps receipts and observes members. Never
            // downgrade it to a planning-only visit when a queue event arrives.
            let mut pending = LinkedHashMap::<PoolKey, (Instant, Option<Arc<PoolScan>>)>::new();
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    Some(result) = jobs.join_next_with_id(), if !jobs.is_empty() => {
                        let id = match result {
                            Ok((id, ())) => id,
                            Err(error) => {
                                tracing::warn!(%error, "Service pool worker failed");
                                error.id()
                            }
                        };
                        active.remove(&id);
                    }
                    event = events.recv() => {
                        match event {
                            Ok(key) => {
                                let Some(service) = service.upgrade() else { break };
                                if pending.len() < BATCH_SIZE && service.owns_pool(&key) {
                                    // Store batches demand for 100ms from the first enqueue.
                                    pending.entry(key).or_insert_with(|| (Instant::now() + Duration::from_millis(100), None));
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                            Err(_) => break,
                        }
                        continue;
                    }
                }
                let Some(service) = service.upgrade() else {
                    break;
                };
                let now = Instant::now();
                if now >= next_scan && pending.len() <= BATCH_SIZE {
                    if cursor.is_none() {
                        let mut cutoff = None;
                        if now >= next_alert {
                            next_alert = now + Duration::from_secs(10);
                            cutoff = service
                                .state
                                .service_time_ms()
                                .await
                                .ok()
                                .and_then(|t| t.checked_sub(60_000));
                        }
                        scan = Some(Arc::new(PoolScan {
                            started: now,
                            cutoff,
                        }));
                    }
                    next_scan = now + Duration::from_secs(1);
                    match service
                        .state
                        .service_pools(cursor.as_deref(), BATCH_SIZE)
                        .await
                    {
                        Ok(page) => {
                            cursor = None;
                            if page.len() == BATCH_SIZE {
                                cursor = page.last().map(|(k, _)| k.clone());
                                next_scan = now + Duration::from_millis(100);
                            }
                            for (_, pool) in page {
                                let c = pool.config;
                                let key = [c.tenant, c.template, c.alias];
                                if service.owns_pool(&key) {
                                    let (_, pass) = pending.entry(key).or_insert((now, None));
                                    if pass.is_none() {
                                        *pass = scan.clone();
                                    }
                                }
                            }
                        }
                        Err(error) => tracing::warn!(%error, "Service pool scan incomplete"),
                    }
                }
                if cursor.is_none() {
                    scan = None;
                }
                while jobs.len() < POOL_WORKERS {
                    let Some(key) = pending
                        .iter()
                        .find(|(key, (due, _))| *due <= now && !active.values().any(|v| v == *key))
                        .map(|(key, _)| key.clone())
                    else {
                        break;
                    };
                    let Some((_, pass)) = pending.remove(&key) else {
                        continue;
                    };
                    if !service.owns_pool(&key) {
                        continue;
                    }
                    let worker = service.clone();
                    let pool_key = key.clone();
                    let job = jobs.spawn(async move {
                        if let Err(error) = worker.run_pool(&pool_key, pass.as_deref()).await {
                            tracing::warn!(%error, "Service pool reconciliation incomplete");
                        }
                    });
                    active.insert(job.id(), key);
                }
            }
        });
        let Some(source) = metrics else { return };
        let service = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut previous = std::collections::BTreeMap::new();

            loop {
                let Some(service) = service.upgrade() else {
                    break;
                };
                if let Err(error) = service
                    .sample_service_capacity(&source, &mut previous)
                    .await
                {
                    tracing::warn!(%error,"Service resource sampling failed");
                }
                tokio::time::sleep(Duration::from_millis(
                    adx_agent_core::service_pool::RESOURCE_SAMPLE_MS,
                ))
                .await;
            }
        });
    }

    async fn run_pool(
        &self,
        [tenant, template, alias]: &PoolKey,
        pass: Option<&PoolScan>,
    ) -> Result<()> {
        let Some(mut pool) = self.state.service_pool(tenant, template, alias).await? else {
            return Ok(());
        };
        match self.state.plan_service_capacity(&pool).await {
            Ok(true) => {
                let Some(updated) = self.state.service_pool(tenant, template, alias).await? else {
                    return Ok(());
                };
                pool = updated;
            }
            Ok(false) if pass.is_none() => return Ok(()),
            Ok(false) => {}
            Err(error) => tracing::warn!(%error, "Service capacity planning failed"),
        }
        self.reconcile_service_pool(&pool, pass.and_then(|p| p.cutoff))
            .await
    }

    pub async fn reconcile_service_pools(&self) -> Result<()> {
        self.visit_pools(|pool| async move { self.reconcile_service_pool(&pool, None).await })
            .await
    }

    async fn visit_pools<F: std::future::Future<Output = Result<()>>>(
        &self,
        visit: impl Fn(PoolIntent) -> F,
    ) -> Result<()> {
        let mut cursor = None;
        loop {
            let page = self
                .state
                .service_pools(cursor.as_deref(), BATCH_SIZE)
                .await?;
            let more = page.len() == BATCH_SIZE;
            for (key, pool) in page {
                cursor = Some(key);
                let c = &pool.config;
                if !self.owns_pool(&[c.tenant.clone(), c.template.clone(), c.alias.clone()]) {
                    continue;
                }
                if let Err(error) = visit(pool).await {
                    tracing::warn!(%error, "Service pool scan incomplete");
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
            let target = pool.target_for(version);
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
        let version = &pool.version;
        let allocated = pool.active_members(version);
        if allocated < pool.target {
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
            for _ in (allocated..pool.target).take(BATCH_SIZE) {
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
        if member.creation_attempt.is_some()
            || member.assignment_generation.is_some()
            || member.runtime_id.is_some()
        {
            self.cleanup_environment(&binding, &binding.current).await?;
        } else {
            self.release_environment_associations(&binding, &binding.current)
                .await?;
        }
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
