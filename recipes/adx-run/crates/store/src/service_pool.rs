//! Durable shared member identities and serving capacity reservations.
use crate::{
    state::{binding_key, check, put},
    AgentState, Check, Error, Index, Key, PoolIntent, Result, Transaction,
};
use adx_agent_core::{
    alias::AliasConfig, limits, prewarm::template_golden, AgentBinding, BindingPhase,
    EnvironmentRef, Scope, TemplateRef,
};
use serde::{Deserialize, Serialize};

/// Run reserves this exact generated ID shape for shared bindings.
pub fn is_pool_binding(id: &str) -> bool {
    id.strip_prefix("pool-")
        .is_some_and(|value| value.len() == 36 && uuid::Uuid::parse_str(value).is_ok())
}

pub fn is_pool_environment(id: &str) -> bool {
    id.strip_prefix("adx-").is_some_and(is_pool_binding)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceMember {
    pub alias: String,
    pub binding: Scope,
    pub generation: String,
    pub environment_id: String,
    pub runtime_id: Option<String>,
    #[serde(default)]
    /// Draining preserves the retirement decision even when Platform readiness changes.
    pub draining_ready: bool,
    /// Last attempt authorized to contact Platform, even if its reply was lost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation_attempt: Option<u64>,
    #[serde(default)]
    pub fenced: bool,
    #[serde(default)]
    pub assignment_generation: Option<u64>,
    #[serde(default)]
    pub creation_generation: Option<u64>,
    #[serde(default)]
    pub drain_started_unix_ms: Option<u64>,
    pub phase: ServiceMemberPhase,
    pub running_requests: u32,
    pub sessions: u32,
    pub idle_since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) resource_load: Option<crate::service_scale::ResourceLoad>,
    pub created_ms: u64,
    pub ready_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceMemberPhase {
    Starting,
    Ready,
    Draining,
    Unknown,
    Failed,
    Deleting,
}

impl ServiceMember {
    pub fn matches_binding(&self, binding: &AgentBinding) -> bool {
        self.generation == binding.generation
            && self.environment_id == binding.current.environment_id
    }

    pub(crate) fn ready_for_admission(&self) -> bool {
        self.phase == ServiceMemberPhase::Ready && !self.fenced && self.runtime_id.is_some()
    }

    pub(crate) fn free_slots(
        &self,
        limit: u32,
        pinned: &std::collections::BTreeMap<&str, u32>,
        pool: &PoolIntent,
        now: u64,
    ) -> u32 {
        if !self.ready_for_admission() || self.overloaded(pool, now) {
            return 0;
        }
        limit.saturating_sub(self.running_requests).saturating_sub(
            pinned
                .get(self.binding.binding_id.as_str())
                .copied()
                .unwrap_or_default(),
        )
    }

    pub fn needs_replacement(&self) -> bool {
        self.fenced
            && !matches!(
                self.phase,
                ServiceMemberPhase::Draining | ServiceMemberPhase::Deleting
            )
    }
}

pub(crate) fn member_key(tenant: &str, template: &str, alias: &str, id: &str) -> Result<Key> {
    Key::new("service-member", &[tenant, template, alias, id])
}

fn environment_owner_key(tenant: &str, environment: &str) -> Result<Key> {
    Key::new("service-member-environment", &[tenant, environment])
}

#[derive(Serialize, Deserialize)]
struct MemberOwner {
    scope: Scope,
    alias: String,
}

impl AgentState {
    async fn page<T: serde::de::DeserializeOwned>(
        &self,
        index: Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, T)>> {
        self.store
            .page(&index, after, limit)
            .await?
            .into_iter()
            .map(|(cursor, record)| Ok((cursor, record.decode()?)))
            .collect()
    }

    pub async fn service_pools(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, PoolIntent)>> {
        self.page(Index::service_pools(), after, limit).await
    }

    pub async fn observed_members(&self, pool: &PoolIntent) -> Result<Vec<ServiceMember>> {
        self.member_snapshot(&pool.config, None).await
    }

    pub(crate) async fn member_snapshot(
        &self,
        c: &AliasConfig,
        mut checks: Option<&mut Vec<Check>>,
    ) -> Result<Vec<ServiceMember>> {
        let mut members = Vec::new();
        let mut rows = self.scan(Index::service_members(&c.tenant, &c.template, &c.alias));
        while let Some(row) = rows.next().await? {
            let member: ServiceMember = row.decode()?;
            if let Some(checks) = &mut checks {
                checks.push(check(&member.key()?, &row));
            }
            members.push(member);
        }
        Ok(members)
    }

    pub async fn service_members(
        &self,
        alias: &AliasConfig,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, ServiceMember)>> {
        self.page(
            Index::service_members(&alias.tenant, &alias.template, &alias.alias),
            after,
            limit,
        )
        .await
    }

    pub async fn service_member_by_binding(&self, scope: &Scope) -> Result<Option<ServiceMember>> {
        Ok(self
            .service_member_by_environment(&scope.tenant, &format!("adx-{}", scope.binding_id))
            .await?
            .filter(|member| &member.binding == scope))
    }

    pub async fn service_member_by_environment(
        &self,
        tenant: &str,
        environment: &str,
    ) -> Result<Option<ServiceMember>> {
        self.service_member_from_owner(&environment_owner_key(tenant, environment)?)
            .await
    }

    async fn service_member_from_owner(&self, key: &Key) -> Result<Option<ServiceMember>> {
        let Some((_, owner)) = self.load::<MemberOwner>(key).await? else {
            return Ok(None);
        };
        let key = member_key(
            &owner.scope.tenant,
            &owner.scope.template,
            &owner.alias,
            &owner.scope.binding_id,
        )?;
        let (_, value) = self
            .load::<ServiceMember>(&key)
            .await?
            .ok_or_else(|| Error::Corrupt("shared member ownership has no member".into()))?;
        if value.binding != owner.scope || value.alias != owner.alias {
            return Err(Error::Corrupt("shared member ownership mismatch".into()));
        }
        Ok(Some(value))
    }

    /// Apply observations only to the identity and state the controller examined.
    pub async fn observe_service_member(
        &self,
        saved: &ServiceMember,
        phase: ServiceMemberPhase,
        runtime_id: Option<&str>,
    ) -> Result<()> {
        self.observe_assignment(saved, phase, runtime_id, None, None)
            .await
    }

    pub async fn observe_assignment(
        &self,
        saved: &ServiceMember,
        phase: ServiceMemberPhase,
        runtime_id: Option<&str>,
        generation: Option<u64>,
        creation: Option<u64>,
    ) -> Result<()> {
        let ready = matches!(
            phase,
            ServiceMemberPhase::Ready | ServiceMemberPhase::Draining
        );
        let phase = if saved.phase == ServiceMemberPhase::Draining {
            saved.phase
        } else {
            phase
        };
        let draining_ready = phase == ServiceMemberPhase::Draining && ready;
        let key = saved.key()?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some((record, mut member)) = self.load::<ServiceMember>(&key).await? else {
                return Ok(());
            };
            if member.generation != saved.generation
                || member.phase != saved.phase
                || member.runtime_id != saved.runtime_id
                || member.fenced
                || member.phase == ServiceMemberPhase::Deleting
                || (member.phase == phase
                    && member.runtime_id.as_deref() == runtime_id
                    && member.draining_ready == draining_ready
                    && generation.is_none_or(|g| member.assignment_generation == Some(g))
                    && creation.is_none_or(|g| member.creation_generation == Some(g)))
            {
                return Ok(());
            }
            let mut checks = vec![check(&key, &record)];
            let mut writes = Vec::new();
            if phase != ServiceMemberPhase::Ready {
                member.idle_since_ms = None;
            } else if member.ready_ms.is_none() {
                let now = self.store.time_ms().await?;
                member.ready_ms = Some(now);
                let binding = &member.binding;
                let pool_key = member.pool_key()?;
                let (row, mut pool) = self
                    .load::<PoolIntent>(&pool_key)
                    .await?
                    .ok_or_else(|| Error::Conflict("pool removed".into()))?;
                let history = pool
                    .control
                    .startup_ms
                    .entry(binding.template_ref.name().into())
                    .or_default();
                history.push(now.saturating_sub(member.created_ms));
                history.drain(..history.len().saturating_sub(32));
                checks.push(check(&pool_key, &row));
                writes.push(put(&pool_key, &pool)?);
            }
            member.phase = phase;
            member.draining_ready = draining_ready;
            member.runtime_id = runtime_id.map(str::to_owned);
            member.assignment_generation = member.assignment_generation.or(generation);
            member.creation_generation = member.creation_generation.or(creation);
            writes.push(put(&key, &member)?);
            if self
                .store
                .commit(&Transaction::new(checks, writes)?)
                .await?
            {
                self.notify_pool(
                    &member.binding.tenant,
                    &member.binding.template,
                    &member.alias,
                )
                .await;
                return Ok(());
            }
        }
        Err(Error::Conflict(
            "service member observation contention".into(),
        ))
    }

    /// Persist possible Platform creation before leaving the Store.
    pub async fn mark_service_creation_started(
        &self,
        saved: &ServiceMember,
        attempt: &adx_agent_core::CreationAttempt,
    ) -> Result<bool> {
        let key = saved.key()?;
        let binding_key = binding_key(&saved.binding)?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some((record, mut member)) = self.load::<ServiceMember>(&key).await? else {
                return Ok(false);
            };
            if member.generation != saved.generation
                || !matches!(
                    member.phase,
                    ServiceMemberPhase::Starting | ServiceMemberPhase::Unknown
                )
                || member.runtime_id.is_some()
            {
                return Ok(false);
            }
            let Some((binding_record, binding)) = self.load::<AgentBinding>(&binding_key).await?
            else {
                return Ok(false);
            };
            if binding.phase != BindingPhase::Active
                || !member.matches_binding(&binding)
                || binding
                    .creation_attempts
                    .get(&member.environment_id)
                    .cloned()
                    .unwrap_or_default()
                    != *attempt
            {
                return Ok(false);
            }
            if member.creation_attempt == Some(attempt.number) {
                return Ok(true);
            }
            member.creation_attempt = Some(attempt.number);
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record), check(&binding_key, &binding_record)],
                    vec![put(&key, &member)?],
                )?)
                .await?
            {
                return Ok(true);
            }
        }
        Err(Error::Conflict("service member creation contention".into()))
    }

    /// Drain excess or definitively failed members, or restore routable draining members.
    pub async fn set_service_member_draining(
        &self,
        saved: &ServiceMember,
        drain: bool,
    ) -> Result<Option<ServiceMember>> {
        let key = saved.key()?;
        let pool_key = saved.pool_key()?;
        let version = saved.binding.template_ref.name();
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some((record, mut member)) = self.load::<ServiceMember>(&key).await? else {
                return Ok(None);
            };
            if member.generation != saved.generation
                || member.phase == ServiceMemberPhase::Deleting
                || (member.phase == ServiceMemberPhase::Draining) == drain
            {
                return Ok(Some(member));
            }
            let (pool_record, mut pool) = self
                .load::<PoolIntent>(&pool_key)
                .await?
                .ok_or_else(|| Error::Corrupt("service pool missing".into()))?;
            let target = pool.target_by_version.get(version).copied().unwrap_or(0);
            let allocated = pool.allocated_by_version.get(version).copied().unwrap_or(0);
            let count = pool.draining_by_version.entry(version.into()).or_default();
            let serving = allocated
                .checked_sub(*count)
                .ok_or_else(|| Error::Corrupt("service drain count exceeds allocation".into()))?;
            if drain {
                if serving <= target && !member.fenced {
                    return Ok(Some(member));
                }
                member.draining_ready = member.ready_for_admission();
                member.phase = ServiceMemberPhase::Draining;
                member.drain_started_unix_ms = Some(self.store.time_ms().await?);
                *count += 1;
            } else {
                if serving >= target || !member.draining_ready {
                    return Ok(Some(member));
                }
                member.draining_ready = false;
                member.phase = ServiceMemberPhase::Ready;
                member.drain_started_unix_ms = None;
                *count = count
                    .checked_sub(1)
                    .ok_or_else(|| Error::Corrupt("service drain count missing".into()))?;
            }
            let tx = Transaction::new(
                vec![check(&key, &record), check(&pool_key, &pool_record)],
                vec![put(&key, &member)?, put(&pool_key, &pool)?],
            )?;
            if self.store.commit(&tx).await? {
                return Ok(Some(member));
            }
        }
        Err(Error::Conflict("service drain contention".into()))
    }

    /// Stop new Platform creation and mark deletion only once all activities are accounted for.
    pub async fn begin_service_member_delete(
        &self,
        saved: &ServiceMember,
    ) -> Result<Option<(AgentBinding, ServiceMember)>> {
        let key = saved.key()?;
        let binding_key = binding_key(&saved.binding)?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some((record, mut member)) = self.load::<ServiceMember>(&key).await? else {
                return Ok(None);
            };
            if member.generation != saved.generation
                || member.sessions != 0
                || member.running_requests != 0
                || !matches!(
                    member.phase,
                    ServiceMemberPhase::Draining | ServiceMemberPhase::Deleting
                )
            {
                return Ok(None);
            }
            let (binding_record, mut binding) = self
                .load::<AgentBinding>(&binding_key)
                .await?
                .ok_or_else(|| Error::Corrupt("service member Binding missing".into()))?;
            if !member.matches_binding(&binding) {
                return Err(Error::Corrupt(
                    "service member Binding identity mismatch".into(),
                ));
            }
            if member.phase == ServiceMemberPhase::Deleting {
                return Ok(Some((binding, member)));
            }
            member.phase = ServiceMemberPhase::Deleting;
            member.draining_ready = false;
            binding.phase = BindingPhase::Deleting;
            // All forwarding has drained. Cleanup retries must not reserve a serving slot.
            let pool_key = member.pool_key()?;
            let (pool_record, mut pool) = self
                .load::<PoolIntent>(&pool_key)
                .await?
                .ok_or_else(|| Error::Corrupt("service pool missing".into()))?;
            let version = member.binding.template_ref.name();
            release_slot(&mut pool.allocated_by_version, version)?;
            release_slot(&mut pool.draining_by_version, version)?;
            let tx = Transaction::new(
                vec![
                    check(&key, &record),
                    check(&binding_key, &binding_record),
                    check(&pool_key, &pool_record),
                ],
                vec![
                    put(&key, &member)?,
                    put(&binding_key, &binding)?,
                    put(&pool_key, &pool)?,
                ],
            )?;
            if self.store.commit(&tx).await? {
                return Ok(Some((binding, member)));
            }
        }
        Err(Error::Conflict("service member deletion contention".into()))
    }

    /// Drop cleanup metadata. The serving slot was already returned at isolation.
    pub async fn finish_service_member_delete(&self, saved: &ServiceMember) -> Result<()> {
        let key = saved.key()?;
        let keys = [
            binding_key(&saved.binding)?,
            environment_owner_key(&saved.binding.tenant, &saved.environment_id)?,
        ];
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some((record, member)) = self.load::<ServiceMember>(&key).await? else {
                return Ok(());
            };
            if member.generation != saved.generation || member.phase != ServiceMemberPhase::Deleting
            {
                return Err(Error::Conflict(
                    "service member deletion identity changed".into(),
                ));
            }
            let mut checks = vec![check(&key, &record)];
            for key in &keys {
                let record = self.store.get(key).await?.ok_or_else(|| {
                    Error::Conflict("service member deletion associations changed".into())
                })?;
                checks.push(check(key, &record));
            }
            let mut deletes = keys.to_vec();
            deletes.push(key.clone());
            let tx = Transaction::with_deletes(checks, vec![], deletes)?;
            if self.store.commit(&tx).await? {
                return Ok(());
            }
        }
        Err(Error::Conflict("service cleanup contention".into()))
    }

    /// Reserve one service slot and save its fixed execution identities before creating it.
    /// Concurrent controllers contend on the pool record, including for different versions.
    pub async fn reserve_service_member(
        &self,
        alias: &AliasConfig,
        expected_alias_revision: &str,
        version: &str,
        checked_snapshot: Option<&str>,
    ) -> Result<Option<ServiceMember>> {
        let pool_key = Key::new(
            "service-pool",
            &[&alias.tenant, &alias.template, &alias.alias],
        )?;
        let template = self
            .template(&alias.tenant, &alias.template, version)
            .await?
            .filter(|template| template.shared_service)
            .ok_or_else(|| Error::Invalid("version cannot serve shared requests".into()))?;
        let (mut record, mut pool) = self
            .load::<PoolIntent>(&pool_key)
            .await?
            .ok_or_else(|| Error::Conflict("pool removed".into()))?;
        let task = pool
            .control
            .pending_creates
            .get(version)
            .and_then(|ids| ids.last())
            .cloned();
        let id = task
            .clone()
            .unwrap_or_else(|| format!("pool-{}", uuid::Uuid::new_v4()));
        let scope = Scope {
            tenant: alias.tenant.clone(),
            template: alias.template.clone(),
            template_ref: TemplateRef::Version(version.into()),
            binding_id: id.clone(),
        };
        let environment_id = format!("adx-{id}");
        let mut current = EnvironmentRef::new(version.into(), environment_id.clone());
        if let Some(golden) = template_golden(&template) {
            current.pending_snapshot_id = checked_snapshot
                .filter(|candidate| *candidate == golden.snapshot_id)
                .map(str::to_owned);
        }
        let member = ServiceMember {
            alias: alias.alias.clone(),
            binding: scope.clone(),
            generation: id.clone(),
            environment_id: environment_id.clone(),
            runtime_id: None,
            draining_ready: false,
            creation_attempt: None,
            fenced: false,
            assignment_generation: None,
            creation_generation: None,
            drain_started_unix_ms: None,
            phase: ServiceMemberPhase::Starting,
            running_requests: 0,
            sessions: 0,
            idle_since_ms: None,
            resource_load: None,
            created_ms: self.store.time_ms().await?,
            ready_ms: None,
        };
        let binding = AgentBinding {
            scope: scope.clone(),
            current,
            secondary: None,
            generation: id,
            phase: BindingPhase::Active,
            parameters: Default::default(),
            volumes: Default::default(),
            creation_attempts: Default::default(),
        };
        let owner = MemberOwner {
            scope: scope.clone(),
            alias: alias.alias.clone(),
        };
        let key = member.key()?;
        let records = [
            put(&key, &member)?,
            put(&binding_key(&scope)?, &binding)?,
            put(
                &environment_owner_key(&alias.tenant, &environment_id)?,
                &owner,
            )?,
        ];
        for _ in 0..limits::CAS_ATTEMPTS {
            if pool.alias_revision != expected_alias_revision {
                return Err(Error::Conflict(
                    "service alias changed before reservation".into(),
                ));
            }
            let mut checks = vec![check(&pool_key, &record)];
            let mut expires = None;
            let pending = &mut pool.control.pending_creates;
            let next = pending.get_mut(version).and_then(Vec::pop);
            if next != task {
                return Ok(None);
            }
            if next.is_some() {
                if pending.get(version).is_some_and(Vec::is_empty) {
                    pending.remove(version);
                }
                let (settings, effective) = self.settings_snapshot().await?;
                if settings.expected.as_ref().map(|v| v.as_str())
                    != pool.control.settings_revision.as_deref()
                {
                    return Ok(None);
                }
                checks.push(settings);
                let (qcheck, mut queue) = self
                    .queue_snapshot(&alias.tenant, &alias.template, &alias.alias)
                    .await?;
                let now = self.store.time_ms().await?;
                if queue.prune(now)
                    || queue.sequence != pool.control.demand_sequence
                    || !queue
                        .items
                        .iter()
                        .any(|w| w.version == version && w.pinned.is_none())
                {
                    // A metrics-only reservation can outlive the queue. Recheck
                    // its evidence under the same member CAS as the planner.
                    let mut demand = crate::service_scale::ResourceDemand::default();
                    let mut ready = 0;
                    if pool.policy.resource_scaling.is_some() {
                        for m in self.member_snapshot(alias, Some(&mut checks)).await? {
                            if m.binding.template_ref.name() == version && m.ready_for_admission() {
                                ready += 1;
                                demand.include(&m, &pool, now, effective.scale_out_window_seconds);
                            }
                        }
                    }
                    if demand.target(ready) <= pool.active_members(version) {
                        self.notify_pool(&alias.tenant, &alias.template, &alias.alias)
                            .await;
                        return Ok(None);
                    }
                    expires = demand.expires;
                }
                checks.push(qcheck);
            }
            if pool.committed_slots() >= u64::from(pool.policy.max_replicas)
                || pool.active_members(version)
                    >= pool.target_by_version.get(version).copied().unwrap_or(0)
            {
                return Ok(None);
            }
            *pool.allocated_by_version.entry(version.into()).or_default() += 1;
            checks.extend(records.iter().map(|put| Check {
                key: put.key.clone(),
                expected: None,
            }));
            let mut writes = vec![put(&pool_key, &pool)?];
            writes.extend(records.iter().cloned());
            let tx = Transaction::new(checks, writes)?.with_time_bounds(None, expires);
            match self.store.commit(&tx).await {
                Ok(true) => return Ok(Some(member)),
                Ok(false) => {
                    (record, pool) = self
                        .load::<PoolIntent>(&pool_key)
                        .await?
                        .ok_or_else(|| Error::Conflict("service pool missing".into()))?;
                }
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.store.get(&key).await {
                        Ok(Some(saved)) => saved.decode().map(Some),
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("shared member capacity contention".into()))
    }
}

impl ServiceMember {
    pub(crate) fn key(&self) -> Result<Key> {
        member_key(
            &self.binding.tenant,
            &self.binding.template,
            &self.alias,
            &self.binding.binding_id,
        )
    }

    fn pool_key(&self) -> Result<Key> {
        Key::new(
            "service-pool",
            &[&self.binding.tenant, &self.binding.template, &self.alias],
        )
    }
}

fn release_slot(counts: &mut std::collections::BTreeMap<String, u32>, version: &str) -> Result<()> {
    let count = counts
        .get_mut(version)
        .ok_or_else(|| Error::Corrupt("service slot count missing".into()))?;
    *count = count
        .checked_sub(1)
        .ok_or_else(|| Error::Corrupt("service slot count underflow".into()))?;
    if *count == 0 {
        counts.remove(version);
    }
    Ok(())
}
