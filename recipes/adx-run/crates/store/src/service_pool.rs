//! Durable shared member identities and physical capacity reservations.
use crate::{
    state::{binding_key, check, put},
    AgentState, Check, Error, Index, Key, PoolIntent, Result, Transaction,
};
use adx_agent_core::{
    alias::AliasConfig, limits, prewarm::template_golden, AgentBinding, BindingPhase,
    EnvironmentRef, Scope, TemplateRef,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceMember {
    pub alias: String,
    pub binding: Scope,
    pub generation: String,
    pub environment_id: String,
    pub runtime_id: Option<String>,
    #[serde(default)]
    pub route_ready: bool,
    /// Last attempt authorized to contact Platform, even if its reply was lost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation_attempt: Option<u64>,
    #[serde(default)]
    pub old_runtime_terminated: bool,
    /// The original runtime stopped, though its Environment can still exist.
    #[serde(default)]
    pub runtime_teardown_confirmed: bool,
    #[serde(default)]
    pub runtime_deletion_retained: bool,
    #[serde(default)]
    pub drain_started_unix_ms: Option<u64>,
    pub phase: ServiceMemberPhase,
    pub running_requests: u32,
    pub sessions: u32,
    pub idle_since_ms: Option<u64>,
    pub overloaded_until_ms: Option<u64>,
    pub overload_since_ms: Option<u64>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFailureEvidence {
    Unconfirmed,
    RuntimeStopped,
    EnvironmentDeleted,
}

impl ServiceMember {
    pub(crate) fn free_slots(
        &self,
        limit: u32,
        pinned: &std::collections::BTreeMap<&str, u32>,
        now: u64,
    ) -> u32 {
        if self.phase != ServiceMemberPhase::Ready
            || !self.route_ready
            || self.runtime_id.is_none()
            || self.overloaded_until_ms.is_some_and(|t| t > now)
        {
            return 0;
        }
        limit.saturating_sub(self.running_requests).saturating_sub(
            pinned
                .get(self.binding.binding_id.as_str())
                .copied()
                .unwrap_or_default(),
        )
    }

    pub fn old_runtime_stopped(&self) -> bool {
        self.runtime_teardown_confirmed || self.old_runtime_terminated
    }

    /// A missing Environment observation can leave a failed runtime projected as Unknown.
    pub fn failed_runtime_stopped(&self) -> bool {
        matches!(
            self.phase,
            ServiceMemberPhase::Failed | ServiceMemberPhase::Unknown
        ) && self.old_runtime_stopped()
    }
}

/// Keeps the cleanup identity after another Activator has removed a pool member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeDeletionRetention {
    pub tenant: String,
    pub template: String,
    pub alias: String,
    pub binding_id: String,
    pub environment_id: String,
    pub runtime_id: String,
}

impl RuntimeDeletionRetention {
    fn key(&self) -> Result<Key> {
        Key::new(
            "service-runtime-retention",
            &[&self.tenant, &self.template, &self.alias, &self.binding_id],
        )
    }
}

pub(crate) fn member_key(tenant: &str, template: &str, alias: &str, id: &str) -> Result<Key> {
    Key::new("service-member", &[tenant, template, alias, id])
}

fn environment_owner_key(tenant: &str, environment: &str) -> Result<Key> {
    Key::new("service-member-environment", &[tenant, environment])
}

fn binding_owner_key(scope: &Scope) -> Result<Key> {
    scope.validate().map_err(Error::Invalid)?;
    Key::new(
        "service-member-binding",
        &[
            &scope.tenant,
            &scope.template,
            scope.template_ref.kind(),
            scope.template_ref.name(),
            &scope.binding_id,
        ],
    )
}

#[derive(Serialize, Deserialize)]
struct MemberOwner {
    scope: Scope,
    alias: String,
}

impl AgentState {
    /// Write the cleanup identity before requesting retention from Platform.
    pub async fn track_service_runtime_deletion(
        &self,
        saved: &ServiceMember,
        runtime_id: &str,
    ) -> Result<bool> {
        let member_key = saved.key()?;
        let Some(member_record) = self.store.get(&member_key).await? else {
            return Ok(false);
        };
        let member: ServiceMember = member_record.decode()?;
        if member.generation != saved.generation
            || member.phase == ServiceMemberPhase::Deleting
            || member.runtime_id.as_deref() != Some(runtime_id)
            || member.old_runtime_stopped()
        {
            return Ok(false);
        }
        let proof = RuntimeDeletionRetention {
            tenant: member.binding.tenant,
            template: member.binding.template,
            alias: member.alias,
            binding_id: member.binding.binding_id,
            environment_id: member.environment_id,
            runtime_id: runtime_id.to_owned(),
        };
        let key = proof.key()?;
        if let Some(record) = self.store.get(&key).await? {
            return Ok(record.decode::<RuntimeDeletionRetention>()? == proof);
        }
        self.store
            .commit(&Transaction::new(
                vec![
                    check(&member_key, &member_record),
                    Check {
                        key: key.clone(),
                        expected: None,
                    },
                ],
                vec![put(&key, &proof)?],
            )?)
            .await
    }

    pub async fn service_runtime_retentions(
        &self,
        alias: &AliasConfig,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, RuntimeDeletionRetention)>> {
        self.store
            .page(
                &Index::service_runtime_retentions(&alias.tenant, &alias.template, &alias.alias),
                after,
                limit,
            )
            .await?
            .into_iter()
            .map(|(cursor, record)| Ok((cursor, record.decode()?)))
            .collect()
    }

    pub async fn service_runtime_retention_releasable(
        &self,
        proof: &RuntimeDeletionRetention,
    ) -> Result<bool> {
        let key = member_key(
            &proof.tenant,
            &proof.template,
            &proof.alias,
            &proof.binding_id,
        )?;
        Ok(self.store.get(&key).await?.is_none())
    }

    pub async fn finish_service_runtime_retention(
        &self,
        proof: &RuntimeDeletionRetention,
    ) -> Result<()> {
        let key = proof.key()?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        if record.decode::<RuntimeDeletionRetention>()? != *proof {
            return Err(Error::Conflict("runtime retention identity changed".into()));
        }
        self.store
            .commit(&Transaction::with_deletes(
                vec![check(&key, &record)],
                vec![],
                vec![key],
            )?)
            .await?;
        Ok(())
    }

    pub async fn service_pools(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, PoolIntent)>> {
        self.store
            .page(&Index::service_pools(), after, limit)
            .await?
            .into_iter()
            .map(|(cursor, record)| Ok((cursor, record.decode()?)))
            .collect()
    }

    pub async fn observed_members(&self, pool: &PoolIntent) -> Result<Vec<ServiceMember>> {
        let mut cursor = None;
        let mut members = Vec::new();
        loop {
            let page = self
                .service_members(&pool.config, cursor.as_deref(), 64)
                .await?;
            let more = page.len() == 64;
            for (key, member) in page {
                cursor = Some(key);
                members.push(member);
            }
            if !more {
                return Ok(members);
            }
        }
    }

    pub async fn service_members(
        &self,
        alias: &AliasConfig,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, ServiceMember)>> {
        self.store
            .page(
                &Index::service_members(&alias.tenant, &alias.template, &alias.alias),
                after,
                limit,
            )
            .await?
            .into_iter()
            .map(|(cursor, record)| Ok((cursor, record.decode()?)))
            .collect()
    }

    pub async fn service_member_by_binding(&self, scope: &Scope) -> Result<Option<ServiceMember>> {
        self.service_member_from_owner(&binding_owner_key(scope)?)
            .await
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
        let Some(record) = self.store.get(key).await? else {
            return Ok(None);
        };
        let owner: MemberOwner = record.decode()?;
        let key = member_key(
            &owner.scope.tenant,
            &owner.scope.template,
            &owner.alias,
            &owner.scope.binding_id,
        )?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Corrupt("shared member ownership has no member".into()))?;
        let value: ServiceMember = record.decode()?;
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
        self.observe_service_member_route(
            saved,
            phase,
            runtime_id,
            matches!(
                phase,
                ServiceMemberPhase::Ready | ServiceMemberPhase::Draining
            ),
        )
        .await
    }

    pub async fn observe_service_member_route(
        &self,
        saved: &ServiceMember,
        phase: ServiceMemberPhase,
        runtime_id: Option<&str>,
        route_ready: bool,
    ) -> Result<()> {
        let key = saved.key()?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some(record) = self.store.get(&key).await? else {
                return Ok(());
            };
            let mut member: ServiceMember = record.decode()?;
            if member.generation != saved.generation
                || member.phase != saved.phase
                || member.runtime_id != saved.runtime_id
                || (member.old_runtime_stopped() && route_ready)
                || (member.phase == phase
                    && member.runtime_id.as_deref() == runtime_id
                    && member.route_ready == route_ready
                    && (!route_ready || member.runtime_deletion_retained))
            {
                return Ok(());
            }
            let mut checks = vec![check(&key, &record)];
            let mut writes = Vec::new();
            if phase != ServiceMemberPhase::Ready || !route_ready {
                member.idle_since_ms = None;
            } else if member.ready_ms.is_none() {
                let now = self.store.time_ms().await?;
                member.ready_ms = Some(now);
                let binding = &member.binding;
                let pool_key = Key::new(
                    "service-pool",
                    &[&binding.tenant, &binding.template, &member.alias],
                )?;
                let row = self
                    .store
                    .get(&pool_key)
                    .await?
                    .ok_or_else(|| Error::Conflict("pool removed".into()))?;
                let mut pool: PoolIntent = row.decode()?;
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
            member.route_ready = route_ready;
            member.runtime_id = runtime_id.map(str::to_owned);
            member.runtime_deletion_retained |= route_ready;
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
            let Some(record) = self.store.get(&key).await? else {
                return Ok(false);
            };
            let mut member: ServiceMember = record.decode()?;
            if member.generation != saved.generation
                || !matches!(
                    member.phase,
                    ServiceMemberPhase::Starting | ServiceMemberPhase::Unknown
                )
                || member.runtime_id.is_some()
            {
                return Ok(false);
            }
            let Some(binding_record) = self.store.get(&binding_key).await? else {
                return Ok(false);
            };
            let binding: AgentBinding = binding_record.decode()?;
            if binding.phase != BindingPhase::Active
                || binding.generation != member.generation
                || binding.current.environment_id != member.environment_id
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
            let Some(record) = self.store.get(&key).await? else {
                return Ok(None);
            };
            let mut member: ServiceMember = record.decode()?;
            if member.generation != saved.generation
                || member.phase == ServiceMemberPhase::Deleting
                || (member.phase == ServiceMemberPhase::Draining) == drain
            {
                return Ok(Some(member));
            }
            let pool_record = self
                .store
                .get(&pool_key)
                .await?
                .ok_or_else(|| Error::Corrupt("service pool missing".into()))?;
            let mut pool: PoolIntent = pool_record.decode()?;
            let target = pool.target_by_version.get(version).copied().unwrap_or(0);
            let allocated = pool.allocated_by_version.get(version).copied().unwrap_or(0);
            let count = pool.draining_by_version.entry(version.into()).or_default();
            let serving = allocated
                .checked_sub(*count)
                .ok_or_else(|| Error::Corrupt("service drain count exceeds allocation".into()))?;
            if drain {
                if serving <= target && !member.failed_runtime_stopped() {
                    return Ok(Some(member));
                }
                member.phase = ServiceMemberPhase::Draining;
                member.drain_started_unix_ms = Some(self.store.time_ms().await?);
                *count += 1;
            } else {
                if serving >= target || !member.route_ready {
                    return Ok(Some(member));
                }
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
            let Some(record) = self.store.get(&key).await? else {
                return Ok(None);
            };
            let mut member: ServiceMember = record.decode()?;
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
            let binding_record = self
                .store
                .get(&binding_key)
                .await?
                .ok_or_else(|| Error::Corrupt("service member Binding missing".into()))?;
            let mut binding: AgentBinding = binding_record.decode()?;
            if member.generation != binding.generation
                || member.environment_id != binding.current.environment_id
            {
                return Err(Error::Corrupt(
                    "service member Binding identity mismatch".into(),
                ));
            }
            if member.phase == ServiceMemberPhase::Deleting {
                return Ok(Some((binding, member)));
            }
            member.phase = ServiceMemberPhase::Deleting;
            member.route_ready = false;
            binding.phase = BindingPhase::Deleting;
            let tx = Transaction::new(
                vec![check(&key, &record), check(&binding_key, &binding_record)],
                vec![put(&key, &member)?, put(&binding_key, &binding)?],
            )?;
            if self.store.commit(&tx).await? {
                return Ok(Some((binding, member)));
            }
        }
        Err(Error::Conflict("service member deletion contention".into()))
    }

    /// Release a physical reservation after deletion has been confirmed.
    pub async fn finish_service_member_delete(&self, saved: &ServiceMember) -> Result<()> {
        let key = saved.key()?;
        let pool_key = saved.pool_key()?;
        let keys = [
            binding_key(&saved.binding)?,
            binding_owner_key(&saved.binding)?,
            environment_owner_key(&saved.binding.tenant, &saved.environment_id)?,
        ];
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some(record) = self.store.get(&key).await? else {
                return Ok(());
            };
            let member: ServiceMember = record.decode()?;
            if member.generation != saved.generation || member.phase != ServiceMemberPhase::Deleting
            {
                return Err(Error::Conflict(
                    "service member deletion identity changed".into(),
                ));
            }
            let pool_record = self
                .store
                .get(&pool_key)
                .await?
                .ok_or_else(|| Error::Corrupt("service pool missing".into()))?;
            let mut pool: PoolIntent = pool_record.decode()?;
            let version = member.binding.template_ref.name();
            release_slot(&mut pool.allocated_by_version, version)?;
            release_slot(&mut pool.draining_by_version, version)?;
            let mut checks = vec![check(&key, &record), check(&pool_key, &pool_record)];
            for key in &keys {
                let record = self.store.get(key).await?.ok_or_else(|| {
                    Error::Conflict("service member deletion associations changed".into())
                })?;
                checks.push(check(key, &record));
            }
            let mut deletes = keys.to_vec();
            deletes.push(key.clone());
            let tx = Transaction::with_deletes(checks, vec![put(&pool_key, &pool)?], deletes)?;
            if self.store.commit(&tx).await? {
                return Ok(());
            }
        }
        Err(Error::Conflict(
            "service physical capacity contention".into(),
        ))
    }

    /// Reserve one physical slot and save its fixed execution identities before creating it.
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
        let snapshot = self
            .store
            .get(&pool_key)
            .await?
            .ok_or_else(|| Error::Conflict("pool removed".into()))?
            .decode::<crate::PoolIntent>()?;
        let task = snapshot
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
            route_ready: false,
            creation_attempt: None,
            old_runtime_terminated: false,
            runtime_teardown_confirmed: false,
            runtime_deletion_retained: false,
            drain_started_unix_ms: None,
            phase: ServiceMemberPhase::Starting,
            running_requests: 0,
            sessions: 0,
            idle_since_ms: None,
            overloaded_until_ms: None,
            overload_since_ms: None,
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
        let key = member_key(
            &scope.tenant,
            &scope.template,
            &alias.alias,
            &scope.binding_id,
        )?;
        let records = [
            put(&key, &member)?,
            put(&binding_key(&scope)?, &binding)?,
            put(&binding_owner_key(&scope)?, &owner)?,
            put(
                &environment_owner_key(&alias.tenant, &environment_id)?,
                &owner,
            )?,
        ];
        for _ in 0..limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&pool_key)
                .await?
                .ok_or_else(|| Error::Conflict("service pool missing".into()))?;
            let mut pool: PoolIntent = record.decode()?;
            if pool.alias_revision != expected_alias_revision {
                return Err(Error::Conflict(
                    "service alias changed before reservation".into(),
                ));
            }
            let allocated = pool.allocated_by_version.get(version).copied().unwrap_or(0);
            let mut checks = vec![check(&pool_key, &record)];
            let next = pool
                .control
                .pending_creates
                .get(version)
                .and_then(|ids| ids.last());
            if next != task.as_ref() {
                return Ok(None);
            }
            if task.is_some() {
                let (settings, _) = self.settings_snapshot().await?;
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
                    self.notify_pool(&alias.tenant, &alias.template, &alias.alias)
                        .await;
                    return Ok(None);
                }
                checks.push(qcheck);
                if let Some(ids) = pool.control.pending_creates.get_mut(version) {
                    ids.pop();
                    if ids.is_empty() {
                        pool.control.pending_creates.remove(version);
                    }
                }
            }
            if pool.physical_members() >= u64::from(pool.policy.max_replicas)
                || pool.active_members(version)
                    >= pool.target_by_version.get(version).copied().unwrap_or(0)
            {
                return Ok(None);
            }
            pool.allocated_by_version
                .insert(version.into(), allocated + 1);
            checks.extend(records.iter().map(|put| Check {
                key: put.key.clone(),
                expected: None,
            }));
            let mut writes = vec![put(&pool_key, &pool)?];
            writes.extend(records.iter().cloned());
            match self.store.commit(&Transaction::new(checks, writes)?).await {
                Ok(true) => return Ok(Some(member)),
                Ok(false) => {}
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
