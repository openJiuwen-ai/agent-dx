//! Alias configuration and two-reference Binding transitions use ordinary revision CAS.
use crate::{
    state::{binding_key, check, put},
    *,
};
use adx_agent_core::{
    activator::{AliasSnapshot, AliasUpdate},
    alias::AliasConfig,
    service_pool::{ScaleControl, ServicePoolPolicy},
    AgentBinding, BindingPhase, EnvironmentRef, Scope, SecondaryEnv, SecondaryIntent, TemplateRef,
};

/// Durable service alias configuration and its requested warm capacity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolIntent {
    pub config: AliasConfig,
    pub alias_revision: String,
    #[serde(default)]
    pub scale_revision: String,
    #[serde(default)]
    pub control: adx_agent_core::service_pool::ScaleControl,
    pub policy: ServicePoolPolicy,
    pub version: String,
    pub target: u32,
    #[serde(default)]
    pub allocated_by_version: std::collections::BTreeMap<String, u32>,
    #[serde(default)]
    pub draining_by_version: std::collections::BTreeMap<String, u32>,
}

impl PoolIntent {
    pub fn active_members(&self, version: &str) -> u32 {
        self.allocated_by_version
            .get(version)
            .copied()
            .unwrap_or_default()
            .saturating_sub(
                self.draining_by_version
                    .get(version)
                    .copied()
                    .unwrap_or_default(),
            )
    }

    pub fn target_for(&self, version: &str) -> u32 {
        if version == self.version {
            self.target
        } else {
            0
        }
    }
    pub(crate) fn allocated(&self) -> u64 {
        self.allocated_by_version
            .values()
            .copied()
            .map(u64::from)
            .sum()
    }
    pub fn committed_slots(&self) -> u64 {
        self.allocated() + self.control.pending_creates.len() as u64
    }
}

#[derive(Serialize, Deserialize)]
struct AliasOperation {
    digest: String,
    snapshot: AliasSnapshot,
}

fn alias_key(tenant: &str, template: &str, alias: &str) -> Result<Key> {
    for value in [tenant, template, alias] {
        adx_agent_core::identifier(value, "alias scope").map_err(Error::Invalid)?;
    }
    Key::new("alias", &[tenant, template, alias])
}

impl AgentState {
    pub async fn selected_version(&self, scope: &Scope) -> Result<String> {
        scope.validate().map_err(Error::Invalid)?;
        Ok(self.desired_version(scope).await?.0)
    }
    pub async fn alias(
        &self,
        tenant: &str,
        template: &str,
        alias: &str,
    ) -> Result<Option<(Revision, AliasConfig)>> {
        Ok(self
            .alias_history(tenant, template, alias)
            .await?
            .map(|(revision, _, config)| (revision, config)))
    }
    pub async fn alias_history(
        &self,
        tenant: &str,
        template: &str,
        alias: &str,
    ) -> Result<Option<(Revision, Option<Revision>, AliasConfig)>> {
        adx_agent_core::alias_name(alias).map_err(Error::Invalid)?;
        let Some(record) = self.store.get(&alias_key(tenant, template, alias)?).await? else {
            return Ok(None);
        };
        let config: AliasConfig = record.decode()?;
        config.validate().map_err(Error::Corrupt)?;
        if config.tenant != tenant || config.template != template || config.alias != alias {
            return Err(Error::Corrupt("alias identity mismatch".into()));
        }
        Ok(Some((record.revision, record.previous_revision, config)))
    }

    /// Update an alias and its shared-pool intent in the same revision transaction.
    /// Ambiguous writes are resolved only through the original operation record.
    pub async fn update_alias(&self, request: &AliasUpdate) -> Result<AliasSnapshot> {
        let config = &request.config;
        config.validate().map_err(Error::Invalid)?;
        let expected = request
            .expected_revision
            .as_deref()
            .map(Revision::parse)
            .transpose()?;
        let scope = [&*config.tenant, &*config.template, &*config.alias];
        let key = alias_key(scope[0], scope[1], scope[2])?;
        let pool_key = Key::new("service-pool", &scope)?;
        let operation_key = request
            .operation_id
            .as_deref()
            .map(|id| {
                adx_agent_core::identifier(id, "operation_id").map_err(Error::Invalid)?;
                Key::new(
                    "service-pool-operation",
                    &[scope[0], scope[1], scope[2], id],
                )
            })
            .transpose()?;
        let digest = request.parameters_digest().map_err(Error::Invalid)?;
        if let Some(result) = self
            .read_alias_operation(operation_key.as_ref(), &digest)
            .await?
        {
            return Ok(result);
        }
        if let Some(record) = self.store.get(&key).await? {
            let previous: AliasConfig = record.decode()?;
            if Some(&record.revision) != expected.as_ref() {
                // A concurrent replay may have committed since the initial operation lookup.
                return self
                    .read_alias_operation(operation_key.as_ref(), &digest)
                    .await?
                    .ok_or_else(|| Error::Conflict("alias revision changed".into()));
            }
            if request.rules_omitted && !previous.rules.is_empty() {
                return Err(Error::Invalid(
                    "include rules or explicitly clear them with []".into(),
                ));
            }
            if previous.seed != config.seed {
                return Err(Error::Invalid("alias seed is immutable".into()));
            }
        }
        let (previous_revision, saved_pool) = self.load::<PoolIntent>(&pool_key).await?.unzip();
        let effective = request
            .service_pool
            .clone()
            .or_else(|| saved_pool.as_ref().map(|p| p.policy.clone()));
        if let Some(policy) = &effective {
            policy.validate(&config.versions).map_err(Error::Invalid)?;
            if saved_pool
                .as_ref()
                .is_some_and(|pool| pool.committed_slots() > u64::from(policy.max_replicas))
            {
                return Err(Error::Conflict(
                    "max_replicas is below committed service capacity".into(),
                ));
            }
            if operation_key.is_none() {
                return Err(Error::Invalid(
                    "operation_id is required for a service alias update".into(),
                ));
            }
        }
        for entry in &config.versions {
            let template = self
                .template(scope[0], scope[1], &entry.version)
                .await?
                .ok_or_else(|| {
                    Error::Invalid("alias references an unpublished template version".into())
                })?;
            if effective.is_some() && entry.weight > 0 && !template.shared_service {
                return Err(Error::Invalid(
                    "a service alias requires shared_service on its positive versions".into(),
                ));
            }
        }
        let mut value = put(&key, config)?;
        value.record.previous_revision = expected.clone();
        let previous_alias_revision = expected.as_ref().map(|r| r.as_str().to_owned());
        let snapshot = AliasSnapshot {
            config: config.clone(),
            revision: value.record.revision.as_str().to_owned(),
            service_pool: effective.clone(),
        };
        let mut checks = vec![Check { key, expected }];
        let mut writes = vec![value];
        if let Some(policy) = &effective {
            let version =
                ServicePoolPolicy::active_version(&config.versions).map_err(Error::Invalid)?;
            if config.rules.iter().any(|rule| rule.version != version) {
                return Err(Error::Invalid(
                    "shared service rule targets an inactive version".into(),
                ));
            }
            let current = saved_pool.as_ref().map_or(0, |p| p.active_members(version));
            let (draining_by_version, allocated_by_version) = saved_pool
                .as_ref()
                .map(|p| {
                    (
                        p.draining_by_version.clone(),
                        p.allocated_by_version.clone(),
                    )
                })
                .unwrap_or_default();
            let control = saved_pool
                .as_ref()
                .filter(|pool| pool.version == version)
                .map_or_else(ScaleControl::default, |pool| ScaleControl {
                    last_scale_out_ms: pool.control.last_scale_out_ms,
                    last_scale_in_ms: pool.control.last_scale_in_ms,
                    ..Default::default()
                });
            let intent = PoolIntent {
                scale_revision: Revision::new().as_str().into(),
                version: version.to_owned(),
                target: policy.reserved_replicas.max(current),
                control,
                config: config.clone(),
                draining_by_version,
                allocated_by_version,
                alias_revision: snapshot.revision.clone(),
                policy: policy.clone(),
            };
            writes.push(put(&pool_key, &intent)?);
            checks.push(Check {
                key: pool_key,
                expected: previous_revision.map(|record| record.revision),
            });
        }
        if effective.is_some() || saved_pool.is_some() {
            let audit_key = Key::new(
                "service-pool-audit",
                &[
                    config.tenant.as_str(),
                    config.template.as_str(),
                    config.alias.as_str(),
                    snapshot.revision.as_str(),
                ],
            )?;
            let audit = serde_json::json!({
                "actor": request.actor.clone().unwrap_or_else(|| config.tenant.clone()),
                "at_ms": self.store.time_ms().await?,
                "tenant": config.tenant.clone(),
                "template": config.template.clone(),
                "alias": config.alias.clone(),
                "previous_revision": previous_alias_revision,
                "revision": snapshot.revision.clone(),
                "before": saved_pool.as_ref().map(|p| p.policy.clone()),
                "after": effective.clone(),
            });
            checks.push(Check {
                key: audit_key.clone(),
                expected: None,
            });
            writes.push(put(&audit_key, &audit)?);
        }
        if let Some(op) = operation_key.as_ref() {
            checks.push(Check {
                key: op.clone(),
                expected: None,
            });
            writes.push(put(
                op,
                &AliasOperation {
                    digest: digest.clone(),
                    snapshot: snapshot.clone(),
                },
            )?);
        }
        match self.store.commit(&Transaction::new(checks, writes)?).await {
            Ok(true) => {
                if snapshot.service_pool.is_some() {
                    self.notify_pool(&config.tenant, &config.template, &config.alias)
                        .await;
                }
                Ok(snapshot)
            }
            Ok(false) => self
                .read_alias_operation(operation_key.as_ref(), &digest)
                .await?
                .ok_or_else(|| Error::Conflict("alias revision changed".into())),
            Err(error @ Error::OutcomeUnknown(_)) => {
                match self
                    .read_alias_operation(operation_key.as_ref(), &digest)
                    .await
                {
                    Ok(Some(saved)) => Ok(saved),
                    Err(conflict @ Error::Conflict(_)) => Err(conflict),
                    _ => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn read_alias_operation(
        &self,
        key: Option<&Key>,
        digest: &str,
    ) -> Result<Option<AliasSnapshot>> {
        let Some(key) = key else { return Ok(None) };
        let Some(record) = self.store.get(key).await? else {
            return Ok(None);
        };
        if record.value.get("input").is_some() {
            return Err(Error::Conflict(
                "operation ID was already used for a pool command".into(),
            ));
        }
        let saved: AliasOperation = record.decode()?;
        if saved.digest != digest {
            return Err(Error::Conflict(
                "alias operation_id already used with different parameters".into(),
            ));
        }
        Ok(Some(saved.snapshot))
    }

    pub async fn service_pool(
        &self,
        tenant: &str,
        template: &str,
        alias: &str,
    ) -> Result<Option<PoolIntent>> {
        alias_key(tenant, template, alias)?;
        let key = Key::new("service-pool", &[tenant, template, alias])?;
        self.store
            .get(&key)
            .await?
            .map(|record| record.decode())
            .transpose()
    }

    /// None creates an alias; updates require the exact last observed revision.
    pub async fn put_alias(
        &self,
        config: &AliasConfig,
        expected: Option<&Revision>,
    ) -> Result<Revision> {
        let snapshot = self
            .update_alias(&AliasUpdate {
                rules_omitted: false,
                config: config.clone(),
                expected_revision: expected.map(|value| value.as_str().to_owned()),
                service_pool: None,
                operation_id: None,
                actor: None,
            })
            .await?;
        Revision::parse(&snapshot.revision)
    }

    pub(crate) async fn desired_version(
        &self,
        scope: &Scope,
    ) -> Result<(String, Option<Check>, Option<String>)> {
        match &scope.template_ref {
            TemplateRef::Version(version) => Ok((version.clone(), None, None)),
            TemplateRef::Alias(alias) => {
                let (revision, config) =
                    self.alias(&scope.tenant, &scope.template, alias)
                        .await?
                        .ok_or_else(|| Error::Invalid("alias does not exist".into()))?;
                let version = config
                    .select(&scope.binding_id)
                    .map_err(Error::Invalid)?
                    .to_owned();
                Ok((
                    version,
                    Some(Check {
                        key: alias_key(&scope.tenant, &scope.template, alias)?,
                        expected: Some(revision),
                    }),
                    Some(config.seed),
                ))
            }
        }
    }

    /// Persist a candidate before Platform side effects, or retire an obsolete candidate.
    /// Retiring references always remain until the caller confirms cleanup.
    pub async fn prepare_binding(&self, scope: &Scope) -> Result<AgentBinding> {
        self.prepare_binding_with_snapshot(scope, None, None).await
    }

    /// Prepare a candidate using the exact desired version and optional validated Golden.
    pub async fn prepare_binding_with_snapshot(
        &self,
        scope: &Scope,
        decision: Option<(&str, Option<&str>)>,
        expected_generation: Option<&str>,
    ) -> Result<AgentBinding> {
        let key = binding_key(scope)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("binding missing".into()))?;
            let mut binding = crate::state::decode_binding(scope, &record)?;
            if expected_generation.is_some_and(|generation| binding.generation != generation) {
                return Err(Error::Conflict(
                    "binding generation changed before preparation".into(),
                ));
            }
            if binding.phase != BindingPhase::Active {
                return Ok(binding);
            }
            if binding
                .secondary
                .as_ref()
                .is_some_and(|s| s.environment.version == binding.current.version)
            {
                return Ok(binding);
            }
            let (version, alias_check, _) = self.desired_version(scope).await?;
            let mut checks = vec![check(&key, &record)];
            checks.extend(alias_check);
            match &mut binding.secondary {
                Some(secondary) if secondary.intent == SecondaryIntent::Retiring => {
                    return Ok(binding)
                }
                Some(secondary)
                    if secondary.environment.version == version
                        && binding.current.version != version =>
                {
                    return Ok(binding)
                }
                Some(secondary) => secondary.intent = SecondaryIntent::Retiring,
                None if binding.current.version == version => return Ok(binding),
                None => {
                    if decision.is_some_and(|(selected, _)| selected != version) {
                        return Err(Error::Conflict(
                            "selected template version changed; retry candidate".into(),
                        ));
                    }
                    let template = self
                        .template(&scope.tenant, &scope.template, &version)
                        .await?
                        .ok_or_else(|| {
                            Error::Unavailable(format!(
                                "desired template version {version} does not exist"
                            ))
                        })?;
                    let mut environment =
                        EnvironmentRef::new(version, format!("adx-{}", uuid::Uuid::new_v4()));
                    if let Some(recipe) = adx_agent_core::prewarm::template_golden(&template) {
                        let (_, checked) = decision.ok_or_else(|| {
                            Error::Conflict(
                                "candidate needs a current template startup decision".into(),
                            )
                        })?;
                        environment.pending_snapshot_id = checked
                            .filter(|id| *id == recipe.snapshot_id)
                            .map(str::to_owned);
                    }
                    binding.secondary = Some(SecondaryEnv {
                        replacement_environment_id: None,
                        environment,
                        intent: SecondaryIntent::Preparing,
                    });
                }
            }
            if self
                .store
                .commit(&Transaction::new(checks, vec![put(&key, &binding)?])?)
                .await?
            {
                return Ok(binding);
            }
        }
        Err(Error::Conflict("binding preparation contention".into()))
    }

    /// Reserve a new allocation after the caller authoritatively confirms the old execution absent.
    /// Concurrent callers share the same candidate. Changed lifecycles conflict.
    pub async fn prepare_paused_rebuild(&self, saved: &AgentBinding) -> Result<AgentBinding> {
        let key = binding_key(&saved.scope)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("binding missing".into()))?;
            let mut binding = crate::state::decode_binding(&saved.scope, &record)?;
            if binding.phase != BindingPhase::Active
                || binding.generation != saved.generation
                || binding.current != saved.current
            {
                return Err(Error::Conflict("binding changed before rebuild".into()));
            }
            if let Some(candidate) = &binding.secondary {
                return if candidate.environment.version == binding.current.version
                    && candidate.intent == SecondaryIntent::Preparing
                {
                    Ok(binding)
                } else {
                    Err(Error::Conflict("binding already has a candidate".into()))
                };
            }
            let mut environment = EnvironmentRef::new(
                binding.current.version.clone(),
                format!("adx-{}", uuid::Uuid::new_v4()),
            );
            environment.pending_snapshot_id = binding.current.snapshot_id.clone();
            binding.secondary = Some(SecondaryEnv {
                replacement_environment_id: None,
                environment,
                intent: SecondaryIntent::Preparing,
            });
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record)],
                    vec![put(&key, &binding)?],
                )?)
                .await?
            {
                return Ok(binding);
            }
        }
        Err(Error::Conflict("binding rebuild contention".into()))
    }

    /// Caller must observe the candidate Ready before requesting promotion.
    pub async fn switch_current(&self, prepared: &AgentBinding) -> Result<AgentBinding> {
        let key = binding_key(&prepared.scope)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Conflict("binding missing".into()))?;
        let mut binding: AgentBinding = record.decode()?;
        let (version, alias_check, _) = if binding
            .secondary
            .as_ref()
            .is_some_and(|s| s.environment.version == binding.current.version)
        {
            (binding.current.version.clone(), None, None)
        } else {
            self.desired_version(&binding.scope).await?
        };
        let secondary = binding
            .secondary
            .as_ref()
            .ok_or_else(|| Error::Conflict("candidate missing".into()))?;
        if binding.generation != prepared.generation
            || binding.phase != BindingPhase::Active
            || binding.current != prepared.current
            || binding.secondary != prepared.secondary
            || secondary.intent != SecondaryIntent::Preparing
            || secondary.environment.version != version
        {
            return Err(Error::Conflict(
                "candidate or desired version changed".into(),
            ));
        }
        let mut secondary = binding
            .secondary
            .take()
            .ok_or_else(|| Error::Conflict("candidate missing".into()))?;
        std::mem::swap(&mut binding.current, &mut secondary.environment);
        secondary.intent = SecondaryIntent::Retiring;
        binding.secondary = Some(secondary);
        let mut checks = vec![check(&key, &record)];
        checks.extend(alias_check);
        if !self
            .store
            .commit(&Transaction::new(checks, vec![put(&key, &binding)?])?)
            .await?
        {
            return Err(Error::Conflict("binding changed during switch".into()));
        }
        Ok(binding)
    }

    /// Persist cleanup intent for exactly the candidate observed by the caller.
    /// A changed generation, current or secondary returns Conflict without retiring another Env.
    pub async fn retire_secondary(&self, saved: &AgentBinding) -> Result<AgentBinding> {
        self.retire_secondary_with_replacement(saved, false).await
    }

    /// Reserve a successor before transferring snapshot ownership or cleaning the old candidate.
    pub async fn reserve_secondary_replacement(
        &self,
        saved: &AgentBinding,
    ) -> Result<AgentBinding> {
        self.retire_secondary_with_replacement(saved, true).await
    }

    async fn retire_secondary_with_replacement(
        &self,
        saved: &AgentBinding,
        replace: bool,
    ) -> Result<AgentBinding> {
        let key = binding_key(&saved.scope)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Conflict("binding missing".into()))?;
        let mut binding: AgentBinding = record.decode()?;
        if binding.generation != saved.generation
            || binding.phase != BindingPhase::Active
            || binding.current != saved.current
            || binding.secondary != saved.secondary
        {
            return Err(Error::Conflict(
                "candidate changed before retirement".into(),
            ));
        }
        let secondary = binding
            .secondary
            .as_mut()
            .ok_or_else(|| Error::Conflict("candidate missing".into()))?;
        if replace
            && (secondary.intent != SecondaryIntent::Preparing
                || secondary.replacement_environment_id.is_some())
        {
            return Err(Error::Conflict(
                "candidate replacement is already pending".into(),
            ));
        }
        secondary.intent = SecondaryIntent::Retiring;
        if replace {
            secondary.replacement_environment_id = Some(format!("adx-{}", uuid::Uuid::new_v4()));
        }
        if !self
            .store
            .commit(&Transaction::new(
                vec![check(&key, &record)],
                vec![put(&key, &binding)?],
            )?)
            .await?
        {
            return Err(Error::Conflict(
                "candidate changed before retirement".into(),
            ));
        }
        Ok(binding)
    }

    /// Install the reserved identity, arbitrating promotion or retirement with the current alias.
    /// Rejects stale references/alias revisions and promotion without confirmed snapshot admission.
    pub async fn finish_secondary_replacement(
        &self,
        retired: &AgentBinding,
        can_prepare: bool,
    ) -> Result<()> {
        let key = binding_key(&retired.scope)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Conflict("binding missing".into()))?;
        let mut binding: AgentBinding = record.decode()?;
        if binding.phase != BindingPhase::Active
            || binding.generation != retired.generation
            || binding.current != retired.current
            || binding.secondary != retired.secondary
        {
            return Err(Error::Conflict("replacement reference changed".into()));
        }
        let secondary = binding
            .secondary
            .as_mut()
            .ok_or_else(|| Error::Conflict("candidate missing".into()))?;
        if secondary.intent != SecondaryIntent::Retiring {
            return Err(Error::Conflict("candidate is not retiring".into()));
        }
        let mut checks = vec![check(&key, &record)];
        let wanted = if secondary.environment.version == binding.current.version {
            true
        } else {
            let (version, alias_check, _) = self.desired_version(&binding.scope).await?;
            checks.extend(alias_check);
            version == secondary.environment.version
        };
        if wanted && !can_prepare {
            return Err(Error::Conflict(
                "replacement admission is no longer usable".into(),
            ));
        }
        let id = secondary
            .replacement_environment_id
            .take()
            .ok_or_else(|| Error::Conflict("replacement missing".into()))?;
        binding
            .creation_attempts
            .remove(&secondary.environment.environment_id);
        secondary.environment.environment_id = id;
        secondary.intent = if wanted {
            SecondaryIntent::Preparing
        } else {
            secondary.environment.pending_snapshot_id = secondary
                .environment
                .snapshot_id
                .take()
                .or(secondary.environment.pending_snapshot_id.take());
            SecondaryIntent::Retiring
        };
        if !self
            .store
            .commit(&Transaction::new(checks, vec![put(&key, &binding)?])?)
            .await?
        {
            return Err(Error::Conflict("replacement changed during cleanup".into()));
        }
        Ok(())
    }

    /// Clear exactly the retired reference whose deletion and associations were confirmed.
    pub async fn clear_secondary(&self, retired: &AgentBinding) -> Result<()> {
        if retired
            .secondary
            .as_ref()
            .is_none_or(|s| s.intent != SecondaryIntent::Retiring)
        {
            return Err(Error::Conflict("reference is not retiring".into()));
        }
        let key = binding_key(&retired.scope)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Conflict("binding missing".into()))?;
        let mut binding: AgentBinding = record.decode()?;
        if binding.generation != retired.generation || binding.secondary != retired.secondary {
            return Err(Error::Conflict("retired reference changed".into()));
        }
        if let Some(secondary) = &binding.secondary {
            binding
                .creation_attempts
                .remove(&secondary.environment.environment_id);
        }
        binding.secondary = None;
        if !self
            .store
            .commit(&Transaction::new(
                vec![check(&key, &record)],
                vec![put(&key, &binding)?],
            )?)
            .await?
        {
            return Err(Error::Conflict("binding changed during cleanup".into()));
        }
        Ok(())
    }

    /// Record one confirmed allocation without changing its retry identity or backoff.
    pub async fn acknowledge_creation(
        &self,
        saved: &AgentBinding,
        environment: &EnvironmentRef,
    ) -> Result<()> {
        let key = binding_key(&saved.scope)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("binding missing".into()))?;
            let mut binding: AgentBinding = record.decode()?;
            if binding.phase != BindingPhase::Active
                || binding.generation != saved.generation
                || !(binding.current == *environment
                    || binding.secondary.as_ref().is_some_and(|s| {
                        s.intent == SecondaryIntent::Preparing && s.environment == *environment
                    }))
            {
                return Err(Error::Conflict(
                    "creation reference changed before acknowledgement".into(),
                ));
            }
            let attempt = binding
                .creation_attempts
                .entry(environment.environment_id.clone())
                .or_default();
            if attempt.acknowledged {
                return Ok(());
            }
            attempt.acknowledged = true;
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record)],
                    vec![put(&key, &binding)?],
                )?)
                .await?
            {
                return Ok(());
            }
        }
        Err(Error::Conflict(
            "creation acknowledgement contention".into(),
        ))
    }

    /// Defer the saved attempt; only confirmed pre-assignment cancellation advances its number.
    pub async fn defer_creation(
        &self,
        saved: &AgentBinding,
        environment: &EnvironmentRef,
        expected: &adx_agent_core::CreationAttempt,
        advance_attempt: bool,
        now_unix_ms: u64,
    ) -> Result<AgentBinding> {
        let key = binding_key(&saved.scope)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("binding missing".into()))?;
            let mut binding: AgentBinding = record.decode()?;
            if binding.generation != saved.generation
                || binding.phase != BindingPhase::Active
                || !(binding.current == *environment
                    || binding.secondary.as_ref().is_some_and(|s| {
                        s.intent == SecondaryIntent::Preparing && s.environment == *environment
                    }))
            {
                return Err(Error::Conflict("creation reference changed".into()));
            }
            let current = binding
                .creation_attempts
                .get(&environment.environment_id)
                .cloned()
                .unwrap_or_default();
            if current != *expected {
                return Ok(binding);
            }
            let number = if advance_attempt {
                current
                    .number
                    .checked_add(1)
                    .ok_or_else(|| Error::Conflict("creation attempt exhausted".into()))?
            } else {
                current.number
            };
            let backoff_seconds = match current.backoff_seconds {
                0 => 5,
                n => n.saturating_mul(2).min(60),
            };
            let retry_after_unix_ms = now_unix_ms
                .checked_add(backoff_seconds * 1000)
                .ok_or_else(|| Error::Invalid("creation retry time overflow".into()))?;
            binding.creation_attempts.insert(
                environment.environment_id.clone(),
                adx_agent_core::CreationAttempt {
                    acknowledged: current.acknowledged,
                    number,
                    retry_after_unix_ms,
                    backoff_seconds,
                },
            );
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record)],
                    vec![put(&key, &binding)?],
                )?)
                .await?
            {
                return Ok(binding);
            }
        }
        Err(Error::Conflict("creation attempt contention".into()))
    }

    /// Fix Volume UIDs before creating an Environment; merge only within the same lifecycle.
    pub async fn fix_volumes(
        &self,
        saved: &AgentBinding,
        references: &std::collections::BTreeMap<String, String>,
    ) -> Result<AgentBinding> {
        let key = binding_key(&saved.scope)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("binding missing".into()))?;
            let mut binding: AgentBinding = record.decode()?;
            if binding.generation != saved.generation || binding.phase != BindingPhase::Active {
                return Err(Error::Conflict("binding lifecycle changed".into()));
            }
            for (id, uid) in references {
                if binding.volumes.get(id).is_some_and(|fixed| fixed != uid) {
                    return Err(Error::Conflict("fixed Volume UID changed".into()));
                }
                binding.volumes.insert(id.clone(), uid.clone());
            }
            let old: AgentBinding = record.decode()?;
            if binding.volumes == old.volumes {
                return Ok(binding);
            }
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record)],
                    vec![put(&key, &binding)?],
                )?)
                .await?
            {
                return Ok(binding);
            }
        }
        Err(Error::Conflict("Volume reference contention".into()))
    }
}
