//! Alias configuration and two-reference Binding transitions use ordinary revision CAS.
use crate::{
    state::{binding_key, check, put},
    *,
};
use adx_agent_core::{
    activator::{AliasSnapshot, AliasUpdate},
    alias::AliasConfig,
    service_pool::ServicePoolPolicy,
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
    pub target_by_version: std::collections::BTreeMap<String, u32>,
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

    pub(crate) fn reset_targets(&mut self) -> Result<()> {
        self.control.capacity.clear();
        self.control.pending_creates.clear();
        self.target_by_version.clear();
        if !self.control.retiring {
            let total = self
                .control
                .manual_target
                .unwrap_or(self.policy.reserved_replicas);
            let mut targets = self
                .policy
                .weighted_targets(&self.config.versions, total)
                .map_err(Error::Invalid)?;
            // Returning to automatic control must not evict active elastic members.
            if self.control.manual_target.is_none() {
                for (v, n) in &mut targets {
                    *n = (*n).max(self.active_members(v));
                }
            }
            self.target_by_version = targets;
        }
        Ok(())
    }

    pub fn physical_members(&self) -> u64 {
        self.allocated_by_version
            .values()
            .copied()
            .map(u64::from)
            .sum::<u64>()
            + self
                .control
                .pending_creates
                .values()
                .map(|ids| ids.len() as u64)
                .sum::<u64>()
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
pub(crate) fn rollout_key(scope: &Scope) -> Result<Key> {
    Key::new(
        "binding-rollout",
        &[
            &scope.tenant,
            &scope.template,
            scope.template_ref.kind(),
            scope.template_ref.name(),
            &scope.binding_id,
        ],
    )
}

/// Persisted retry metadata for one Binding generation and version change.
#[derive(Default, Serialize, Deserialize)]
pub struct RolloutProgress {
    generation: String,
    from_version: String,
    to_version: String,
    pause_environment: String,
    pause_attempt: u8,
    failed_candidates: u8,
    pub retry_after_unix_ms: u64,
}

impl RolloutProgress {
    pub const MAX_PAUSE_ATTEMPTS: u8 = 4;
    pub const MAX_REBUILD_BACKOFF_SECONDS: u64 = 300;
    const REBUILD_BACKOFF_SECONDS: [u64; 5] = [5, 15, 45, 120, Self::MAX_REBUILD_BACKOFF_SECONDS];

    pub fn pause_attempt(&self, environment_id: &str) -> u8 {
        if self.pause_environment == environment_id {
            self.pause_attempt
        } else {
            0
        }
    }

    fn for_binding(record: Option<&Record>, binding: &AgentBinding, version: &str) -> Result<Self> {
        if let Some(record) = record {
            let progress: Self = record.decode()?;
            if progress.generation == binding.generation
                && progress.from_version == binding.current.version
                && progress.to_version == version
            {
                return Ok(progress);
            }
        }
        Ok(Self {
            generation: binding.generation.clone(),
            from_version: binding.current.version.clone(),
            to_version: version.into(),
            ..Self::default()
        })
    }
}

impl AgentState {
    pub async fn rollout_progress(
        &self,
        binding: &AgentBinding,
        version: &str,
    ) -> Result<RolloutProgress> {
        let record = self.store.get(&rollout_key(&binding.scope)?).await?;
        RolloutProgress::for_binding(record.as_ref(), binding, version)
    }

    /// Forget the finished pause identity only after Platform explicitly rejected it.
    pub async fn advance_candidate_pause(&self, saved: &AgentBinding, attempt: u8) -> Result<()> {
        self.update_candidate_retry(saved, Some(attempt))
            .await
            .map(|_| ())
    }

    /// Atomically retire the candidate and return the committed number of failures for this version change.
    pub async fn retire_failed_candidate(&self, saved: &AgentBinding) -> Result<u8> {
        self.update_candidate_retry(saved, None).await
    }

    async fn update_candidate_retry(
        &self,
        saved: &AgentBinding,
        rejected_pause: Option<u8>,
    ) -> Result<u8> {
        let key = binding_key(&saved.scope)?;
        let progress_key = rollout_key(&saved.scope)?;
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
                "candidate changed before updating retry state".into(),
            ));
        }
        let secondary = binding
            .secondary
            .as_ref()
            .filter(|s| s.intent == SecondaryIntent::Preparing)
            .ok_or_else(|| Error::Conflict("candidate is no longer preparing".into()))?;
        let progress_record = self.store.get(&progress_key).await?;
        let mut progress = RolloutProgress::for_binding(
            progress_record.as_ref(),
            &binding,
            &secondary.environment.version,
        )?;
        let mut writes = Vec::new();
        if let Some(attempt) = rejected_pause {
            let current = progress.pause_attempt(&secondary.environment.environment_id);
            if current != attempt || current >= RolloutProgress::MAX_PAUSE_ATTEMPTS {
                return Ok(progress.failed_candidates);
            }
            progress.pause_environment = secondary.environment.environment_id.clone();
            progress.pause_attempt = current + 1;
        } else {
            progress.failed_candidates = progress.failed_candidates.saturating_add(1);
            let delay_index = (usize::from(progress.failed_candidates) - 1)
                .min(RolloutProgress::REBUILD_BACKOFF_SECONDS.len() - 1);
            let delay_ms = RolloutProgress::REBUILD_BACKOFF_SECONDS[delay_index] * 1_000;
            progress.retry_after_unix_ms =
                adx_agent_core::unix_time_millis().saturating_add(delay_ms);
            let mut retired = secondary.clone();
            retired.intent = SecondaryIntent::Retiring;
            binding.secondary = Some(retired);
            writes.push(put(&key, &binding)?);
        }
        writes.push(put(&progress_key, &progress)?);
        let checks = vec![
            check(&key, &record),
            Check {
                key: progress_key,
                expected: progress_record.map(|record| record.revision),
            },
        ];
        if !self
            .store
            .commit(&Transaction::new(checks, writes)?)
            .await?
        {
            return Err(Error::Conflict("candidate retry state changed".into()));
        }
        Ok(progress.failed_candidates)
    }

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
        adx_agent_core::alias_name(alias).map_err(Error::Invalid)?;
        let Some(record) = self.store.get(&alias_key(tenant, template, alias)?).await? else {
            return Ok(None);
        };
        let config: AliasConfig = record.decode()?;
        config.validate().map_err(Error::Corrupt)?;
        if config.tenant != tenant || config.template != template || config.alias != alias {
            return Err(Error::Corrupt("alias identity mismatch".into()));
        }
        Ok(Some((record.revision, config)))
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
            if previous.seed != config.seed {
                return Err(Error::Invalid("alias seed is immutable".into()));
            }
        }
        let previous_pool = self.store.get(&pool_key).await?;
        let saved_pool = previous_pool
            .as_ref()
            .map(Record::decode::<PoolIntent>)
            .transpose()?;
        let effective = match (&request.service_pool, &saved_pool) {
            (Some(policy), _) => Some(policy.clone()),
            (None, Some(saved)) => Some(saved.policy.clone()),
            (None, None) => None,
        };
        if let Some(policy) = &effective {
            policy.validate(&config.versions).map_err(Error::Invalid)?;
            if saved_pool
                .as_ref()
                .is_some_and(|pool| pool.physical_members() > u64::from(policy.max_replicas))
            {
                return Err(Error::Conflict(
                    "max_replicas is below occupied physical capacity".into(),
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
        let value = put(&key, config)?;
        let snapshot = AliasSnapshot {
            config: config.clone(),
            revision: value.record.revision.as_str().to_owned(),
            service_pool: effective.clone(),
        };
        let mut checks = vec![Check { key, expected }];
        let mut writes = vec![value];
        if let Some(policy) = effective {
            let mut control = saved_pool
                .as_ref()
                .map(|p| p.control.clone())
                .unwrap_or_default();
            control
                .startup_ms
                .retain(|v, _| config.versions.iter().any(|entry| entry.version == *v));
            let mut intent = PoolIntent {
                scale_revision: Revision::new().as_str().into(),
                target_by_version: Default::default(),
                control,
                config: config.clone(),
                draining_by_version: saved_pool
                    .as_ref()
                    .map(|pool| pool.draining_by_version.clone())
                    .unwrap_or_default(),
                allocated_by_version: saved_pool
                    .map(|pool| pool.allocated_by_version)
                    .unwrap_or_default(),
                alias_revision: snapshot.revision.clone(),

                policy,
            };
            intent.reset_targets()?;
            writes.push(put(&pool_key, &intent)?);
            checks.push(Check {
                key: pool_key,
                expected: previous_pool.map(|record| record.revision),
            });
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
                config: config.clone(),
                expected_revision: expected.map(|value| value.as_str().to_owned()),
                service_pool: None,
                operation_id: None,
            })
            .await?;
        Revision::parse(&snapshot.revision)
    }

    pub(crate) async fn desired_version(&self, scope: &Scope) -> Result<(String, Option<Check>)> {
        match &scope.template_ref {
            TemplateRef::Version(version) => Ok((version.clone(), None)),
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
                ))
            }
        }
    }

    /// Persist a candidate before Platform side effects, or retire an obsolete candidate.
    /// Retiring references always remain until the caller confirms cleanup.
    pub async fn prepare_binding(&self, scope: &Scope) -> Result<AgentBinding> {
        self.prepare_binding_with_snapshot(scope, None).await
    }

    /// Prepare a candidate using the exact desired version and optional validated Golden.
    pub async fn prepare_binding_with_snapshot(
        &self,
        scope: &Scope,
        decision: Option<(&str, Option<&str>)>,
    ) -> Result<AgentBinding> {
        let key = binding_key(scope)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("binding missing".into()))?;
            let mut binding: AgentBinding = record.decode()?;
            if binding.phase != BindingPhase::Active {
                return Ok(binding);
            }
            let (version, alias_check) = self.desired_version(scope).await?;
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

    /// Caller must observe the candidate Ready before requesting promotion.
    pub async fn switch_current(&self, prepared: &AgentBinding) -> Result<AgentBinding> {
        let key = binding_key(&prepared.scope)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Conflict("binding missing".into()))?;
        let mut binding: AgentBinding = record.decode()?;
        let (version, alias_check) = self.desired_version(&binding.scope).await?;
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
        let progress_key = rollout_key(&binding.scope)?;
        let mut deletes = Vec::new();
        if let Some(progress) = self.store.get(&progress_key).await? {
            checks.push(check(&progress_key, &progress));
            deletes.push(progress_key);
        }
        if !self
            .store
            .commit(&Transaction::with_deletes(
                checks,
                vec![put(&key, &binding)?],
                deletes,
            )?)
            .await?
        {
            return Err(Error::Conflict("binding changed during switch".into()));
        }
        Ok(binding)
    }

    /// Persist cleanup intent for exactly the candidate observed by the caller.
    /// A changed generation, current or secondary returns Conflict without retiring another Env.
    pub async fn retire_secondary(&self, saved: &AgentBinding) -> Result<AgentBinding> {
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
        secondary.intent = SecondaryIntent::Retiring;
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

    /// Defer the saved creation attempt. Advance only after confirmed pre-assignment
    /// cancellation, or a terminal CREATE with the old Environment confirmed absent.
    /// An active previous Env or unknown outcome keeps the request identity.
    /// Changed lifecycles/references return Conflict; an advanced attempt is reused.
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

    pub async fn binding_records(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, AgentBinding)>> {
        self.store
            .page(index, after, limit)
            .await?
            .into_iter()
            .map(|(key, record)| Ok((key, record.decode()?)))
            .collect()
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
