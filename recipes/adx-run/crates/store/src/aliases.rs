//! Alias configuration and two-reference Binding transitions use ordinary revision CAS.
use crate::{
    state::{binding_key, check, put},
    *,
};
use adx_agent_core::{
    alias::AliasConfig, AgentBinding, BindingPhase, EnvironmentRef, Scope, SecondaryEnv,
    SecondaryIntent, TemplateRef,
};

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

    /// None creates an alias; updates require the exact last observed revision.
    pub async fn put_alias(
        &self,
        config: &AliasConfig,
        expected: Option<&Revision>,
    ) -> Result<Revision> {
        self.update_alias(config, expected, false).await
    }

    /// Omission must not erase rules. The same revision CAS fences the read and write.
    pub async fn update_alias(
        &self,
        config: &AliasConfig,
        expected: Option<&Revision>,
        rules_omitted: bool,
    ) -> Result<Revision> {
        config.validate().map_err(Error::Invalid)?;
        let key = alias_key(&config.tenant, &config.template, &config.alias)?;
        if let Some(record) = self.store.get(&key).await? {
            let previous: AliasConfig = record.decode()?;
            if Some(&record.revision) != expected {
                return Err(Error::Conflict("alias revision changed".into()));
            }
            if rules_omitted && !previous.rules.is_empty() {
                return Err(Error::Invalid(
                    "include rules or explicitly clear them with []".into(),
                ));
            }
            if previous.seed != config.seed {
                return Err(Error::Invalid("alias seed is immutable".into()));
            }
        }
        for entry in &config.versions {
            if self
                .template(&config.tenant, &config.template, &entry.version)
                .await?
                .is_none()
            {
                return Err(Error::Invalid(
                    "alias references an unpublished template version".into(),
                ));
            }
        }
        let mut value = put(&key, config)?;
        value.record.previous_revision = expected.cloned();
        let revision = value.record.revision.clone();
        if !self
            .store
            .commit(&Transaction::new(
                vec![Check {
                    key,
                    expected: expected.cloned(),
                }],
                vec![value],
            )?)
            .await?
        {
            return Err(Error::Conflict("alias revision changed".into()));
        }
        Ok(revision)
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
            let mut binding = crate::state::decode_binding(scope, &record)?;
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

    /// Promote the reserved identity without reselecting the frozen startup decision.
    pub async fn finish_secondary_replacement(&self, retired: &AgentBinding) -> Result<()> {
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
        if secondary.environment.version != binding.current.version {
            let (version, alias_check, _) = self.desired_version(&binding.scope).await?;
            if version != secondary.environment.version {
                return Err(Error::Conflict("replacement target changed".into()));
            }
            checks.extend(alias_check);
        }
        let id = secondary
            .replacement_environment_id
            .take()
            .ok_or_else(|| Error::Conflict("replacement missing".into()))?;
        binding
            .creation_attempts
            .remove(&secondary.environment.environment_id);
        secondary.environment.environment_id = id;
        secondary.intent = SecondaryIntent::Preparing;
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
