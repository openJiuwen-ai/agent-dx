use super::*;
use crate::members::roster_key;
use crate::state::{check, put};
use adx_agent_core::service_pool::{PoolMode, PoolScope, PoolSpec, PoolUpdate, PoolView};

pub(crate) fn pool_key(scope: &PoolScope) -> Result<Key> {
    scope.validate().map_err(Error::Invalid)?;
    Key::new(
        "service-pool",
        &[&scope.tenant, &scope.template, &scope.alias],
    )
}

impl AgentState {
    pub async fn service_pool(&self, scope: &PoolScope) -> Result<Option<PoolView>> {
        self.store
            .get(&pool_key(scope)?)
            .await?
            .map(|r| r.decode())
            .transpose()
    }

    pub async fn pool_for_version(
        &self,
        tenant: &str,
        template: &str,
        version: &str,
    ) -> Result<Option<String>> {
        let key = Key::new("version-owner", &[tenant, template, version])?;
        self.store.get(&key).await?.map(|r| r.decode()).transpose()
    }

    /// Resolve a direct-version request in the pool that admitted or queued it.
    /// The durable queue registration lives as long as its receipt, across ownership changes.
    pub async fn pool_for_version_request(
        &self,
        tenant: &str,
        template: &str,
        version: &str,
        session: &str,
        request: &str,
    ) -> Result<Option<String>> {
        let key = Key::new(
            "queue-request",
            &[tenant, template, "version", version, session, request],
        )?;
        if let Some(record) = self.store.get(&key).await? {
            let waiting: Waiting = record.decode()?;
            if waiting.scope.tenant != tenant || waiting.scope.template != template {
                return Err(Error::Corrupt(
                    "request belongs to a different pool scope".into(),
                ));
            }
            return Ok(Some(waiting.scope.alias));
        }
        self.pool_for_version(tenant, template, version).await
    }

    async fn drained_pool_checks(&self, scope: &PoolScope) -> Result<[Check; 2]> {
        let key = pool_key(scope)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Corrupt("version owner pool missing".into()))?;
        let pool: PoolView = record.decode()?;
        if pool.mode != PoolMode::Retiring || pool.desired != 0 {
            return Err(Error::Conflict(
                "version belongs to another active alias pool".into(),
            ));
        }
        // Reservations insert the member and its roster entry atomically. Removal
        // requires isolation with zero sessions and in-flight admissions.
        let roster = roster_key(scope)?;
        let members = self.store.get(&roster).await?;
        if let Some(record) = &members {
            if !record.decode::<Vec<String>>()?.is_empty() {
                return Err(Error::Conflict(
                    "retiring owner still has pool members".into(),
                ));
            }
        }
        Ok([
            check(&key, &record),
            Check {
                key: roster,
                expected: members.map(|r| r.revision),
            },
        ])
    }

    pub async fn configure_pool(&self, update: &PoolUpdate) -> Result<PoolView> {
        let scope = &update.scope;
        let spec = &update.spec;
        let key = pool_key(scope)?;
        adx_agent_core::identifier(&spec.operation_id, "operation_id").map_err(Error::Invalid)?;
        if !spec.versions.contains(&spec.default_version)
            || spec.versions.len() > adx_agent_core::limits::TRANSACTION_CHECKS - 3
        {
            return Err(Error::Invalid(
                "pool must include its default version and fit one ownership transaction".into(),
            ));
        }
        let operation = Key::new(
            "pool-operation",
            &[
                &scope.tenant,
                &scope.template,
                &scope.alias,
                &spec.operation_id,
            ],
        )?;
        let replay = |record: Record| -> Result<PoolView> {
            let (request, result): (PoolSpec, PoolView) = record.decode()?;
            if &request == spec {
                Ok(result)
            } else {
                Err(Error::Conflict(
                    "operation_id reused with different pool configuration".into(),
                ))
            }
        };
        if let Some(record) = self.store.get(&operation).await? {
            return replay(record);
        }
        let alias = super::aliases::alias_key(&scope.tenant, &scope.template, &scope.alias)?;
        let alias_record =
            self.store.get(&alias).await?.ok_or_else(|| {
                Error::Invalid("create the alias before enabling its pool".into())
            })?;
        let alias_config: adx_agent_core::alias::AliasConfig = alias_record.decode()?;
        if !alias_config
            .versions
            .iter()
            .all(|v| spec.versions.contains(&v.version))
        {
            return Err(Error::Invalid(
                "pool must own every version routed by its alias".into(),
            ));
        }
        let current = self.store.get(&key).await?;
        if current.as_ref().map(|r| r.revision.as_str()) != spec.expected_revision.as_deref() {
            return Err(Error::Conflict("pool revision changed".into()));
        }
        let previous = current
            .as_ref()
            .map(Record::decode::<PoolView>)
            .transpose()?;
        if previous
            .as_ref()
            .is_some_and(|v| v.mode == PoolMode::Retiring)
        {
            return Err(Error::Conflict("pool is retiring".into()));
        }
        if previous.as_ref().is_some_and(|v| {
            v.default_version != spec.default_version || !v.versions.is_subset(&spec.versions)
        }) {
            return Err(Error::Conflict(
                "cannot replace the default version or drop active ownership".into(),
            ));
        }
        let mut checks = vec![
            Check {
                key: key.clone(),
                expected: current.map(|r| r.revision),
            },
            Check {
                key: operation.clone(),
                expected: None,
            },
            crate::state::check(&alias, &alias_record),
        ];
        let mut writes = Vec::new();
        let mut policy = None;
        let mut drained_owners = BTreeSet::new();
        for version in &spec.versions {
            adx_agent_core::version_number(version).map_err(Error::Invalid)?;
            let template = self
                .template(&scope.tenant, &scope.template, version)
                .await?
                .and_then(|t| t.service_pool)
                .ok_or_else(|| {
                    Error::Invalid(
                        "every managed version needs a published service_pool policy".into(),
                    )
                })?;
            if version == &spec.default_version {
                policy = Some(template);
            }
            let owner = Key::new("version-owner", &[&scope.tenant, &scope.template, version])?;
            let record = self.store.get(&owner).await?;
            let prior_alias = record.as_ref().map(Record::decode::<String>).transpose()?;
            if prior_alias.as_ref() != Some(&scope.alias) {
                if let Some(alias) = prior_alias {
                    if drained_owners.insert(alias.clone()) {
                        let source = PoolScope {
                            alias,
                            ..scope.clone()
                        };
                        checks.extend(self.drained_pool_checks(&source).await?);
                    }
                }
                writes.push(put(&owner, &scope.alias)?);
            }
            checks.push(Check {
                key: owner,
                expected: record.map(|r| r.revision),
            });
        }
        let policy = policy.ok_or_else(|| Error::Invalid("missing default policy".into()))?;
        let revision = Revision::new();
        let view = PoolView {
            scope: scope.clone(),
            revision: revision.as_str().into(),
            default_version: spec.default_version.clone(),
            versions: spec.versions.clone(),
            desired: previous.as_ref().map_or(policy.floor(), |v| v.desired),
            mode: previous
                .as_ref()
                .map_or(adx_agent_core::service_pool::PoolMode::Auto, |v| v.mode),
            growth_version: previous
                .map_or_else(|| spec.default_version.clone(), |v| v.growth_version),
            policy,
        };
        writes.push(Put {
            key,
            record: Record {
                revision,
                value: serde_json::to_value(&view).map_err(|e| Error::Invalid(e.to_string()))?,
            },
        });
        writes.push(put(&operation, &(spec, &view))?);
        if self
            .store
            .commit(&Transaction::new(checks, writes)?)
            .await?
        {
            return Ok(view);
        }
        if let Some(record) = self.store.get(&operation).await? {
            return replay(record);
        }
        Err(Error::Conflict(
            "pool ownership or alias changed concurrently".into(),
        ))
    }
}
