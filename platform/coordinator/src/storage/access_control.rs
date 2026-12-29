//! Access-control artifact storage. Policies are immutable,
//! version-appended artifacts: publishing creates a new version or is an
//! idempotent replay of the current one. Old versions stay readable for
//! grant references and audit.
//!
//! Environment access management (call 2) keeps the authoritative access node
//! inside the stored environment record: one compare-and-set over the record
//! field, with the request-idempotency index written in the same Redis
//! transaction. There are no per-operation receipts; the environment record
//! keeps the expected revision and the last effective applied result.
use super::*;
use adx_core::access_control::{
    AccessAppliedObservation, AccessRequestIndex, EnvironmentAccess, PolicyDefinition,
};

const POLICIES: &str = "access:policies";
const APPEND_ATTEMPTS: usize = 8;
/// Request indexes outlive only retries and late confirmations, not audit
/// history (decision 2-A).
const ACCESS_REQUEST_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// Bounded Session-local cache of published immutable policy definitions.
const POLICY_CACHE_CAPACITY: usize = 1_024;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PolicyCacheKey {
    tenant: String,
    id: String,
    version: u64,
}

#[derive(Default)]
struct PolicyCacheState {
    entries: std::collections::HashMap<PolicyCacheKey, Arc<PolicyDefinition>>,
    order: std::collections::VecDeque<PolicyCacheKey>,
}

pub(super) struct PolicyDefinitions {
    capacity: usize,
    state: std::sync::Mutex<PolicyCacheState>,
}

impl Default for PolicyDefinitions {
    fn default() -> Self {
        Self::with_capacity(POLICY_CACHE_CAPACITY)
    }
}

impl PolicyDefinitions {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            state: std::sync::Mutex::new(PolicyCacheState::default()),
        }
    }

    fn get(&self, key: &PolicyCacheKey) -> Option<Arc<PolicyDefinition>> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .get(key)
            .cloned()
    }

    fn insert(&self, key: PolicyCacheKey, definition: Arc<PolicyDefinition>) {
        if self.capacity == 0 {
            return;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.entries.contains_key(&key) {
            return;
        }
        while state.entries.len() >= self.capacity {
            let Some(oldest) = state.order.pop_front() else {
                break;
            };
            state.entries.remove(&oldest);
        }
        state.order.push_back(key.clone());
        state.entries.insert(key, definition);
    }
}

/// Result of resolving one exact published policy version. Only published
/// immutable definitions are cached; missing policies and versions always
/// reach Redis so they never become negative cache entries.
#[derive(Clone, Debug)]
pub enum PolicyVersionLookup {
    Defined(Arc<PolicyDefinition>),
    PolicyMissing,
    VersionMissing,
}

/// One published artifact version.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactVersion<D> {
    pub definition: D,
    pub published_at_unix_ms: u64,
    pub published_by: String,
}

/// Artifact record: versions are appended and never rewritten.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRecord<D> {
    pub latest: u64,
    pub versions: BTreeMap<u64, ArtifactVersion<D>>,
}

pub type PolicyRecord = ArtifactRecord<PolicyDefinition>;

/// Publish result returned to the RPC layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// A new immutable version was appended.
    Created(u64),
    /// The identical definition already was the latest version.
    Idempotent(u64),
}

impl Session {
    /// Load one tenant access policy, validating the control epoch on the
    /// way in.
    pub async fn policy_record(&self, tenant: &str, id: &str) -> Result<Option<PolicyRecord>> {
        self.artifact_record(POLICIES, tenant, id).await
    }

    fn policy_cache_authority(&self) -> bool {
        self.store.connection.active_epoch.load(Ordering::Acquire) == self.epoch
    }

    /// Resolve one exact published policy version through the bounded
    /// Session-local definition cache. A cache hit issues no Redis command;
    /// a miss reads the immutable artifact record under the Session's
    /// authority check and caches only a defined published version.
    pub async fn policy_version(
        &self,
        tenant: &str,
        id: &str,
        version: u64,
    ) -> Result<PolicyVersionLookup> {
        artifact_field(tenant, id)?;
        let key = PolicyCacheKey {
            tenant: tenant.to_owned(),
            id: id.to_owned(),
            version,
        };
        if self.policy_cache_authority() {
            if let Some(definition) = self.policy_definitions.get(&key) {
                return Ok(PolicyVersionLookup::Defined(definition));
            }
        }
        let Some(record) = self.policy_record(tenant, id).await? else {
            return Ok(PolicyVersionLookup::PolicyMissing);
        };
        let Some(entry) = record.versions.get(&version) else {
            return Ok(PolicyVersionLookup::VersionMissing);
        };
        let definition = Arc::new(entry.definition.clone());
        if self.policy_cache_authority() {
            self.policy_definitions.insert(key, Arc::clone(&definition));
        }
        Ok(PolicyVersionLookup::Defined(definition))
    }

    /// Append one policy version under compare-and-set semantics: the write
    /// fails cleanly when a concurrent publish advanced the record, so the
    /// caller can re-read and either become an idempotent hit or append the
    /// next version itself. Retrying the original request is always safe.
    pub async fn append_policy_version(
        &self,
        tenant: &str,
        definition: &PolicyDefinition,
        published_by: &str,
    ) -> Result<PublishOutcome> {
        self.append_artifact_version(POLICIES, tenant, &definition.id, definition, published_by)
            .await
    }

    // ===== Environment access management (call 2) =====

    /// Physical idempotency-index key. One index entry per environment
    /// lifetime and request id.
    fn access_request_key(
        &self,
        tenant: &str,
        environment: &str,
        creation_generation: u64,
        creation_request_id: &str,
        request: &str,
    ) -> String {
        format!(
            "{}:access-request:{tenant}:{environment}:{creation_generation}:{creation_request_id}:{request}",
            self.store.key
        )
    }

    /// Load the idempotency index entry of one access request, validating the
    /// control epoch on the way in.
    pub async fn access_request_index(
        &self,
        tenant: &str,
        environment: &str,
        creation_generation: u64,
        creation_request_id: &str,
        request: &str,
    ) -> Result<Option<AccessRequestIndex>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        self.access_string_key(&self.access_request_key(
            tenant,
            environment,
            creation_generation,
            creation_request_id,
            request,
        ))
        .await
    }

    async fn access_string_key<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: serde::de::DeserializeOwned,
    {
        let mut command = redis::cmd("GET");
        command.arg(key);
        let value: Option<String> = self.store.query(command).await?;
        Ok(match value {
            Some(raw) => Some(decode(&raw)?),
            None => None,
        })
    }

    /// Atomically install the next access node and request-idempotency index
    /// for one verified environment lifetime. Every retry rechecks tenant,
    /// creation generation and creation request identity before the raw
    /// record CAS, so a same-name rebuild cannot be mutated by a stale call.
    /// The last effective applied observation survives a new desired
    /// revision while the same execution remains current.
    #[allow(clippy::too_many_arguments)] // Lifetime anchor + revision + index are distinct CAS inputs.
    pub async fn apply_access_change(
        &self,
        tenant: &str,
        creation_generation: u64,
        creation_request_id: &str,
        environment_id: &str,
        expected_revision: u64,
        new_access: EnvironmentAccess,
        index: &AccessRequestIndex,
    ) -> Result<()> {
        if index.operation_id.len() > 256
            || index.operation_id == creation_request_id
            || index.desired_revision != new_access.revision
            || new_access.revision != expected_revision.saturating_add(1)
        {
            return Err(Error::Invalid(
                "request index does not describe the requested access change".into(),
            ));
        }
        let field = format!("environment:{environment_id}");
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            let header = self.header(&header_value)?;
            let raw = environment_value.as_deref().ok_or(Error::NotFound)?;
            let stored: StoredEnvironment = decode(raw)?;
            stored.validate()?;
            if !matches_lifetime(&stored, tenant, creation_generation, creation_request_id) {
                return Err(Error::NotFound);
            }
            if header.schema == 1 && stored.has_managed_access() {
                return Err(Error::Unavailable(
                    "managed access record predates schema 2".into(),
                ));
            }
            let access = stored.access.as_ref().ok_or(Error::Conflict)?;
            if access.revision != expected_revision {
                return Err(Error::Conflict);
            }
            let index_key = self.access_request_key(
                tenant,
                environment_id,
                creation_generation,
                creation_request_id,
                &index.operation_id,
            );
            let mut next = stored.clone();
            let applied = stored
                .access
                .as_ref()
                .and_then(|access| access.applied.clone())
                .filter(|observation| {
                    observation_matches_current(&stored, observation)
                        && observation.revision <= new_access.revision
                });
            let mut access = new_access.clone();
            access.applied = applied;
            next.access = Some(access);
            next.validate()?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET', KEYS[1], ARGV[2]) ~= ARGV[3] then return 0 end
                redis.call('HSET', KEYS[1], ARGV[2], ARGV[4])
                redis.call('SET', KEYS[2], ARGV[5], 'PX', ARGV[6])
                return 1
                "#,
                )
                .arg(2)
                .arg(&self.store.key)
                .arg(&index_key)
                .arg(self.epoch.to_string())
                .arg(&field)
                .arg(raw)
                .arg(encode(&next)?)
                .arg(encode(index)?)
                .arg(ACCESS_REQUEST_TTL.as_millis() as u64);
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Environment(
                    environment_id.to_string(),
                    Some(Arc::new(next)),
                )],
            );
            if applied {
                return Ok(());
            }
        }
        Err(Error::Unavailable(
            "concurrent access change; retry the same request".into(),
        ))
    }

    /// Record the latest effective execution-side confirmation on the
    /// environment access node. The CAS loop rechecks lifetime, current
    /// execution identity, ownership generation and revision on the latest
    /// durable record before writing. A report that cannot yet be verified is
    /// ignored so the current execution can report later.
    pub async fn record_access_observation(
        &self,
        tenant: &str,
        creation_generation: u64,
        creation_request_id: &str,
        environment_id: &str,
        observation: AccessAppliedObservation,
    ) -> Result<bool> {
        let field = format!("environment:{environment_id}");
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            let header = self.header(&header_value)?;
            let raw = environment_value.as_deref().ok_or(Error::NotFound)?;
            let stored: StoredEnvironment = decode(raw)?;
            stored.validate()?;
            if header.schema == 1 && stored.has_managed_access() {
                return Err(Error::Unavailable(
                    "managed access record predates schema 2".into(),
                ));
            }
            if !matches_lifetime(&stored, tenant, creation_generation, creation_request_id) {
                return Ok(false);
            }
            let Some(access) = stored.access.as_ref() else {
                return Ok(false);
            };
            if access.revision != observation.revision
                || !observation_matches_current(&stored, &observation)
                || access
                    .applied
                    .as_ref()
                    .is_some_and(|existing| existing.revision > observation.revision)
            {
                return Ok(false);
            }
            let mut next = stored.clone();
            let access = next.access.as_mut().expect("access node checked above");
            access.applied = Some(observation.clone());
            next.validate()?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET', KEYS[1], ARGV[2]) ~= ARGV[3] then return 0 end
                redis.call('HSET', KEYS[1], ARGV[2], ARGV[4])
                return 1
                "#,
                )
                .arg(1)
                .arg(&self.store.key)
                .arg(self.epoch.to_string())
                .arg(&field)
                .arg(raw)
                .arg(encode(&next)?);
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Environment(
                    environment_id.to_string(),
                    Some(Arc::new(next)),
                )],
            );
            if applied {
                return Ok(true);
            }
        }
        Err(Error::Unavailable(
            "concurrent access observation; retry".into(),
        ))
    }

    /// Load one artifact version record from a sibling hash, validating the
    /// control epoch on the way in.
    async fn artifact_record<D>(
        &self,
        family: &str,
        tenant: &str,
        id: &str,
    ) -> Result<Option<ArtifactRecord<D>>>
    where
        D: serde::de::DeserializeOwned,
    {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut command = redis::cmd("EVAL");
        command
            .arg("if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return false end; return redis.call('HGET', KEYS[2], ARGV[2])")
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:{family}", self.store.key))
            .arg(self.epoch.to_string())
            .arg(artifact_field(tenant, id)?);
        let value: Option<String> = self.store.query(command).await?;
        Ok(match value {
            Some(raw) => Some(decode(&raw)?),
            None => None,
        })
    }

    /// Append one artifact version under compare-and-set semantics: the
    /// write fails cleanly when a concurrent publish advanced the record,
    /// so the caller can re-read and either become an idempotent hit or
    /// append the next version itself. Retrying the original request is
    /// always safe.
    async fn append_artifact_version<D>(
        &self,
        family: &str,
        tenant: &str,
        id: &str,
        definition: &D,
        published_by: &str,
    ) -> Result<PublishOutcome>
    where
        D: Clone + PartialEq + Serialize + serde::de::DeserializeOwned,
    {
        for _ in 0..APPEND_ATTEMPTS {
            let record: Option<ArtifactRecord<D>> =
                self.artifact_record(family, tenant, id).await?;
            let expected = record.as_ref().map_or(0, |record| record.latest);
            if let Some(record) = &record {
                if record
                    .versions
                    .get(&record.latest)
                    .is_some_and(|latest| latest.definition == *definition)
                {
                    return Ok(PublishOutcome::Idempotent(record.latest));
                }
            }
            let version = expected + 1;
            let entry = ArtifactVersion {
                definition: definition.clone(),
                published_at_unix_ms: now_unix_ms()?,
                published_by: published_by.to_string(),
            };
            if self
                .append_artifact_cas(family, tenant, id, expected, version, entry)
                .await?
            {
                return Ok(PublishOutcome::Created(version));
            }
        }
        Err(Error::Unavailable(
            "concurrent artifact publication; retry the same request".into(),
        ))
    }

    async fn append_artifact_cas<D>(
        &self,
        family: &str,
        tenant: &str,
        id: &str,
        expected: u64,
        version: u64,
        entry: ArtifactVersion<D>,
    ) -> Result<bool>
    where
        D: Serialize,
    {
        let [header_value] = self.store.fields([HEADER.into()]).await?;
        let header = self.header(&header_value)?;
        // The shared header upgrade is part of the same atomic script as the
        // first managed artifact write. A concurrent upgrade changes the
        // header bytes, so this attempt fails cleanly and retries on schema 2.
        let (guarded_old, guarded_new) = if header.schema == 1 {
            let mut next = header.clone();
            next.schema = 2;
            next.advance()?;
            (header_value.unwrap_or_default(), encode(&next)?)
        } else {
            (String::new(), String::new())
        };
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if ARGV[6] ~= '' and redis.call('HGET', KEYS[1], 'header') ~= ARGV[6] then return 0 end
                local raw = redis.call('HGET', KEYS[2], ARGV[2])
                local record
                if raw then
                    record = cjson.decode(raw)
                    if tonumber(record.latest) ~= tonumber(ARGV[3]) then return 0 end
                elseif tonumber(ARGV[3]) ~= 0 then
                    return 0
                else
                    record = {latest = 0, versions = {}}
                end
                record.latest = tonumber(ARGV[4])
                record.versions[tostring(ARGV[4])] = cjson.decode(ARGV[5])
                redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(record))
                if ARGV[7] ~= '' then redis.call('HSET', KEYS[1], 'header', ARGV[7]) end
                return 1
                "#,
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:{family}", self.store.key))
            .arg(self.epoch.to_string())
            .arg(artifact_field(tenant, id)?)
            .arg(expected.to_string())
            .arg(version.to_string())
            .arg(encode(&entry)?)
            .arg(guarded_old)
            .arg(guarded_new);
        let applied: u8 = self.store.query(command).await?;
        Ok(applied == 1)
    }
}

fn artifact_field(tenant: &str, id: &str) -> Result<String> {
    adx_core::access_control::validate_artifact_id(id)?;
    if tenant.trim().is_empty() || tenant.len() > 256 {
        return Err(Error::Invalid("artifact tenant required".into()));
    }
    Ok(format!("{tenant}:{id}"))
}

pub(crate) fn now_unix_ms() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .map_err(|_| Error::Unavailable("clock unavailable".into()))
}

/// Materialize the durable access node from create-time input. `None` marks
/// an unmanaged environment; grants begin from revision 1.
pub(crate) fn initial_access(
    request: Option<&adx_core::access_control::EnvironmentAccessRequest>,
) -> Result<Option<EnvironmentAccess>> {
    request
        .map(|request| EnvironmentAccess::initial(request, now_unix_ms()?))
        .transpose()
}

impl StoredEnvironment {
    /// Last effective applied observation only while it belongs to the
    /// current valid execution; stale observations never surface.
    pub(crate) fn effective_access_applied(&self) -> Option<&AccessAppliedObservation> {
        let observation = self.access.as_ref()?.applied.as_ref()?;
        observation_matches_current(self, observation).then_some(observation)
    }

    /// Clear an observation whose execution was replaced or invalidated.
    pub(crate) fn clear_stale_access_observation(&mut self) {
        let stale = self
            .access
            .as_ref()
            .and_then(|access| access.applied.as_ref())
            .is_some_and(|observation| !observation_matches_current(self, observation));
        if stale {
            if let Some(access) = self.access.as_mut() {
                access.applied = None;
            }
        }
    }
}

fn matches_lifetime(
    stored: &StoredEnvironment,
    tenant: &str,
    creation_generation: u64,
    creation_request_id: &str,
) -> bool {
    stored.spec.tenant_id == tenant
        && stored.creation_generation == creation_generation
        && stored
            .creation
            .as_ref()
            .is_some_and(|creation| creation.request_id == creation_request_id)
}

fn current_execution(stored: &StoredEnvironment) -> Option<(&str, u64)> {
    let result = stored.result.as_ref()?;
    (result.state == adx_core::EnvironmentState::Running)
        .then_some((result.runtime.id.as_str(), stored.assignment.generation))
}

fn observation_matches_current(
    stored: &StoredEnvironment,
    observation: &AccessAppliedObservation,
) -> bool {
    current_execution(stored).is_some_and(|(runtime_id, generation)| {
        observation.runtime_id == runtime_id && observation.ownership_generation == generation
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::access_control::PolicyRule;

    #[test]
    fn artifact_fields_are_tenant_scoped_and_validated() {
        assert_eq!(
            artifact_field("demo", "cb-code-pr").unwrap(),
            "demo:cb-code-pr"
        );
        assert!(artifact_field("demo", "CB").is_err());
        assert!(artifact_field("", "cb-code-pr").is_err());
    }

    #[test]
    fn policy_records_round_trip_through_the_json_codec() {
        let definition = PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![PolicyRule {
                id: "create-pr".into(),
                match_: adx_core::access_control::HttpMatch {
                    scheme: "http".into(),
                    host: "code.example.com".into(),
                    port: 80,
                    method: Some("POST".into()),
                    path_exact: Some("/repos/demo/app/pulls".into()),
                },
                credential_binding_ref: None,
                monitors: Vec::new(),
            }],
        };
        let record = PolicyRecord {
            latest: 2,
            versions: [
                (
                    1,
                    ArtifactVersion {
                        definition: definition.clone(),
                        published_at_unix_ms: 1,
                        published_by: "admin".into(),
                    },
                ),
                (
                    2,
                    ArtifactVersion {
                        definition,
                        published_at_unix_ms: 2,
                        published_by: "admin".into(),
                    },
                ),
            ]
            .into_iter()
            .collect(),
        };
        let raw = encode(&record).unwrap();
        let decoded = decode::<PolicyRecord>(&raw).unwrap();
        assert_eq!(decoded.latest, 2);
        assert_eq!(decoded.versions[&2].definition.rules.len(), 1);
        // The persisted shape uses the wire field name `match`.
        assert!(raw.contains("\"match\""));
    }

    #[test]
    fn policy_definition_cache_is_bounded_and_evicts_oldest_insertions() {
        let cache = PolicyDefinitions::with_capacity(2);
        let key = |id: &str, version: u64| PolicyCacheKey {
            tenant: "demo".into(),
            id: id.into(),
            version,
        };
        let definition = Arc::new(PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![],
        });
        cache.insert(key("code-pr", 1), Arc::clone(&definition));
        cache.insert(key("code-pr", 2), Arc::clone(&definition));
        cache.insert(key("code-pr", 3), Arc::clone(&definition));
        assert!(cache.get(&key("code-pr", 1)).is_none());
        assert!(cache.get(&key("code-pr", 2)).is_some());
        assert!(cache.get(&key("code-pr", 3)).is_some());

        // Duplicate inserts never grow the order queue or evict entries.
        cache.insert(key("code-pr", 2), Arc::clone(&definition));
        cache.insert(key("code-pr", 4), Arc::clone(&definition));
        assert!(cache.get(&key("code-pr", 2)).is_none());
        assert!(cache.get(&key("code-pr", 3)).is_some());
        assert!(cache.get(&key("code-pr", 4)).is_some());

        // Capacity zero disables caching rather than growing unbounded.
        let disabled = PolicyDefinitions::with_capacity(0);
        disabled.insert(key("code-pr", 1), definition);
        assert!(disabled.get(&key("code-pr", 1)).is_none());
    }
}
