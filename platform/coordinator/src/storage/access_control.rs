//! Access-control artifact storage. Policies are immutable,
//! version-appended artifacts: publishing creates a new version or is an
//! idempotent replay of the current one. Old versions stay readable for
//! grant references and audit.
//!
//! Environment access management (call 2) keeps the authoritative access node
//! inside the stored environment record: one compare-and-set over the record
//! field, with the change receipt and the idempotency index written in the
//! same Redis transaction. Receipts are bounded-lifetime advisory records;
//! the environment record stays the source of truth.
use super::*;
use adx_core::access_control::{
    AccessAppliedObservation, AccessRequestIndex, AccessUpdateReceipt, AccessUpdateState,
    EnvironmentAccess, PolicyDefinition,
};

const POLICIES: &str = "access:policies";
const APPEND_ATTEMPTS: usize = 8;
/// Receipts and request indexes outlive only retries and late confirmations,
/// not audit history (decision 2-A).
const ACCESS_RECEIPT_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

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

    /// Physical receipt key. One receipt per (tenant, environment, operation).
    fn access_receipt_key(&self, tenant: &str, environment: &str, operation: &str) -> String {
        format!(
            "{}:access-update:{tenant}:{environment}:{operation}",
            self.store.key
        )
    }

    /// Physical idempotency-index key. One index entry per
    /// (tenant, environment, request id).
    fn access_request_key(&self, tenant: &str, environment: &str, request: &str) -> String {
        format!(
            "{}:access-request:{tenant}:{environment}:{request}",
            self.store.key
        )
    }

    /// Load the idempotency index entry of one access request, validating the
    /// control epoch on the way in.
    pub async fn access_request_index(
        &self,
        tenant: &str,
        environment: &str,
        request: &str,
    ) -> Result<Option<AccessRequestIndex>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        self.access_string_key(&self.access_request_key(tenant, environment, request))
            .await
    }

    /// Write the initial persisted receipt of a managed create. The create's
    /// request id is both the operation id and the request id; an existing
    /// receipt (for example one already advanced by a runtime confirmation)
    /// stays untouched. The receipt has the same bounded lifetime as change
    /// receipts.
    pub(crate) async fn ensure_create_access_receipt(
        &self,
        tenant: &str,
        environment: &str,
        access: &EnvironmentAccess,
    ) -> Result<()> {
        if access.revision != 1 {
            return Ok(());
        }
        let receipt = AccessUpdateReceipt {
            operation_id: access.operation_id.clone(),
            request_id: access.operation_id.clone(),
            environment_id: environment.to_string(),
            desired_revision: access.revision,
            state: AccessUpdateState::Persisted,
            reason: None,
            updated_at_unix_ms: now_unix_ms()?,
        };
        let key = self.access_receipt_key(tenant, environment, &access.operation_id);
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                redis.call('SET', KEYS[2], ARGV[2], 'NX', 'PX', ARGV[3])
                return 1
                "#,
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(&key)
            .arg(self.epoch.to_string())
            .arg(encode(&receipt)?)
            .arg(ACCESS_RECEIPT_TTL.as_millis() as u64);
        if self.store.query::<u8>(command).await? == 1 {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }

    /// Load one access-change receipt, validating the control epoch on the
    /// way in.
    pub async fn access_update_receipt(
        &self,
        tenant: &str,
        environment: &str,
        operation: &str,
    ) -> Result<Option<AccessUpdateReceipt>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        self.access_string_key(&self.access_receipt_key(tenant, environment, operation))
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

    /// Atomically install the next access node, its change receipt and the
    /// request-idempotency index. A concurrent revision advance surfaces as
    /// `Error::Conflict` once the retry loop confirms the stored revision no
    /// longer matches the caller's expectation; unrelated record writes only
    /// force a retry.
    pub async fn apply_access_change(
        &self,
        environment_id: &str,
        expected_revision: u64,
        new_access: EnvironmentAccess,
        receipt: &AccessUpdateReceipt,
        index: &AccessRequestIndex,
    ) -> Result<()> {
        if receipt.environment_id != environment_id
            || receipt.operation_id != new_access.operation_id
            || receipt.desired_revision != new_access.revision
            || index.operation_id != new_access.operation_id
        {
            return Err(Error::Invalid(
                "receipt does not describe the requested access change".into(),
            ));
        }
        let field = format!("environment:{environment_id}");
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            let _header = self.header(&header_value)?;
            let raw = environment_value.as_deref().ok_or(Error::NotFound)?;
            let stored: StoredEnvironment = decode(raw)?;
            stored.validate()?;
            let access = stored.access.as_ref().ok_or(Error::Conflict)?;
            if access.revision != expected_revision {
                return Err(Error::Conflict);
            }
            let tenant = stored.spec.tenant_id.clone();
            let receipt_key =
                self.access_receipt_key(&tenant, environment_id, &new_access.operation_id);
            let index_key = self.access_request_key(&tenant, environment_id, &receipt.request_id);
            let mut next = stored.clone();
            next.access = Some(new_access.clone());
            next.validate()?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET', KEYS[1], ARGV[2]) ~= ARGV[3] then return 0 end
                redis.call('HSET', KEYS[1], ARGV[2], ARGV[4])
                redis.call('SET', KEYS[2], ARGV[5], 'PX', ARGV[7])
                redis.call('SET', KEYS[3], ARGV[6], 'PX', ARGV[7])
                return 1
                "#,
                )
                .arg(3)
                .arg(&self.store.key)
                .arg(&receipt_key)
                .arg(&index_key)
                .arg(self.epoch.to_string())
                .arg(&field)
                .arg(raw)
                .arg(encode(&next)?)
                .arg(encode(receipt)?)
                .arg(encode(index)?)
                .arg(ACCESS_RECEIPT_TTL.as_millis() as u64);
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

    /// Advance one receipt towards `target`. Rejected transitions stay
    /// unchanged; a same-revision failure converges to `Applied`, an applied
    /// receipt never reverts, and a new revision supersedes any old receipt.
    /// A missing receipt (create-time operations keep none) returns `None`.
    /// The expiry of an existing receipt is preserved.
    pub async fn advance_access_receipt(
        &self,
        tenant: &str,
        environment: &str,
        operation: &str,
        target: AccessUpdateState,
        reason: Option<String>,
    ) -> Result<Option<AccessUpdateReceipt>> {
        let key = self.access_receipt_key(tenant, environment, operation);
        for _ in 0..ATTEMPTS {
            let [header] = self.store.fields([HEADER.into()]).await?;
            self.header(&header)?;
            let mut command = redis::cmd("GET");
            command.arg(&key);
            let raw: Option<String> = self.store.query(command).await?;
            let Some(raw) = raw else {
                return Ok(None);
            };
            let receipt: AccessUpdateReceipt = decode(&raw)?;
            if !target.accepts_from(receipt.state) {
                return Ok(Some(receipt));
            }
            let next = AccessUpdateReceipt {
                state: target,
                reason: if matches!(target, AccessUpdateState::Failed) {
                    reason.clone()
                } else {
                    None
                },
                updated_at_unix_ms: now_unix_ms()?,
                ..receipt.clone()
            };
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
                redis.call('SET', KEYS[2], ARGV[3], 'KEEPTTL')
                return 1
                "#,
                )
                .arg(2)
                .arg(&self.store.key)
                .arg(&key)
                .arg(self.epoch.to_string())
                .arg(&raw)
                .arg(encode(&next)?);
            let applied: u8 = self.store.query(command).await?;
            if applied == 1 {
                return Ok(Some(next));
            }
        }
        Err(Error::Unavailable(
            "concurrent receipt update; retry".into(),
        ))
    }

    /// Advance one receipt towards `target` only while the environment's
    /// current access node still names `revision` and `operation`. A frame or
    /// confirmation from a superseded revision leaves the newer receipt
    /// untouched and returns `None`; a missing receipt also returns `None`.
    /// Rejected transitions stay unchanged.
    pub async fn advance_access_receipt_for_revision(
        &self,
        tenant: &str,
        environment_id: &str,
        revision: u64,
        operation: &str,
        target: AccessUpdateState,
        reason: Option<String>,
    ) -> Result<Option<AccessUpdateReceipt>> {
        let field = format!("environment:{environment_id}");
        let key = self.access_receipt_key(tenant, environment_id, operation);
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            self.header(&header_value)?;
            let raw = environment_value.as_deref().ok_or(Error::NotFound)?;
            let stored: StoredEnvironment = decode(raw)?;
            stored.validate()?;
            let Some(access) = stored.access.as_ref() else {
                return Ok(None);
            };
            if access.revision != revision || access.operation_id != operation {
                return Ok(None);
            }
            let mut command = redis::cmd("GET");
            command.arg(&key);
            let receipt_raw: Option<String> = self.store.query(command).await?;
            let Some(receipt_raw) = receipt_raw else {
                return Ok(None);
            };
            let receipt: AccessUpdateReceipt = decode(&receipt_raw)?;
            if !target.accepts_from(receipt.state) {
                return Ok(Some(receipt));
            }
            let next = AccessUpdateReceipt {
                state: target,
                reason: if matches!(target, AccessUpdateState::Failed) {
                    reason.clone()
                } else {
                    None
                },
                updated_at_unix_ms: now_unix_ms()?,
                ..receipt.clone()
            };
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET', KEYS[1], KEYS[2]) ~= ARGV[2] then return 0 end
                if redis.call('GET', KEYS[3]) ~= ARGV[3] then return 0 end
                redis.call('SET', KEYS[3], ARGV[4], 'KEEPTTL')
                return 1
                "#,
                )
                .arg(3)
                .arg(&self.store.key)
                .arg(&field)
                .arg(&key)
                .arg(self.epoch.to_string())
                .arg(raw)
                .arg(&receipt_raw)
                .arg(encode(&next)?);
            let applied: u8 = self.store.query(command).await?;
            if applied == 1 {
                return Ok(Some(next));
            }
        }
        Err(Error::Unavailable(
            "concurrent receipt update; retry".into(),
        ))
    }

    /// Record the latest execution-side confirmation on the environment access
    /// node. The observation is strict: reports for a superseded revision are
    /// silently dropped instead of degrading the newer state.
    pub async fn record_access_observation(
        &self,
        environment_id: &str,
        observation: AccessAppliedObservation,
    ) -> Result<bool> {
        let field = format!("environment:{environment_id}");
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            let _header = self.header(&header_value)?;
            let raw = environment_value.as_deref().ok_or(Error::NotFound)?;
            let stored: StoredEnvironment = decode(raw)?;
            stored.validate()?;
            let Some(access) = stored.access.as_ref() else {
                return Ok(false);
            };
            if access.revision != observation.revision {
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
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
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
            .arg(encode(&entry)?);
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
/// an unmanaged environment; the create request id becomes the first
/// operation id and grants begin from revision 1.
pub(crate) fn initial_access(
    request: Option<&adx_core::access_control::EnvironmentAccessRequest>,
    operation_id: &str,
) -> Result<Option<EnvironmentAccess>> {
    request
        .map(|request| EnvironmentAccess::initial(request, operation_id, now_unix_ms()?))
        .transpose()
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
}
