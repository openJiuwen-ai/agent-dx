//! Immutable credential binding storage. A binding is a version-appended
//! artifact: publishing creates a new version or is an idempotent replay of
//! the current one. Old versions stay readable for historical references.
use super::*;
use adx_core::access_control::CredentialBindingDefinition;

const BINDINGS: &str = "access:credential-bindings";
const APPEND_ATTEMPTS: usize = 8;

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

pub type CredentialBindingRecord = ArtifactRecord<CredentialBindingDefinition>;

/// Publish result returned to the RPC layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// A new immutable version was appended.
    Created(u64),
    /// The identical definition already was the latest version.
    Idempotent(u64),
}

impl Session {
    /// Load one tenant credential binding, validating the control epoch on
    /// the way in.
    pub async fn credential_binding_record(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<CredentialBindingRecord>> {
        self.artifact_record(BINDINGS, tenant, id).await
    }

    /// Append one credential binding version under compare-and-set
    /// semantics: the write fails cleanly when a concurrent publish advanced
    /// the record, so the caller can re-read and either become an
    /// idempotent hit or append the next version itself. Retrying the
    /// original request is always safe.
    pub async fn append_credential_binding_version(
        &self,
        tenant: &str,
        definition: &CredentialBindingDefinition,
        published_by: &str,
    ) -> Result<PublishOutcome> {
        self.append_artifact_version(BINDINGS, tenant, &definition.id, definition, published_by)
            .await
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
            .arg(
                "if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 'F' end; local value = redis.call('HGET', KEYS[2], ARGV[2]); if not value then return 'M' end; return 'V' .. value",
            )
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:{family}", self.store.key))
            .arg(self.epoch.to_string())
            .arg(artifact_field(tenant, id)?);
        let raw: String = self.store.query(command).await?;
        Ok(match parse_artifact_reply(&raw)? {
            Some(raw) => Some(decode(raw)?),
            None => None,
        })
    }

    /// Append one artifact version under compare-and-set semantics.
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

fn parse_artifact_reply(raw: &str) -> Result<Option<&str>> {
    match raw.strip_prefix('V') {
        Some(value) => Ok(Some(value)),
        None if raw == "M" => Ok(None),
        None if raw == "F" => Err(Error::Conflict),
        None => Err(Error::Unavailable(
            "credential binding storage returned an invalid record marker".into(),
        )),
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

#[cfg(test)]
mod artifact_marker_tests {
    use super::*;

    #[test]
    fn credential_binding_markers_distinguish_fenced_missing_and_value() {
        assert!(matches!(
            super::parse_artifact_reply("F"),
            Err(Error::Conflict)
        ));
        assert!(matches!(super::parse_artifact_reply("M"), Ok(None)));
        assert_eq!(
            super::parse_artifact_reply("V{\"latest\":1}").unwrap(),
            Some("{\"latest\":1}")
        );
        assert!(super::parse_artifact_reply("?").is_err());
    }
}
