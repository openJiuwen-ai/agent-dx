//! Current-state storage. Conditional reads and writes form one atomic transaction.
//! Production has no memory fallback. Redis Cluster cross-slot transactions are unsupported.
use async_trait::async_trait;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeSet, fmt};

mod maintenance;
pub use maintenance::{IndexSet, IndexStats};
mod indexes;
pub use indexes::BindingRange;
mod redis_store;
pub use redis_store::{BindingScanPage, RedisRepository};
mod notifications;
pub use notifications::{MetadataChange, RedisChanges};
mod state;
pub use state::{AgentState, PreparedTemplate, PublishedTemplate};
mod aliases;
mod listing;
#[cfg(feature = "test-memory")]
mod memory;
mod prewarm;
mod snapshot_preparation;
#[cfg(feature = "test-memory")]
pub use memory::MemoryRepository;
pub use snapshot_preparation::{PreparationJob, PREPARATION_DEADLINE_EXCEEDED};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Invalid(String),
    Conflict(String),
    Corrupt(String),
    Unavailable(String),
    /// A write may have committed. Read the same identities/revisions before retrying.
    OutcomeUnknown(String),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key(String);

/// Derived ordered index; updated with its records in the same transaction.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Index(String);
impl Index {
    pub fn shard(shard: usize) -> Self {
        Self(format!("binding-index:{shard}"))
    }
    fn bucket(tenant: &str, template: &str, alias: &str, bucket: usize) -> Self {
        Self(format!(
            "binding-bucket:{}:{bucket}",
            adx_agent_core::encode_key(&[tenant, template, alias])
        ))
    }
    /// Version-sequence records of one tenant; each record value is the template's latest version.
    pub fn templates(tenant: &str) -> Result<Self> {
        adx_agent_core::identifier(tenant, "index scope").map_err(Error::Invalid)?;
        Ok(Self(format!(
            "templates:{}",
            adx_agent_core::encode_key(&[tenant])
        )))
    }
    /// Published version records of one tenant and template.
    pub fn template_versions(tenant: &str, template: &str) -> Result<Self> {
        Self::scoped("template-versions", tenant, template)
    }
    /// Alias records of one tenant and template.
    pub fn aliases(tenant: &str, template: &str) -> Result<Self> {
        Self::scoped("aliases", tenant, template)
    }
    fn scoped(name: &str, tenant: &str, template: &str) -> Result<Self> {
        for value in [tenant, template] {
            adx_agent_core::identifier(value, "index scope").map_err(Error::Invalid)?;
        }
        Ok(Self(format!(
            "{name}:{}",
            adx_agent_core::encode_key(&[tenant, template])
        )))
    }
    pub(crate) fn snapshot_preparations() -> Self {
        Self("pending-snapshot-preparations".into())
    }
}
impl Key {
    pub fn new(kind: &str, parts: &[&str]) -> Result<Self> {
        if !matches!(
            kind,
            "template"
                | "template-sequence"
                | "binding"
                | "binding-launch"
                | "alias"
                | "binding-history"
                | "snapshot-preparation"
                | "snapshot-preparation-result"
                | "template-publication"
        ) || parts.is_empty()
            || parts.iter().any(|s| s.is_empty() || s.len() > 2048)
        {
            return Err(Error::Invalid("invalid record key".into()));
        }
        Ok(Self(format!(
            "{kind}:{}",
            adx_agent_core::encode_key(parts)
        )))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Opaque client-generated revisions avoid ABA and Lua's double integer precision limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision(String);
impl Default for Revision {
    fn default() -> Self {
        Self::new()
    }
}
impl Revision {
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn parse(value: &str) -> Result<Self> {
        uuid::Uuid::parse_str(value).map_err(|_| Error::Invalid("invalid revision".into()))?;
        Ok(Self(value.into()))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub revision: Revision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_revision: Option<Revision>,
    pub value: Value,
}
impl Record {
    pub fn new<T: Serialize>(value: &T) -> Result<Self> {
        Ok(Self {
            revision: Revision::new(),
            previous_revision: None,
            value: serde_json::to_value(value).map_err(|e| Error::Invalid(e.to_string()))?,
        })
    }
    pub fn decode<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(self.value.clone()).map_err(|e| Error::Corrupt(e.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct Check {
    pub key: Key,
    pub expected: Option<Revision>,
}
#[derive(Debug, Clone)]
pub struct Put {
    pub key: Key,
    pub record: Record,
}

/// Every written key must be checked, and every new revision differs from its predecessor.
/// Read-only checks fence concurrent product lifecycle changes.
#[derive(Debug, Clone)]
pub struct Transaction {
    checks: Vec<Check>,
    puts: Vec<Put>,
    deletes: Vec<Key>,
    indexes: Vec<indexes::Mutation>,
}
impl Transaction {
    pub fn new(checks: Vec<Check>, puts: Vec<Put>) -> Result<Self> {
        Self::with_deletes(checks, puts, Vec::new())
    }
    pub fn with_deletes(checks: Vec<Check>, puts: Vec<Put>, deletes: Vec<Key>) -> Result<Self> {
        if checks.is_empty()
            || (puts.is_empty() && deletes.is_empty())
            || checks.len() > adx_agent_core::limits::TRANSACTION_CHECKS
        {
            return Err(Error::Invalid(
                "transaction requires 1..128 checks and at least one write".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        for check in &checks {
            if !seen.insert(&check.key) {
                return Err(Error::Invalid("duplicate check".into()));
            }
        }
        seen.clear();
        for put in &puts {
            if !seen.insert(&put.key) {
                return Err(Error::Invalid("duplicate write".into()));
            }
            let check = checks
                .iter()
                .find(|c| c.key == put.key)
                .ok_or_else(|| Error::Invalid("unchecked write".into()))?;
            if check.expected.as_ref() == Some(&put.record.revision) {
                return Err(Error::Invalid("new revision must differ".into()));
            }
        }
        for key in &deletes {
            if !seen.insert(key) || !checks.iter().any(|c| &c.key == key && c.expected.is_some()) {
                return Err(Error::Invalid(
                    "deletion requires a unique checked existing key".into(),
                ));
            }
        }
        let mut indexes = Vec::new();
        for (key, add) in puts
            .iter()
            .map(|put| (&put.key, true))
            .chain(deletes.iter().map(|key| (key, false)))
        {
            if key.as_str().starts_with("snapshot-preparation:") {
                indexes.push(indexes::Mutation::ordered(
                    Index::snapshot_preparations(),
                    key,
                    add,
                ));
            } else {
                indexes.extend(indexes::Mutation::listing(key, add)?);
            }
        }
        Ok(Self {
            indexes,
            checks,
            puts,
            deletes,
        })
    }
}

/// Background scan results. Invalid entries still count toward the cursor.
pub struct IndexScanPage {
    pub records: Vec<(String, Record)>,
    pub next: Option<Vec<u8>>,
}

#[async_trait]
pub trait Repository: Send + Sync {
    async fn get(&self, key: &Key) -> Result<Option<Record>>;
    /// Read a scoped range in shard order. Redis batches sparse shards.
    async fn binding_page(
        &self,
        range: &BindingRange,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(usize, String, Record)>> {
        let mut rows = Vec::new();
        for shard in range.shards.clone() {
            let mut cursor = if shard == range.shards.start {
                after.map(str::to_owned)
            } else {
                None
            };
            loop {
                let page = self
                    .page(&Index::shard(shard), cursor.as_deref(), limit)
                    .await?;
                if page.is_empty() {
                    break;
                }
                let mut done = false;
                for (key, record) in page {
                    if key >= range.end {
                        done = true;
                        break;
                    }
                    cursor = Some(key.clone());
                    if key >= range.start {
                        rows.push((shard, key, record));
                    }
                    if rows.len() == limit {
                        return Ok(rows);
                    }
                }
                if done {
                    break;
                }
            }
        }
        Ok(rows)
    }
    /// Scan a page of an index in its native ordering. The cursor is opaque.
    async fn scan_index_page(
        &self,
        index: &Index,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<IndexScanPage> {
        let after = after
            .map(std::str::from_utf8)
            .transpose()
            .map_err(|_| Error::Invalid("invalid index scan cursor".into()))?;
        let records = self.page(index, after, limit).await?;
        let next = if records.len() == limit {
            records.last().map(|(key, _)| key.as_bytes().to_vec())
        } else {
            None
        };
        Ok(IndexScanPage { records, next })
    }
    /// False means a definite conflict with no writes. Errors may mean unknown outcome.
    async fn commit(&self, transaction: &Transaction) -> Result<bool>;
    /// Exclusive lexicographic cursor. Reads at most `limit` records from one index.
    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>>;
    /// Exclusive lexicographic cursor returning only the keys of at most `limit` index
    /// members. No record is read. Repositories that can scan an index without its
    /// records override this; the default reads and discards them.
    async fn index_page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        Ok(self
            .page(index, after, limit)
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect())
    }
}

impl From<Error> for adx_agent_core::error::Error {
    fn from(value: Error) -> Self {
        use Error as E;
        match value {
            E::Invalid(s) => Self::Invalid(s),
            E::Conflict(s) => Self::Conflict(s),
            E::Unavailable(s) => Self::Unavailable(s),
            E::OutcomeUnknown(s) => Self::OutcomeUnknown(s),
            E::Corrupt(_) => Self::Unavailable("invalid stored Agent state".into()),
        }
    }
}

pub mod discovery;
