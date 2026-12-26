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
mod catalog;
mod state;
pub use state::{AgentState, PreparedTemplate, PublishedTemplate};
mod aliases;
pub use aliases::PoolIntent;
mod affinity;
mod service_admin;
mod service_pool;
mod service_scale;
pub use affinity::LEASE_MS;
mod waiting;
pub use service_pool::{is_pool_binding, is_pool_environment, ServiceMember, ServiceMemberPhase};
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
pub struct Key(String, Vec<Index>);

/// Derived ordered index; updated with its records in the same transaction.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Index(String);
impl Index {
    pub fn shard(shard: usize) -> Self {
        Self(format!("binding-index:{shard}"))
    }
    pub(crate) fn service_pools() -> Self {
        Self("all-service-pools".into())
    }
    pub(crate) fn service_members(tenant: &str, template: &str, alias: &str) -> Self {
        Self(format!(
            "service-members:{}",
            adx_agent_core::encode_key(&[tenant, template, alias])
        ))
    }
    fn bucket(tenant: &str, template: &str, alias: &str, bucket: usize) -> Self {
        Self(format!(
            "binding-bucket:{}:{bucket}",
            adx_agent_core::encode_key(&[tenant, template, alias])
        ))
    }
    pub(crate) fn snapshot_preparations() -> Self {
        Self("pending-snapshot-preparations".into())
    }
}
impl Key {
    fn validate_parts(kind: &str, parts: &[&str]) -> Result<()> {
        if !matches!(
            kind,
            "template"
                | "template-sequence"
                | "binding"
                | "binding-launch"
                | "alias"
                | "service-pool"
                | "service-pool-operation"
                | "service-pool-audit"
                | "service-member"
                | "service-binding"
                | "service-member-environment"
                | "service-waiters"
                | "service-affinity"
                | "service-active-affinity"
                | "service-receipt"
                | "service-unsettled-receipt"
                | "binding-history"
                | "snapshot-preparation"
                | "snapshot-preparation-result"
                | "template-publication"
        ) || parts.is_empty()
            || parts.iter().any(|s| s.is_empty() || s.len() > 2048)
        {
            return Err(Error::Invalid("invalid record key".into()));
        }
        Ok(())
    }
    // Encoded tuple suffix, including the opening quote and closing bracket.
    fn suffix(last: Option<&str>) -> Result<String> {
        last.map_or_else(
            || Ok(String::new()),
            |id| adx_agent_core::encode_key_suffix(id).map_err(|e| Error::Invalid(e.to_string())),
        )
    }
    fn prefix(kind: &str, parts: &[&str]) -> Result<String> {
        Self::validate_parts(kind, parts)?;
        Ok(format!(
            "{kind}:{}",
            adx_agent_core::encode_key_prefix(parts)
        ))
    }
    pub fn new(kind: &str, parts: &[&str]) -> Result<Self> {
        Self::validate_parts(kind, parts)?;
        let mut indexes = Vec::new();
        if kind == "snapshot-preparation" {
            indexes.push(Index::snapshot_preparations());
        }
        if let [tenant, template, alias, member, ..] = parts {
            if matches!(
                kind,
                "service-active-affinity" | "service-unsettled-receipt"
            ) {
                indexes.push(Index(format!(
                    "{kind}:{}",
                    adx_agent_core::encode_key(&[tenant, template, alias, member])
                )));
            }
        }
        if kind == "service-pool" {
            indexes.push(Index::service_pools());
        }
        if let ("service-member", [tenant, template, alias, _]) = (kind, parts) {
            indexes.push(Index::service_members(tenant, template, alias));
        }
        Ok(Self(
            format!("{kind}:{}", adx_agent_core::encode_key(parts)),
            indexes,
        ))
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
    not_before_unix_ms: Option<u64>,
    before_unix_ms: Option<u64>,
    expirations: std::collections::BTreeMap<Key, u64>,
    indexes: Vec<indexes::Mutation>,
}

impl Transaction {
    pub(crate) fn retain(mut self, key: &Key, retention_ms: u64) -> Result<Self> {
        if !key.1.is_empty()
            || key.as_str().starts_with("binding:")
            || retention_ms == 0
            || i64::try_from(retention_ms).is_err()
            || !self.puts.iter().any(|put| &put.key == key)
        {
            return Err(Error::Invalid(
                "expiration requires a valid time and a non-indexed transaction write".into(),
            ));
        }
        self.expirations.insert(key.clone(), retention_ms);
        Ok(self)
    }
    pub(crate) fn with_time_bounds(
        mut self,
        not_before_unix_ms: Option<u64>,
        before_unix_ms: Option<u64>,
    ) -> Self {
        self.not_before_unix_ms = not_before_unix_ms;
        self.before_unix_ms = before_unix_ms;
        self
    }

    pub fn new(checks: Vec<Check>, puts: Vec<Put>) -> Result<Self> {
        Self::with_deletes(checks, puts, Vec::new())
    }
    pub fn with_deletes(checks: Vec<Check>, puts: Vec<Put>, deletes: Vec<Key>) -> Result<Self> {
        if checks.len() > adx_agent_core::limits::TRANSACTION_CHECKS {
            return Err(Error::Invalid("transaction check limit exceeded".into()));
        }
        Self::checked_writes(checks, puts, deletes)
    }

    // The planner also fences each member of one server-enumerated pool. The
    // public transaction limit still applies to caller-provided batches.
    fn checked_writes(checks: Vec<Check>, puts: Vec<Put>, deletes: Vec<Key>) -> Result<Self> {
        if checks.is_empty() || (puts.is_empty() && deletes.is_empty()) {
            return Err(Error::Invalid(
                "transaction requires at least one check and one write".into(),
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
        let indexes = puts
            .iter()
            .map(|p| (&p.key, true))
            .chain(deletes.iter().map(|key| (key, false)))
            .flat_map(|(key, add)| {
                key.1
                    .iter()
                    .cloned()
                    .map(move |index| indexes::Mutation::ordered(index, key, add))
            })
            .collect();
        Ok(Self {
            indexes,
            checks,
            puts,
            deletes,
            not_before_unix_ms: None,
            before_unix_ms: None,
            expirations: Default::default(),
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
    async fn time_ms(&self) -> Result<u64> {
        Ok(adx_agent_core::unix_time_millis())
    }
    /// Sorted, unique keys without the namespace. Never return a partial scan.
    async fn catalog_keys(
        &self,
        _kind: &str,
        _parts: &[&str],
        _last: Option<&str>,
    ) -> Result<Vec<String>> {
        Err(Error::Unavailable("catalog enumeration unavailable".into()))
    }
    /// Read a single bounded batch, in key order, skipping concurrent deletions.
    async fn catalog_records(&self, _keys: &[String]) -> Result<Vec<(String, Record)>> {
        Err(Error::Unavailable("catalog reads unavailable".into()))
    }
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
