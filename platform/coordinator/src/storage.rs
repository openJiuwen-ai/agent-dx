//! Single-Coordinator Redis persistence. Lua only compares opaque bytes and performs
//! atomic hash writes; JSON and u64 counters are validated in Rust, never Lua doubles.
mod catalog;
pub(crate) use catalog::{PublicationReset, PublicationValue};
mod checkpoint_cleanup;
mod claims;
mod publication;
pub(crate) use publication::{CreateIdentity, CreateInspection};
mod transport;
pub use claims::{ClaimOutcome, LocalClaim};
mod artifacts;

#[cfg(test)]
pub(crate) use catalog::RecoveryPause as SnapshotReadPause;
#[cfg(test)]
tokio::task_local! {
    pub(crate) static SNAPSHOT_READ_PAUSE: std::cell::Cell<Option<Arc<SnapshotReadPause>>>;
}

#[cfg(test)]
pub(crate) async fn pause_snapshot_read() {
    if let Ok(Some(pause)) = SNAPSHOT_READ_PAUSE.try_with(std::cell::Cell::take) {
        pause.read.notify_one();
        pause.resume.notified().await;
    }
}

pub(crate) use artifacts::artifact_key;
pub use artifacts::{ArtifactDeletionGuard, ArtifactReferenceStatus};
mod business_summary;
mod collection;
mod create_receipts;
mod credentials;
pub(crate) mod elasticity;
pub(crate) mod elasticity_v3;
pub use elasticity::{
    DetachOutcome, ElasticityControlState, ParkUnboundOutcome, SelectAndGrantOutcome,
    TransitionOutcome,
};
pub mod memory;
pub use memory::{
    MemoryBatchOutcome, MemoryConfirmOutcome, MemoryControlPolicy, MemoryReportOutcome,
    MemoryWindow, PendingMemoryTarget, StoredMemory,
};
mod failure;
pub use failure::NodeFailure;
pub(crate) use failure::NodeLoss;
pub(crate) mod inspection;
mod maintenance;
mod membership;
pub(crate) use maintenance::{
    PageCursor, PendingIds, ReleaseBatch, ReleaseMode, Work as MaintenanceWork,
};
mod node_retirement;
mod observability;
use observability::CounterUpdate;
mod recovery;
pub use observability::{
    BusinessCounters, CreationResult, CreationSummary, InterruptionSummary, RecoveryState,
};
pub(crate) use recovery::scoped_migration_receiver;
pub(crate) use recovery::validate_checkpoint_target;
pub(crate) use recovery::{checkpoint_requirements, recovery_profile_requirements};
pub use recovery::{LegacyCheckpointProof, LegacyCheckpointProofs};
#[cfg(test)]
mod checkpoint_contention_tests;
mod resume;
pub(crate) use resume::ResumeAdmission;
pub use resume::DEFAULT_LOCAL_RESUME_RETRY_BACKOFF_SECONDS;
mod process_maintenance;
mod snapshot_preparation;
mod snapshots;
pub(crate) use snapshots::SnapshotTombstone;
mod upgrade;
pub(crate) use process_maintenance::{MaintenanceAbortReason, MaintenanceEnd};
pub use process_maintenance::{ProcessMaintenance, ProcessMaintenanceReceipt};
mod volumes;
use crate::Node;
use adx_core::{
    scheduling::{validate_device_assignment, NODE_HOST_UUID_LABEL},
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error, Result,
    RuntimeFailureReason,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{broadcast, Mutex},
    time::timeout,
};
pub use upgrade::{ScopedRetirement, UpgradeNode, UpgradeOperation, UpgradeTask};
pub(crate) use volumes::has_volumes;
pub use volumes::{
    AuthorizedExecution, Initialization, InitializationAction, InitializationOwner, StoredVolume,
};

const HEADER: &str = "header";
const UPGRADE: &str = "node-upgrade";
const UPGRADE_VERSION: &str = "node-upgrade-version";
// Both epoch changes and discovery writes must check Redis TIME and the
// holder in the write itself. A delayed command can outlive any earlier renew.
// Standalone storage users without election use the empty holder.
const LEASE_LUA: &str = r#"
local function valid_lease(key, holder, epoch)
  if holder == '' then return true end
  local record = redis.call('GET', key)
  if not record then return false end
  local lease = cjson.decode(record)
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  return lease.holder == holder and tonumber(lease.epoch) == tonumber(epoch)
      and tonumber(lease.renewed_at) + tonumber(lease.lease_ms) > now
end
"#;
const CHECK_LEASE: &str = r#"
if not valid_lease(KEYS[3], ARGV[4], ARGV[5]) then return 2 end
"#;
const BEGIN_EPOCH: &str = r#"
local old = redis.call('HGET', KEYS[1], 'header')
if ARGV[1] == '' then
  if redis.call('HLEN', KEYS[1]) ~= 0 then return 0 end
  redis.call('DEL',KEYS[2],KEYS[2]..':summary',KEYS[2]..':pending')
elseif old ~= ARGV[1] then return 0 end
for i = 6, #ARGV do
  environment_remove(ARGV[i])
end
redis.call('HSET', KEYS[1], 'header', ARGV[2], 'epoch', ARGV[3])
return 1
"#;
const ADVERTISE: &str = r#"
if redis.call('HGET', KEYS[1], 'header') ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
return 1
"#;
const RETIRE_ENVIRONMENT: &str = r#"
if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], ARGV[3]) ~= ARGV[4] then return 0 end
if ARGV[8] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[8] then return 0 end
local facts = cjson.decode(ARGV[7])
if (redis.call('HGET',KEYS[3],facts[1]) or '') ~= facts[2] then return 0 end
if (redis.call('HGET',KEYS[3],facts[4]) or '') ~= facts[5] then return 0 end
local cleanup_cursor=12 + 2 * tonumber(ARGV[11])
if ARGV[cleanup_cursor] ~= '' and redis.call('HEXISTS',KEYS[6],ARGV[cleanup_cursor]) ~= 0 then return 2 end
if string.sub(ARGV[3], 1, 12) == 'environment:' and redis.call('HEXISTS', KEYS[1], 'elasticity-env-mig:' .. string.sub(ARGV[3], 13)) == 1 then return 2 end
business_apply(KEYS[3],facts)
redis.call('SET', KEYS[2], ARGV[5], 'PX', ARGV[6])
redis.call('HSET',KEYS[3],facts[4],facts[6])
redis.call('HDEL',KEYS[3],facts[1])
environment_remove(ARGV[3])
if ARGV[8] ~= '' then
  redis.call('HSET',KEYS[1],'header',ARGV[9])
  if ARGV[10] ~= '' then maintenance_remove(KEYS[5],ARGV[10]) end
end
local cursor=12
for _=1,tonumber(ARGV[11]) do
  local key=ARGV[cursor]; local value=ARGV[cursor+1]
  if value == '' then redis.call('HDEL',KEYS[4],key) else redis.call('HSET',KEYS[4],key,value) end
  cursor=cursor+2
end
if ARGV[cursor] ~= '' then
  maintenance_put(KEYS[6],ARGV[cursor],ARGV[cursor+1])
end
return 1
"#;
const ATTEMPTS: usize = 32;
// Match the API operation replay window without retaining a deleted Environment.
const DELETED_RECEIPT_TTL: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Header {
    #[serde(default)]
    observability: BusinessCounters,
    schema: u32,
    shards: usize,
    epoch: u64,
    generation: u64,
    revision: u64,
    next_node_shard: usize,
}
impl Header {
    fn advance(&mut self) -> Result<()> {
        self.revision = self.revision.checked_add(1).ok_or(Error::Conflict)?;
        Ok(())
    }
    fn validate(&self) -> Result<()> {
        if self.schema != 1
            || self.shards == 0
            || self.next_node_shard >= self.shards
            || self.epoch == 0
        {
            return Err(Error::Unavailable(
                "unsupported or corrupt control metadata".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSession {
    pub id: String,
    pub sequence: u64,
    pub routable: bool,
}

fn host_uuid(value: Option<&String>) -> Option<uuid::Uuid> {
    value?
        .parse::<uuid::Uuid>()
        .ok()
        .filter(|id| !id.is_nil() && id.as_u128() != u128::MAX)
}

fn replacement_host(
    previous_host: Option<&String>,
    previous_session: Option<&NodeSession>,
    node: &Node,
    session: Option<&NodeSession>,
) -> bool {
    previous_session
        .zip(session)
        .is_some_and(|(old, new)| old.id != new.id)
        && host_uuid(previous_host)
            .zip(host_uuid(node.labels.get(NODE_HOST_UUID_LABEL)))
            .is_some_and(|(old, new)| old != new)
}

fn log_retained_scheduling_pause(
    record: &StoredNode,
    previous_host: Option<&String>,
    previous_session: Option<&NodeSession>,
) {
    let Some(session) = &record.session else {
        return;
    };
    let administratively_paused = record
        .upgrade_pause
        .as_ref()
        .map_or(record.scheduling_paused, |owner| owner.original_paused);
    if !administratively_paused || previous_session.is_some_and(|old| old.id == session.id) {
        return;
    }
    let previous_uuid_available = host_uuid(previous_host).is_some();
    let reported_uuid_available = host_uuid(record.node.labels.get(NODE_HOST_UUID_LABEL)).is_some();
    let reason = if previous_session.is_some() && previous_uuid_available && reported_uuid_available
    {
        "host_uuid_unchanged"
    } else {
        "host_identity_unavailable"
    };
    adx_observability::info!(
        node_id = %record.node.id,
        reason,
        previous_uuid_available,
        reported_uuid_available,
        "administrative scheduling pause retained after node session change"
    );
}

fn preserve_registered_host_uuid(node: &mut Node, previous_host: Option<&String>) {
    if let Some(host) = previous_host {
        node.labels
            .insert(NODE_HOST_UUID_LABEL.into(), host.clone());
    } else {
        node.labels.remove(NODE_HOST_UUID_LABEL);
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRetirement {
    pub since_unix_seconds: u64,
    pub unregistered: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradePause {
    pub task_id: String,
    pub epoch: u64,
    pub original_paused: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredNode {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_maintenance: Option<ProcessMaintenance>,
    #[serde(default)]
    pub retirement: Option<NodeRetirement>,
    /// Incident for the current unavailable period; cleared when routable again.
    #[serde(default)]
    pub last_incident_id: Option<String>,
    pub node: Node,
    pub shard_id: usize,
    pub address: String,
    pub proxy_address: String,
    #[serde(default)]
    pub session: Option<NodeSession>,
    /// Effective administrator or task-owned pause. Heartbeats cannot clear it.
    #[serde(default)]
    pub scheduling_paused: bool,
    /// Shared checkpoint backends declared by the current authenticated session.
    #[serde(default)]
    pub checkpoint_scopes: BTreeSet<String>,
    /// Set by durable invalidation; an unfenced routable session is required
    /// before a node can perform checkpoint collection again.
    #[serde(default)]
    pub checkpoint_gc_fenced: bool,
    /// A task-owned pause retains the administrator's latest independent intent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upgrade_pause: Option<UpgradePause>,
    /// Optional per-node emergency memory headroom in basis points (1500 = 15%).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emergency_headroom_bps: Option<u32>,
    /// Set true when running sandbox growth cannot be accommodated even using
    /// emergency headroom; closes new allocations until pressure is relieved.
    #[serde(default)]
    pub memory_pressure_blocked: bool,
}

impl StoredNode {
    /// Existing routes survive a verified same-address maintenance takeover.
    pub(crate) fn serves_existing_routes(&self) -> bool {
        self.session.as_ref().is_none_or(|session| {
            session.routable || (self.process_maintenance.is_some() && self.retirement.is_none())
        })
    }
}

fn original_pause(record: &StoredNode, task_id: &str, epoch: u64) -> Result<bool> {
    match &record.upgrade_pause {
        Some(owner) if owner.task_id == task_id && owner.epoch == epoch => {
            Ok(owner.original_paused)
        }
        Some(_) => Err(Error::Conflict),
        None => Ok(record.scheduling_paused),
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    pub source: Assignment,
    pub pending: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped_source: bool,
    /// A transfer starts the new execution at revision one. Keep only the
    /// identity of the fenced model pause, not its old node's lifecycle receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_pause_id: Option<String>,
}

impl Recovery {
    /// The wake sink acknowledges durable demand before the gateway can
    /// deliver. Retain only the matching resume proof through Running, even
    /// when the same result is re-published after coordinator failover.
    pub(crate) fn finish(&mut self, record: &EnvironmentRecord) {
        self.pending = false;
        let delivered_owner = self.stopped_source
            && record.state == EnvironmentState::Running
            && record.resources_held
            && !record.restart_pending
            && record.assignment.environment_id == self.source.environment_id
            && record.assignment.node_id != self.source.node_id
            && record.assignment.generation > self.source.generation
            && self.model_pause_id.as_ref().is_some_and(|id| {
                record.last_operation.as_ref().is_some_and(|op| {
                    op.kind == adx_core::LifecycleKind::Resume
                        && op.id.strip_prefix("wake-") == Some(id.as_str())
                })
            });
        if !delivered_owner {
            self.model_pause_id = None;
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeIntent {
    /// Initial duration of this wake, retained across placement and background retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_timeout_seconds: Option<u64>,
    pub operation_id: String,
    /// A definitive local admission rejection permits a different placement.
    pub local_rejected: bool,
    /// Admission failures are excluded for one bounded placement round.
    #[serde(default)]
    pub rejected_nodes: std::collections::BTreeSet<String>,
    #[serde(default)]
    pub retry_after_unix_seconds: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEnvironment {
    /// Initial ownership generation identifies this lifetime across recovery.
    /// Deleting and recreating the same name starts a different lifetime.
    pub creation_generation: u64,
    #[serde(default)]
    pub creation: Option<CreationSummary>,
    #[serde(default)]
    pub last_interruption: Option<InterruptionSummary>,
    #[serde(default)]
    pub volume_execution: Option<volumes::AuthorizedExecution>,
    #[serde(default)]
    pub resume: Option<ResumeIntent>,
    /// Durable age of a terminal failure; retries and Coordinator restarts do not reset it.
    #[serde(default)]
    pub failed_since_unix_seconds: Option<u64>,
    #[serde(default)]
    pub recovery: Option<Recovery>,
    #[serde(default)]
    pub invalidated: bool,
    /// Typed detached location: historical `assignment` remains as immutable
    /// provenance for storage invariants, while effective physical owner is `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_storage: Option<crate::elasticity::DetachedStorage>,
    /// Crash-safe dynamic working-set memory ledger (`booked = max(confirmed, pending)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<memory::StoredMemory>,
    pub spec: EnvironmentSpec,
    pub assignment: Assignment,
    pub result: Option<EnvironmentRecord>,
}

/// The accepted result and the complete environment confirmed by the same CAS/read.
/// Deleted environments have no retained record, including receipt replays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedEnvironment {
    pub result: EnvironmentRecord,
    pub stored: Option<StoredEnvironment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DeletedReceipt {
    environment_id: String,
    generation: u64,
    result_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cleanup_digest: Option<String>,
}

impl DeletedReceipt {
    fn from_result(
        result: &EnvironmentRecord,
        cleanup: &[adx_core::CheckpointArtifact],
    ) -> Result<Self> {
        let raw = serde_json::to_string(result)
            .map_err(|_| Error::Invalid("control record serialization failed".into()))?;
        let redacted = adx_core::secret_storage::redact_access_headers_json(&raw)
            .map_err(|_| Error::Invalid("control record serialization failed".into()))?;
        Ok(Self {
            environment_id: result.spec.id.clone(),
            generation: result.assignment.generation,
            result_digest: format!("{:x}", Sha256::digest(redacted.as_bytes())),
            cleanup_digest: Some(format!(
                "{:x}",
                Sha256::digest(
                    encode(&checkpoint_cleanup::normalized_artifacts(cleanup))?.as_bytes()
                )
            )),
        })
    }

    fn matches(
        &self,
        result: &EnvironmentRecord,
        cleanup: &[adx_core::CheckpointArtifact],
    ) -> Result<bool> {
        let expected = Self::from_result(result, cleanup)?;
        Ok(self.environment_id == expected.environment_id
            && self.generation == expected.generation
            && self.result_digest == expected.result_digest
            && match self.cleanup_digest.as_ref() {
                Some(digest) => Some(digest) == expected.cleanup_digest.as_ref(),
                // Master receipts did not authorize a caller-supplied cleanup payload.
                None => cleanup.is_empty(),
            })
    }
}
impl StoredEnvironment {
    /// Effective physical owner node. Returns `None` when the environment has been
    /// atomically unbound into `DetachedStorage` (historical `assignment` stays as provenance).
    pub fn effective_physical_owner(&self) -> Option<&str> {
        if self.detached_storage.is_some() {
            None
        } else {
            Some(self.assignment.node_id.as_str())
        }
    }
    fn fail_legacy_running(&mut self) -> Result<bool> {
        let Some(record) = self.result.as_mut().filter(|r| {
            r.state == EnvironmentState::Running && r.runtime.control_token_hash.is_none()
        }) else {
            return Ok(false);
        };
        validate_result_shape(record)?;
        record.state = EnvironmentState::Failed;
        record.runtime.ip = None;
        record.revision = record.revision.checked_add(1).ok_or(Error::Conflict)?;
        record.failure = Some(adx_core::RuntimeFailure {
            reason: RuntimeFailureReason::RuntimeStopped,
            message: "legacy execution cannot reconnect without a control token hash".into(),
            exit_code: None,
            probe_failure: None,
            quota: None,
        });
        self.track_failure(collection::now()?);
        Ok(true)
    }

    pub(crate) fn tracks_failure_age(&self) -> bool {
        // A quota termination keeps its record and its name until an explicit
        // plain delete; automatic GC must never release it.
        self.result.as_ref().is_some_and(|r| {
            r.state == EnvironmentState::Failed
                && !r.restart_pending
                && !r
                    .failure
                    .as_ref()
                    .is_some_and(|f| f.reason == RuntimeFailureReason::WorkspaceQuotaExceeded)
        })
    }
    pub fn failed_collectable(&self, now: u64, retention_seconds: u64) -> bool {
        self.tracks_failure_age()
            && !self.recovery.as_ref().is_some_and(|r| r.pending)
            && self.recovery_point(now).is_none()
            && self
                .failed_since_unix_seconds
                .is_some_and(|since| now.saturating_sub(since) >= retention_seconds)
    }
    pub(crate) fn track_failure(&mut self, now: u64) {
        if self.tracks_failure_age() {
            self.failed_since_unix_seconds.get_or_insert(now);
        } else {
            self.failed_since_unix_seconds = None;
        }
    }
    pub fn resources_held(&self) -> bool {
        if !self.invalidated
            && self.volume_execution.as_ref().is_some_and(|execution| {
                !execution.released
                    && self
                        .result
                        .as_ref()
                        .is_none_or(|result| result.runtime.id != execution.runtime_id)
            })
        {
            return true;
        }
        (!self.invalidated && self.recovery.as_ref().is_some_and(|r| r.pending))
            || self.result.as_ref().is_none_or(|r| r.resources_held)
    }
    /// A quota termination that has fully settled: the record stays Failed with
    /// its evidence, no resource or checkpoint is retained, and its node is
    /// gone. Only this shape may be retired without the original node, because
    /// the terminal commit already released every hold the node would clear.
    pub fn quota_failed_retirement_settled(&self) -> bool {
        if self.resources_held() {
            return false;
        }
        self.result.as_ref().is_some_and(|r| {
            r.state == EnvironmentState::Failed
                && !r.restart_pending
                && r.checkpoint.is_none()
                && r.failure.as_ref().is_some_and(|failure| {
                    failure.reason == RuntimeFailureReason::WorkspaceQuotaExceeded
                })
        })
    }
    pub(crate) fn effective_record(&self) -> EnvironmentRecord {
        let mut record = self.result.clone().unwrap_or_else(|| EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
            runtime: adx_core::Runtime {
                control_token_hash: None,
                id: adx_core::runtime_id(&self.spec.id, self.assignment.generation),
                ip: None,
            },
            spec: self.spec.clone(),
            assignment: self.assignment.clone(),
            state: EnvironmentState::Pending,
            revision: 0,
            resources_held: true,
            checkpoint: None,
            last_operation: None,
        });
        if let Some(execution) = &self.volume_execution {
            if !self.invalidated && !execution.released && record.runtime.id != execution.runtime_id
            {
                record.runtime.id = execution.runtime_id.clone();
                record.runtime.control_token_hash = None;
                record.runtime.ip = None;
                record.state = EnvironmentState::Pending;
                record.revision = execution.revision.saturating_sub(1);
                record.resources_held = true;
                record.last_operation = None;
            }
        }
        record
    }
    fn validate(&self) -> Result<()> {
        self.spec.validate()?;
        if let Some(seconds) = self
            .resume
            .as_ref()
            .and_then(|intent| intent.run_timeout_seconds)
        {
            let mut policy = self.spec.run_policy.clone().ok_or(Error::Conflict)?;
            policy.timeout_seconds = seconds;
            policy.validate()?;
        }
        if self.spec.id != self.assignment.environment_id
            || self.creation_generation == 0
            || self.creation_generation > self.assignment.generation
        {
            return Err(Error::Conflict);
        }
        validate_device_assignment(&self.spec.scheduling.devices, &self.assignment.devices)?;
        if let Some(r) = &self.result {
            validate_result(r)?;
            if r.spec != self.spec || r.assignment != self.assignment {
                return Err(Error::Conflict);
            }
        }
        if self.volume_execution.as_ref().is_some_and(|execution| {
            execution.revision == 0
                || execution.node_session_id.is_empty()
                || !adx_core::valid_runtime_id(
                    &self.spec.id,
                    self.assignment.generation,
                    &execution.runtime_id,
                )
        }) {
            return Err(Error::Conflict);
        }
        if let Some(detached) = &self.detached_storage {
            detached.validate(&self.assignment.node_id, self.assignment.generation)?;
            if !self.invalidated
                || self.resources_held()
                || self
                    .result
                    .as_ref()
                    .is_none_or(|r| r.state != EnvironmentState::Paused)
            {
                return Err(Error::Conflict);
            }
        }
        if let Some(memory) = &self.memory {
            memory.validate(&self.spec)?;
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    pub environment_id: String,
    pub node_id: String,
    pub proxy_address: String,
    pub generation: u64,
    pub environment_revision: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSnapshot {
    pub shard_count: usize,
    pub generation: u64,
    /// Cluster publication cursor, including changes that do not add a route.
    pub revision: u64,
    pub nodes: BTreeMap<String, StoredNode>,
    pub environments: BTreeMap<String, StoredEnvironment>,
    pub tombstones: BTreeMap<String, crate::elasticity::NodeTombstone>,
}
impl StoredSnapshot {
    pub fn validate(&self) -> Result<()> {
        self.validate_until(|| false)
    }
    fn validate_until(&self, cancelled: impl Fn() -> bool) -> Result<()> {
        if self.shard_count == 0 {
            return Err(Error::Conflict);
        }
        for (id, n) in &self.nodes {
            if self.tombstones.contains_key(id) {
                return Err(Error::Conflict);
            }
            n.node.validate()?;
            if id != &n.node.id
                || n.shard_id >= self.shard_count
                || n.address.trim().is_empty()
                || n.proxy_address.trim().is_empty()
            {
                return Err(Error::Conflict);
            }
        }
        for (id, tombstone) in &self.tombstones {
            tombstone.validate()?;
            if id != &tombstone.node_id {
                return Err(Error::Conflict);
            }
        }
        for (id, i) in &self.environments {
            if cancelled() {
                return Err(Error::Unavailable("standby validation cancelled".into()));
            }
            i.validate()?;
            if id != &i.spec.id || i.assignment.generation > self.generation {
                return Err(Error::Conflict);
            }
            match self.nodes.get(&i.assignment.node_id) {
                Some(n) => {
                    if i.assignment.shard_id != n.shard_id {
                        return Err(Error::Conflict);
                    }
                }
                None if i.detached_storage.is_some() => {
                    if i.assignment.shard_id >= self.shard_count {
                        return Err(Error::Conflict);
                    }
                }
                None => return Err(Error::Conflict),
            }
        }
        Ok(())
    }
    /// Only committed Running results are published. Pending reservations,
    /// Failed and Deleted results have no route. Relay still checks binding.
    pub fn routes(&self) -> Result<Vec<Route>> {
        self.validate()?;
        Ok(self
            .environments
            .values()
            .filter_map(|i| {
                if i.detached_storage.is_some()
                    || self.tombstones.contains_key(&i.assignment.node_id)
                {
                    return None;
                }
                let node = self.nodes.get(&i.assignment.node_id)?;
                i.result
                    .as_ref()
                    .filter(|r| {
                        r.state == EnvironmentState::Running
                            && i.volume_execution.as_ref().is_none_or(|execution| {
                                !execution.released && execution.runtime_id == r.runtime.id
                            })
                            && node.session.as_ref().is_none_or(|s| s.routable)
                    })
                    .map(|r| Route {
                        environment_id: r.spec.id.clone(),
                        node_id: r.assignment.node_id.clone(),
                        proxy_address: node.proxy_address.clone(),
                        generation: r.assignment.generation,
                        environment_revision: r.revision,
                    })
            })
            .collect())
    }
}

fn encode<T: Serialize>(v: &T) -> Result<String> {
    serde_json::to_string(v)
        .map_err(|_| Error::Invalid("control record serialization failed".into()))
}
pub(crate) fn decode<T: for<'a> Deserialize<'a>>(v: &str) -> Result<T> {
    serde_json::from_str(v).map_err(|_| Error::Unavailable("corrupt control record".into()))
}
fn validate_result(r: &EnvironmentRecord) -> Result<()> {
    if r.state == EnvironmentState::Running && r.runtime.control_token_hash.is_none() {
        return Err(Error::Invalid(
            "running execution has no control token hash".into(),
        ));
    }
    validate_result_shape(r)
}

fn validate_result_shape(r: &EnvironmentRecord) -> Result<()> {
    if r.restart_attempts
        > r.spec
            .lifecycle
            .restart
            .as_ref()
            .map_or(0, |p| p.max_attempts)
        || (r.restart_pending
            && (r.state != EnvironmentState::Failed
                || r.spec
                    .lifecycle
                    .restart
                    .as_ref()
                    .is_none_or(|p| r.restart_attempts >= p.max_attempts)))
    {
        return Err(Error::Conflict);
    }
    if r.revision == 0
        || !adx_core::valid_runtime_id(&r.spec.id, r.assignment.generation, &r.runtime.id)
    {
        return Err(Error::Conflict);
    }
    if let Some(cp) = r.checkpoint.as_ref().or(r.snapshot_source.as_ref()) {
        if cp.id.is_empty()
            || cp.artifact.storage.is_empty()
            || cp.artifact.location.is_empty()
            || cp.artifact.size_bytes == 0
            || cp.expires_at_unix_seconds == Some(0)
            || match &cp.origin {
                None => !adx_core::valid_runtime_id(
                    &r.spec.id,
                    r.assignment.generation,
                    &cp.source_runtime_id,
                ),
                Some(origin) => {
                    (if origin.environment_id == r.spec.id {
                        origin.ownership_generation >= r.assignment.generation
                    } else {
                        r.spec.snapshot_id.is_none()
                    }) || origin.runtime_id != cp.source_runtime_id
                        || !adx_core::valid_runtime_id(
                            &origin.environment_id,
                            origin.ownership_generation,
                            &origin.runtime_id,
                        )
                }
            }
        {
            return Err(Error::Conflict);
        }
    }
    if r.last_operation.as_ref().is_some_and(|op| {
        op.id.is_empty() || op.expected_revision == 0 || op.expected_revision >= r.revision
    }) {
        return Err(Error::Conflict);
    }
    match r.state {
        EnvironmentState::Running if r.resources_held && r.runtime.ip.is_some() => Ok(()),
        EnvironmentState::Paused
            if !r.resources_held
                && r.runtime.ip.is_none()
                && (r.checkpoint.is_some() || r.snapshot_source.is_some()) =>
        {
            Ok(())
        }
        EnvironmentState::Deleted if !r.resources_held => Ok(()),
        EnvironmentState::Failed => Ok(()),
        _ => Err(Error::Invalid(
            "expected a completed node result with consistent resource ownership".into(),
        )),
    }
}
fn next_result(old: &StoredEnvironment, r: &EnvironmentRecord) -> Result<bool> {
    let mut expected_spec = old.spec.clone();
    expected_spec.execution.network = r.spec.execution.network.clone();
    if expected_spec != r.spec || old.assignment != r.assignment {
        return Err(Error::Conflict);
    }
    validate_result(r)?;
    if old.invalidated
        && (!matches!(
            r.state,
            EnvironmentState::Failed | EnvironmentState::Deleted | EnvironmentState::Paused
        ) || r.resources_held
            || r.restart_pending
            || r.runtime.ip.is_some()
            || (r.state == EnvironmentState::Paused
                && old
                    .result
                    .as_ref()
                    .is_none_or(|previous| previous.state != EnvironmentState::Paused))
            || (r.state != EnvironmentState::Deleted
                && old
                    .result
                    .as_ref()
                    .is_none_or(|previous| previous.checkpoint != r.checkpoint)
                // A quota termination retires a paused record as Failed with
                // its checkpoint hold released, unlike failures that retain
                // the checkpoint for their restart policy.
                && !(r.state == EnvironmentState::Failed
                    && r.checkpoint.is_none()
                    && r.failure.as_ref().is_some_and(
                        |f| f.reason == RuntimeFailureReason::WorkspaceQuotaExceeded,
                    ))))
    {
        return Err(Error::Conflict);
    }
    if let Some(previous) = &old.result {
        if previous == r {
            return Ok(false);
        }
        if previous.runtime.id == r.runtime.id
            && previous.runtime.control_token_hash != r.runtime.control_token_hash
        {
            // Invalidation can precede the first publication. The release checks
            // above still apply when cleanup reports the execution's first hash.
            let late_cleanup = old.invalidated
                && previous.runtime.control_token_hash.is_none()
                && matches!(
                    r.state,
                    EnvironmentState::Failed | EnvironmentState::Deleted
                );
            if !late_cleanup {
                return Err(Error::Conflict);
            }
        }
        let restarting = previous.state == EnvironmentState::Failed
            && previous.restart_pending
            && previous.restart_attempts.checked_add(1) == Some(r.restart_attempts)
            && r.runtime.id != previous.runtime.id
            && r.checkpoint == previous.checkpoint
            && matches!(
                r.state,
                EnvironmentState::Running | EnvironmentState::Failed
            );
        let prepared = previous
            .checkpoint
            .as_ref()
            .or(previous.snapshot_source.as_ref())
            .is_some_and(|point| previous.execution_artifacts.contains(&point.artifact));
        let resume_completed = previous.state == EnvironmentState::Paused
            && r.checkpoint == previous.checkpoint
            && r.snapshot_source == previous.snapshot_source
            && r.runtime.id != previous.runtime.id
            && (r.state == EnvironmentState::Failed
                || r.last_operation.as_ref().is_some_and(|op| {
                    // Input reservation adds one Paused revision before the backend starts.
                    let expected = op.expected_revision == previous.revision
                        || (op.expected_revision.checked_add(1) == Some(previous.revision)
                            && prepared
                            && (old
                                .resume
                                .as_ref()
                                .is_none_or(|intent| intent.operation_id == op.id)
                                || old
                                    .recovery
                                    .as_ref()
                                    .is_some_and(|recovery| recovery.pending)));
                    op.kind == adx_core::LifecycleKind::Resume && expected
                }));
        if r.restart_attempts < previous.restart_attempts
            || (r.restart_attempts != previous.restart_attempts && !restarting)
            || r.revision <= previous.revision
            || previous.state == EnvironmentState::Deleted
            || (!previous.resources_held && r.resources_held && !restarting && !resume_completed)
        {
            return Err(Error::Conflict);
        }
    }
    Ok(true)
}

struct Connection {
    client: redis::Client,
    current: std::sync::RwLock<Option<Arc<transport::Lease>>>,
    replacement: Mutex<()>,
    transport_generation: Arc<AtomicU64>,
    timeout: Duration,
    committed_changes: broadcast::Sender<ControlChange>,
    publication_sequence: AtomicU64,
    active_epoch: AtomicU64,
    live_nodes: std::sync::RwLock<BTreeMap<String, StoredNode>>,
    catalog: std::sync::Mutex<catalog::Catalog>,
    #[cfg(test)]
    publication_recovery_pause: std::sync::Mutex<Option<Arc<catalog::RecoveryPause>>>,
    publication_locks:
        std::sync::Mutex<std::collections::HashMap<String, std::sync::Weak<Mutex<()>>>>,
    artifact_locks: std::sync::Mutex<BTreeMap<String, std::sync::Weak<tokio::sync::RwLock<()>>>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ControlChange {
    pub(crate) revision: u64,
    pub(crate) values: Vec<PublicationValue>,
    pub(crate) dirty: bool,
    pub(crate) fields: Vec<String>,
    pub(crate) epoch: u64,
}

#[derive(Clone)]
pub struct RedisStore {
    connection: Arc<Connection>,
    key: String,
}

/// Small metadata probe on its own physical Redis connection. Cloning a
/// MultiplexedConnection would still queue behind a large hash response.
pub struct ControlHeaderReader {
    client: redis::Client,
    key: String,
    timeout: Duration,
    connection: Mutex<Option<redis::aio::MultiplexedConnection>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlHeader {
    pub epoch: u64,
    pub revision: u64,
}

impl ControlHeaderReader {
    /// Read and validate only the header. Missing or corrupt metadata and
    /// transport failures are errors; no control records are scanned or written.
    pub async fn read(&self) -> Result<ControlHeader> {
        let mut connection = self.connection.lock().await;
        let operation = async {
            if connection.is_none() {
                let config = redis::AsyncConnectionConfig::new()
                    .set_connection_timeout(None)
                    .set_response_timeout(None);
                *connection = Some(
                    self.client
                        .get_multiplexed_async_connection_with_config(&config)
                        .await
                        .map_err(|_| {
                            Error::Unavailable("standby header connection unavailable".into())
                        })?,
                );
            }
            let encoded: Option<String> = redis::cmd("HGET")
                .arg(&self.key)
                .arg(HEADER)
                .query_async(
                    connection
                        .as_mut()
                        .expect("header connection initialized above"),
                )
                .await
                .map_err(|_| Error::Unavailable("standby header read unavailable".into()))?;
            let header: Header = decode(
                encoded
                    .as_deref()
                    .ok_or_else(|| Error::Unavailable("control metadata missing".into()))?,
            )?;
            header.validate()?;
            Ok(ControlHeader {
                epoch: header.epoch,
                revision: header.revision,
            })
        };
        match timeout(self.timeout, operation).await {
            Ok(Ok(header)) => Ok(header),
            result => {
                // Read-only cancellation needs no mutation fencing. Drop this
                // channel so the next probe does not inherit a queued reply.
                *connection = None;
                match result {
                    Ok(Err(error)) => Err(error),
                    _ => Err(Error::Unavailable("standby header read timed out".into())),
                }
            }
        }
    }
}

impl RedisStore {
    pub fn control_header_reader(&self) -> ControlHeaderReader {
        ControlHeaderReader {
            client: self.connection.client.clone(),
            key: self.key.clone(),
            timeout: self.connection.timeout,
            connection: Mutex::new(None),
        }
    }

    pub(crate) async fn read_snapshot_summary(
        &self,
        in_flight: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<(u64, u64)> {
        let mut cmd = redis::cmd("HGETALL");
        cmd.arg(&self.key);
        let reply: redis::Value = self.query(cmd).await?;
        // Closing the receiver on stop or promotion cancels the CPU pass too.
        // Keep conversion, record decoding and destruction off the lease loop.
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            if tx.is_closed() {
                return;
            }
            let result = (|| {
                let raw = redis::from_redis_value(reply)
                    .map_err(|_| Error::Unavailable("invalid control hash response".into()))?;
                adx_observability::info!("standby validating control records");
                let saved = snapshot_until(&raw, || tx.is_closed(), Some(&mut Vec::new()))?;
                Ok((saved.revision, saved.generation))
            })();
            // Do not wake a caller while the completed scan still owns its permit.
            drop(in_flight);
            let _ = tx.send(result);
        });
        rx.await
            .map_err(|_| Error::Unavailable("standby validation worker failed".into()))?
    }
    fn notify_committed_change(&self, _revision: u64, fields: Vec<String>) {
        // Volume waiters share this bus. Their events carry an empty directory
        // delta, preserving cursor continuity without a full routing scan.
        debug_assert!(fields
            .iter()
            .all(|f| !f.starts_with("environment:") && !f.starts_with("node:")));
        let mut catalog = self
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        self.send_publication(&mut catalog, vec![], false, fields);
    }

    pub async fn connect(url: &str, namespace: &str, duration: Duration) -> Result<Self> {
        if duration.is_zero()
            || namespace.is_empty()
            || namespace.len() > 128
            || !namespace
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        {
            return Err(Error::Invalid("invalid Redis namespace or timeout".into()));
        }
        // Do not include connection strings or payloads in errors (may contain secrets).
        // redis_client() supplies TLS/mTLS settings and maps third-party errors
        // to fixed text, so its message is safe to surface.
        let client = adx_discovery::redis_client(url)
            .map_err(|error| Error::Invalid(format!("invalid Redis endpoint: {error}")))?;
        let (committed_changes, _) = broadcast::channel(1024);
        let store = Self {
            connection: Arc::new(Connection {
                client,
                current: Default::default(),
                replacement: Default::default(),
                transport_generation: Arc::new(AtomicU64::new(0)),
                timeout: duration,
                committed_changes,
                artifact_locks: Default::default(),
                catalog: Default::default(),
                #[cfg(test)]
                publication_recovery_pause: Default::default(),
                publication_locks: Default::default(),
                publication_sequence: AtomicU64::new(0),
                active_epoch: AtomicU64::new(0),
                live_nodes: Default::default(),
            }),
            key: format!("adx:{{{namespace}}}:control:v1"),
        };
        let _: String = store.query(redis::cmd("PING")).await?;
        Ok(store)
    }
    async fn fields<const N: usize>(&self, fields: [String; N]) -> Result<[Option<String>; N]> {
        let mut cmd = redis::cmd("HMGET");
        cmd.arg(&self.key).arg(&fields);
        let values: Vec<Option<String>> = self.query(cmd).await?;
        values.try_into().map_err(|_| {
            Error::Unavailable("Redis returned an unexpected control field count".into())
        })
    }
    async fn fields_vec(&self, fields: &[String]) -> Result<Vec<Option<String>>> {
        let mut cmd = redis::cmd("HMGET");
        cmd.arg(&self.key).arg(fields);
        let values: Vec<Option<String>> = self.query(cmd).await?;
        if values.len() != fields.len() {
            return Err(Error::Unavailable(
                "Redis returned an unexpected control field count".into(),
            ));
        }
        Ok(values)
    }
    async fn raw(&self) -> Result<BTreeMap<String, String>> {
        let mut cmd = redis::cmd("HGETALL");
        cmd.arg(&self.key);
        self.query(cmd).await
    }
    async fn advance_epoch(
        &self,
        expected: &str,
        header: &Header,
        retired: &[String],
        lease: Option<(&str, &str)>,
    ) -> Result<bool> {
        let (lease_key, holder) = lease.unwrap_or((&self.key, ""));
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(membership::script(&format!(
            "{LEASE_LUA}{CHECK_LEASE}{BEGIN_EPOCH}"
        )))
        .arg(3)
        .arg(&self.key)
        .arg(format!("{}:business", self.key))
        .arg(lease_key)
        .arg(expected)
        .arg(encode(header)?)
        .arg(header.epoch.to_string())
        .arg(holder)
        .arg(0)
        .arg(retired);
        let write = self.publication_write(header.epoch, Vec::new()).await;
        let applied: u8 = self.query(cmd).await?;
        write.finish(applied == 1, Vec::new());
        if applied == 2 {
            return Err(Error::Conflict);
        }
        Ok(applied == 1)
    }
    /// Compare only the touched record under a stable process epoch.
    async fn object_cas(
        &self,
        _header_bytes: &str,
        header: &Header,
        field: Option<(&str, Option<&str>, String)>,
    ) -> Result<bool> {
        self.object_cas_with_counters(header, field, None).await
    }
    async fn object_cas_with_counters(
        &self,
        header: &Header,
        field: Option<(&str, Option<&str>, String)>,
        counters: Option<&CounterUpdate>,
    ) -> Result<bool> {
        Box::pin(self.object_cas_checked(header, field, counters, &[])).await
    }

    async fn object_cas_checked(
        &self,
        header: &Header,
        field: Option<(&str, Option<&str>, String)>,
        counters: Option<&CounterUpdate>,
        checks: &[(String, Option<String>)],
    ) -> Result<bool> {
        self.object_cas_checked_with_cleanup(header, field, counters, checks, None)
            .await
    }

    async fn object_cas_checked_with_cleanup(
        &self,
        header: &Header,
        field: Option<(&str, Option<&str>, String)>,
        counters: Option<&CounterUpdate>,
        checks: &[(String, Option<String>)],
        cleanup: Option<&adx_core::CheckpointCleanup>,
    ) -> Result<bool> {
        let (name, old, next) = field.ok_or(Error::Conflict)?;
        let values = Self::publication_values([(name, Some(next.as_str()))])?;
        let facts = if checks.is_empty()
            && matches!(values.as_slice(), [PublicationValue::Environment(_, Some(env))]
                if env.result.as_ref().is_some_and(ordinary_lifecycle_record))
        {
            counters
                .map(|counters| -> Result<_> {
                    Ok(catalog::LifecycleFacts {
                        header: encode(header)?,
                        environment: Some(next.clone()),
                        counter: Some(encode(&counters.value)?),
                        transport: self.connection.transport_generation.load(Ordering::Acquire),
                    })
                })
                .transpose()?
        } else {
            None
        };
        let references = if name.starts_with("environment:") {
            decode::<StoredEnvironment>(&next)?
                .result
                .as_ref()
                .map(artifacts::record_references)
                .unwrap_or_default()
        } else {
            vec![]
        };
        // Upgrade barriers and node control still share the header CAS. Artifact
        // references use scoped exclusion so unrelated attachments can publish
        // independently under the same Coordinator epoch.
        let guarded_header = if checks.iter().any(|(key, _)| key == HEADER) {
            let mut next = header.clone();
            next.advance()?;
            Some((encode(header)?, encode(&next)?))
        } else {
            None
        };
        let _access = self.lock_artifacts(&references)?;
        let mut counter_to_advance = if name.starts_with("environment:") {
            let environment: StoredEnvironment = decode(&next)?;
            format!("node-ownership:{}", environment.assignment.node_id)
        } else if name == UPGRADE {
            UPGRADE_VERSION.into()
        } else {
            String::new()
        };
        let node_session = if name.starts_with("node:") {
            let node: StoredNode = decode(&next)?;
            let previous = old.map(decode::<StoredNode>).transpose()?;
            // Freeze all claims prepared against an open node in the same
            // Redis write as the first durable pause, including lost replies.
            if node.scheduling_paused && previous.as_ref().is_some_and(|old| !old.scheduling_paused)
            {
                counter_to_advance = "claim-fence".into();
            }
            if previous
                .as_ref()
                .and_then(|n| n.session.as_ref())
                .map(|s| &s.id)
                != node.session.as_ref().map(|s| &s.id)
            {
                node.session
                    .as_ref()
                    .map(|s| s.id.as_str())
                    .unwrap_or("")
                    .to_owned()
            } else {
                String::new()
            }
        } else {
            String::new()
        };
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(format!("{}{}{}{}",maintenance::LUA,membership::LUA,business_summary::APPLY,r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            local old = redis.call('HGET',KEYS[1],ARGV[2])
            if ARGV[3] == '' then if old then return 0 end
            elseif old ~= ARGV[3] then return 0 end
            if not old and string.sub(ARGV[2],1,5) == 'node:' and redis.call('HEXISTS',KEYS[1],'retired-node:' .. string.sub(ARGV[2],6)) ~= 0 then return 0 end
            if string.sub(ARGV[2],1,5) == 'node:' and redis.call('HEXISTS',KEYS[1],'elasticity-tombstone:' .. string.sub(ARGV[2],6)) ~= 0 then return 0 end
            local facts = cjson.decode(ARGV[7])
            if facts[1] ~= '' and (redis.call('HGET',KEYS[3],facts[1]) or '') ~= facts[2] then return 0 end
            if ARGV[8] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[8] then return 0 end
            local checks = cjson.decode(ARGV[10])
            for field,value in pairs(checks) do
                if (redis.call('HGET',KEYS[1],field) or '') ~= value then return 0 end
            end
            local new_node, add_mem = env_put_mem_delta(ARGV[2], ARGV[4])
            if new_node and add_mem > 0 then
                local gross_cap = node_gross_mem_cap(new_node)
                if gross_cap > 0 and not node_mem_fits(new_node, add_mem, gross_cap) then
                    return 2
                end
            end
            business_apply(KEYS[3],facts)
            environment_put(ARGV[2],ARGV[4])
            if ARGV[8] ~= '' then redis.call('HSET',KEYS[1],'header',ARGV[9]) end
            if facts[1] ~= '' then redis.call('HSET',KEYS[3],facts[1],facts[3]) end
            if ARGV[5] ~= '' then redis.call('HSET',KEYS[1],'node-session:' .. string.sub(ARGV[2],6),ARGV[5]) end
            if ARGV[6] ~= '' then redis.call('HINCRBY',KEYS[1],ARGV[6],1) end
            for i=11,#ARGV-2,2 do maintenance_put(KEYS[2],ARGV[i],ARGV[i+1]) end
            if ARGV[#ARGV-1] ~= '' then maintenance_put(KEYS[4],ARGV[#ARGV-1],ARGV[#ARGV]) end
            return 1
        "#)).arg(4).arg(&self.key).arg(format!("{}:artifacts", self.key)).arg(format!("{}:business", self.key)).arg(format!("{}:checkpoint-cleanups", self.key))
            .arg(header.epoch.to_string()).arg(name).arg(old.unwrap_or("")).arg(next).arg(node_session).arg(counter_to_advance)
            .arg(counters.map(CounterUpdate::argument).transpose()?.unwrap_or_else(|| r#"["","",""]"#.into()))
            .arg(guarded_header.as_ref().map(|pair| pair.0.as_str()).unwrap_or(""))
            .arg(guarded_header.as_ref().map(|pair| pair.1.as_str()).unwrap_or(""))
            .arg(encode(&checks.iter().map(|(key, value)| (key, value.as_deref().unwrap_or(""))).collect::<BTreeMap<_, _>>())?);
        for artifact in references.into_iter().filter(|a| a.storage != "local") {
            cmd.arg(artifacts::artifact_key(&artifact))
                .arg(encode(&artifact)?);
        }
        match cleanup {
            Some(task) => {
                cmd.arg(task.id()).arg(encode(task)?);
            }
            None => {
                cmd.arg("").arg("");
            }
        }
        let mut write = self
            .publication_prepare(header.epoch, vec![name.into()])
            .await;
        if guarded_header.is_some() {
            write.begin_write();
        } else {
            write.begin_object_write();
        }
        let res_code = self.query::<u8>(cmd).await?;
        let applied = res_code == 1;
        write.finish_with_facts(applied, values, vec![], facts);
        if res_code == 2 {
            return Err(Error::NoCapacity);
        }
        Ok(applied)
    }
    fn deleted_receipt_key(&self, id: &str) -> String {
        format!("{}:deleted:{id}", self.key)
    }
    async fn deleted_receipt(&self, id: &str) -> Result<Option<DeletedReceipt>> {
        let mut cmd = redis::cmd("GET");
        cmd.arg(self.deleted_receipt_key(id));
        self.query::<Option<String>>(cmd)
            .await?
            .map(|value| decode(&value))
            .transpose()
    }
    async fn retire_environment_with_cleanup(
        &self,
        expected: (&str, &str),
        header: &Header,
        receipt: &DeletedReceipt,
        counters: &CounterUpdate,
        catalog: Option<&volumes::Catalog>,
        cleanup: Option<&adx_core::CheckpointCleanup>,
    ) -> Result<bool> {
        let (expected_header, expected_environment) = expected;
        let field = format!("environment:{}", receipt.environment_id);
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(format!(
            "{}{}{}{}",
            maintenance::LUA,
            membership::LUA,
            business_summary::APPLY,
            RETIRE_ENVIRONMENT
        ))
        .arg(6)
        .arg(&self.key)
        .arg(self.deleted_receipt_key(&receipt.environment_id))
        .arg(format!("{}:business", self.key))
        .arg(format!("{}:volumes", self.key))
        .arg(format!("{}:volume-references", self.key))
        .arg(format!("{}:checkpoint-cleanups", self.key))
        .arg(header.epoch.to_string())
        .arg(encode(header)?)
        .arg(&field)
        .arg(expected_environment)
        .arg(encode(receipt)?)
        .arg(DELETED_RECEIPT_TTL.as_millis() as u64)
        .arg(counters.argument()?);
        if let Some(catalog) = catalog {
            cmd.arg(&catalog.header_value)
                .arg(encode(&catalog.advanced_header()?)?)
                .arg(&receipt.environment_id);
            catalog.append_writes(&mut cmd)?;
        } else {
            cmd.arg(expected_header).arg(encode(header)?).arg("").arg(0);
        }
        if let Some(task) = cleanup {
            cmd.arg(task.id()).arg(encode(task)?);
        } else {
            cmd.arg("").arg("");
        }
        let values = Self::publication_values([(field.as_str(), None)])?;
        let mut write = self
            .publication_prepare(header.epoch, vec![field.clone()])
            .await;
        if catalog.is_some() || cleanup.is_some() {
            write.begin_write();
        } else {
            // This script compares the exact header bytes and writes the same
            // validated header back; it cannot change another object's header.
            write.begin_object_write();
        }
        let applied: u8 = self.query(cmd).await?;
        if applied == 2 {
            return Err(Error::Conflict);
        }
        write.finish_with_fields(
            applied == 1,
            values,
            catalog
                .into_iter()
                .flat_map(volumes::Catalog::change_fields)
                .collect(),
        );
        Ok(applied == 1)
    }
    /// Read the full control state without taking an epoch: the standby's
    /// read-only view. Validates the hash like `begin` would, but never
    /// writes — the header, and with it the fencing epoch, is untouched.
    /// An empty hash (no primary has ever run) reports missing metadata.
    pub async fn read_snapshot(&self) -> Result<StoredSnapshot> {
        snapshot(&self.raw().await?)
    }

    /// Called once per Coordinator startup, never on a Redis reconnect. A new epoch
    /// rejects old Coordinator writes; this is fencing, not leader election or HA.
    pub async fn begin(&self, shards: usize) -> Result<Session> {
        self.begin_inner(shards, None).await
    }

    /// Take an epoch only while this holder owns the unbound lease. Discovery
    /// published through the returned session must match the bound lease.
    pub async fn begin_leased(
        &self,
        shards: usize,
        namespace: &str,
        holder: &str,
    ) -> Result<Session> {
        let (_, control) = adx_discovery::keys(namespace)?;
        if control != self.key || holder.is_empty() {
            return Err(Error::Invalid("invalid Coordinator lease identity".into()));
        }
        let key = adx_discovery::lease_key(namespace)?;
        self.begin_inner(shards, Some((&key, holder))).await
    }

    async fn begin_inner(&self, shards: usize, lease: Option<(&str, &str)>) -> Result<Session> {
        if shards == 0 {
            return Err(Error::Invalid("shard count must be positive".into()));
        }
        for _ in 0..ATTEMPTS {
            let read_started = std::time::Instant::now();
            let raw = self.raw().await?;
            let first_read_us = read_started.elapsed().as_micros() as u64;
            let validation_started = std::time::Instant::now();
            let old = raw.get(HEADER).map(String::as_str).unwrap_or("");
            let mut retired = Vec::new();
            let mut h = if raw.is_empty() {
                Header {
                    observability: BusinessCounters {
                        started_at_unix_millis: adx_core::observation::now_millis()?,
                        ..Default::default()
                    },
                    schema: 1,
                    shards,
                    epoch: 1,
                    generation: 0,
                    revision: 0,
                    next_node_shard: 0,
                }
            } else {
                let mut h: Header = decode(old)?;
                h.validate()?;
                if h.shards != shards {
                    return Err(Error::Conflict);
                }
                let mut normalized = raw.clone();
                for (field, value) in raw.iter().filter(|(key, _)| key.starts_with("capsule:")) {
                    let id = field.trim_start_matches("capsule:");
                    legacy_deleted_capsule(id, value)?;
                    let new_field = format!("environment:{id}");
                    if normalized.contains_key(&new_field) {
                        return Err(Error::Unavailable(
                            "conflicting legacy control identity".into(),
                        ));
                    }
                    normalized.remove(field);
                    retired.push(field.clone());
                }
                for (field, value) in raw
                    .iter()
                    .filter(|(key, _)| key.starts_with("environment:"))
                {
                    let record: StoredEnvironment = decode(value)?;
                    if record.result.as_ref().is_some_and(|result| {
                        result.state == EnvironmentState::Deleted && !result.resources_held
                    }) {
                        normalized.remove(field);
                        retired.push(field.clone());
                    }
                }
                let saved = snapshot_until(&normalized, || false, Some(&mut Vec::new()))
                    .map_err(|_| Error::Unavailable("control snapshot incompatible".into()))?;
                h.epoch = h.epoch.checked_add(1).ok_or(Error::Conflict)?.max(
                    (saved.generation >> 32)
                        .checked_add(1)
                        .ok_or(Error::Conflict)?,
                );
                h
            };
            h.epoch.checked_mul(1_u64 << 32).ok_or(Error::Conflict)?;
            h.advance()?;
            let validation_us = validation_started.elapsed().as_micros() as u64;
            if self.advance_epoch(old, &h, &retired, lease).await? {
                self.connection
                    .active_epoch
                    .store(h.epoch, Ordering::Release);
                self.connection
                    .live_nodes
                    .write()
                    .expect("node overlay lock poisoned")
                    .clear();
                let session = Session {
                    store: self.clone(),
                    lease: lease.map(|(key, holder)| Arc::new((key.to_owned(), holder.to_owned()))),
                    epoch: h.epoch,
                    create_receipts: Arc::new(create_receipts::ReceiptHints::new(
                        self.connection.transport_generation.load(Ordering::Acquire),
                        raw.is_empty(),
                    )),
                    upgrade_index: Default::default(),
                    releases: Default::default(),
                    inspection: Arc::new(inspection::InspectionCache::new(
                        self.connection.transport_generation.clone(),
                    )),
                    generations: Arc::new(AtomicU64::new(
                        h.epoch.checked_mul(1_u64 << 32).ok_or(Error::Conflict)?,
                    )),
                    legacy_checkpoint_proofs: Default::default(),
                    local_resume_retry_backoff_seconds: Arc::new(AtomicU64::new(
                        resume::DEFAULT_LOCAL_RESUME_RETRY_BACKOFF_SECONDS,
                    )),
                    emergency_headroom_bps: Arc::new(AtomicU32::new(0)),
                };
                // Object CAS does not advance the shared header. An old writer
                // can therefore commit after the pre-fence scan but before the
                // epoch change. Read once after fencing; no new Session is yet
                // exposed and all old-epoch Redis writes are now rejected.
                let read_started = std::time::Instant::now();
                let active = self.raw().await?;
                let authoritative_read_us =
                    first_read_us + read_started.elapsed().as_micros() as u64;
                let indexes_started = std::time::Instant::now();
                session.header(&active.get(HEADER).cloned())?;
                session.rebuild_node_members(&active).await?;
                session.seed_causal_epoch_tail(&active).await?;
                // Only the fenced read is authoritative. Keep each resource hold until
                // its owner confirms cleanup, and never publish an unauthenticated route.
                let mut legacy = Vec::new();
                let saved = snapshot_until(&active, || false, Some(&mut legacy))?;
                for id in &legacy {
                    let key = format!("environment:{id}");
                    let next = encode(&saved.environments[id])?;
                    if !self
                        .object_cas(&active[HEADER], &h, Some((&key, Some(&active[&key]), next)))
                        .await?
                    {
                        return Err(Error::Conflict);
                    }
                }
                if !legacy.is_empty() {
                    adx_observability::warn!(
                        count = legacy.len(),
                        "Failed legacy executions without control token hashes"
                    );
                }
                session.rebuild_maintenance_owners(&saved.nodes).await?;
                session.rebuild_maintenance_indexes().await?;
                self.seed_publication(
                    h.epoch,
                    saved,
                    active.get(HEADER).cloned(),
                    session.releases.clone(),
                );
                session.compact_retired_counters(&active).await?;
                if !raw.is_empty() && session.seed_create_receipts().await.is_err() {
                    // Request inspection remains authoritative when this optional
                    // membership inventory cannot be established at startup.
                    session.create_receipts.invalidate();
                    adx_observability::debug!(
                        event = "create_receipt_inventory_unavailable",
                        "Central creates retain authoritative request inspection"
                    );
                }
                adx_observability::info!(
                    authoritative_read_us,
                    validation_us,
                    indexes_us = indexes_started.elapsed().as_micros() as u64,
                    "Coordinator begin authoritative recovery complete"
                );
                return Ok(session);
            }
        }
        Err(Error::Unavailable(
            "concurrent control writes; retry request".into(),
        ))
    }
}

fn legacy_deleted_capsule(id: &str, encoded: &str) -> Result<StoredEnvironment> {
    let mut value: serde_json::Value = decode(encoded)?;
    let result = value
        .get("result")
        .ok_or_else(|| Error::Unavailable("unsupported legacy control record".into()))?;
    if result.get("state").and_then(serde_json::Value::as_str) != Some("Deleted")
        || result
            .get("resources_held")
            .and_then(serde_json::Value::as_bool)
            != Some(false)
        || result
            .get("restart_pending")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
        || result.get("checkpoint").is_some_and(|v| !v.is_null())
        || value.get("recovery").is_some_and(|v| !v.is_null())
    {
        return Err(Error::Unavailable(
            "legacy control record requires explicit recovery".into(),
        ));
    }
    fn rename_spec(value: &mut serde_json::Value) -> Result<()> {
        let fields = value
            .as_object_mut()
            .ok_or_else(|| Error::Unavailable("corrupt legacy control record".into()))?;
        if fields.contains_key("runtime_profile") {
            return Err(Error::Unavailable(
                "ambiguous legacy runtime profile".into(),
            ));
        }
        if let Some(profile) = fields.remove("environment") {
            fields.insert("runtime_profile".into(), profile);
        }
        Ok(())
    }
    fn rename_assignment(value: &mut serde_json::Value) -> Result<()> {
        let fields = value
            .as_object_mut()
            .ok_or_else(|| Error::Unavailable("corrupt legacy assignment".into()))?;
        if fields.contains_key("environment_id") {
            return Err(Error::Unavailable("ambiguous legacy assignment".into()));
        }
        let old_id = fields
            .remove("capsule_id")
            .ok_or_else(|| Error::Unavailable("corrupt legacy assignment".into()))?;
        fields.insert("environment_id".into(), old_id);
        Ok(())
    }
    rename_spec(&mut value["spec"])?;
    rename_assignment(&mut value["assignment"])?;
    rename_spec(&mut value["result"]["spec"])?;
    rename_assignment(&mut value["result"]["assignment"])?;
    let record: StoredEnvironment = serde_json::from_value(value)
        .map_err(|_| Error::Unavailable("corrupt legacy control record".into()))?;
    record
        .validate()
        .map_err(|_| Error::Unavailable("corrupt legacy control record".into()))?;
    if record.spec.id != id {
        return Err(Error::Unavailable(
            "legacy control identity mismatch".into(),
        ));
    }
    Ok(record)
}
fn snapshot(raw: &BTreeMap<String, String>) -> Result<StoredSnapshot> {
    snapshot_until(raw, || false, None)
}

fn snapshot_until(
    raw: &BTreeMap<String, String>,
    cancelled: impl Fn() -> bool,
    mut legacy: Option<&mut Vec<String>>,
) -> Result<StoredSnapshot> {
    let h: Header = decode(
        raw.get(HEADER)
            .ok_or_else(|| Error::Unavailable("control metadata missing".into()))?,
    )?;
    h.validate()?;
    let mut out = StoredSnapshot {
        shard_count: h.shards,
        generation: h.generation,
        revision: h.revision,
        nodes: BTreeMap::new(),
        environments: BTreeMap::new(),
        tombstones: BTreeMap::new(),
    };
    for (key, value) in raw {
        if cancelled() {
            return Err(Error::Unavailable("standby validation cancelled".into()));
        }
        if let Some(id) = key.strip_prefix("node:") {
            out.nodes.insert(id.into(), decode(value)?);
        } else if let Some(id) = key.strip_prefix("environment:") {
            let mut stored: StoredEnvironment = decode(value)?;
            if let Some(ids) = legacy.as_deref_mut() {
                if stored.fail_legacy_running()? {
                    ids.push(id.to_owned());
                }
            }
            out.environments.insert(id.into(), stored);
        } else if key == UPGRADE {
            decode::<UpgradeTask>(value)?.validate()?;
        } else if let Some(id) = key.strip_prefix(elasticity::TOMBSTONE_PREFIX) {
            let tombstone: crate::elasticity::NodeTombstone = decode(value)?;
            tombstone.validate()?;
            out.tombstones.insert(id.into(), tombstone);
        } else if key.starts_with(elasticity::DRAIN_PREFIX) {
            decode::<crate::elasticity::DrainLease>(value)?.validate()?;
        } else if key.starts_with(elasticity::MIGRATION_PREFIX) {
            let mig: crate::elasticity::MigrationRecord = decode(value)?;
            mig.validate()?;
            out.generation = out.generation.max(mig.grant.target_generation);
        } else if key.starts_with(elasticity::GAP_HINT_PREFIX) {
            decode::<crate::elasticity::GapHint>(value)?.validate()?;
        } else if key.starts_with(elasticity::PARK_RESERVATION_PREFIX) {
            decode::<crate::elasticity::ParkReservationRecord>(value)?.validate()?;
        } else if key.starts_with(elasticity::RETIRE_OUTCOME_PREFIX) {
            decode::<crate::elasticity::RetireOrCancelOutcome>(value)?.validate()?;
        } else if key.starts_with(elasticity::PRESSURE_ALERT_PREFIX) {
            decode::<crate::elasticity::NodePressureAlert>(value)?.validate()?;
        } else if key.starts_with(elasticity::EXECUTION_PREFIX) {
            decode::<crate::elasticity::MigrationExecutionRecord>(value)?.validate()?;
        } else if key == elasticity::ORCH_LEASE_FIELD {
            decode::<crate::elasticity::OrchestratorLeaseRecord>(value)?.validate()?;
        } else if key.starts_with(elasticity::CAUSAL_EVENT_PREFIX) {
            decode::<crate::elasticity::CausalAuditEvent>(value)?;
        } else if key.starts_with(elasticity::OCCUPANCY_SEQ_PREFIX)
            || key.starts_with(elasticity::MEMORY_SEQ_PREFIX)
            || key.starts_with(elasticity::NODE_FENCE_PREFIX)
            || key.starts_with(elasticity::DEBT_SEQ_PREFIX)
            || key.starts_with(elasticity::POOL_QUEUE_SEQ_PREFIX)
            || key.starts_with(elasticity::PRESSURE_SEQ_PREFIX)
            || key.starts_with(membership::NODE_MEM_PREFIX)
            || key == elasticity::PERMIT_COUNTER_FIELD
            || key == elasticity::CAUSAL_SEQ_FIELD
            || key == elasticity::CAUSAL_PREV_EPOCH_TAIL_FIELD
            || key == membership::META_SCHEMA_VERSION_FIELD
        {
            value
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt elasticity sequence field".into()))?;
        } else if key != HEADER
            && key != "epoch"
            && key != "claim-fence"
            && key != UPGRADE_VERSION
            && !key.starts_with("node-session:")
            && !key.starts_with("node-ownership:")
            && !key.starts_with("retired-node:")
            && !key.starts_with("node-departed:")
            && !key.starts_with(membership::ENV_ACTIVE_MIG_PREFIX)
        {
            return Err(Error::Unavailable("unknown control metadata field".into()));
        }
    }
    out.generation = out
        .environments
        .values()
        .map(|e| e.assignment.generation)
        .max()
        .unwrap_or(0)
        .max(h.generation);
    out.validate_until(cancelled)?;
    Ok(out)
}
#[derive(Clone)]
pub struct Session {
    store: RedisStore,
    lease: Option<Arc<(String, String)>>,
    epoch: u64,
    create_receipts: Arc<create_receipts::ReceiptHints>,
    inspection: Arc<inspection::InspectionCache>,
    releases: maintenance::Releases,
    upgrade_index: Arc<Mutex<Option<Arc<upgrade::UpgradeCache>>>>,
    generations: Arc<AtomicU64>,
    legacy_checkpoint_proofs: LegacyCheckpointProofs,
    local_resume_retry_backoff_seconds: Arc<AtomicU64>,
    emergency_headroom_bps: Arc<AtomicU32>,
}
impl Session {
    fn lease_args(&self) -> (&str, &str) {
        self.lease
            .as_deref()
            .map_or((&self.store.key, ""), |(key, holder)| (key, holder))
    }

    pub fn with_local_resume_retry_backoff_seconds(self, seconds: u64) -> Self {
        self.local_resume_retry_backoff_seconds
            .store(seconds, Ordering::Release);
        self
    }

    pub fn set_local_resume_retry_backoff_seconds(&self, seconds: u64) {
        self.local_resume_retry_backoff_seconds
            .store(seconds, Ordering::Release);
    }

    pub fn local_resume_retry_backoff_seconds(&self) -> u64 {
        self.local_resume_retry_backoff_seconds
            .load(Ordering::Acquire)
    }

    pub fn with_emergency_headroom_bps(self, bps: u32) -> Self {
        self.emergency_headroom_bps.store(
            bps.min(adx_core::MAX_EMERGENCY_HEADROOM_BPS),
            Ordering::Release,
        );
        self
    }

    pub fn set_emergency_headroom_bps(&self, bps: u32) {
        self.emergency_headroom_bps.store(
            bps.min(adx_core::MAX_EMERGENCY_HEADROOM_BPS),
            Ordering::Release,
        );
    }

    pub fn emergency_headroom_bps(&self) -> u32 {
        self.emergency_headroom_bps.load(Ordering::Acquire)
    }
    pub(crate) fn committed_changes(&self) -> broadcast::Receiver<ControlChange> {
        self.store.connection.committed_changes.subscribe()
    }

    pub async fn revision(&self) -> Result<u64> {
        let [header_value] = self.store.fields([HEADER.into()]).await?;
        self.header(&header_value)?;
        Ok(self
            .store
            .connection
            .publication_sequence
            .load(Ordering::Acquire))
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub async fn advertise(&self, namespace: &str, address: &str, ttl: Duration) -> Result<()> {
        let (key, control) = adx_discovery::keys(namespace)?;
        if control != self.store.key || ttl.as_millis() == 0 || ttl.as_millis() > u64::MAX as u128 {
            return Err(Error::Invalid("invalid discovery publication".into()));
        }
        let record = adx_discovery::CoordinatorEndpoint {
            schema: 1,
            epoch: self.epoch,
            address: address.into(),
        };
        record.validate()?;
        for _ in 0..ATTEMPTS {
            let [header_value] = self.store.fields([HEADER.into()]).await?;
            self.header(&header_value)?;
            let expected_header = header_value.as_deref().ok_or(Error::Conflict)?;
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(format!("{LEASE_LUA}{CHECK_LEASE}{ADVERTISE}"))
                .arg(3)
                .arg(&self.store.key)
                .arg(&key)
                .arg(adx_discovery::lease_key(namespace)?)
                .arg(expected_header)
                .arg(encode(&record)?)
                .arg(ttl.as_millis() as u64)
                .arg(self.lease_args().1)
                .arg(self.epoch);
            let accepted: u64 = self.store.query(cmd).await?;
            if accepted == 2 {
                return Err(Error::Conflict);
            }
            if accepted == 1 {
                return Ok(());
            }
        }
        Err(Error::Unavailable(
            "discovery publication contention".into(),
        ))
    }

    pub async fn bootstrap_credential(
        &self,
        key: &str,
        credential: &crate::auth::Credential,
    ) -> Result<()> {
        credential.validate()?;
        let digest = crate::auth::digest(key)?;
        let [header_value] = self.store.fields([HEADER.into()]).await?;
        self.header(&header_value)?;
        let expected_header = header_value.as_deref().ok_or(Error::Conflict)?;
        let encoded = serde_json::to_string(credential)
            .map_err(|_| Error::Invalid("credential encoding failed".into()))?;
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
            if redis.call('HGET', KEYS[1], 'header') ~= ARGV[1] then return 0 end
            if redis.call('HEXISTS', KEYS[3], ARGV[2]) == 1 then return 1 end
            local old=redis.call('HGET', KEYS[2], ARGV[2])
            if old and old ~= ARGV[3] then return 0 end
            redis.call('HSET', KEYS[2], ARGV[2], ARGV[3])
            return 1
        "#,
            )
            .arg(3)
            .arg(&self.store.key)
            .arg(format!("{}:credentials", self.store.key))
            .arg(format!("{}:revoked-credentials", self.store.key))
            .arg(expected_header)
            .arg(digest)
            .arg(encoded);
        let accepted: u64 = self.store.query(command).await?;
        if accepted != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub async fn credential(&self, digest: &str) -> Result<crate::auth::Credential> {
        let [header_value] = self.store.fields([HEADER.into()]).await?;
        self.header(&header_value)?;
        let mut command = redis::cmd("HGET");
        command
            .arg(format!("{}:credentials", self.store.key))
            .arg(digest);
        let value: Option<String> = self.store.query(command).await?;
        let value: crate::auth::Credential = decode(value.as_deref().ok_or(Error::NotFound)?)?;
        value.validate()?;
        Ok(value)
    }

    pub async fn get(&self, id: &str) -> Result<StoredEnvironment> {
        let [header_value, environment_value] = self
            .store
            .fields([HEADER.into(), format!("environment:{id}")])
            .await?;
        self.header(&header_value)?;
        let record: StoredEnvironment =
            decode(environment_value.as_deref().ok_or(Error::NotFound)?)?;
        record.validate()?;
        Ok(record)
    }

    pub(crate) async fn get_node(&self, id: &str) -> Result<StoredNode> {
        if let Some(node) = self.observed_node(id) {
            node.node.validate()?;
            return Ok(node);
        }
        let [header, node] = self
            .store
            .fields([HEADER.into(), format!("node:{id}")])
            .await?;
        self.header(&header)?;
        let node: StoredNode = decode(node.as_deref().ok_or(Error::NotFound)?)?;
        node.node.validate()?;
        Ok(node)
    }
    pub(crate) fn observed_node(&self, id: &str) -> Option<StoredNode> {
        self.store
            .connection
            .live_nodes
            .read()
            .expect("node overlay lock poisoned")
            .get(id)
            .cloned()
    }
    fn header(&self, value: &Option<String>) -> Result<Header> {
        let header: Header = decode(value.as_deref().ok_or(Error::Conflict)?)?;
        header.validate()?;
        if header.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        Ok(header)
    }
    pub async fn snapshot(&self) -> Result<StoredSnapshot> {
        self.snapshot_with_transport().await.map(|(saved, _)| saved)
    }
    pub(crate) async fn snapshot_with_transport(&self) -> Result<(StoredSnapshot, u64)> {
        // Never label an older snapshot with a later event sequence: consumers
        // would otherwise skip the event needed to repair that snapshot.
        for _ in 0..ATTEMPTS {
            let transport = self.transport_generation();
            let before = self
                .store
                .connection
                .publication_sequence
                .load(Ordering::Acquire);
            let raw = self.store.raw().await?;
            self.header(&raw.get(HEADER).cloned())?;
            let mut saved = snapshot(&raw)?;
            saved.revision = before;
            saved.generation = saved
                .generation
                .max(self.generations.load(Ordering::Acquire));
            for (id, node) in self
                .store
                .connection
                .live_nodes
                .read()
                .expect("node overlay lock poisoned")
                .iter()
            {
                saved.nodes.insert(id.clone(), node.clone());
            }
            if before
                == self
                    .store
                    .connection
                    .publication_sequence
                    .load(Ordering::Acquire)
                && transport == self.transport_generation()
            {
                return Ok((saved, transport));
            }
        }
        Err(Error::Unavailable(
            "publication snapshot changed; retry".into(),
        ))
    }
    pub(crate) fn observe_node(&self, mut node: StoredNode) {
        // The Coordinator validates heartbeat sessions before this call. The
        // catalog lock also fences a delayed memory-only observation against a
        // concurrent persisted registration, retirement or operator override.
        let mut catalog = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        if catalog.epoch != self.epoch
            || self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch
        {
            return;
        }
        let id = node.node.id.clone();
        if catalog.node_is_dirty(&id) {
            return;
        }
        let Some(current) = catalog.nodes.get(&id) else {
            return;
        };
        if current.session.as_ref().map(|s| &s.id) != node.session.as_ref().map(|s| &s.id)
            || current
                .session
                .as_ref()
                .zip(node.session.as_ref())
                .is_some_and(|(old, new)| old.sequence > new.sequence)
            || current.retirement.as_ref().is_some_and(|r| r.unregistered)
        {
            return;
        }
        node.upgrade_pause = current.upgrade_pause.clone();
        node.process_maintenance = current.process_maintenance.clone();
        node.scheduling_paused = current.scheduling_paused;
        node.memory_pressure_blocked = current.memory_pressure_blocked;
        node.emergency_headroom_bps = current.emergency_headroom_bps;
        node.node.available &= !node.scheduling_paused
            && node.process_maintenance.is_none()
            && !node.memory_pressure_blocked;
        if **current == node {
            return;
        }
        let value = PublicationValue::Node(id.clone(), Some(Arc::new(node.clone())));
        catalog.nodes.insert(id.clone(), Arc::new(node.clone()));
        self.store
            .connection
            .live_nodes
            .write()
            .expect("node overlay invariant")
            .insert(id, node);
        self.store
            .send_publication(&mut catalog, vec![value], false, vec![]);
    }
    pub(crate) fn next_generation(&self) -> Result<u64> {
        let base = self.epoch.checked_mul(1_u64 << 32).ok_or(Error::Conflict)?;
        self.generations
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
                value
                    .checked_add(1)
                    .filter(|next| *next - base < (1_u64 << 32))
            })
            .map(|value| value + 1)
            .map_err(|_| Error::Unavailable("execution identity space exhausted".into()))
    }
    /// Node identity keeps its assigned ShardScheduler. Only first registration scans
    /// ShardScheduler counts; capacity refreshes read/write a single node field.
    pub async fn register(
        &self,
        node: Node,
        address: String,
        proxy_address: String,
    ) -> Result<StoredNode> {
        self.register_session(node, address, proxy_address, None)
            .await
    }
    /// Re-enable successful publication after a live process completes
    /// recovery: persist the routable session transition — with the current
    /// report — to Redis, so a later primary change reads the session back
    /// routable and the node continues serving without a full
    /// reconciliation. Ordinary heartbeats never enter this transition or
    /// touch Redis.
    async fn restore_node_publication(&self, node: &Node, current: &NodeSession) -> Result<()> {
        let id = node.id.clone();
        let field = format!("node:{id}");
        let token = format!("node-session:{id}");
        for _ in 0..ATTEMPTS {
            let [header, raw, active] = self
                .store
                .fields([HEADER.into(), field.clone(), token.clone()])
                .await?;
            self.header(&header)?;
            let raw = raw.ok_or(Error::NotFound)?;
            let mut registered: StoredNode = decode(&raw)?;
            if registered
                .session
                .as_ref()
                .is_none_or(|stored| stored.id != current.id)
            {
                return Err(Error::Conflict);
            }
            if active.as_deref() == Some(current.id.as_str())
                && registered.last_incident_id.is_none()
                && registered.retirement.is_none()
                && registered.session.as_ref() == Some(current)
            {
                return Ok(());
            }
            if active.as_deref().is_some_and(|s| s != current.id) {
                return Err(Error::Conflict);
            }
            registered.session = Some(current.clone());
            registered.node = node.clone();
            registered.node.available &=
                !registered.scheduling_paused && registered.process_maintenance.is_none();
            registered.last_incident_id = None;
            registered.retirement = None;
            let mut command = redis::cmd("EVAL");
            command
                .arg(
                    r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 0 end
                if (redis.call('HGET',KEYS[1],ARGV[4]) or '') ~= ARGV[7] then return 0 end
                redis.call('HSET',KEYS[1],ARGV[2],ARGV[6],ARGV[4],ARGV[5]); return 1
            "#,
                )
                .arg(1)
                .arg(&self.store.key)
                .arg(self.epoch.to_string())
                .arg(&field)
                .arg(raw)
                .arg(&token)
                .arg(&current.id)
                .arg(encode(&registered)?)
                .arg(active.as_deref().unwrap_or(""));
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(
                    id.clone(),
                    Some(Arc::new(registered)),
                )],
            );
            if applied {
                return Ok(());
            }
        }
        Err(Error::Unavailable(
            "node recovery registration changed; retry request".into(),
        ))
    }

    pub async fn register_session(
        &self,
        node: Node,
        address: String,
        proxy_address: String,
        session: Option<NodeSession>,
    ) -> Result<StoredNode> {
        self.register_session_with_scopes(node, address, proxy_address, session, BTreeSet::new())
            .await
    }

    pub async fn register_session_with_scopes(
        &self,
        mut node: Node,
        address: String,
        proxy_address: String,
        session: Option<NodeSession>,
        checkpoint_scopes: BTreeSet<String>,
    ) -> Result<StoredNode> {
        node.validate()?;
        if address.trim().is_empty() || proxy_address.trim().is_empty() {
            return Err(Error::Invalid("node addresses required".into()));
        }
        let cached = self
            .store
            .connection
            .live_nodes
            .read()
            .expect("node overlay lock poisoned")
            .get(&node.id)
            .cloned();
        if let Some(previous) = cached {
            if previous.retirement.as_ref().is_some_and(|r| r.unregistered)
                && previous.session.as_ref().map(|s| &s.id) == session.as_ref().map(|s| &s.id)
            {
                return Err(Error::Conflict);
            }
            // A returning upgrade worker must see a persisted retirement fence.
            if self.store.connection.active_epoch.load(Ordering::Acquire) == self.epoch
                && (previous.retirement.is_none() || previous.upgrade_pause.is_none())
                && previous.address == address
                && previous.proxy_address == proxy_address
                && previous.session.as_ref().map(|s| &s.id) == session.as_ref().map(|s| &s.id)
            {
                preserve_registered_host_uuid(
                    &mut node,
                    previous.node.labels.get(NODE_HOST_UUID_LABEL),
                );
                node.available &= !previous.scheduling_paused
                    && previous.process_maintenance.is_none()
                    && !previous.memory_pressure_blocked;
                if let Some(current) = session.as_ref().filter(|current| {
                    current.routable && previous.session.as_ref().is_some_and(|old| !old.routable)
                }) {
                    self.restore_node_publication(&node, current).await?;
                }
                let checkpoint_gc_fenced =
                    previous.checkpoint_gc_fenced && !session.as_ref().is_some_and(|s| s.routable);
                let record = StoredNode {
                    process_maintenance: previous.process_maintenance.clone(),
                    retirement: if session.as_ref().is_some_and(|s| s.routable) {
                        None
                    } else {
                        previous.retirement.clone()
                    },
                    last_incident_id: if session.as_ref().is_some_and(|s| s.routable) {
                        None
                    } else {
                        previous.last_incident_id.clone()
                    },
                    node,
                    address,
                    proxy_address,
                    session,
                    shard_id: previous.shard_id,
                    scheduling_paused: previous.scheduling_paused,
                    checkpoint_scopes: checkpoint_scopes.clone(),
                    checkpoint_gc_fenced,
                    upgrade_pause: previous.upgrade_pause.clone(),
                    emergency_headroom_bps: previous.emergency_headroom_bps,
                    memory_pressure_blocked: previous.memory_pressure_blocked,
                };
                self.observe_node(record.clone());
                return Ok(record);
            }
        }
        let field = format!("node:{}", node.id);
        for _ in 0..ATTEMPTS {
            let retired_field = format!("retired-node:{}", node.id);
            let tombstone_key = elasticity::tombstone_field(&node.id);
            let departed_field = node_retirement::departure_field(
                &node.id,
                session.as_ref().map_or("", |s| s.id.as_str()),
            );
            let [header_value, node_value, retired_value, departed, upgrade_value, tombstone_value] =
                self.store
                    .fields([
                        HEADER.into(),
                        field.clone(),
                        retired_field.clone(),
                        departed_field,
                        UPGRADE.into(),
                        tombstone_key,
                    ])
                    .await?;
            if departed.is_some() || tombstone_value.is_some() {
                return Err(Error::Conflict);
            }
            let header = self.header(&header_value)?;
            let upgrade = upgrade_value
                .as_deref()
                .map(decode::<UpgradeTask>)
                .transpose()?;
            if upgrade
                .as_ref()
                .is_some_and(|task| task.fences_retired_registration(&node.id))
            {
                return Err(Error::Conflict);
            }
            if node_value.is_none() {
                if let Some(raw) = retired_value.as_deref() {
                    let record = self
                        .register_retired_node(
                            &node,
                            &address,
                            &proxy_address,
                            session.as_ref(),
                            &checkpoint_scopes,
                            raw,
                        )
                        .await?;
                    if let Some(record) = record {
                        return Ok(record);
                    }
                    continue;
                }
            }
            let previous = node_value
                .as_deref()
                .map(decode::<StoredNode>)
                .transpose()?;
            let mut node = node.clone();
            if let Some(previous) = &previous {
                if previous.retirement.as_ref().is_some_and(|r| r.unregistered)
                    && previous.session.as_ref().map(|s| &s.id) == session.as_ref().map(|s| &s.id)
                {
                    return Err(Error::Conflict);
                }
                if previous.session.as_ref().map(|s| &s.id) == session.as_ref().map(|s| &s.id) {
                    preserve_registered_host_uuid(
                        &mut node,
                        previous.node.labels.get(NODE_HOST_UUID_LABEL),
                    );
                }
                if previous.address == address
                    && previous.proxy_address == proxy_address
                    && previous.session.as_ref().map(|s| &s.id) == session.as_ref().map(|s| &s.id)
                {
                    node.available &= !previous.scheduling_paused
                        && previous.process_maintenance.is_none()
                        && !previous.memory_pressure_blocked;
                    if let Some(current) = session.as_ref().filter(|current| {
                        current.routable
                            && previous.session.as_ref().is_some_and(|old| !old.routable)
                    }) {
                        self.restore_node_publication(&node, current).await?;
                    }
                    let checkpoint_gc_fenced = previous.checkpoint_gc_fenced
                        && !session.as_ref().is_some_and(|s| s.routable);
                    let record = StoredNode {
                        process_maintenance: previous.process_maintenance.clone(),
                        retirement: if session.as_ref().is_some_and(|s| s.routable) {
                            None
                        } else {
                            previous.retirement.clone()
                        },
                        last_incident_id: if session.as_ref().is_some_and(|s| s.routable) {
                            None
                        } else {
                            previous.last_incident_id.clone()
                        },
                        node,
                        address,
                        proxy_address,
                        session,
                        shard_id: previous.shard_id,
                        scheduling_paused: previous.scheduling_paused,
                        checkpoint_scopes: checkpoint_scopes.clone(),
                        checkpoint_gc_fenced,
                        upgrade_pause: previous.upgrade_pause.clone(),
                        emergency_headroom_bps: previous.emergency_headroom_bps,
                        memory_pressure_blocked: previous.memory_pressure_blocked,
                    };
                    self.observe_node(record.clone());
                    return Ok(record);
                }
            }
            let host_replaced = previous.as_ref().is_some_and(|old| {
                replacement_host(
                    old.node.labels.get(NODE_HOST_UUID_LABEL),
                    old.session.as_ref(),
                    &node,
                    session.as_ref(),
                )
            });
            let (shard, scheduling_paused, checkpoint_gc_fenced) = if let Some(previous) = &previous
            {
                (
                    previous.shard_id,
                    previous.scheduling_paused && !host_replaced,
                    previous.checkpoint_gc_fenced && !session.as_ref().is_some_and(|s| s.routable),
                )
            } else {
                let current = self.snapshot().await?;
                let mut counts = vec![0usize; header.shards];
                for node in current.nodes.values() {
                    counts[node.shard_id] += 1;
                }
                let shard = (0..header.shards)
                    .map(|offset| (header.next_node_shard + offset) % header.shards)
                    .min_by_key(|shard| counts[*shard])
                    .expect("nonempty shards");
                (shard, false, false)
            };
            let mut upgrade_pause = previous.as_ref().and_then(|old| old.upgrade_pause.clone());
            if let Some(task) = upgrade
                .as_ref()
                .filter(|task| task.isolates_registration(&node.id))
            {
                if upgrade_pause
                    .as_ref()
                    .is_some_and(|owner| owner.task_id != task.task_id || owner.epoch != task.epoch)
                {
                    return Err(Error::Conflict);
                }
                if previous.as_ref().is_none_or(|old| {
                    old.session.as_ref().map(|s| &s.id) != session.as_ref().map(|s| &s.id)
                }) {
                    let original_paused = previous
                        .as_ref()
                        .map(|old| original_pause(old, &task.task_id, task.epoch))
                        .transpose()?
                        .unwrap_or(false);
                    upgrade_pause = Some(UpgradePause {
                        task_id: task.task_id.clone(),
                        epoch: task.epoch,
                        original_paused,
                    });
                }
            }
            if let Some(owner) = &mut upgrade_pause {
                owner.original_paused &= !host_replaced;
            }
            let scheduling_paused = scheduling_paused || upgrade_pause.is_some();
            if scheduling_paused
                || previous
                    .as_ref()
                    .is_some_and(|n| n.process_maintenance.is_some())
            {
                node.available = false;
            }
            let record = StoredNode {
                process_maintenance: previous
                    .as_ref()
                    .and_then(|n| n.process_maintenance.clone()),
                retirement: previous
                    .as_ref()
                    .filter(|n| {
                        n.session.as_ref().map(|s| &s.id) == session.as_ref().map(|s| &s.id)
                    })
                    .and_then(|n| n.retirement.clone()),
                // Reconciliation heartbeats keep the active outage. A confirmed
                // routable registration closes it, even within the same process.
                last_incident_id: if session.as_ref().is_some_and(|s| s.routable) {
                    None
                } else {
                    previous
                        .as_ref()
                        .and_then(|node| node.last_incident_id.clone())
                },
                node: node.clone(),
                shard_id: shard,
                address: address.clone(),
                proxy_address: proxy_address.clone(),
                session: session.clone(),
                scheduling_paused,
                checkpoint_scopes: checkpoint_scopes.clone(),
                checkpoint_gc_fenced,
                upgrade_pause,
                emergency_headroom_bps: previous
                    .as_ref()
                    .and_then(|old| old.emergency_headroom_bps),
                memory_pressure_blocked: previous
                    .as_ref()
                    .is_some_and(|old| old.memory_pressure_blocked && !host_replaced),
            };
            let encoded = encode(&record)?;
            if node_value.as_ref() == Some(&encoded) {
                self.observe_node(record.clone());
                return Ok(record);
            }
            let mut fields = vec![(field.clone(), encoded.clone())];
            let catalog = if let Some((previous, next)) = previous
                .as_ref()
                .and_then(|node| node.session.as_ref())
                .zip(record.session.as_ref())
                .filter(|(previous, next)| previous.id != next.id)
            {
                let raw = self.store.raw().await?;
                if raw.get(HEADER) != header_value.as_ref()
                    || raw.get(&field) != node_value.as_ref()
                {
                    continue;
                }
                let environments: Vec<_> = snapshot(&raw)?
                    .environments
                    .into_values()
                    .filter(|environment| {
                        environment.assignment.node_id == record.node.id
                            && !environment.invalidated
                            && volumes::has_volumes(&environment.spec)
                    })
                    .collect();
                let mut catalog = self
                    .volume_slice(environments.iter().map(|environment| &environment.spec), [])
                    .await?;
                if raw.get(HEADER) != Some(&catalog.header_value) {
                    continue;
                }
                catalog.control = raw;
                for mut environment in environments {
                    catalog.rebind_execution_session(&mut environment, &previous.id, &next.id)?;
                    fields.push((
                        format!("environment:{}", environment.spec.id),
                        encode(&environment)?,
                    ));
                }
                Some(catalog)
            } else {
                None
            };
            let expected = header_value.as_deref().ok_or(Error::Conflict)?;
            let applied = match catalog {
                Some(catalog) => {
                    Box::pin(self.control_volume_cas_checked(
                        (expected, &catalog.advanced_header()?),
                        &fields,
                        &catalog,
                        None,
                        &[(UPGRADE.into(), upgrade_value.clone())],
                    ))
                    .await?
                }
                None => {
                    Box::pin(self.store.object_cas_checked(
                        &header,
                        Some((&field, node_value.as_deref(), encoded)),
                        None,
                        &[
                            (UPGRADE.into(), upgrade_value.clone()),
                            (HEADER.into(), header_value.clone()),
                        ],
                    ))
                    .await?
                }
            };
            if applied {
                if let Some(previous) = &previous {
                    log_retained_scheduling_pause(
                        &record,
                        previous.node.labels.get(NODE_HOST_UUID_LABEL),
                        previous.session.as_ref(),
                    );
                }
                return Ok(record);
            }
        }
        Err(Error::Unavailable(
            "concurrent node registration; retry request".into(),
        ))
    }

    /// Persist an operator admission override without changing node ownership or session.
    pub async fn set_node_scheduling(
        &self,
        id: &str,
        paused: bool,
        available: bool,
    ) -> Result<StoredNode> {
        self.update_node_scheduling(id, paused, available, None)
            .await
    }

    /// Read administrator intent before task isolation, fenced by task and epoch.
    pub async fn upgrade_original_paused(
        &self,
        task_id: &str,
        epoch: u64,
        id: &str,
    ) -> Result<bool> {
        let [header, node, upgrade] = self
            .store
            .fields([HEADER.into(), format!("node:{id}"), UPGRADE.into()])
            .await?;
        self.header(&header)?;
        let task: UpgradeTask = decode(upgrade.as_deref().ok_or(Error::Conflict)?)?;
        // Observation remains available for a legacy journal; mutation requires v2.
        if task.task_id != task_id || task.epoch != epoch || !task.active() {
            return Err(Error::Conflict);
        }
        let node: StoredNode = decode(node.as_deref().ok_or(Error::NotFound)?)?;
        original_pause(&node, task_id, epoch)
    }

    /// Add/remove only this task's pause. Restore uses the latest administrator
    /// intent and availability from the current node session.
    pub async fn set_upgrade_node_scheduling(
        &self,
        task_id: &str,
        epoch: u64,
        id: &str,
        closed: bool,
        available: bool,
    ) -> Result<StoredNode> {
        self.update_node_scheduling(id, closed, available, Some((task_id, epoch)))
            .await
    }

    async fn update_node_scheduling(
        &self,
        id: &str,
        paused: bool,
        available: bool,
        owner: Option<(&str, u64)>,
    ) -> Result<StoredNode> {
        if id.trim().is_empty() {
            return Err(Error::Invalid("node id required".into()));
        }
        let field = format!("node:{id}");
        for _ in 0..ATTEMPTS {
            let [header_value, node_value, upgrade_value] = self
                .store
                .fields([HEADER.into(), field.clone(), UPGRADE.into()])
                .await?;
            let header = self.header(&header_value)?;
            let upgrade = upgrade_value
                .as_deref()
                .map(decode::<UpgradeTask>)
                .transpose()?;
            node_value.as_deref().ok_or(Error::NotFound)?;
            // Heartbeat liveness/capacity may be newer than the durable node record.
            // Keep that overlay while fencing the write against its durable bytes.
            let mut record = self.get_node(id).await?;
            if owner.is_none()
                && !paused
                && upgrade.as_ref().is_some_and(|task| {
                    task.active()
                        && task.nodes.get(id).is_some_and(|node| {
                            !matches!(
                                node.phase.as_str(),
                                "pending" | "verified" | "RestoredOriginal"
                            )
                        })
                })
            {
                return Err(Error::Conflict);
            }
            let previous = record.clone();
            if let Some((task_id, epoch)) = owner {
                let task = upgrade.as_ref().ok_or(Error::Conflict)?;
                task.fence(task_id, epoch)?;
                if !task.isolates_registration(id) {
                    return Err(Error::Conflict);
                }
                let original_paused = original_pause(&record, task_id, epoch)?;
                record.upgrade_pause = paused.then(|| UpgradePause {
                    task_id: task_id.into(),
                    epoch,
                    original_paused,
                });
                record.scheduling_paused = paused || original_paused;
                record.node.available = available && !record.scheduling_paused;
            } else if let Some(marker) = &mut record.upgrade_pause {
                let task = upgrade.as_ref().ok_or(Error::Conflict)?;
                task.fence(&marker.task_id, marker.epoch)?;
                marker.original_paused = paused;
                record.scheduling_paused = true;
                record.node.available = false;
            } else {
                record.scheduling_paused = paused;
                record.node.available = available && !paused;
            }
            record.node.available &= record.process_maintenance.is_none();
            if record == previous {
                return Ok(record);
            }
            if Box::pin(self.store.object_cas_checked(
                &header,
                Some((&field, node_value.as_deref(), encode(&record)?)),
                None,
                &[
                    (UPGRADE.into(), upgrade_value.clone()),
                    (HEADER.into(), header_value.clone()),
                ],
            ))
            .await?
            {
                return Ok(record);
            }
        }
        Err(Error::Unavailable(
            "concurrent node scheduling update; retry request".into(),
        ))
    }
    /// Persist a scheduler-selected assignment before sending it to the node.
    /// Ordinary node lifecycle operations do not write an intent here.
    pub async fn reserve(
        &self,
        spec: EnvironmentSpec,
        assignment: Assignment,
    ) -> Result<StoredEnvironment> {
        self.reserve_with_request(spec, assignment, "").await
    }
    pub async fn reserve_with_request(
        &self,
        spec: EnvironmentSpec,
        assignment: Assignment,
        request_id: &str,
    ) -> Result<StoredEnvironment> {
        self.pin_volumes(&spec).await?;
        if let Some(id) = &spec.snapshot_id {
            let snapshot = self.get_snapshot(id).await?;
            if snapshot.template.tenant_id != spec.tenant_id
                || !snapshot
                    .references
                    .contains(&adx_core::snapshots::Reference::Restore {
                        environment_id: spec.id.clone(),
                    })
            {
                return Err(Error::Conflict);
            }
        }
        let record = StoredEnvironment {
            creation_generation: assignment.generation,
            creation: Some(CreationSummary::new(request_id)?),
            last_interruption: None,
            volume_execution: None,
            resume: None,
            failed_since_unix_seconds: None,
            recovery: None,
            invalidated: false,
            spec,
            assignment,
            result: None,
            detached_storage: None,
            memory: None,
        };
        record.validate()?;
        if record.assignment.generation >> 32 == self.epoch {
            self.generations
                .fetch_max(record.assignment.generation, Ordering::AcqRel);
        }
        let field = format!("environment:{}", record.spec.id);
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value, node_value, upgrade_value] = self
                .store
                .fields([
                    HEADER.into(),
                    field.clone(),
                    format!("node:{}", record.assignment.node_id),
                    UPGRADE.into(),
                ])
                .await?;
            let header = self.header(&header_value)?;
            if let Some(environment_value) = &environment_value {
                let existing: StoredEnvironment = decode(environment_value)?;
                return if existing.spec == record.spec && existing.assignment == record.assignment {
                    Ok(existing)
                } else {
                    Err(Error::Conflict)
                };
            }
            let node: StoredNode = decode(node_value.as_deref().ok_or(Error::NotFound)?)?;
            if node.shard_id != record.assignment.shard_id {
                return Err(Error::Conflict);
            }
            let catalog = if volumes::has_volumes(&record.spec) {
                let mut catalog = self
                    .volume_slice([&record.spec], [record.assignment.node_id.as_str()])
                    .await?;
                if Some(&catalog.header_value) != header_value.as_ref() {
                    continue;
                }
                catalog.reserve(&record, &node)?;
                Some(catalog)
            } else {
                None
            };

            if Box::pin(self.assignment_cas_checked(
                &header,
                None,
                &record,
                catalog.as_ref(),
                None,
                &[
                    (UPGRADE.into(), upgrade_value.clone()),
                    (
                        format!("node:{}", record.assignment.node_id),
                        node_value.clone(),
                    ),
                ],
            ))
            .await?
            {
                return Ok(record);
            }
        }
        Err(Error::Unavailable(
            "concurrent allocation; retry request".into(),
        ))
    }
    /// Replace an unexecuted reservation after its node explicitly rejected it
    /// or confirmed cleanup. This is not failover of a running Environment.
    pub async fn replace_rejected(
        &self,
        previous: &Assignment,
        replacement: Assignment,
    ) -> Result<StoredEnvironment> {
        if previous.environment_id != replacement.environment_id
            || replacement.generation <= previous.generation
        {
            return Err(Error::Conflict);
        }
        let field = format!("environment:{}", previous.environment_id);
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value, node_value, upgrade_value] = self
                .store
                .fields([
                    HEADER.into(),
                    field.clone(),
                    format!("node:{}", replacement.node_id),
                    UPGRADE.into(),
                ])
                .await?;
            let header = self.header(&header_value)?;
            let mut stored_environment: StoredEnvironment =
                decode(environment_value.as_deref().ok_or(Error::NotFound)?)?;
            stored_environment.validate()?;
            if stored_environment.assignment == replacement {
                return Ok(stored_environment);
            }
            if stored_environment.invalidated
                || &stored_environment.assignment != previous
                || stored_environment
                    .result
                    .as_ref()
                    .is_some_and(|r| r.state != EnvironmentState::Failed || r.resources_held)
            {
                return Err(Error::Conflict);
            }
            let node: StoredNode = decode(node_value.as_deref().ok_or(Error::NotFound)?)?;
            if node.shard_id != replacement.shard_id {
                return Err(Error::Conflict);
            }
            let mut catalog = if volumes::has_volumes(&stored_environment.spec) {
                let mut catalog = self
                    .volume_slice([&stored_environment.spec], [replacement.node_id.as_str()])
                    .await?;
                if Some(&catalog.header_value) != header_value.as_ref() {
                    continue;
                }
                let source = self.get_node(&previous.node_id).await?;
                catalog.retire_unstarted(&stored_environment, &source)?;
                Some(catalog)
            } else {
                None
            };
            stored_environment.assignment = replacement.clone();
            stored_environment.volume_execution = None;
            stored_environment.result = None;
            stored_environment.validate()?;
            if let Some(catalog) = &mut catalog {
                catalog.reserve(&stored_environment, &node)?;
            }

            if Box::pin(self.assignment_cas_checked(
                &header,
                environment_value.as_deref(),
                &stored_environment,
                catalog.as_ref(),
                None,
                &[
                    (UPGRADE.into(), upgrade_value.clone()),
                    (
                        format!("node:{}", stored_environment.assignment.node_id),
                        node_value.clone(),
                    ),
                ],
            ))
            .await?
            {
                return Ok(stored_environment);
            }
        }
        Err(Error::Unavailable(
            "concurrent reassignment; retry request".into(),
        ))
    }
    /// One result write: state and the route publication cursor change atomically.
    /// Identical replay is idempotent; older versions never roll state backward.
    pub async fn commit(&self, result: EnvironmentRecord) -> Result<EnvironmentRecord> {
        Ok(self.commit_with_state(result).await?.result)
    }

    /// Retire a completed execution and its object cleanup authority atomically.
    /// Submitted cleanup artifacts are valid only on a Deleted result.
    pub async fn commit_with_cleanup(
        &self,
        result: EnvironmentRecord,
        cleanup_artifacts: &[adx_core::CheckpointArtifact],
    ) -> Result<EnvironmentRecord> {
        Ok(self
            .commit_releasing_with_cleanup_state(result, "", &[], cleanup_artifacts, None)
            .await?
            .0
            .result)
    }

    /// Commit a result and return its authoritative summaries without a follow-up read.
    /// Replay returns the stored record; deletion returns only the accepted result.
    pub async fn commit_with_state(
        &self,
        result: EnvironmentRecord,
    ) -> Result<CommittedEnvironment> {
        self.commit_releasing_with_state(result, "", &[]).await
    }

    /// Publish the result and explicitly confirmed stopped attempts in one CAS.
    /// Releasing compute capacity alone does not release a Volume.
    pub async fn commit_releasing(
        &self,
        result: EnvironmentRecord,
        session: &str,
        stopped: &[String],
    ) -> Result<EnvironmentRecord> {
        Ok(self
            .commit_releasing_with_state(result, session, stopped)
            .await?
            .result)
    }

    pub(crate) async fn commit_releasing_with_state(
        &self,
        result: EnvironmentRecord,
        session: &str,
        stopped: &[String],
    ) -> Result<CommittedEnvironment> {
        self.commit_releasing_with_cleanup_state(result, session, stopped, &[], None)
            .await
            .map(|(committed, _)| committed)
    }

    async fn commit_expected_retirement(
        &self,
        result: EnvironmentRecord,
        expected: &StoredEnvironment,
    ) -> Result<CommittedEnvironment> {
        self.commit_releasing_with_cleanup_state(result, "", &[], &[], Some(expected))
            .await
            .map(|(committed, _)| committed)
    }

    // Keep the existing commit future's call depth: an extra async adapter here
    // can overflow the default debug test stack during repeated recovery.
    pub(crate) async fn commit_releasing_with_cleanup_state(
        &self,
        result: EnvironmentRecord,
        session: &str,
        stopped: &[String],
        cleanup_artifacts: &[adx_core::CheckpointArtifact],
        expected_retirement: Option<&StoredEnvironment>,
    ) -> Result<(CommittedEnvironment, bool)> {
        if !cleanup_artifacts.is_empty() && result.state != EnvironmentState::Deleted {
            return Err(Error::Invalid("cleanup artifacts require Deleted".into()));
        }
        if !cleanup_artifacts.is_empty() {
            adx_core::CheckpointCleanup {
                assignment: result.assignment.clone(),
                revision: result.revision,
                artifacts: checkpoint_cleanup::normalized_artifacts(cleanup_artifacts),
            }
            .validate()?;
        }
        if !stopped.is_empty()
            && (session.is_empty()
                || stopped.len() > 1024
                || stopped.iter().any(|runtime| {
                    !adx_core::valid_runtime_id(
                        &result.spec.id,
                        result.assignment.generation,
                        runtime,
                    )
                }))
        {
            return Err(Error::Invalid(
                "invalid stopped execution identities".into(),
            ));
        }
        if let Some(source) = &result.snapshot_source {
            let snapshot = self
                .get_snapshot(result.spec.snapshot_id.as_deref().ok_or(Error::Conflict)?)
                .await?;
            if snapshot.template.tenant_id != result.spec.tenant_id
                || snapshot.recovery_profile != source.recovery_profile
                || snapshot.artifact != source.artifact
                || source.origin.as_ref() != Some(&snapshot.origin()?)
                || !snapshot
                    .references
                    .contains(&adx_core::snapshots::Reference::Restore {
                        environment_id: result.spec.id.clone(),
                    })
            {
                return Err(Error::Conflict);
            }
        }
        let field = format!("environment:{}", result.spec.id);
        let eligible = !session.is_empty()
            && stopped.is_empty()
            && cleanup_artifacts.is_empty()
            && ordinary_lifecycle_record(&result);
        // One speculative comparison in addition to the existing Redis retry
        // budget. A replay or mismatch must still be read authoritatively.
        let mut cached = if eligible {
            self.cached_lifecycle_facts(&result.spec.id, false)
        } else {
            None
        };
        let attempts = ATTEMPTS + usize::from(cached.is_some());
        for _ in 0..attempts {
            let facts = cached.take();
            let from_cache = facts.is_some();
            let cached_transport = facts.as_ref().map(|facts| facts.transport);
            let ([header_value, environment_value], counter) = match facts {
                Some(facts) => (
                    [Some(facts.header.clone()), facts.environment.clone()],
                    facts.counter.clone(),
                ),
                None => self.lifecycle_commit_facts(&field).await?,
            };
            let mut counters = CounterUpdate::new(field.clone(), counter)?;
            let mut header = self.header(&header_value)?;
            let Some(environment_value) = environment_value.as_deref() else {
                if result.state == EnvironmentState::Deleted {
                    return match self.store.deleted_receipt(&result.spec.id).await? {
                        Some(receipt) if receipt.matches(&result, cleanup_artifacts)? => Ok((
                            CommittedEnvironment {
                                result,
                                stored: None,
                            },
                            true,
                        )),
                        Some(_) => Err(Error::Conflict),
                        None => Err(Error::NotFound),
                    };
                }
                return Err(Error::NotFound);
            };
            let mut stored_environment: StoredEnvironment = decode(environment_value)?;
            // A resume intent or checkpoint renewal can preserve the result
            // revision. Candidate retirement must compare the full record on
            // every CAS retry, not just the final Deleted result revision.
            if expected_retirement.is_some_and(|expected| expected != &stored_environment) {
                return Err(Error::Conflict);
            }
            let next = next_result(&stored_environment, &result);
            if from_cache && !matches!(next, Ok(true)) {
                continue;
            }
            if !(next?
                || result.state == EnvironmentState::Running && stored_environment.resume.is_some())
                && stopped.is_empty()
            {
                // A replay is not a new commit and must not republish an older value.
                return Ok((
                    CommittedEnvironment {
                        result,
                        stored: Some(stored_environment),
                    },
                    false,
                ));
            }
            // next_result fenced the tenant, snapshot ID and assignment. Only the
            // exact copy in the compared Environment can outlive its source.
            let previous = stored_environment
                .result
                .as_ref()
                .and_then(|r| r.checkpoint.as_ref());
            if let Some(cp) = result
                .checkpoint
                .as_ref()
                .filter(|cp| Some(*cp) != previous)
            {
                if let Some(origin) = cp
                    .origin
                    .as_ref()
                    .filter(|o| o.environment_id != result.spec.id)
                {
                    let id = result.spec.snapshot_id.as_deref().ok_or(Error::Conflict)?;
                    let source = self.get_snapshot(id).await?;
                    // A historical Deleted row is already physically gone, even
                    // before background conversion to a tombstone.
                    if source.state == adx_core::snapshots::SnapshotState::Deleted {
                        return Err(Error::NotFound);
                    }
                    if source.template.tenant_id != result.spec.tenant_id
                        || source.origin()? != *origin
                        || cp.artifact == source.artifact
                    {
                        return Err(Error::Conflict);
                    }
                }
            }
            let catalog = if volumes::has_volumes(&result.spec) {
                let mut catalog = self
                    .volume_slice([&result.spec], [result.assignment.node_id.as_str()])
                    .await?;
                if Some(&catalog.header_value) != header_value.as_ref() {
                    continue;
                }
                catalog.apply_result(&result, session, stopped)?;
                if let Some(execution) = &mut stored_environment.volume_execution {
                    if !result.resources_held
                        && execution.node_session_id == session
                        && stopped.contains(&execution.runtime_id)
                    {
                        execution.released = true;
                    }
                }
                Some(catalog)
            } else {
                None
            };
            // A quota-terminated Paused record is retained as Failed, but its
            // old checkpoint/snapshot/execution artifacts are dead. Enqueue
            // them with the same atomic commit that clears the references so a
            // crash cannot leave an untracked local object behind.
            let quota_failed_retirement = result.state == EnvironmentState::Failed
                && result.failure.as_ref().is_some_and(|failure| {
                    failure.reason == RuntimeFailureReason::WorkspaceQuotaExceeded
                })
                && result.checkpoint.is_none()
                && result.snapshot_source.is_none();
            // Keep artifact exclusion through retirement, including Redis
            // cancellation: a stale cleanup scan must not race a new reference.
            let prepared_cleanup =
                if result.state == EnvironmentState::Deleted || quota_failed_retirement {
                    self.prepare_checkpoint_cleanup(&stored_environment, &result, cleanup_artifacts)
                        .await?
                } else {
                    None
                };
            let cleanup = prepared_cleanup.as_ref().map(|(task, _guards)| task);
            if cleanup.is_some() && catalog.is_none() {
                header.advance()?;
            }
            if result.state != EnvironmentState::Paused {
                stored_environment.resume = None;
                stored_environment.detached_storage = None;
                if let Some(recovery) = &mut stored_environment.recovery {
                    recovery.finish(&result);
                }
            }
            // Runtime network policy is the only mutable part of an Environment
            // specification. Persist it with the result so later lifecycle
            // commits compare against the version already enforced by the
            // runtime, while every placement and resource field remains
            // fenced by `next_result` above.
            let previous_observation = stored_environment.last_interruption.clone();
            stored_environment.observe_result(&result, &mut counters.value)?;
            stored_environment.spec = result.spec.clone();
            stored_environment.result = Some(result.clone());
            stored_environment.track_failure(collection::now()?);
            stored_environment.validate()?;
            let applied = if result.state == EnvironmentState::Deleted {
                // A node-reported ordinary deletion can publish its receipt
                // independently of the shared historical statistics bucket.
                if !session.is_empty()
                    && catalog.is_none()
                    && cleanup.is_none()
                    && result.spec.snapshot_id.is_none()
                    && result.checkpoint.is_none()
                    && stopped.is_empty()
                {
                    counters.defer_retirement(result.assignment.generation);
                } else {
                    counters.prepare_retirement(&self.store).await?;
                }
                Box::pin(self.store.retire_environment_with_cleanup(
                    (
                        header_value.as_deref().ok_or(Error::Conflict)?,
                        environment_value,
                    ),
                    &header,
                    &DeletedReceipt::from_result(&result, cleanup_artifacts)?,
                    &counters,
                    catalog.as_ref(),
                    cleanup,
                ))
                .await
            } else {
                self.assignment_cas_checked_with_cleanup(
                    &header,
                    Some(environment_value),
                    &stored_environment,
                    catalog.as_ref(),
                    Some(&counters),
                    &[],
                    cleanup,
                )
                .await
            };
            let applied = match applied {
                Ok(applied) => applied,
                Err(_)
                    if cached_transport
                        .is_some_and(|generation| self.store.transport_invalidated(generation)) =>
                {
                    // Fence the failed client and repair ambiguous publication
                    // before re-reading the result or deletion receipt. Never
                    // replay a speculative EVAL with its old comparison facts.
                    self.repair_publication().await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if applied {
                stored_environment.log_observation_change(previous_observation.as_ref());
                if !result.resources_held {
                    let _ = self
                        .clear_node_memory_pressure_if_relieved_fast(&result.assignment.node_id)
                        .await?;
                }
                let stored =
                    (result.state != EnvironmentState::Deleted).then_some(stored_environment);
                return Ok((CommittedEnvironment { result, stored }, false));
            }
        }
        Err(Error::Unavailable(
            "concurrent environment commit; retry request".into(),
        ))
    }
}

fn ordinary_lifecycle_record(record: &EnvironmentRecord) -> bool {
    matches!(
        record.state,
        EnvironmentState::Running | EnvironmentState::Deleted
    ) && !has_volumes(&record.spec)
        && record.spec.snapshot_id.is_none()
        && record.checkpoint.is_none()
        && record.snapshot_source.is_none()
        && record.execution_artifacts.is_empty()
}

#[cfg(test)]
use crate::rpc::cancellation_test_redis as transport_test_redis;

#[cfg(test)]
mod transport_tests {
    use super::*;

    async fn client_id(store: &RedisStore) -> u64 {
        let mut command = redis::cmd("CLIENT");
        command.arg("ID");
        store.query(command).await.unwrap()
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn redis_command_error_does_not_discard_ordered_transport() {
        let redis = transport_test_redis::Redis::new().await;
        let store = redis.store().await;
        let before = client_id(&store).await;
        let generation = store.healthy_transport_generation().unwrap();
        let mut command = redis::cmd("EVAL");
        command
            .arg("return redis.error_reply('validation rejected')")
            .arg(0);
        assert!(store.query::<u8>(command).await.is_err());
        assert!(!store.transport_invalidated(generation));
        assert_eq!(
            client_id(&store).await,
            before,
            "a command rejection must preserve the transport ordering of other pending writes"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn transport_invalidation_requires_failure_or_replacement() {
        let redis = transport_test_redis::Redis::new().await;
        let store = redis.store().await;
        let generation = store.healthy_transport_generation().unwrap();
        let lease = store.connection.current.read().unwrap().clone().unwrap();
        {
            let _current = store.connection.current.write().unwrap();
            assert_eq!(store.healthy_transport_generation(), None);
            assert!(!store.transport_invalidated(generation));
        }
        store.discard_connection(&lease).await;
        assert!(store.transport_invalidated(generation));
        let _: String = store.query(redis::cmd("PING")).await.unwrap();
        assert!(store.transport_invalidated(generation));
        let replacement = store.healthy_transport_generation().unwrap();
        assert_ne!(generation, replacement);
        assert!(!store.transport_invalidated(replacement));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn healthy_redis_commands_do_not_wait_for_replacement_lock() {
        let redis = transport_test_redis::Redis::new().await;
        let store = redis.store().await;
        let before = client_id(&store).await;
        let _replacement = store.connection.replacement.lock().await;
        assert_eq!(client_id(&store).await, before);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn delayed_failure_of_old_transport_preserves_reconnected_client() {
        let redis = transport_test_redis::Redis::new().await;
        let store = redis.store().await;
        let before = client_id(&store).await;
        let old = store.connection.current.read().unwrap().clone().unwrap();
        let control = RedisStore::connect(&redis.url, "control", Duration::from_secs(2))
            .await
            .unwrap();
        let mut kill = redis::cmd("CLIENT");
        kill.arg("KILL").arg("ID").arg(before);
        assert_eq!(control.query::<u8>(kill).await.unwrap(), 1);
        let _: String = store.query(redis::cmd("PING")).await.unwrap();
        let replacement = client_id(&store).await;
        assert_ne!(replacement, before);
        // Resume the failure callback of a second request on the old transport
        // only after a real disconnect/reconnect has installed its replacement.
        store.discard_connection(&old).await;
        assert_eq!(client_id(&store).await, replacement);
    }
}
