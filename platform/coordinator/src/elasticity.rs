//! Phase 1 cluster elasticity domain models, single-attribution snapshot types,
//! Redis single-authority DrainLease, MigrationGrantV2, DetachedStorage, and NodeTombstone.
use adx_core::{Error, Resources, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const ELASTICITY_SCHEMA_VERSION_V2: u32 = 2;
pub const ELASTICITY_SCHEMA_VERSION_V3: u32 = 3;
pub const ELASTICITY_SCHEMA_VERSION: u32 = ELASTICITY_SCHEMA_VERSION_V2;
pub const CONTROL_RECORD_SCHEMA_VERSION: u32 = 1;
pub const MIGRATION_GRANT_SCHEMA_VERSION: u32 = 2;
pub const GAP_HINT_SCHEMA_VERSION_V3: u32 = 3;
pub const MEMORY_BATCH_SCHEMA_VERSION_V3: u32 = 3;
pub const MAX_GAP_HINT_TTL_SECONDS: u64 = 600;
pub const MAX_BORROW_RATIO_BPS: u32 = 10_000;
pub const MAX_EMERGENCY_HEADROOM_BPS: u32 = adx_core::MAX_EMERGENCY_HEADROOM_BPS;
pub const DEFAULT_EMERGENCY_HEADROOM_BPS: u32 = 1_500;
pub const MAX_MEMORY_BATCH_BYTES: usize = 262_144;
pub const MAX_MEMORY_BATCH_ITEMS: usize = 256;
pub const DEFAULT_RESTORE_PEAK_BYTES: u64 = 512 * 1_048_576;
pub const DEFAULT_PRESSURE_ALERT_TTL_MS: u64 = 15_000;
pub const DEFAULT_PRESSURE_CLEAR_FREE_BYTES: u64 = 1_073_741_824;

fn default_control_schema() -> u32 {
    CONTROL_RECORD_SCHEMA_VERSION
}

fn default_grant_schema() -> u32 {
    MIGRATION_GRANT_SCHEMA_VERSION
}

fn default_memory_batch_schema() -> u32 {
    MEMORY_BATCH_SCHEMA_VERSION_V3
}

/// Returns true iff `value` is a strict 32-character lowercase hexadecimal `op_id`.
pub fn is_op_id_32_hex(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Checked resource vector carrying both exact byte/millicore values and
/// MiB-normalized views aligned with external scaling controllers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticityResources {
    pub cpu_milli: u64,
    pub memory_bytes: u64,
    #[serde(default)]
    pub disk_bytes: u64,
    #[serde(rename = "cpuMilli", default)]
    pub cpu_milli_compat: i64,
    #[serde(rename = "memoryMiB", default)]
    pub memory_mib_compat: i64,
}

impl ElasticityResources {
    pub const ZERO: Self = Self {
        cpu_milli: 0,
        memory_bytes: 0,
        disk_bytes: 0,
        cpu_milli_compat: 0,
        memory_mib_compat: 0,
    };

    /// Construct demand resources (memory rounded UP to MiB so demand is never under-counted).
    pub fn from_demand(resources: Resources) -> Self {
        let memory_mib = resources.memory_bytes.div_ceil(1_048_576);
        Self {
            cpu_milli: resources.cpu_millis,
            memory_bytes: resources.memory_bytes,
            disk_bytes: resources.disk_bytes,
            cpu_milli_compat: i64::try_from(resources.cpu_millis).unwrap_or(i64::MAX),
            memory_mib_compat: i64::try_from(memory_mib).unwrap_or(i64::MAX),
        }
    }

    /// Construct capacity/free resources (memory rounded DOWN to MiB so supply is never over-counted).
    pub fn from_supply(resources: Resources) -> Self {
        let memory_mib = resources.memory_bytes / 1_048_576;
        Self {
            cpu_milli: resources.cpu_millis,
            memory_bytes: resources.memory_bytes,
            disk_bytes: resources.disk_bytes,
            cpu_milli_compat: i64::try_from(resources.cpu_millis).unwrap_or(i64::MAX),
            memory_mib_compat: i64::try_from(memory_mib).unwrap_or(i64::MAX),
        }
    }

    pub fn from_exact(cpu_milli: u64, memory_bytes: u64, disk_bytes: u64) -> Self {
        Self::from_demand(Resources {
            cpu_millis: cpu_milli,
            memory_bytes,
            disk_bytes,
        })
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self> {
        let cpu_milli = self
            .cpu_milli
            .checked_add(rhs.cpu_milli)
            .ok_or_else(|| Error::Invalid("elasticity cpu resource overflow".into()))?;
        let memory_bytes = self
            .memory_bytes
            .checked_add(rhs.memory_bytes)
            .ok_or_else(|| Error::Invalid("elasticity memory resource overflow".into()))?;
        let disk_bytes = self
            .disk_bytes
            .checked_add(rhs.disk_bytes)
            .ok_or_else(|| Error::Invalid("elasticity disk resource overflow".into()))?;
        let cpu_milli_compat = self
            .cpu_milli_compat
            .checked_add(rhs.cpu_milli_compat)
            .ok_or_else(|| Error::Invalid("elasticity cpuMilli overflow".into()))?;
        let memory_mib_compat = self
            .memory_mib_compat
            .checked_add(rhs.memory_mib_compat)
            .ok_or_else(|| Error::Invalid("elasticity memoryMiB overflow".into()))?;
        Ok(Self {
            cpu_milli,
            memory_bytes,
            disk_bytes,
            cpu_milli_compat,
            memory_mib_compat,
        })
    }

    pub fn saturating_sub_supply(self, held: Self) -> Self {
        let cpu_milli = self.cpu_milli.saturating_sub(held.cpu_milli);
        let memory_bytes = self.memory_bytes.saturating_sub(held.memory_bytes);
        let disk_bytes = self.disk_bytes.saturating_sub(held.disk_bytes);
        Self::from_supply(Resources {
            cpu_millis: cpu_milli,
            memory_bytes,
            disk_bytes,
        })
    }

    pub fn fits(self, demand: Self) -> bool {
        self.cpu_milli >= demand.cpu_milli
            && self.memory_bytes >= demand.memory_bytes
            && self.disk_bytes >= demand.disk_bytes
    }

    pub fn is_zero(self) -> bool {
        self.cpu_milli == 0 && self.memory_bytes == 0 && self.disk_bytes == 0
    }

    pub fn normalized(mut self) -> Self {
        if self.cpu_milli == 0 && self.cpu_milli_compat > 0 {
            self.cpu_milli = self.cpu_milli_compat as u64;
        }
        if self.memory_bytes == 0 && self.memory_mib_compat > 0 {
            self.memory_bytes = (self.memory_mib_compat as u64).saturating_mul(1_048_576);
        }
        Self::from_exact(self.cpu_milli, self.memory_bytes, self.disk_bytes)
    }
}

/// Historical provenance identity of a detached paused environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceIdentity {
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uid: Option<String>,
    pub node_session: String,
    pub assignment_id: String,
    pub runtime_id: String,
    pub generation: u64,
}

/// Reason why a paused environment was unbound into `DetachedStorage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParkReason {
    DrainDetach,
    BootGap,
    Pressure,
}

/// Typed location for a paused environment unbound from its historical node
/// during `Marked` / `Drain` or two-phase `park-unbound`. Historical
/// `StoredEnvironment.assignment` stays intact as immutable provenance while
/// effective physical ownership becomes `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetachedStorage {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub source_identity: SourceIdentity,
    pub storage_alias: String,
    pub manifest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry: Option<u64>,
    pub pin: String,
    pub generation_floor: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_at_unix_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_id: Option<String>,
    /// True when the detached environment still has an active logical obligation
    /// (e.g., parked under an in-flight model call or pending wake); false for idle dormant.
    #[serde(default)]
    pub active_obligation: bool,
    /// Optional reason why this environment was unbound (backward-compatible with legacy records).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_reason: Option<ParkReason>,
}

impl DetachedStorage {
    pub fn validate(&self, expected_node_id: &str, expected_generation: u64) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.source_identity.node_id.is_empty()
            || self.source_identity.node_id != expected_node_id
            || self.source_identity.assignment_id.is_empty()
            || self.source_identity.runtime_id.is_empty()
            || self.storage_alias.trim().is_empty()
            || self.storage_alias == "local"
            || self.manifest.trim().is_empty()
            || self.pin.trim().is_empty()
            || self.generation_floor < expected_generation
            || self.expiry == Some(0)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

/// Permanent irreversible node tombstone persisted in Redis.
/// Blocks old sessions AND restarted new sessions across registration, heartbeat,
/// reconnect, routing, and startup recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeTombstone {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub node_id: String,
    pub node_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    pub incarnation: String,
    pub fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_fence: Option<u64>,
    pub op_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    pub retired_at_unix_seconds: u64,
    pub expected_occupancy_seq: u64,
    pub coordinator_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causal_ref: Option<String>,
}

impl NodeTombstone {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.node_id.trim().is_empty()
            || self.node_uid.trim().is_empty()
            || self.incarnation.trim().is_empty()
            || self.op_id.trim().is_empty()
            || self.fence == 0
        {
            return Err(Error::Unavailable("corrupt node tombstone record".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RetireNodeRequest {
    pub op_id: String,
    pub cluster_id: String,
    pub pool_id: String,
    pub node_uid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    pub node_session: String,
    pub incarnation: String,
    pub epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub expected_occupancy_seq: u64,
    pub fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_node_fence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_fence: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_digest: Option<String>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

impl RetireNodeRequest {
    /// Resolves `drain_op_id` / `drain_lease_id` (W3 sends both keys in the same JSON object!).
    pub fn effective_drain_op_id(&self) -> Result<Option<&str>> {
        let a = self
            .drain_op_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let b = self
            .drain_lease_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (a, b) {
            (Some(x), Some(y)) if x != y => Err(Error::Conflict),
            (Some(x), _) => Ok(Some(x)),
            (None, Some(y)) => Ok(Some(y)),
            (None, None) => Ok(None),
        }
    }

    /// Resolves `expected_node_fence` / `node_fence` (W3 sends both keys in the same JSON object!).
    pub fn effective_node_fence(&self) -> Result<Option<u64>> {
        let a = self.expected_node_fence.filter(|&v| v > 0);
        let b = self.node_fence.filter(|&v| v > 0);
        match (a, b) {
            (Some(x), Some(y)) if x != y => Err(Error::Conflict),
            (Some(x), _) => Ok(Some(x)),
            (None, Some(y)) => Ok(Some(y)),
            (None, None) => Ok(None),
        }
    }

    /// W3 canonical SHA-256 formula (`sandboxapi/drain.go:74-90`) so Coordinator and Scaler
    /// verify the exact same request payload byte-for-byte.
    pub fn w3_canonical_digest(&self, node_id: &str) -> String {
        let lease_id = self
            .drain_lease_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.drain_op_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or(&self.op_id);
        let node_fence = self
            .expected_node_fence
            .filter(|&v| v > 0)
            .or_else(|| self.node_fence.filter(|&v| v > 0))
            .unwrap_or(self.fence);
        let canonical = format!(
            "op={}|cluster={}|pool={}|node={}|uid={}|host_uuid={}|inst={}|sess={}|inc={}|epoch={}|occ={}|fence={}|node_fence={}|lease={}",
            self.op_id,
            self.cluster_id,
            self.pool_id,
            node_id,
            self.node_uid,
            self.host_uuid.as_deref().unwrap_or(""),
            self.instance_id.as_deref().unwrap_or(""),
            self.node_session,
            self.incarnation,
            self.epoch,
            self.expected_occupancy_seq,
            self.fence,
            node_fence,
            lease_id,
        );
        format!("{:x}", Sha256::digest(canonical.as_bytes()))
    }

    pub fn payload_digest(&self, node_id: &str) -> Result<String> {
        let drain_id = self.effective_drain_op_id()?.map(str::to_owned);
        let node_fence = self.effective_node_fence()?;
        canonical_digest(&(
            node_id,
            &self.op_id,
            &self.cluster_id,
            &self.pool_id,
            &self.node_uid,
            &self.host_uuid,
            &self.instance_id,
            &self.node_session,
            &self.incarnation,
            self.expected_occupancy_seq,
            self.fence,
            &drain_id,
            node_fence,
        ))
    }

    /// Strictly validate caller-supplied `payload_digest`: reject placeholder digests
    /// (such as `64×c`) and require exact match with canonical W3 or Rust payload digest!
    pub fn effective_payload_digest(&self, node_id: &str) -> Result<String> {
        let w3 = self.w3_canonical_digest(node_id);
        let rust = self.payload_digest(node_id)?;
        if let Some(raw) = self
            .payload_digest
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let stripped = raw
                .strip_prefix("sha256:")
                .or_else(|| raw.strip_prefix("SHA256:"))
                .unwrap_or(raw)
                .to_ascii_lowercase();
            if !is_sha256_hex(&stripped) || is_placeholder_sha256_hex(&stripped) {
                return Err(Error::Invalid(
                    "retire payload_digest must be a non-placeholder 64-char hex SHA-256".into(),
                ));
            }
            if stripped != w3 && stripped != rust {
                return Err(Error::Conflict);
            }
            return Ok(stripped);
        }
        Ok(w3)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetireNodeReceipt {
    pub tombstone: NodeTombstone,
    pub revision: u64,
    pub already_retired: bool,
    #[serde(default)]
    pub node_fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causal_ref: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetireOutcomeKind {
    CommittedTombstone,
    Cancelled,
    Unknown,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CancelRetireRequest {
    pub op_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_digest: Option<String>,
    pub cluster_id: String,
    pub node_uid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    pub node_session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default)]
    pub expected_node_fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_fence: Option<u64>,
    pub epoch: u64,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

impl CancelRetireRequest {
    pub fn effective_drain_lease_id(&self) -> Result<Option<&str>> {
        let a = self
            .drain_lease_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let b = self
            .drain_op_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (a, b) {
            (Some(x), Some(y)) if x != y => Err(Error::Conflict),
            (Some(x), _) => Ok(Some(x)),
            (None, Some(y)) => Ok(Some(y)),
            (None, None) => Ok(None),
        }
    }

    pub fn effective_node_fence(&self) -> Result<u64> {
        let a = (self.expected_node_fence > 0).then_some(self.expected_node_fence);
        let b = self.node_fence.filter(|&v| v > 0);
        match (a, b) {
            (Some(x), Some(y)) if x != y => Err(Error::Conflict),
            (Some(x), _) => Ok(x),
            (None, Some(y)) => Ok(y),
            (None, None) => Ok(0),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireOrCancelOutcome {
    pub schema_version: u32,
    pub op_id: String,
    pub node_id: String,
    pub payload_digest: String,
    pub outcome: RetireOutcomeKind,
    pub node_fence: u64,
    pub epoch: u64,
    pub durable_revision: u64,
    pub decided_at_unix_seconds: u64,
    pub drain_lease_id: Option<String>,
    pub tombstone: Option<NodeTombstone>,
    pub causal_ref: Option<String>,
}

impl<'de> Deserialize<'de> for RetireOrCancelOutcome {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct WireDe {
            #[serde(default = "default_control_schema")]
            schema_version: u32,
            op_id: String,
            node_id: String,
            payload_digest: String,
            #[serde(default)]
            outcome: Option<RetireOutcomeKind>,
            #[serde(default)]
            status: Option<RetireOutcomeKind>,
            node_fence: u64,
            epoch: u64,
            durable_revision: u64,
            decided_at_unix_seconds: u64,
            #[serde(default)]
            drain_lease_id: Option<String>,
            #[serde(default)]
            tombstone: Option<NodeTombstone>,
            #[serde(default)]
            causal_ref: Option<String>,
        }
        let wire = WireDe::deserialize(deserializer)?;
        let outcome = match (wire.outcome, wire.status) {
            (Some(a), Some(b)) if a != b => {
                return Err(serde::de::Error::custom(
                    "conflicting outcome and status fields",
                ));
            }
            (Some(a), _) => a,
            (None, Some(b)) => b,
            (None, None) => return Err(serde::de::Error::missing_field("outcome")),
        };
        Ok(Self {
            schema_version: wire.schema_version,
            op_id: wire.op_id,
            node_id: wire.node_id,
            payload_digest: wire.payload_digest,
            outcome,
            node_fence: wire.node_fence,
            epoch: wire.epoch,
            durable_revision: wire.durable_revision,
            decided_at_unix_seconds: wire.decided_at_unix_seconds,
            drain_lease_id: wire.drain_lease_id,
            tombstone: wire.tombstone,
            causal_ref: wire.causal_ref,
        })
    }
}

impl Serialize for RetireOrCancelOutcome {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct Wire<'a> {
            schema_version: u32,
            op_id: &'a str,
            node_id: &'a str,
            payload_digest: &'a str,
            status: RetireOutcomeKind,
            outcome: RetireOutcomeKind,
            node_fence: u64,
            epoch: u64,
            durable_revision: u64,
            decided_at_unix_seconds: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            drain_lease_id: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            tombstone: &'a Option<NodeTombstone>,
            #[serde(skip_serializing_if = "Option::is_none")]
            causal_ref: &'a Option<String>,
        }
        Wire {
            schema_version: self.schema_version,
            op_id: &self.op_id,
            node_id: &self.node_id,
            payload_digest: &self.payload_digest,
            status: self.outcome,
            outcome: self.outcome,
            node_fence: self.node_fence,
            epoch: self.epoch,
            durable_revision: self.durable_revision,
            decided_at_unix_seconds: self.decided_at_unix_seconds,
            drain_lease_id: &self.drain_lease_id,
            tombstone: &self.tombstone,
            causal_ref: &self.causal_ref,
        }
        .serialize(serializer)
    }
}

impl RetireOrCancelOutcome {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.op_id.trim().is_empty()
            || self.node_id.trim().is_empty()
            || (self.outcome != RetireOutcomeKind::Unknown && self.payload_digest.trim().is_empty())
        {
            return Err(Error::Unavailable("corrupt retire outcome record".into()));
        }
        if self.outcome == RetireOutcomeKind::CommittedTombstone && self.tombstone.is_none() {
            return Err(Error::Unavailable(
                "committed tombstone outcome missing tombstone".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainMode {
    Consolidate,
    HibernatePrepare,
    Upgrade,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainState {
    Active,
    CancelRequested,
    Cancelled,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainLease {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub op_id: String,
    pub cluster_id: String,
    pub pool_id: String,
    pub node_id: String,
    pub node_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    pub node_session: String,
    pub epoch: u64,
    pub fence: u64,
    #[serde(default)]
    pub node_fence: u64,
    pub mode: DrainMode,
    #[serde(default)]
    pub target_set: Vec<String>,
    pub deadline_unix_seconds: u64,
    pub state: DrainState,
    pub reopen_safe: bool,
    pub created_at_unix_seconds: u64,
    pub updated_at_unix_seconds: u64,
    pub durable_revision: u64,
    pub payload_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_causal_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causal_ref: Option<String>,
}

impl DrainLease {
    pub fn is_open(&self) -> bool {
        matches!(self.state, DrainState::Active | DrainState::CancelRequested)
    }

    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.op_id.trim().is_empty()
            || self.node_id.trim().is_empty()
            || self.node_session.trim().is_empty()
            || self.fence == 0
            || self.payload_digest.is_empty()
        {
            return Err(Error::Unavailable("corrupt drain lease record".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutDrainRequest {
    #[serde(default)]
    pub cluster_id: String,
    #[serde(default)]
    pub pool_id: String,
    pub node_id: String,
    #[serde(default)]
    pub node_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    pub node_session: String,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub fence: u64,
    pub mode: DrainMode,
    #[serde(default)]
    pub target_set: Vec<String>,
    pub deadline_unix_seconds: u64,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

impl PutDrainRequest {
    pub fn payload_digest(&self, op_id: &str) -> Result<String> {
        let mut sorted_targets = self.target_set.clone();
        sorted_targets.sort();
        canonical_digest(&(
            op_id,
            &self.cluster_id,
            &self.pool_id,
            &self.node_id,
            &self.node_uid,
            &self.host_uuid,
            &self.instance_id,
            &self.node_session,
            self.fence,
            self.mode,
            sorted_targets,
            self.deadline_unix_seconds,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelDrainRequest {
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelDrainResponse {
    pub lease: DrainLease,
    pub source_refs: usize,
    pub blocking_migrations: Vec<String>,
    pub reopen_safe: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GapHint {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub cluster_id: String,
    pub pool_id: String,
    #[serde(default)]
    pub runtime: String,
    pub epoch: u64,
    #[serde(default)]
    pub pool_epoch: u64,
    #[serde(default)]
    pub hint_version: u64,
    #[serde(default)]
    pub debt_seq: u64,
    #[serde(default)]
    pub proposal_id: String,
    pub ttl_seconds: u64,
    #[serde(default)]
    pub as_of_ms: u64,
    pub updated_at_unix_seconds: u64,
    pub expires_at_unix_seconds: u64,
    #[serde(default)]
    pub expires_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_boot_remaining_seconds: Option<u64>,
    pub max_borrow_ratio_bps: u32,
    #[serde(default)]
    pub raw_future_free: ElasticityResources,
    #[serde(default)]
    pub gross_future_free: ElasticityResources,
    #[serde(default)]
    pub committed_debt: ElasticityResources,
    #[serde(default)]
    pub pending_holds: ElasticityResources,
    #[serde(default)]
    pub accounted_debt: ElasticityResources,
    #[serde(default)]
    pub remaining_quota: ElasticityResources,
    pub future_free: ElasticityResources,
    #[serde(default)]
    pub newly_ready_nodes: Vec<String>,
    #[serde(default)]
    pub multi_type: bool,
}

impl GapHint {
    pub fn active(&self, now_unix_seconds: u64) -> bool {
        now_unix_seconds < self.expires_at_unix_seconds
    }

    pub fn active_ms(&self, now_unix_ms: u64) -> bool {
        if self.expires_at_unix_ms > 0 {
            now_unix_ms < self.expires_at_unix_ms
        } else {
            (now_unix_ms / 1000) < self.expires_at_unix_seconds
        }
    }

    pub fn effective_gross_future_free(&self) -> ElasticityResources {
        if !self.gross_future_free.is_zero() || self.schema_version >= GAP_HINT_SCHEMA_VERSION_V3 {
            self.gross_future_free
        } else {
            self.future_free
        }
    }

    pub fn validate(&self) -> Result<()> {
        if !matches!(
            self.schema_version,
            CONTROL_RECORD_SCHEMA_VERSION | GAP_HINT_SCHEMA_VERSION_V3
        ) || self.pool_id.trim().is_empty()
            || self.ttl_seconds == 0
            || self.ttl_seconds > MAX_GAP_HINT_TTL_SECONDS
            || self.max_borrow_ratio_bps > MAX_BORROW_RATIO_BPS
        {
            return Err(Error::Unavailable("corrupt gap hint record".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PutGapHintRequest {
    pub schema_version: u32,
    pub cluster_id: String,
    pub pool_id: String,
    pub runtime: String,
    pub epoch: u64,
    pub pool_epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub proposal_id: String,
    pub ttl_seconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_boot_remaining_seconds: Option<u64>,
    #[serde(default = "default_borrow_ratio_bps")]
    pub max_borrow_ratio_bps: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_future_free: Option<ElasticityResources>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gross_future_free: Option<ElasticityResources>,
    /// Legacy v2 write field; ignored when v3 `gross_future_free` is supplied.
    pub future_free: ElasticityResources,
    pub newly_ready_nodes: Vec<String>,
    pub multi_type: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareParkRequest {
    pub op_id: String,
    #[serde(default)]
    pub pool_id: String,
    pub source_node_id: String,
    #[serde(default)]
    pub source_node_session: String,
    pub park_reason: ParkReason,
    #[serde(
        default,
        alias = "hint_version",
        skip_serializing_if = "Option::is_none"
    )]
    pub expected_hint_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_id: Option<String>,
    pub epoch: u64,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParkReservationState {
    Reserved,
    Converted,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParkReservationRecord {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub reservation_id: String,
    pub op_id: String,
    pub environment_id: String,
    #[serde(default)]
    pub generation: u64,
    pub pool_id: String,
    pub source_node_id: String,
    pub source_node_session: String,
    pub park_reason: ParkReason,
    pub hint_version: u64,
    pub reserved_amount: ElasticityResources,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_id: Option<String>,
    pub state: ParkReservationState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_further_seal_proof: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_causal_ref: Option<String>,
    pub epoch: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub durable_revision: u64,
}

impl ParkReservationRecord {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.reservation_id.trim().is_empty()
            || self.op_id.trim().is_empty()
            || self.environment_id.trim().is_empty()
        {
            return Err(Error::Unavailable("corrupt park reservation record".into()));
        }
        Ok(())
    }

    pub fn holds_pending_quota(&self) -> bool {
        self.state == ParkReservationState::Reserved && self.park_reason == ParkReason::BootGap
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrepareParkResponse {
    pub ok: bool,
    pub reservation_id: String,
    pub op_id: String,
    pub environment_id: String,
    pub pool_id: String,
    pub park_reason: ParkReason,
    pub hint_version: u64,
    pub debt_seq: u64,
    pub reserved_amount: ElasticityResources,
    pub durable_revision: u64,
}

/// Proxy WAL-linearized winning `cancel-seal` receipt required to release `prepare-park`
/// `pending_holds` (Astra Gate 2 P0-3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelSealReceipt {
    pub op_id: String,
    #[serde(alias = "environment_id")]
    pub lineage_id: String,
    #[serde(default)]
    pub cancelled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    pub lsn: u64,
    pub no_further_seal_proof: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub causal_event_id: Option<String>,
}

impl CancelSealReceipt {
    pub fn compute_w2_proof(
        volume_id: &str,
        lineage_id: &str,
        op_id: &str,
        writer_epoch: u64,
    ) -> String {
        let payload =
            format!("no_further_seal_proof\n{volume_id}\n{lineage_id}\n{op_id}\n{writer_epoch}");
        format!("{:x}", Sha256::digest(payload.as_bytes()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelParkRequest {
    pub reservation_id: String,
    pub op_id: String,
    pub no_further_seal_proof: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_reason: Option<ParkReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_seal_receipt: Option<CancelSealReceipt>,
    pub epoch: u64,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelParkResponse {
    pub ok: bool,
    pub reservation_id: String,
    pub environment_id: String,
    pub released_amount: ElasticityResources,
    pub debt_seq: u64,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodePressureAlert {
    pub pressure_id: String,
    pub node_id: String,
    pub node_session: String,
    pub pressure_seq: u64,
    pub deficit_bytes: u64,
    pub urgency: String,
    pub as_of_ms: u64,
    pub expires_at_unix_ms: u64,
    pub clear_when_schedulable_free_bytes_ge: u64,
}

impl NodePressureAlert {
    pub fn validate(&self) -> Result<()> {
        if self.pressure_id.trim().is_empty()
            || self.node_id.trim().is_empty()
            || self.pressure_seq == 0
        {
            return Err(Error::Unavailable("corrupt node pressure alert".into()));
        }
        Ok(())
    }

    pub fn active(&self, now_ms: u64) -> bool {
        now_ms < self.expires_at_unix_ms
    }
}

fn default_borrow_ratio_bps() -> u32 {
    2500
}

/// Strictly monotonic environment migration state machine (Astra B3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationStage {
    Selected,
    Reserved,
    DispatchIntent,
    Sealed,
    CheckpointPublished,
    SourceRetired,
    Parked,
    Restoring,
    RunningBound,
    Settled,
    Aborted,
    Unknown,
}

impl MigrationStage {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Settled | Self::Aborted)
    }

    pub fn is_sealed_or_later(self) -> bool {
        matches!(
            self,
            Self::Sealed
                | Self::CheckpointPublished
                | Self::SourceRetired
                | Self::Parked
                | Self::Restoring
                | Self::RunningBound
                | Self::Settled
        )
    }

    /// Derived source physical reference rule: DispatchIntent..SourceRetired (and Unknown)
    /// pin the source node; once SourceRetired/Parked/Restoring/RunningBound/Settled/Aborted,
    /// the source node physical reference is released.
    pub fn holds_source_ref(self) -> bool {
        matches!(
            self,
            Self::Selected
                | Self::Reserved
                | Self::DispatchIntent
                | Self::Sealed
                | Self::CheckpointPublished
                | Self::Unknown
        )
    }

    /// Derived target physical reference rule: Reserved through Restoring (and Unknown)
    /// hold target exec+peak reservations; RunningBound/Settled transition to steady execution.
    pub fn holds_target_ref(self) -> bool {
        matches!(
            self,
            Self::Reserved
                | Self::DispatchIntent
                | Self::Sealed
                | Self::CheckpointPublished
                | Self::SourceRetired
                | Self::Restoring
                | Self::Unknown
        )
    }

    pub fn holds_transient_peak(self) -> bool {
        matches!(
            self,
            Self::Reserved
                | Self::DispatchIntent
                | Self::Sealed
                | Self::CheckpointPublished
                | Self::SourceRetired
                | Self::Restoring
                | Self::RunningBound
                | Self::Unknown
        )
    }

    pub fn can_transition_to(self, next: Self, has_evidence: bool) -> bool {
        if self == next {
            return true;
        }
        match (self, next) {
            (_, Self::Unknown) if !self.is_terminal() => true,
            (Self::Unknown, target) if has_evidence && !matches!(target, Self::Unknown) => true,
            (Self::Selected, Self::Reserved | Self::Aborted) => true,
            (Self::Reserved, Self::DispatchIntent | Self::Aborted) => true,
            (Self::DispatchIntent, Self::Sealed) => true,
            (Self::DispatchIntent, Self::Aborted) if has_evidence => true,
            (Self::Sealed, Self::CheckpointPublished) => true,
            (Self::CheckpointPublished, Self::SourceRetired) => true,
            (Self::SourceRetired, Self::Parked | Self::Restoring) => true,
            (Self::Parked, Self::Restoring) => true,
            (Self::Restoring, Self::RunningBound) => true,
            (Self::Restoring, Self::Parked) if has_evidence => true,
            (Self::RunningBound, Self::Settled) => true,
            _ => false,
        }
    }
}

/// Complete 8-tuple workload identity for dual-identity cross-node `MigrationGrantV2`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeWorkloadIdentity {
    pub tenant_id: String,
    pub environment_id: String,
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uid: Option<String>,
    pub node_session: String,
    pub assignment_id: String,
    pub runtime_id: String,
    pub generation: u64,
}

/// Cross-node dual-identity migration grant binding exact source + target identities,
/// strictly monotonic generation (`> max(source_gen, global_hwm)`), and target atomic reservation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationGrantV2 {
    #[serde(default = "default_grant_schema")]
    pub schema_version: u32,
    pub grant_id: String,
    pub op_id: String,
    pub attempt: u32,
    pub permit: u64,
    pub coordinator_epoch: u64,
    pub source_identity: NodeWorkloadIdentity,
    pub target_identity: NodeWorkloadIdentity,
    pub target_generation: u64,
    pub exec_reservation: ElasticityResources,
    pub restore_peak_reservation: ElasticityResources,
    pub reservation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_retired_proof: Option<String>,
    pub expires_at_unix_seconds: u64,
    #[serde(default)]
    pub source_revoked: bool,
    #[serde(default)]
    pub target_revoked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationRecord {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub op_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    pub environment_id: String,
    pub tenant_id: String,
    pub pool_id: String,
    pub runtime_class: String,
    pub attempt: u32,
    pub bridge_parking: bool,
    pub stage: MigrationStage,
    pub grant: MigrationGrantV2,
    pub target_peak_held: bool,
    pub target_exec_held: bool,
    pub updated_at_unix_seconds: u64,
    pub durable_revision: u64,
    pub payload_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_causal_ref: Option<String>,
}

impl MigrationRecord {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.op_id.trim().is_empty()
            || self.environment_id.trim().is_empty()
            || self.grant.schema_version != MIGRATION_GRANT_SCHEMA_VERSION
            || self.grant.target_generation <= self.grant.source_identity.generation
        {
            return Err(Error::Unavailable("corrupt migration record".into()));
        }
        Ok(())
    }

    pub fn holds_source_ref(&self) -> bool {
        !self.stage.is_terminal() && !self.grant.source_revoked && self.stage.holds_source_ref()
    }

    pub fn holds_target_ref(&self) -> bool {
        !self.stage.is_terminal()
            && ((self.stage.holds_target_ref() && self.target_exec_held)
                || self.holds_target_peak())
    }

    pub fn holds_target_peak(&self) -> bool {
        !self.stage.is_terminal()
            && self.target_peak_held
            && self.stage.holds_transient_peak()
            && !self.grant.restore_peak_reservation.is_zero()
    }

    pub fn transient_peak_held(&self) -> ElasticityResources {
        if self.holds_target_peak() {
            self.grant.restore_peak_reservation
        } else {
            ElasticityResources::ZERO
        }
    }

    pub fn target_exec_reserved(&self) -> ElasticityResources {
        if !self.stage.is_terminal() && self.target_exec_held && self.stage.holds_target_ref() {
            self.grant.exec_reservation
        } else {
            ElasticityResources::ZERO
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueMigrationGrantRequest {
    pub environment_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default)]
    pub pool_id: String,
    pub attempt: u32,
    #[serde(default)]
    pub bridge_parking: bool,
    pub source_node_id: String,
    pub source_node_session: String,
    pub target_node_id: String,
    pub target_node_session: String,
    pub restore_peak: ElasticityResources,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub ttl_seconds: u64,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
}

impl IssueMigrationGrantRequest {
    pub fn payload_digest(&self, op_id: &str) -> Result<String> {
        canonical_digest(&(
            op_id,
            &self.environment_id,
            &self.drain_op_id,
            &self.pool_id,
            self.attempt,
            self.bridge_parking,
            &self.source_node_id,
            &self.source_node_session,
            &self.target_node_id,
            &self.target_node_session,
            self.restore_peak.normalized(),
            self.ttl_seconds,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationTransitionRequest {
    pub attempt: u32,
    pub next_stage: MigrationStage,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_retired_proof: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
    /// Explicitly release transient restore peak when transitioning into Settled.
    #[serde(default)]
    pub release_peak: bool,
    /// Required for `RunningBound` atomic ownership transfer (no hardcoded fallback).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_runtime_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_ip: Option<String>,
    /// Required for `Settled` peak release alongside readback drop to `exec`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_ack_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readback_memory_max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readback_memory_high_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_destroyed_proof: Option<String>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyMigrationGrantRequest {
    pub op_id: String,
    pub grant_id: String,
    pub permit: u64,
    pub generation: u64,
    pub node_id: String,
    pub node_session: String,
    pub runtime_id: String,
    pub role: String, // "source" | "target"
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetachPausedRequest {
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_node_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_id: Option<String>,
    #[serde(default)]
    pub active_obligation: bool,
    #[serde(default)]
    pub environment_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetachPausedResponse {
    pub node_id: String,
    pub detached_environments: Vec<String>,
    pub skipped_environments: BTreeMap<String, String>,
    pub occupancy_seq: u64,
    pub epoch: u64,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParkUnboundRequest {
    #[serde(default)]
    pub pool_id: String,
    pub source_node_id: String,
    #[serde(default)]
    pub source_node_session: String,
    #[serde(default)]
    pub storage_alias: String,
    #[serde(default)]
    pub checkpoint_digest: String,
    #[serde(default)]
    pub manifest: String,
    pub park_reason: ParkReason,
    #[serde(default = "default_true")]
    pub active_obligation: bool,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_id: Option<String>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BridgeDebtDelta {
    pub cpu_milli: u64,
    pub memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParkUnboundResponse {
    pub ok: bool,
    pub environment_id: String,
    pub park_reason: ParkReason,
    pub occupancy_seq: u64,
    pub durable_revision: u64,
    pub generation_floor: u64,
    pub bridge_debt_added: BridgeDebtDelta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectAndGrantRequest {
    pub environment_id: String,
    #[serde(default)]
    pub pool_id: String,
    #[serde(default)]
    pub preferred_nodes: Vec<String>,
    #[serde(default)]
    pub excluded_nodes: Vec<String>,
    pub attempt: u32,
    pub ttl_seconds: u64,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub bridge_parking: bool,
    #[serde(default)]
    pub restore_peak: ElasticityResources,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

impl SelectAndGrantRequest {
    pub fn payload_digest(&self, op_id: &str) -> Result<String> {
        let mut preferred = self.preferred_nodes.clone();
        preferred.sort();
        let mut excluded = self.excluded_nodes.clone();
        excluded.sort();
        canonical_digest(&(
            op_id,
            &self.environment_id,
            &self.pool_id,
            preferred,
            excluded,
            self.attempt,
            self.ttl_seconds,
            self.bridge_parking,
            self.restore_peak.normalized(),
            &self.drain_op_id,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationGrantEnvelope {
    pub grant: MigrationGrantV2,
    pub migration: MigrationRecord,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectAndGrantNoCapacityResponse {
    pub ok: bool,
    pub code: String,
    pub queued_wake: bool,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebindMigrationTargetRequest {
    pub expected_attempt: u32,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub pool_id: String,
    #[serde(default)]
    pub preferred_nodes: Vec<String>,
    #[serde(default)]
    pub excluded_nodes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_peak: Option<ElasticityResources>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ElasticityEventType {
    CapacityFreed,
    NodeReady,
    DrainUpdated,
    GapHintUpdated,
    PressureAlert,
    StateChanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticityEvent {
    #[serde(default)]
    pub event_seq: u64,
    pub epoch: u64,
    pub durable_revision: u64,
    pub queue_seq: u64,
    pub live_seq: u64,
    #[serde(default)]
    pub memory_seq: u64,
    pub event_type: ElasticityEventType,
    pub pool_id: String,
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedulable_free_delta: Option<ElasticityResources>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_alert: Option<NodePressureAlert>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryAction {
    None,
    Grow,
    Shrink,
    PressureParkNeeded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryReportRequest {
    pub node_id: String,
    pub node_session: String,
    pub usage_bytes: u64,
    pub memory_limit_bytes: u64,
    pub memory_high_bytes: u64,
    #[serde(default)]
    pub high_event_triggered: bool,
    #[serde(default)]
    pub oom_events: u64,
    pub observed_at_unix_seconds: u64,
    #[serde(default)]
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryReportResponse {
    pub ok: bool,
    pub environment_id: String,
    pub action: MemoryAction,
    pub booked_bytes: u64,
    pub target_limit_bytes: u64,
    pub target_high_bytes: u64,
    pub node_accepting_allocations: bool,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryConfirmRequest {
    pub node_id: String,
    pub node_session: String,
    pub confirmed_limit_bytes: u64,
    pub confirmed_high_bytes: u64,
    #[serde(default)]
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryConfirmResponse {
    pub ok: bool,
    pub environment_id: String,
    pub booked_bytes: u64,
    pub durable_revision: u64,
}

/// Unique logical owner category per committed environment (`A` partition).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalOwner {
    Normal,
    Drain,
    Future,
    ParkedActive,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalActive {
    pub normal: ElasticityResources,
    pub drain: ElasticityResources,
    pub future: ElasticityResources,
    pub parked_active: ElasticityResources,
    pub total: ElasticityResources,
}

impl LogicalActive {
    pub fn add(&mut self, owner: LogicalOwner, demand: ElasticityResources) -> Result<()> {
        match owner {
            LogicalOwner::Normal => self.normal = self.normal.checked_add(demand)?,
            LogicalOwner::Drain => self.drain = self.drain.checked_add(demand)?,
            LogicalOwner::Future => self.future = self.future.checked_add(demand)?,
            LogicalOwner::ParkedActive => {
                self.parked_active = self.parked_active.checked_add(demand)?;
            }
        }
        self.total = self.total.checked_add(demand)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHoldView {
    pub reservation_id: String,
    pub environment_id: String,
    pub op_id: String,
    pub attempt: u32,
    pub role: String,
    pub stage: MigrationStage,
    pub exec: ElasticityResources,
    pub restore_peak: ElasticityResources,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticityNodeAdmission {
    pub scheduling_paused: bool,
    pub accepting_allocations: bool,
    pub routable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub admission_blockers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticityNodeView {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    pub pool_id: String,
    pub runtime_classes: Vec<String>,
    pub admission: ElasticityNodeAdmission,
    pub capacity: ElasticityResources,
    pub physical_held: ElasticityResources,
    pub physical_free: ElasticityResources,
    pub transient_peak_held: ElasticityResources,
    pub steady_free: ElasticityResources,
    pub occupancy_seq: u64,
    pub tombstoned: bool,
    pub source_refs: usize,
    pub target_refs: usize,
    pub holds: Vec<NodeHoldView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_drain_op_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tombstone: Option<NodeTombstone>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRequestView {
    pub tenant_env_key: String,
    pub environment_id: String,
    pub tenant_id: String,
    pub kind: String, // "normal" | "wake"
    pub request_id: String,
    pub runtime_class: String,
    pub exec: ElasticityResources,
    pub extra_peak: ElasticityResources,
    pub age_ms: u64,
    pub reserved: bool,
    pub exempt_pending_grace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolEnvironmentView {
    pub environment_id: String,
    pub tenant_id: String,
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_session: Option<String>,
    pub generation: u64,
    pub state: String,
    pub held: ElasticityResources,
    pub held_resources: ElasticityResources,
    pub migratable: bool,
    pub detached: bool,
    pub active_obligation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_reason: Option<ParkReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolElasticitySnapshot {
    pub pool_id: String,
    pub runtime: String,
    pub membership_revision: u64,
    pub demand_revision: u64,
    pub logical_active: LogicalActive,
    pub parked_active: ElasticityResources,
    pub parked_count: usize,
    pub dormant_count: usize,
    pub wake_count: usize,
    pub bridge_debt: ElasticityResources,
    pub transient_peak_held: ElasticityResources,
    pub ambiguous: bool,
    pub nodes: Vec<ElasticityNodeView>,
    pub pending: Vec<PendingRequestView>,
    pub active_drains: Vec<DrainLease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap_hint: Option<GapHint>,
    pub environment_owners: BTreeMap<String, LogicalOwner>,
    #[serde(default)]
    pub environments: Vec<PoolEnvironmentView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_migrations: Vec<MigrationRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticitySnapshot {
    pub cluster: String,
    pub schema: u32,
    pub epoch: u64,
    pub durable_revision: u64,
    pub queue_seq: u64,
    pub live_seq: u64,
    pub as_of: u64,
    pub complete: bool,
    pub queue_rebuilt: bool,
    pub pools: Vec<PoolElasticitySnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveDrainViewV3 {
    pub drain_op_id: String,
    pub mode: DrainMode,
    pub node_id: String,
    pub node_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    pub node_session: String,
    pub node_fence: u64,
    pub epoch: u64,
    pub expires_at_unix_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveMigrationViewV3 {
    pub op_id: String,
    pub attempt: u32,
    pub environment_id: String,
    pub target_node_id: String,
    pub target_node_session: String,
    pub stage: MigrationStage,
    pub target_exec_held: bool,
    pub target_peak_held: bool,
    pub exec: ElasticityResources,
    pub restore_peak: ElasticityResources,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticityNodeViewV3 {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    pub pool_id: String,
    pub runtime_classes: Vec<String>,
    pub admission: ElasticityNodeAdmission,
    pub emergency_headroom_bps: u32,
    pub emergency_headroom: ElasticityResources,
    pub capacity: ElasticityResources,
    pub schedulable_capacity: ElasticityResources,
    pub physical_held: ElasticityResources,
    pub migration_exec_reserved: ElasticityResources,
    pub transient_peak_held: ElasticityResources,
    pub held_resources: ElasticityResources,
    pub physical_free: ElasticityResources,
    pub steady_free: ElasticityResources,
    pub schedulable_free: ElasticityResources,
    pub emergency_used_bytes: u64,
    pub node_fence: u64,
    pub occupancy_seq: u64,
    pub memory_seq: u64,
    pub tombstoned: bool,
    pub blocked_non_migratable: bool,
    pub blocker_version: u64,
    pub source_refs: usize,
    pub target_refs: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_drain_op_id: Option<String>,
    pub holds: Vec<NodeHoldView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tombstone: Option<NodeTombstone>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolEnvironmentViewV3 {
    pub environment_id: String,
    pub tenant_id: String,
    pub node_id: Option<String>,
    pub node_session: Option<String>,
    pub generation: u64,
    pub state: String,
    pub held: ElasticityResources,
    pub held_resources: ElasticityResources,
    pub restore_peak_estimate: ElasticityResources,
    pub migratable: bool,
    pub detached: bool,
    pub active_obligation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_reason: Option<ParkReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolElasticitySnapshotV3 {
    pub pool_id: String,
    pub runtime: String,
    pub membership_revision: u64,
    pub demand_revision: u64,
    pub debt_seq: u64,
    pub logical_active: LogicalActive,
    pub parked_active: ElasticityResources,
    pub parked_count: usize,
    pub dormant_count: usize,
    pub wake_count: usize,
    pub bridge_debt: ElasticityResources,
    pub transient_peak_held: ElasticityResources,
    pub pool_future_free: ElasticityResources,
    pub max_restore: ElasticityResources,
    pub ambiguous: bool,
    pub nodes: Vec<ElasticityNodeViewV3>,
    pub pending: Vec<PendingRequestView>,
    pub active_drains: Vec<ActiveDrainViewV3>,
    #[serde(default)]
    pub pressure_alerts: Vec<NodePressureAlert>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap_hint: Option<GapHint>,
    pub environment_owners: BTreeMap<String, LogicalOwner>,
    #[serde(default)]
    pub environments: Vec<PoolEnvironmentViewV3>,
    #[serde(default)]
    pub active_migrations: Vec<ActiveMigrationViewV3>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticitySnapshotV3 {
    pub cluster: String,
    pub schema: u32,
    pub epoch: u64,
    pub durable_revision: u64,
    pub queue_seq: u64,
    pub live_seq: u64,
    pub as_of: u64,
    pub complete: bool,
    pub queue_rebuilt: bool,
    pub pools: Vec<PoolElasticitySnapshotV3>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryReportBatchItem {
    pub environment_id: String,
    pub assignment_id: String,
    pub generation: u64,
    pub runtime_id: String,
    pub node_id: String,
    pub node_session: String,
    pub sample_seq: u64,
    pub usage_bytes: u64,
    pub memory_limit_bytes: u64,
    pub memory_high_bytes: u64,
    #[serde(default)]
    pub high_event_triggered: bool,
    #[serde(default)]
    pub oom_events: u64,
    #[serde(default)]
    pub observed_at_unix_seconds: u64,
    pub observed_at_unix_ms: u64,
    pub epoch: u64,
    #[serde(default)]
    pub urgency: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryConfirmBatchItem {
    pub environment_id: String,
    pub assignment_id: String,
    pub generation: u64,
    pub runtime_id: String,
    pub node_id: String,
    pub node_session: String,
    pub target_seq: u64,
    pub confirmed_limit_bytes: u64,
    pub confirmed_high_bytes: u64,
    #[serde(default)]
    pub observed_current_bytes: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryBatchRequest {
    #[serde(default = "default_memory_batch_schema")]
    pub schema_version: u32,
    pub batch_id: String,
    pub node_id: String,
    pub node_session: String,
    pub epoch: u64,
    pub sent_at_unix_ms: u64,
    #[serde(default)]
    pub reports: Vec<MemoryReportBatchItem>,
    #[serde(default)]
    pub confirms: Vec<MemoryConfirmBatchItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_session_epoch: Option<u64>,
    #[serde(default)]
    pub include_pending_directives: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryReportResultItem {
    pub ok: bool,
    pub code: String,
    pub environment_id: String,
    pub generation: u64,
    pub sample_seq: u64,
    pub target_seq: u64,
    pub action: MemoryAction,
    pub booked_bytes: u64,
    pub target_limit_bytes: u64,
    pub target_high_bytes: u64,
    pub node_accepting_allocations: bool,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryConfirmResultItem {
    pub ok: bool,
    pub code: String,
    pub environment_id: String,
    pub generation: u64,
    pub target_seq: u64,
    pub previous_booked_bytes: u64,
    pub booked_bytes: u64,
    pub freed_bytes: u64,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingMemoryDirective {
    pub environment_id: String,
    pub assignment_id: String,
    pub generation: u64,
    pub target_seq: u64,
    pub action: MemoryAction,
    pub confirmed_limit_bytes: u64,
    pub confirmed_high_bytes: u64,
    pub target_limit_bytes: u64,
    pub target_high_bytes: u64,
    pub booked_bytes: u64,
    pub coordinator_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryBatchResponse {
    pub schema_version: u32,
    pub batch_id: String,
    pub node_id: String,
    pub node_session: String,
    pub epoch: u64,
    pub memory_seq: u64,
    pub durable_revision: u64,
    pub node_accepting_allocations: bool,
    #[serde(default)]
    pub report_results: Vec<MemoryReportResultItem>,
    #[serde(default)]
    pub confirm_results: Vec<MemoryConfirmResultItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_directives: Vec<PendingMemoryDirective>,
}

// --- C5 Authorized Executor Control-Plane APIs & Orchestrator Lease ---

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PauseCheckpointRequest {
    pub op_id: String,
    pub attempt: u32,
    pub epoch: u64,
    #[serde(default)]
    pub idempotency_key: String,
    #[serde(default)]
    pub expected_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_alias: Option<String>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PauseCheckpointResponse {
    pub ok: bool,
    pub environment_id: String,
    pub op_id: String,
    pub attempt: u32,
    pub checkpoint_id: String,
    pub storage_ref: String,
    pub manifest_digest: String,
    pub content_digest: String,
    pub pin_id: String,
    pub source_exit_proof: String,
    pub generation: u64,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreEnvironmentApiRequest {
    pub op_id: String,
    pub attempt: u32,
    pub epoch: u64,
    #[serde(default)]
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_ip: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readback_max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readback_high_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_ack_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_file: Option<String>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreEnvironmentApiResponse {
    pub ok: bool,
    pub op_id: String,
    pub attempt: u32,
    pub environment_id: String,
    pub target_node_id: String,
    pub target_node_session: String,
    pub target_runtime_id: String,
    pub target_ip: String,
    /// Authoritative ADX environment target generation (distinct from sandboxd cgroup lease!).
    #[serde(default)]
    pub target_generation: u64,
    /// `sandboxd` cgroup memory lease generation (distinct from ADX `target_generation`!).
    #[serde(default)]
    pub cgroup_lease_generation: u64,
    /// Backward-compatible alias for `cgroup_lease_generation`.
    pub lease_generation: u64,
    pub readback_max_bytes: u64,
    pub readback_high_bytes: u64,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationExecutionStatus {
    NotStarted,
    InFlight,
    RestoredVerified,
    AbortedDestroyed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationExecutionRecord {
    pub schema_version: u32,
    pub op_id: String,
    pub attempt: u32,
    pub environment_id: String,
    pub status: MigrationExecutionStatus,
    pub target_node_id: Option<String>,
    pub target_node_session: Option<String>,
    pub target_runtime_id: Option<String>,
    pub(crate) target_control_hash: Option<[u8; 32]>,
    pub target_ip: Option<String>,
    pub target_generation: Option<u64>,
    pub lease_generation: Option<u64>,
    pub readback_max_bytes: Option<u64>,
    pub readback_high_bytes: Option<u64>,
    pub checkpoint_receipt: Option<PauseCheckpointResponse>,
    pub shim_ack_generation: Option<u64>,
    pub shim_ack_at_ms: Option<u64>,
    pub drop_peak_verified: bool,
    pub drop_peak_readback_max_bytes: Option<u64>,
    pub drop_peak_readback_high_bytes: Option<u64>,
    pub drop_peak_applied_seq: Option<u64>,
    pub target_destroyed_proof: Option<String>,
    pub updated_at_ms: u64,
    pub durable_revision: u64,
}

impl<'de> Deserialize<'de> for MigrationExecutionRecord {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct WireDe {
            #[serde(default = "default_control_schema")]
            schema_version: u32,
            op_id: String,
            attempt: u32,
            environment_id: String,
            #[serde(default)]
            status: Option<MigrationExecutionStatus>,
            #[serde(default)]
            state: Option<MigrationExecutionStatus>,
            #[serde(default)]
            target_node_id: Option<String>,
            #[serde(default)]
            target_node_session: Option<String>,
            #[serde(default)]
            target_runtime_id: Option<String>,
            target_control_hash: Option<[u8; 32]>,
            #[serde(default)]
            target_ip: Option<String>,
            #[serde(default)]
            target_generation: Option<u64>,
            #[serde(default)]
            lease_generation: Option<u64>,
            #[serde(default)]
            readback_max_bytes: Option<u64>,
            #[serde(default)]
            readback_high_bytes: Option<u64>,
            #[serde(default)]
            checkpoint_receipt: Option<PauseCheckpointResponse>,
            #[serde(default)]
            shim_ack_generation: Option<u64>,
            #[serde(default)]
            shim_ack_at_ms: Option<u64>,
            #[serde(default)]
            drop_peak_verified: bool,
            #[serde(default)]
            drop_peak_readback_max_bytes: Option<u64>,
            #[serde(default)]
            drop_peak_readback_high_bytes: Option<u64>,
            #[serde(default)]
            drop_peak_applied_seq: Option<u64>,
            #[serde(default)]
            target_destroyed_proof: Option<String>,
            updated_at_ms: u64,
            durable_revision: u64,
        }
        let wire = WireDe::deserialize(deserializer)?;
        let status = match (wire.status, wire.state) {
            (Some(a), Some(b)) if a != b => {
                return Err(serde::de::Error::custom(
                    "conflicting status and state fields",
                ));
            }
            (Some(a), _) => a,
            (None, Some(b)) => b,
            (None, None) => return Err(serde::de::Error::missing_field("status")),
        };
        Ok(Self {
            schema_version: wire.schema_version,
            op_id: wire.op_id,
            attempt: wire.attempt,
            environment_id: wire.environment_id,
            status,
            target_node_id: wire.target_node_id,
            target_node_session: wire.target_node_session,
            target_runtime_id: wire.target_runtime_id,
            target_control_hash: wire.target_control_hash,
            target_ip: wire.target_ip,
            target_generation: wire.target_generation,
            lease_generation: wire.lease_generation,
            readback_max_bytes: wire.readback_max_bytes,
            readback_high_bytes: wire.readback_high_bytes,
            checkpoint_receipt: wire.checkpoint_receipt,
            shim_ack_generation: wire.shim_ack_generation,
            shim_ack_at_ms: wire.shim_ack_at_ms,
            drop_peak_verified: wire.drop_peak_verified,
            drop_peak_readback_max_bytes: wire.drop_peak_readback_max_bytes,
            drop_peak_readback_high_bytes: wire.drop_peak_readback_high_bytes,
            drop_peak_applied_seq: wire.drop_peak_applied_seq,
            target_destroyed_proof: wire.target_destroyed_proof,
            updated_at_ms: wire.updated_at_ms,
            durable_revision: wire.durable_revision,
        })
    }
}

impl Serialize for MigrationExecutionRecord {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct Wire<'a> {
            schema_version: u32,
            op_id: &'a str,
            attempt: u32,
            environment_id: &'a str,
            status: MigrationExecutionStatus,
            state: MigrationExecutionStatus,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_node_id: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_node_session: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_runtime_id: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_control_hash: &'a Option<[u8; 32]>,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_ip: &'a Option<String>,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_generation: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            cgroup_lease_generation: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            lease_generation: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            readback_max_bytes: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            readback_high_bytes: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            checkpoint_receipt: &'a Option<PauseCheckpointResponse>,
            #[serde(skip_serializing_if = "Option::is_none")]
            shim_ack_generation: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            shim_ack_at_ms: &'a Option<u64>,
            drop_peak_verified: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            drop_peak_readback_max_bytes: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            drop_peak_readback_high_bytes: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            drop_peak_applied_seq: &'a Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            target_destroyed_proof: &'a Option<String>,
            updated_at_ms: u64,
            durable_revision: u64,
        }
        Wire {
            schema_version: self.schema_version,
            op_id: &self.op_id,
            attempt: self.attempt,
            environment_id: &self.environment_id,
            status: self.status,
            state: self.status,
            target_node_id: &self.target_node_id,
            target_node_session: &self.target_node_session,
            target_runtime_id: &self.target_runtime_id,
            target_control_hash: &self.target_control_hash,
            target_ip: &self.target_ip,
            target_generation: &self.target_generation,
            cgroup_lease_generation: &self.lease_generation,
            lease_generation: &self.lease_generation,
            readback_max_bytes: &self.readback_max_bytes,
            readback_high_bytes: &self.readback_high_bytes,
            checkpoint_receipt: &self.checkpoint_receipt,
            shim_ack_generation: &self.shim_ack_generation,
            shim_ack_at_ms: &self.shim_ack_at_ms,
            drop_peak_verified: self.drop_peak_verified,
            drop_peak_readback_max_bytes: &self.drop_peak_readback_max_bytes,
            drop_peak_readback_high_bytes: &self.drop_peak_readback_high_bytes,
            drop_peak_applied_seq: &self.drop_peak_applied_seq,
            target_destroyed_proof: &self.target_destroyed_proof,
            updated_at_ms: self.updated_at_ms,
            durable_revision: self.durable_revision,
        }
        .serialize(serializer)
    }
}

impl MigrationExecutionRecord {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.op_id.trim().is_empty()
            || self.attempt == 0
            || self.environment_id.trim().is_empty()
        {
            return Err(Error::Unavailable(
                "corrupt migration execution record".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShimWakeRequest {
    pub op_id: String,
    pub attempt: u32,
    pub epoch: u64,
    #[serde(default)]
    pub idempotency_key: String,
    pub target_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_ack_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_ack_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_status_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u32>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShimWakeResponse {
    pub ok: bool,
    pub environment_id: String,
    pub op_id: String,
    pub attempt: u32,
    pub shim_ack_generation: u64,
    pub shim_ack_at_ms: u64,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DropPeakRequest {
    pub op_id: String,
    pub attempt: u32,
    pub epoch: u64,
    #[serde(default)]
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shim_ack_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec_memory_bytes: Option<u64>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DropPeakResponse {
    pub ok: bool,
    pub environment_id: String,
    pub op_id: String,
    pub attempt: u32,
    pub readback_memory_max_bytes: u64,
    pub readback_memory_high_bytes: u64,
    pub shim_ack_generation: u64,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortMigrationRequest {
    pub attempt: u32,
    pub epoch: u64,
    #[serde(default)]
    pub idempotency_key: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_destroyed_proof: Option<String>,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortMigrationResponse {
    pub ok: bool,
    pub op_id: String,
    pub attempt: u32,
    pub stage: MigrationStage,
    pub target_destroyed_proof: String,
    pub migration: MigrationRecord,
    pub durable_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewMigrationGrantRequest {
    pub attempt: u32,
    pub epoch: u64,
    #[serde(default)]
    pub idempotency_key: String,
    pub ttl_seconds: u64,
    #[serde(
        default,
        alias = "holder_id",
        alias = "owner_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub orch_lease_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orch_lease_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causal_prev: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewMigrationGrantResponse {
    pub ok: bool,
    pub op_id: String,
    pub attempt: u32,
    pub grant: MigrationGrantV2,
    pub migration: MigrationRecord,
    pub durable_revision: u64,
}

fn default_orch_lease_ttl_ms() -> u64 {
    30_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcquireOrchLeaseRequest {
    #[serde(default)]
    pub holder_id: String,
    #[serde(default, alias = "owner_id", skip_serializing_if = "Option::is_none")]
    pub orch_lease_owner: Option<String>,
    pub orch_lease_epoch: u64,
    pub epoch: u64,
    #[serde(default = "default_orch_lease_ttl_ms")]
    pub ttl_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
}

impl AcquireOrchLeaseRequest {
    /// Resolves `holder_id` / `orch_lease_owner` (W4 sends BOTH keys in the same JSON object!).
    pub fn effective_holder_id(&self) -> Result<&str> {
        let a = (!self.holder_id.trim().is_empty()).then_some(self.holder_id.trim());
        let b = self
            .orch_lease_owner
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (a, b) {
            (Some(x), Some(y)) if x != y => Err(Error::Conflict),
            (Some(x), _) => Ok(x),
            (None, Some(y)) => Ok(y),
            (None, None) => Err(Error::Invalid(
                "holder_id or orch_lease_owner required".into(),
            )),
        }
    }

    pub fn effective_ttl_ms(&self) -> u64 {
        if let Some(secs) = self.ttl_seconds {
            return secs.saturating_mul(1000);
        }
        self.ttl_ms
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestratorLeaseRecord {
    #[serde(default = "default_control_schema")]
    pub schema_version: u32,
    pub holder_id: String,
    pub orch_lease_epoch: u64,
    pub coordinator_epoch: u64,
    pub updated_at_ms: u64,
    #[serde(default)]
    pub expires_at_ms: u64,
}

impl OrchestratorLeaseRecord {
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.holder_id.trim().is_empty()
            || self.orch_lease_epoch == 0
        {
            return Err(Error::Unavailable(
                "corrupt orchestrator lease record".into(),
            ));
        }
        Ok(())
    }
}

/// R11 Unified 19-field causal audit event schema (Contract §二).
/// All 19 fields are always serialized (inapplicable fields serialize explicitly as `null`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausalAuditEvent {
    pub run_id: String,
    pub producer: String,
    pub producer_instance_id: String,
    pub epoch: u64,
    pub seq: u64,
    pub prev_epoch_tail_seq: Option<u64>,
    pub ts_mono_ms: u64,
    pub op_id: Option<String>,
    pub attempt: Option<u32>,
    pub env_id: Option<String>,
    pub generation: Option<u64>,
    pub turn_id: Option<String>,
    pub node_id: Option<String>,
    pub node_session: Option<String>,
    pub before_resources: Option<serde_json::Value>,
    pub after_resources: Option<serde_json::Value>,
    pub reason: String,
    pub evidence_ref: Option<String>,
    pub causal_prev: Vec<String>,
}

pub fn canonical_digest<T: Serialize>(value: &T) -> Result<String> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| Error::Invalid("elasticity payload digest serialization failed".into()))?;
    Ok(format!("{:x}", Sha256::digest(&bytes)))
}

/// Returns true iff `value` is a strict 64-character lowercase hexadecimal SHA-256 string,
/// matching `adx-response-proxy`'s `digest()` validator (`migration_v2.go`).
pub fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Returns true if a 64-hex string is a trivial placeholder (e.g. `64×c`, `64×0`, `64×a`,
/// or <= 2 distinct hex characters).
pub fn is_placeholder_sha256_hex(value: &str) -> bool {
    if !is_sha256_hex(value) {
        return false;
    }
    let bytes = value.as_bytes();
    let first = bytes[0];
    bytes.iter().all(|&b| b == first)
}

/// Normalize any checkpoint digest or source retirement proof into a canonical
/// 64-character lowercase hexadecimal SHA-256 digest:
/// - Already 64 hex chars (with optional `sha256:` prefix) -> stripped & lowercased
/// - Any other text (e.g. `"detached:<manifest>"`, `"pin-..."`) -> `hex(SHA-256(trimmed))`
pub fn normalize_sha256_hex(raw: &str) -> String {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("sha256:")
        .or_else(|| trimmed.strip_prefix("SHA256:"))
        .unwrap_or(trimmed);
    if stripped.len() == 64 && stripped.bytes().all(|b| b.is_ascii_hexdigit()) {
        return stripped.to_ascii_lowercase();
    }
    format!("{:x}", Sha256::digest(trimmed.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resources_checked_add_and_rounding_boundaries() {
        let demand = ElasticityResources::from_demand(Resources {
            cpu_millis: 1500,
            memory_bytes: 1_048_577, // 1 MiB + 1 byte -> rounds UP to 2 MiB
            disk_bytes: 0,
        });
        assert_eq!(demand.memory_mib_compat, 2);
        let supply = ElasticityResources::from_supply(Resources {
            cpu_millis: 4000,
            memory_bytes: 2 * 1_048_576 + 1023, // rounds DOWN to 2 MiB
            disk_bytes: 0,
        });
        assert_eq!(supply.memory_mib_compat, 2);
        assert!(supply.fits(demand));
        let overflow = ElasticityResources {
            cpu_milli: u64::MAX,
            ..ElasticityResources::ZERO
        };
        assert!(overflow.checked_add(demand).is_err());
    }

    #[test]
    fn migration_stage_enforces_strict_monotonicity_and_post_seal_irreversibility() {
        use MigrationStage::*;
        assert!(Selected.can_transition_to(Reserved, false));
        assert!(Reserved.can_transition_to(Aborted, false));
        assert!(Reserved.can_transition_to(DispatchIntent, false));
        assert!(!DispatchIntent.can_transition_to(Aborted, false));
        assert!(DispatchIntent.can_transition_to(Aborted, true));
        assert!(DispatchIntent.can_transition_to(Sealed, false));
        // Once Sealed, Aborted is permanently forbidden even with evidence.
        assert!(!Sealed.can_transition_to(Aborted, false));
        assert!(!Sealed.can_transition_to(Aborted, true));
        assert!(!CheckpointPublished.can_transition_to(Aborted, true));
        assert!(!SourceRetired.can_transition_to(Aborted, true));
        // Forward chain
        assert!(Sealed.can_transition_to(CheckpointPublished, false));
        assert!(CheckpointPublished.can_transition_to(SourceRetired, false));
        assert!(SourceRetired.can_transition_to(Parked, false));
        assert!(Parked.can_transition_to(Restoring, false));
        assert!(Restoring.can_transition_to(RunningBound, false));
        assert!(RunningBound.can_transition_to(Settled, false));
        // Unknown requires explicit evidence to resolve
        assert!(Sealed.can_transition_to(Unknown, false));
        assert!(!Unknown.can_transition_to(CheckpointPublished, false));
        assert!(Unknown.can_transition_to(CheckpointPublished, true));
        // Terminal stages cannot transition
        assert!(!Settled.can_transition_to(Unknown, true));
        assert!(!Aborted.can_transition_to(Reserved, true));
    }

    #[test]
    fn logical_active_conserves_single_attribution_total() {
        let env_a = ElasticityResources::from_exact(1000, 2 * 1_048_576, 0);
        let env_b = ElasticityResources::from_exact(2000, 4 * 1_048_576, 0);
        let mut active = LogicalActive::default();
        active.add(LogicalOwner::Normal, env_a).unwrap();
        active.add(LogicalOwner::ParkedActive, env_b).unwrap();
        assert_eq!(active.total.cpu_milli, 3000);
        assert_eq!(active.total.memory_bytes, 6 * 1_048_576);
        assert_eq!(active.normal.cpu_milli, 1000);
        assert_eq!(active.parked_active.cpu_milli, 2000);
    }

    #[test]
    fn detached_storage_validation_rejects_local_or_regressed_generation() {
        let mut detached = DetachedStorage {
            schema_version: 1,
            source_identity: SourceIdentity {
                node_id: "node-a".into(),
                node_uid: Some("uid-a".into()),
                node_session: "sess-a".into(),
                assignment_id: "env-1:node-a:3".into(),
                runtime_id: "env-1-g3".into(),
                generation: 3,
            },
            storage_alias: "shared-jfs".into(),
            manifest: "/shared/env-1/g3/manifest.json".into(),
            expiry: Some(9_999_999_999),
            pin: "pin-1".into(),
            generation_floor: 3,
            pool_id: Some("pool-1".into()),
            detached_at_unix_seconds: Some(100),
            drain_op_id: Some("drain-1".into()),
            pressure_id: None,
            reservation_id: None,
            active_obligation: true,
            park_reason: Some(ParkReason::BootGap),
        };
        assert!(detached.validate("node-a", 3).is_ok());
        assert!(detached.validate("node-b", 3).is_err());
        assert!(detached.validate("node-a", 4).is_err());
        detached.storage_alias = "local".into();
        assert!(detached.validate("node-a", 3).is_err());
    }

    #[test]
    fn detached_storage_deserializes_legacy_record_without_park_reason() {
        let legacy = serde_json::json!({
            "schema_version": 1,
            "source_identity": {
                "node_id": "node-a",
                "node_uid": "uid-a",
                "node_session": "sess-a",
                "assignment_id": "env-1:node-a:3",
                "runtime_id": "env-1-3",
                "generation": 3
            },
            "storage_alias": "shared-jfs",
            "manifest": "/shared/env-1/g3/manifest.json",
            "expiry": 9999999999u64,
            "pin": "pin-1",
            "generation_floor": 3,
            "pool_id": "pool-1",
            "detached_at_unix_seconds": 100,
            "drain_op_id": "drain-1",
            "active_obligation": true
        });
        let decoded: DetachedStorage = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded.park_reason, None);
        assert!(decoded.active_obligation);
        assert!(decoded.validate("node-a", 3).is_ok());
    }

    #[test]
    fn normalize_sha256_hex_enforces_64_lowercase_hex_contract() {
        let valid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert!(is_sha256_hex(valid));
        assert_eq!(normalize_sha256_hex(valid), valid);
        assert_eq!(
            normalize_sha256_hex(&format!("sha256:{}", valid.to_ascii_uppercase())),
            valid
        );
        let detached = normalize_sha256_hex("detached:/shared/env-1/manifest.json");
        assert!(is_sha256_hex(&detached));
        assert_eq!(detached.len(), 64);
        assert!(!detached.starts_with("detached:"));
    }
}
