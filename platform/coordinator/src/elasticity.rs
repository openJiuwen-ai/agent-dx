//! Phase 1 cluster elasticity domain models, single-attribution snapshot types,
//! Redis single-authority DrainLease, MigrationGrantV2, DetachedStorage, and NodeTombstone.
use adx_core::{Error, Resources, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const ELASTICITY_SCHEMA_VERSION: u32 = 2;
pub const CONTROL_RECORD_SCHEMA_VERSION: u32 = 1;
pub const MIGRATION_GRANT_SCHEMA_VERSION: u32 = 2;
pub const MAX_GAP_HINT_TTL_SECONDS: u64 = 600;
pub const MAX_BORROW_RATIO_BPS: u32 = 10_000;
pub const DEFAULT_EMERGENCY_HEADROOM_BPS: u32 = 1_500;

fn default_control_schema() -> u32 {
    CONTROL_RECORD_SCHEMA_VERSION
}

fn default_grant_schema() -> u32 {
    MIGRATION_GRANT_SCHEMA_VERSION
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
    pub instance_id: Option<String>,
    pub incarnation: String,
    pub fence: u64,
    pub op_id: String,
    pub retired_at_unix_seconds: u64,
    pub expected_occupancy_seq: u64,
    pub coordinator_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_digest: Option<String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetireNodeRequest {
    pub op_id: String,
    #[serde(default)]
    pub cluster_id: String,
    #[serde(default)]
    pub pool_id: String,
    pub node_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub node_session: String,
    pub incarnation: String,
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub expected_occupancy_seq: u64,
    pub fence: u64,
}

impl RetireNodeRequest {
    pub fn payload_digest(&self, node_id: &str) -> Result<String> {
        canonical_digest(&(
            node_id,
            &self.op_id,
            &self.cluster_id,
            &self.pool_id,
            &self.node_uid,
            &self.instance_id,
            &self.node_session,
            &self.incarnation,
            self.expected_occupancy_seq,
            self.fence,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetireNodeReceipt {
    pub tombstone: NodeTombstone,
    pub revision: u64,
    pub already_retired: bool,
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
    pub instance_id: Option<String>,
    pub node_session: String,
    pub epoch: u64,
    pub fence: u64,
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
    pub epoch: u64,
    pub ttl_seconds: u64,
    pub future_free: ElasticityResources,
    pub max_borrow_ratio_bps: u32,
    #[serde(default)]
    pub newly_ready_nodes: Vec<String>,
    pub updated_at_unix_seconds: u64,
    pub expires_at_unix_seconds: u64,
}

impl GapHint {
    pub fn active(&self, now_unix_seconds: u64) -> bool {
        now_unix_seconds < self.expires_at_unix_seconds
    }

    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CONTROL_RECORD_SCHEMA_VERSION
            || self.pool_id.trim().is_empty()
            || self.ttl_seconds == 0
            || self.ttl_seconds > MAX_GAP_HINT_TTL_SECONDS
            || self.max_borrow_ratio_bps > MAX_BORROW_RATIO_BPS
        {
            return Err(Error::Unavailable("corrupt gap hint record".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutGapHintRequest {
    #[serde(default)]
    pub cluster_id: String,
    pub pool_id: String,
    #[serde(default)]
    pub epoch: u64,
    pub ttl_seconds: u64,
    pub future_free: ElasticityResources,
    #[serde(default = "default_borrow_ratio_bps")]
    pub max_borrow_ratio_bps: u32,
    #[serde(default)]
    pub newly_ready_nodes: Vec<String>,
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
        !self.stage.is_terminal() && self.stage.holds_target_ref() && self.target_exec_held
    }

    pub fn transient_peak_held(&self) -> ElasticityResources {
        if !self.stage.is_terminal() && self.target_peak_held && self.stage.holds_transient_peak() {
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
    /// Explicitly release transient restore peak when transitioning into steady running.
    #[serde(default)]
    pub release_peak: bool,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ElasticityEventType {
    CapacityFreed,
    NodeReady,
    DrainUpdated,
    GapHintUpdated,
    StateChanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticityEvent {
    pub epoch: u64,
    pub durable_revision: u64,
    pub queue_seq: u64,
    pub live_seq: u64,
    pub event_type: ElasticityEventType,
    pub pool_id: String,
    pub node_id: String,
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
