//! Environment, runtime, and resource contracts shared by the control plane.

pub mod checkpoint;
pub mod lifecycle;
pub mod runtime_profile;
pub mod snapshot_preparation;
pub mod snapshots;
pub use checkpoint::{
    runtime_id, runtime_id_for_revision, runtime_revision, valid_runtime_id, CheckpointArtifact,
    CheckpointCleanup, CompletedOperation, LifecycleKind, RestorePoint, MAX_RUNTIME_ID_BYTES,
};
pub mod envd;
pub mod environment_control;
pub mod execution;
pub mod observation;
pub mod probes;
pub mod redis_url;
pub mod runtime;
pub mod scheduling;
pub mod volumes;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("capability not supported: {0}")]
    UnsupportedCapability(UnsupportedCapability),
    #[error("request conflicts with existing state")]
    Conflict,
    #[error("snapshot is in use by sandboxes {sandbox_ids:?} or templates {template_ids:?}")]
    SnapshotInUse {
        sandbox_ids: Vec<String>,
        template_ids: Vec<String>,
    },
    #[error("insufficient resources or node admission closed")]
    NoCapacity,
    #[error("snapshot admission revision changed")]
    SnapshotAdmissionStale,
    #[error("waiting for Volume {0}")]
    VolumeBusy(String),
    #[error("record not found")]
    NotFound,
    #[error("dependency unavailable: {0}")]
    Unavailable(String),
    #[error("deadline exceeded: {0}")]
    DeadlineExceeded(String),
    #[error("response deadline exceeded: {0}")]
    ResponseTimeout(String),
    #[error("workload probe failed: {0:?}")]
    ProbeFailed(probes::ProbeFailure),
    #[error("{message}")]
    BackendFailure {
        code: BackendFailureCode,
        message: String,
    },
}

/// Backend failure categories retained across control-plane boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendFailureCode {
    Cancelled,
    Unknown,
    InvalidArgument,
    DeadlineExceeded,
    NotFound,
    AlreadyExists,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Aborted,
    OutOfRange,
    Unimplemented,
    Internal,
    Unavailable,
    DataLoss,
    Unauthenticated,
}

/// Runtime capability that a lifecycle operation requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsupportedCapability {
    CheckpointRestore,
}

impl UnsupportedCapability {
    /// Stable identifier carried in control-plane status metadata.
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::CheckpointRestore => "checkpoint_restore",
        }
    }

    /// Decode a status-metadata capability identifier.
    pub fn from_wire_name(value: &str) -> Option<Self> {
        match value {
            "checkpoint_restore" => Some(Self::CheckpointRestore),
            _ => None,
        }
    }
}

impl std::fmt::Display for UnsupportedCapability {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.wire_name())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Maximum byte length accepted for a Platform tenant identifier.
pub const MAX_TENANT_ID_BYTES: usize = 256;

/// Returns whether `value` is a valid Platform tenant identifier across
/// credential issuance, delegated service authentication, and storage paths.
///
/// A valid tenant identifier is 1..=256 bytes, has no leading or trailing
/// whitespace, contains no control characters or path separators (`/` or `\`),
/// and is neither `.` nor `..`.
pub fn is_valid_tenant_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_TENANT_ID_BYTES
        && value.trim() == value
        && !matches!(value, "." | "..")
        && !value
            .chars()
            .any(|ch| ch.is_control() || ch == '/' || ch == '\\')
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resources {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
}

impl Resources {
    /// Validate a resource request. Observed node capacities may contain zeros.
    pub fn validate(&self) -> Result<()> {
        if self.cpu_millis == 0 || self.memory_bytes == 0 {
            return Err(Error::Invalid("CPU and memory must be positive".into()));
        }
        Ok(())
    }

    pub fn fits(&self, available: &Self) -> bool {
        self.cpu_millis <= available.cpu_millis
            && self.memory_bytes <= available.memory_bytes
            && self.disk_bytes <= available.disk_bytes
    }

    pub fn saturating_sub(self, other: Self) -> Self {
        Self {
            cpu_millis: self.cpu_millis.saturating_sub(other.cpu_millis),
            memory_bytes: self.memory_bytes.saturating_sub(other.memory_bytes),
            disk_bytes: self.disk_bytes.saturating_sub(other.disk_bytes),
        }
    }

    fn checked_add(self, other: Self) -> Result<Self> {
        let add = |a: u64, b: u64| a.checked_add(b).ok_or(Error::NoCapacity);
        Ok(Self {
            cpu_millis: add(self.cpu_millis, other.cpu_millis)?,
            memory_bytes: add(self.memory_bytes, other.memory_bytes)?,
            disk_bytes: add(self.disk_bytes, other.disk_bytes)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envd: Option<envd::EnvdServiceConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_policy: Option<environment_control::RunPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<environment_control::EnvironmentCompatibility>,
    #[serde(default)]
    pub runtime_profile: Option<runtime_profile::RuntimeProfile>,
    #[serde(default)]
    pub snapshot_id: Option<String>,
    #[serde(default)]
    pub lifecycle: lifecycle::LifecyclePolicy,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub id: String,
    pub tenant_id: String,
    pub image: String,
    pub runtime_class: String,
    pub resources: Resources,
    pub priority: i32,
    #[serde(default)]
    pub scheduling: scheduling::SchedulingPolicy,
    #[serde(default)]
    pub execution: execution::ExecutionOptions,
}

impl EnvironmentSpec {
    /// Compare assignment configuration, excluding the mutable network policy.
    /// Ownership and revision checks remain the caller's responsibility.
    pub fn matches_immutable_fields(&self, other: &Self) -> bool {
        let mut expected = self.clone();
        expected.execution.network = other.execution.network.clone();
        expected == *other
    }

    /// Required guest services configured for this execution. Service-specific
    /// readiness and version checks belong to the runtime service owner.
    pub fn required_services(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.envd.iter().map(|_| "envd")
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(envd) = &self.envd {
            envd.validate()?;
            envd.validate_execution(&self.execution)?;
        }
        if let Some(compatibility) = &self.compatibility {
            compatibility.validate()?;
        }
        if let Some(run_policy) = &self.run_policy {
            run_policy.validate()?;
        }
        for (name, value) in [
            ("id", &self.id),
            ("tenant", &self.tenant_id),
            ("runtime", &self.runtime_class),
        ] {
            if value.trim().is_empty() {
                return Err(Error::Invalid(format!("{name} is required")));
            }
        }
        if let Some(environment) = &self.runtime_profile {
            environment.validate()?;
        } else if self.image.trim().is_empty() && self.execution.rootfs.is_none() {
            return Err(Error::Invalid(
                "image or runtime environment is required".into(),
            ));
        }
        if self.snapshot_id.is_some() && self.execution.user.is_some() {
            return Err(Error::Invalid(
                "tool identity cannot override a snapshot".into(),
            ));
        }
        self.lifecycle.validate()?;
        self.resources.validate()?;
        self.scheduling.validate()?;
        self.execution.validate(&self.resources)
    }
}

/// In-memory accounting. A resource observation updates capacity, never usage.
#[derive(Debug, Clone)]
pub struct ResourceLedger {
    capacity: Resources,
    used: Resources,
    reservations: BTreeMap<String, Resources>,
}

impl ResourceLedger {
    pub fn new(capacity: Resources) -> Self {
        Self {
            capacity,
            used: Resources::default(),
            reservations: BTreeMap::new(),
        }
    }
    pub fn set_capacity(&mut self, capacity: Resources) {
        self.capacity = capacity;
    }
    pub fn capacity(&self) -> Resources {
        self.capacity
    }
    pub fn used(&self) -> Resources {
        self.used
    }
    /// Whether this concrete execution already contributes to resource usage.
    pub fn contains(&self, id: &str) -> bool {
        self.reservations.contains_key(id)
    }
    pub fn available(&self) -> Resources {
        self.capacity.saturating_sub(self.used)
    }
    pub fn reserve(&mut self, id: &str, resources: Resources) -> Result<()> {
        resources.validate()?;
        if let Some(existing) = self.reservations.get(id) {
            return if *existing == resources {
                Ok(())
            } else {
                Err(Error::Conflict)
            };
        }
        if !resources.fits(&self.available()) {
            return Err(Error::NoCapacity);
        }
        self.used = self.used.checked_add(resources)?;
        self.reservations.insert(id.into(), resources);
        Ok(())
    }
    pub fn release(&mut self, id: &str) -> Result<()> {
        let resources = self.reservations.remove(id).ok_or(Error::NotFound)?;
        self.used = self.used.saturating_sub(resources);
        Ok(())
    }
    /// Rebuild authoritative usage after restart. Existing usage may exceed a
    /// newly reduced capacity; retain it and make new admission fail closed.
    pub fn restore(&mut self, id: &str, resources: Resources) -> Result<()> {
        resources.validate()?;
        if let Some(old) = self.reservations.get(id) {
            return if *old == resources {
                Ok(())
            } else {
                Err(Error::Conflict)
            };
        }
        self.used = self.used.checked_add(resources)?;
        self.reservations.insert(id.into(), resources);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnvironmentState {
    Pending,
    Starting,
    Running,
    Pausing,
    Paused,
    Resuming,
    Deleting,
    Deleted,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Start,
    Ready,
    Pause,
    Checkpointed,
    Resume,
    Rollback,
    Delete,
    Removed,
    Fail,
}

impl EnvironmentState {
    /// Pure transition rules; only the node controller applies these events.
    pub fn apply(self, event: Event) -> Result<Self> {
        use EnvironmentState::*;
        use Event::*;
        match (self, event) {
            (Pending | Failed, Start) => Ok(Starting),
            (Starting | Resuming, Ready) => Ok(Running),
            (Running, Pause) => Ok(Pausing),
            (Pausing, Checkpointed) => Ok(Paused),
            (Paused, Resume) => Ok(Resuming),
            (Pausing, Rollback) => Ok(Running),
            (Resuming, Rollback) => Ok(Paused),
            (Pending | Starting | Running | Pausing | Paused | Resuming | Failed, Delete) => {
                Ok(Deleting)
            }
            (Deleting, Removed) => Ok(Deleted),
            (Starting | Running | Pausing | Paused | Resuming | Deleting, Fail) => Ok(Failed),
            _ => Err(Error::Conflict),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assignment {
    pub environment_id: String,
    pub node_id: String,
    pub shard_id: usize,
    pub generation: u64,
    #[serde(default)]
    pub devices: Vec<scheduling::DeviceAllocation>,
}

/// One concrete node-local realization of an Environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Runtime {
    pub id: String,
    pub ip: Option<std::net::IpAddr>,
}

/// The backend's terminal observation for one execution, retained before cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeFailure {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_failure: Option<probes::ProbeFailure>,
    pub reason: RuntimeFailureReason,
    pub exit_code: Option<i32>,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RuntimeFailureReason {
    OomKilled,
    Exited,
    RuntimeStopped,
    Missing,
    ProbeFailed,
    DeadlineExceeded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<observation::ExecutionObservation>,
    #[serde(default)]
    pub failure: Option<RuntimeFailure>,
    #[serde(default)]
    pub restart_attempts: u32,
    #[serde(default)]
    pub restart_pending: bool,
    pub spec: EnvironmentSpec,
    pub assignment: Assignment,
    pub state: EnvironmentState,
    pub revision: u64,
    pub runtime: Runtime,
    /// Failed does not imply cleanup. Keep capacity reserved while this is true.
    pub resources_held: bool,
    #[serde(default)]
    pub checkpoint: Option<RestorePoint>,
    /// Files used or reserved by the execution, independently of its latest recovery point.
    /// Size zero reserves an incomplete capture; such inputs are never eligible for restore.
    #[serde(default)]
    pub execution_artifacts: Vec<CheckpointArtifact>,
    /// Borrowed reusable snapshot; it is not an Environment-owned anonymous checkpoint.
    #[serde(default)]
    pub snapshot_source: Option<RestorePoint>,
    #[serde(default)]
    pub last_operation: Option<CompletedOperation>,
}

#[cfg(test)]
mod tests {
    use super::*;
    fn r(n: u64) -> Resources {
        Resources {
            cpu_millis: n,
            memory_bytes: n,
            disk_bytes: n,
        }
    }

    #[test]
    fn capacity_refresh_does_not_erase_allocations() {
        let mut ledger = ResourceLedger::new(r(10));
        ledger.reserve("a", r(8)).unwrap();
        ledger.set_capacity(r(4));
        assert_eq!(ledger.available(), r(0));
        assert_eq!(ledger.reserve("b", r(1)), Err(Error::NoCapacity));
        ledger.release("a").unwrap();
        assert_eq!(ledger.available(), r(4));
    }

    #[test]
    fn reservation_is_atomic_at_numeric_limits() {
        let mut ledger = ResourceLedger::new(r(u64::MAX));
        ledger.reserve("a", r(u64::MAX)).unwrap();
        assert_eq!(ledger.reserve("b", r(1)), Err(Error::NoCapacity));
        assert_eq!(ledger.used(), r(u64::MAX));
        assert_eq!(ledger.reserve("a", r(1)), Err(Error::Conflict));
    }

    #[test]
    fn lifecycle_cannot_publish_running_before_start_or_revive_deleted() {
        assert_eq!(
            EnvironmentState::Pending.apply(Event::Ready),
            Err(Error::Conflict)
        );
        assert_eq!(
            EnvironmentState::Deleted.apply(Event::Start),
            Err(Error::Conflict)
        );
        assert_eq!(
            EnvironmentState::Starting.apply(Event::Ready),
            Ok(EnvironmentState::Running)
        );
    }

    #[test]
    fn tenant_id_validation_allows_standard_identities_and_rejects_traversal() {
        let len_129 = "a".repeat(129);
        let len_256 = "a".repeat(MAX_TENANT_ID_BYTES);
        for valid in [
            "team-a",
            "dynamic-tenant.1",
            "org:team",
            "team@example.com",
            len_129.as_str(),
            len_256.as_str(),
        ] {
            assert!(is_valid_tenant_id(valid), "expected valid tenant {valid}");
        }

        let len_257 = "a".repeat(MAX_TENANT_ID_BYTES + 1);
        for invalid in [
            "",
            " ",
            " team",
            "team ",
            ".",
            "..",
            "../escape",
            "a/b",
            "a\\b",
            "team\nid",
            "team\0id",
            len_257.as_str(),
        ] {
            assert!(
                !is_valid_tenant_id(invalid),
                "expected invalid tenant {invalid:?}"
            );
        }
    }
}
