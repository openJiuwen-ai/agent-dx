//! Environment, runtime, and resource contracts shared by the control plane.

pub mod access_control;
pub mod admission;
pub mod checkpoint;
pub mod egress_ca;
pub mod inline_access;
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
pub mod oversubscription;
pub mod probes;
pub mod redis_url;
pub mod runtime;
pub mod scheduling;
pub mod secret_storage;
pub mod volumes;

use scheduling::{DeviceAllocation, DeviceLedger, DeviceRequest};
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

/// Encodes a validated Platform tenant identifier as an ASCII-safe HTTP header value
/// for `x-adx-tenant`.
///
/// Visible ASCII bytes other than `%` are kept literal; `%`, spaces, and non-ASCII
/// UTF-8 bytes are uppercase percent-encoded (`%XX`). Returns [`Error::Invalid`] if
/// `tenant` fails [`is_valid_tenant_id`].
pub fn encode_delegated_tenant_header(tenant: &str) -> Result<String> {
    use std::fmt::Write as _;

    if !is_valid_tenant_id(tenant) {
        return Err(Error::Invalid("invalid tenant identifier".into()));
    }
    let mut encoded = String::with_capacity(tenant.len());
    for &byte in tenant.as_bytes() {
        if byte.is_ascii_graphic() && byte != b'%' {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(&mut encoded, "%{byte:02X}");
        }
    }
    Ok(encoded)
}

/// Decodes an `x-adx-tenant` HTTP header value and validates the decoded UTF-8
/// tenant identifier against [`is_valid_tenant_id`].
///
/// Trims surrounding HTTP OWS (` ` and `\t`), decodes `%XX` escape sequences (rejecting
/// malformed escapes), and also accepts raw UTF-8 bytes so direct HTTP callers are
/// preserved. Validation runs after decoding so encoded path traversal or control
/// characters are rejected.
pub fn decode_delegated_tenant_header(raw: &[u8]) -> Option<String> {
    let start = raw.iter().position(|byte| !matches!(byte, b' ' | b'\t'))?;
    let end = raw.iter().rposition(|byte| !matches!(byte, b' ' | b'\t'))?;
    let trimmed = &raw[start..=end];
    if trimmed.len() > MAX_TENANT_ID_BYTES * 3 {
        return None;
    }
    let mut decoded = Vec::with_capacity(trimmed.len());
    let mut index = 0;
    while index < trimmed.len() {
        let byte = trimmed[index];
        if byte == b'%' {
            let hi = decode_hex_nibble(*trimmed.get(index + 1)?)?;
            let lo = decode_hex_nibble(*trimmed.get(index + 2)?)?;
            decoded.push((hi << 4) | lo);
            index += 3;
        } else {
            decoded.push(byte);
            index += 1;
        }
        if decoded.len() > MAX_TENANT_ID_BYTES {
            return None;
        }
    }
    let tenant = String::from_utf8(decoded).ok()?;
    is_valid_tenant_id(&tenant).then_some(tenant)
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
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
    /// Static inline egress access configuration. Presence marks the
    /// environment egress-managed for its whole lifetime; it travels with
    /// the spec through checkpoint and resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<inline_access::EnvironmentAccessConfig>,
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
    /// Only unambiguous static runsc allocations are eligible for adoption.
    /// Preserve the saved specification and the current hard ceiling. The old
    /// hold stays charged until a verified shrink, even when usage is low.
    pub fn static_runsc_bounds(&self) -> Option<(u64, u64)> {
        let old = self.resources.memory_bytes;
        let ceiling = self.execution.limits.memory_bytes.max(old);
        (self.runtime_class == "runsc"
            && self.snapshot_id.is_none()
            && !self.is_elastic_memory()
            && !self.execution.demand_admission
            && old > 0
            && old.is_multiple_of(MEMORY_PAGE_SIZE_BYTES)
            && ceiling.is_multiple_of(MEMORY_PAGE_SIZE_BYTES))
        .then_some((old.min(64 << 20), ceiling))
    }
    /// Ceiling memory quota (maximum allowed limit for this environment).
    pub fn ceiling_memory_bytes(&self) -> u64 {
        self.resources.memory_bytes
    }

    /// Initial birth memory quota; defaults to ceiling for traditional static sandboxes.
    pub fn birth_memory_bytes(&self) -> u64 {
        self.execution
            .birth_memory_bytes
            .unwrap_or(self.resources.memory_bytes)
    }

    /// Minimum shrink floor memory quota; defaults to birth memory quota.
    pub fn floor_memory_bytes(&self) -> u64 {
        self.execution
            .floor_memory_bytes
            .unwrap_or_else(|| self.birth_memory_bytes())
    }

    /// Whether explicit elastic working-set memory bounds are configured.
    pub fn is_elastic_memory(&self) -> bool {
        self.execution.birth_memory_bytes.is_some() || self.execution.floor_memory_bytes.is_some()
    }

    /// Only the pool cgroup accounts for CPU and memory on these leases.
    /// Old demand specs with explicit elastic bounds keep their saved semantics.
    pub fn metered(&self) -> bool {
        self.execution.demand_admission && !self.is_elastic_memory()
    }

    /// Queue and placement use the same transient estimate. Never persist this
    /// as a request or change the execution limits.
    pub fn scheduling_demand(&self, estimate: admission::Startup) -> Resources {
        if !self.metered() {
            return self.admission_resources();
        }
        let footprint = estimate.bounded(self.resources.cpu_millis, self.resources.memory_bytes);
        Resources {
            cpu_millis: footprint.cpu_millis,
            memory_bytes: footprint.memory_bytes,
            disk_bytes: self.resources.disk_bytes,
        }
    }

    pub fn admits(&self, budget: Resources) -> bool {
        (!self.metered() || (budget.cpu_millis != 0 && budget.memory_bytes != 0))
            && self.admission_resources().fits(&budget)
    }

    /// Initial admission resources (`birth_memory_bytes` for elastic sandboxes,
    /// identical to `self.resources` for traditional static sandboxes).
    pub fn admission_resources(&self) -> Resources {
        if self.metered() {
            return Resources {
                disk_bytes: self.resources.disk_bytes,
                ..Default::default()
            };
        }
        Resources {
            memory_bytes: self.birth_memory_bytes(),
            ..self.resources
        }
    }

    /// Configure explicit elastic memory birth and floor bounds (both `<= ceiling`).
    pub fn with_elastic_memory(mut self, birth_memory_bytes: u64, floor_memory_bytes: u64) -> Self {
        self.execution.birth_memory_bytes = Some(birth_memory_bytes);
        self.execution.floor_memory_bytes = Some(floor_memory_bytes);
        self
    }

    /// Compare assignment configuration, excluding the mutable network policy.
    /// Ownership and revision checks remain the caller's responsibility.
    pub fn matches_immutable_fields(&self, other: &Self) -> bool {
        let mut expected = self.clone();
        expected.execution.network = other.execution.network.clone();
        expected == *other
    }

    pub fn custom_rootfs(&self) -> bool {
        self.execution.rootfs.is_some() || !self.image.is_empty()
    }

    pub fn execd_bind(&self) -> Option<&runtime_profile::Bootstrap> {
        let bootstrap = &self.runtime_profile.as_ref()?.bootstrap;
        (bootstrap.r#type == "bind").then_some(bootstrap)
    }

    /// Starts from snapshots and Coordinator recovery placements keep
    /// the captured bootstrap. Only fresh VM starts may use the node's drive.
    pub fn restoring_runtime(&self) -> bool {
        self.scheduling.recovering || self.snapshot_id.is_some()
    }

    pub fn vm_bootstrap(&self) -> Option<&str> {
        let boot = &self.runtime_profile.as_ref()?.bootstrap;
        (runtime_profile::uses_vm_bootstrap(&self.runtime_class) && boot.r#type == "erofs")
            .then_some(boot.root.as_str())
    }

    /// Keep the packaged path in the profile. Only runsc splits the guest mount.
    pub fn envd_bind(&self) -> Option<&runtime_profile::RuntimeProfile> {
        self.envd.as_ref()?;
        self.runtime_profile.as_ref().filter(|p| {
            self.runtime_class == "runsc"
                && p.bootstrap.r#type == "bind"
                && p.env.get("ADX_ENVD_PATH").map(String::as_str)
                    == Some("/__adx/usr/local/bin/envd")
        })
    }

    /// Required guest services configured for this execution. Service-specific
    /// readiness and version checks belong to the runtime service owner.
    pub fn required_services(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.envd.iter().map(|_| "envd")
    }

    pub fn validate(&self) -> Result<()> {
        if self.execution.demand_admission
            && (self.runtime_class != "runsc"
                || self.execution.limits.cpu_millis == 0
                || self.execution.limits.memory_bytes == 0
                || self.execution.birth_memory_bytes.is_none()
                    != self.execution.floor_memory_bytes.is_none()
                || (self.metered()
                    && self.execution.limits.cpu_millis != self.resources.cpu_millis)
                || self.execution.limits.memory_bytes != self.resources.memory_bytes
                || self.execution.limits.cpu_millis < self.resources.cpu_millis
                || !self
                    .resources
                    .memory_bytes
                    .is_multiple_of(MEMORY_PAGE_SIZE_BYTES)
                || !self
                    .birth_memory_bytes()
                    .is_multiple_of(MEMORY_PAGE_SIZE_BYTES))
        {
            return Err(Error::Invalid("inconsistent dynamic runsc bounds".into()));
        }
        if let Some(envd) = &self.envd {
            envd.validate_execution(&self.execution)?;
        }
        if let Some(access) = &self.access {
            access.validate()?;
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
            let bind = environment.bootstrap.r#type == "bind";
            if bind {
                if self.runtime_class != environment.rootfs.runtime_class {
                    return Err(Error::Invalid("Execd bind runtime mismatch".into()));
                }
                let envd = self.envd_bind().is_some();
                if self.custom_rootfs() && self.required_services().next().is_some() && !envd {
                    return Err(Error::Invalid(
                        "Execd-only bind cannot supply additional guest services".into(),
                    ));
                }
            }
            if (bind || self.vm_bootstrap().is_some())
                && self.execution.mounts.iter().any(|mount| {
                    let path = std::path::Path::new(&mount.target);
                    std::iter::once(environment.bootstrap.target.as_str())
                        .chain(bind.then_some("/__adx_init"))
                        .chain(self.envd_bind().map(|_| "/__envd"))
                        .any(|target| {
                            path.starts_with(target)
                                || std::path::Path::new(target).starts_with(path)
                        })
                })
            {
                return Err(Error::Invalid(
                    "mount conflicts with a platform bootstrap directory".into(),
                ));
            }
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

/// Standard Linux memory page size (4 KiB) used for strict cgroup alignment.
pub const MEMORY_PAGE_SIZE_BYTES: u64 = 4096;
/// Maximum allowed node-level emergency memory headroom in basis points (50%).
pub const MAX_EMERGENCY_HEADROOM_BPS: u32 = 5_000;

/// Align `bytes` UP to the nearest 4 KiB page boundary (saturating on overflow).
pub const fn align_up_page(bytes: u64) -> u64 {
    if bytes == 0 {
        return 0;
    }
    let rem = bytes % MEMORY_PAGE_SIZE_BYTES;
    if rem == 0 {
        bytes
    } else {
        bytes.saturating_add(MEMORY_PAGE_SIZE_BYTES - rem)
    }
}

/// Align `bytes` DOWN to the nearest 4 KiB page boundary.
pub const fn align_down_page(bytes: u64) -> u64 {
    (bytes / MEMORY_PAGE_SIZE_BYTES) * MEMORY_PAGE_SIZE_BYTES
}

/// Single-point floor arithmetic for memory-only emergency headroom `(0, h, 0)`:
/// `N_mem = floor(G_mem * (10000 - h) / 10000)` and `R_mem = G_mem - N_mem`,
/// guaranteeing `N_mem + R_mem == G_mem` exact byte conservation.
pub const fn split_emergency_headroom_memory(
    gross_memory_bytes: u64,
    headroom_bps: u32,
) -> (u64, u64) {
    let clamped = if headroom_bps > MAX_EMERGENCY_HEADROOM_BPS {
        MAX_EMERGENCY_HEADROOM_BPS
    } else {
        headroom_bps
    };
    let schedulable =
        ((gross_memory_bytes as u128 * (10_000u128 - clamped as u128)) / 10_000u128) as u64;
    let headroom = gross_memory_bytes - schedulable;
    (schedulable, headroom)
}

/// In-memory accounting. A resource observation updates capacity, never usage.
#[derive(Debug)]
pub struct ResourceLedger {
    pacer: admission::Pacer,
    load: Option<admission::Load>,
    // A covered execution remains marked until release, including across
    // adxlet reconciliation. Runtime transfers move this marker atomically.
    starts: BTreeMap<String, Option<(Resources, Option<u64>)>>,
    warming: BTreeMap<String, std::time::Instant>,
    returning: BTreeMap<String, (admission::Startup, u64, std::time::Instant)>,
    capacity: Resources,
    used: Resources,
    reservations: BTreeMap<String, Resources>,
    emergency_headroom_bps: u32,
}

impl ResourceLedger {
    pub fn new(capacity: Resources) -> Self {
        Self {
            capacity,
            used: Resources::default(),
            reservations: BTreeMap::new(),
            load: None,
            pacer: admission::Pacer::default(),
            starts: BTreeMap::new(),
            warming: BTreeMap::new(),
            returning: BTreeMap::new(),
            emergency_headroom_bps: 0,
        }
    }
    pub fn set_capacity(&mut self, capacity: Resources) {
        self.capacity = capacity;
    }
    pub fn set_emergency_headroom_bps(&mut self, bps: u32) {
        self.emergency_headroom_bps = bps.min(MAX_EMERGENCY_HEADROOM_BPS);
    }
    pub fn emergency_headroom_bps(&self) -> u32 {
        self.emergency_headroom_bps
    }
    pub fn emergency_headroom_bytes(&self) -> u64 {
        split_emergency_headroom_memory(self.capacity.memory_bytes, self.emergency_headroom_bps).1
    }
    pub fn schedulable_capacity(&self) -> Resources {
        let (schedulable_mem, _) = split_emergency_headroom_memory(
            self.capacity.memory_bytes,
            self.emergency_headroom_bps,
        );
        Resources {
            memory_bytes: schedulable_mem,
            ..self.capacity
        }
    }
    pub fn capacity(&self) -> Resources {
        self.capacity
    }
    pub fn used(&self) -> Resources {
        self.used
    }
    pub fn reservation(&self, id: &str) -> Option<Resources> {
        self.reservations.get(id).copied()
    }
    /// Whether this concrete execution already contributes to resource usage.
    pub fn contains(&self, id: &str) -> bool {
        self.reservations.contains_key(id)
    }
    /// Configure before accepting samples. No token is charged for a queue probe.
    pub fn set_pacing(&mut self, mode: admission::Pacing) {
        if self.pacer.mode != mode {
            self.pacer = admission::Pacer::default();
            self.pacer.mode = mode;
        }
    }

    /// Merge disjoint chunks of the same parent observation without refreshing its TTL.
    /// Drops vanished holds, and older samples cannot reopen a pressured node.
    pub fn observe_load<'a>(
        &mut self,
        mut next: admission::Load,
        leaves: impl IntoIterator<Item = (&'a str, u64)>,
    ) {
        next.apply_pacing(self.pacer.mode);
        let mut duplicate = false;
        if let Some(old) = self.load.as_mut() {
            if next.stamp_ms < old.stamp_ms {
                return;
            }
            if next.stamp_ms == old.stamp_ms {
                duplicate = true;
                next.blocked |= old.blocked;
                next.cpu_millis = next.cpu_millis.max(old.cpu_millis);
                next.current_bytes = next.current_bytes.max(old.current_bytes);
                if old.stale() {
                    return;
                }
                next.covered = std::mem::take(&mut old.covered);
                next.received = old.received;
            }
        }
        if !duplicate || next.blocked {
            self.pacer.observe(self.capacity.cpu_millis, &next);
        }
        self.warming
            .retain(|_, t| t.elapsed() < std::time::Duration::from_secs(1));
        for (id, bytes) in leaves {
            if let Some(start) = self.starts.get_mut(id) {
                if bytes == 0
                    || next.stale()
                    || next.current_bytes == 0
                    || start
                        .as_ref()
                        .is_some_and(|(_, stamp)| stamp.is_some_and(|t| next.stamp_ms <= t))
                {
                    continue;
                }
                *start = None;
                next.covered.insert(id.to_owned(), bytes);
                continue;
            }
            if self.warming.contains_key(id)
                && (self.pacer.mode == admission::Pacing::Off || bytes == 0)
            {
                continue;
            }
            if self.reservations.contains_key(id) {
                next.covered.insert(id.to_owned(), bytes);
            }
        }
        if !self.returning.is_empty() {
            let now = std::time::Instant::now();
            self.returning.retain(|_, (_, _, until)| *until > now);
        }
        self.load = Some(next);
    }
    pub fn load_ready(&self) -> bool {
        self.load.as_ref().is_some_and(|l| !l.stale() && !l.blocked)
    }
    pub fn charged(&self) -> Resources {
        let mut total = self
            .load
            .as_ref()
            .map_or(self.used, |l| l.charge(self.used, &self.reservations));
        for (start, _) in self.starts.values().flatten() {
            total.cpu_millis = total.cpu_millis.saturating_add(start.cpu_millis);
            total.memory_bytes = total.memory_bytes.saturating_add(start.memory_bytes);
        }
        total
    }

    /// Start with a hardware-derived share until the pool has resident samples.
    /// A pressure stop still blocks admission independently of this estimate.
    pub fn has_resident_sample(&self) -> bool {
        self.load
            .as_ref()
            .is_some_and(|l| !l.stale() && !l.covered.is_empty() && l.current_bytes > 0)
    }
    pub fn startup(&self) -> admission::Startup {
        if let Some(load) = self.load.as_ref().filter(|l| !l.stale()) {
            let count = load.covered.len() as u64;
            if count > 0 && load.current_bytes > 0 {
                return admission::Startup {
                    cpu_millis: load.cpu_millis.div_ceil(count).max(1),
                    memory_bytes: load.current_bytes.div_ceil(count),
                };
            }
        }
        let cap = self.schedulable_capacity();
        let shares = cap.cpu_millis.div_ceil(1000).saturating_add(1);
        admission::Startup {
            cpu_millis: (cap.cpu_millis / shares).max(1),
            memory_bytes: (cap.memory_bytes / shares).max(1),
        }
    }

    pub fn fits_start(&self, spec: &EnvironmentSpec, available: Resources) -> bool {
        spec.admits(available)
            && (!spec.metered() || spec.scheduling_demand(self.startup()).fits(&available))
    }

    /// Call under the reservation lock, after successful device allocation.
    /// No wall-clock expiry. Only a newer observation or release retires it.
    pub fn track_start(&mut self, id: &str, spec: &EnvironmentSpec) {
        if spec.metered() && self.contains(id) && !self.starts.contains_key(id) {
            let demand = spec.scheduling_demand(self.startup());
            self.starts.insert(
                id.to_owned(),
                Some((demand, self.load.as_ref().map(|l| l.stamp_ms))),
            );
        }
    }
    /// One guard per resident execution. New information replaces a prediction,
    /// never the live ledger or an outstanding startup hold.
    pub fn guard_return(
        &mut self,
        id: &str,
        peak: admission::Startup,
        bps: u64,
        until: std::time::Instant,
    ) -> bool {
        if !self.load_ready()
            || !self
                .load
                .as_ref()
                .is_some_and(|l| l.covered.contains_key(id))
        {
            return false;
        }
        self.returning
            .insert(id.into(), (peak, bps.min(10000), until));
        true
    }
    pub fn available(&self) -> Resources {
        let mut cap = self.schedulable_capacity();
        if let Some(load) = &self.load {
            if load.stale() || load.blocked {
                return Resources::default();
            }
            cap.cpu_millis = cap.cpu_millis.saturating_sub(cap.cpu_millis.div_ceil(10));
        }
        cap.saturating_sub(self.charged())
    }

    /// Budget for a new demand start. Never mutate reported load or reservations.
    pub fn demand_budget(&self) -> admission::StartBudget {
        let measured = self.available();
        let paced = if self.pacer.ready() && self.load_ready() {
            measured
        } else {
            Resources::default()
        };
        let admitted = if self.pacer.mode == admission::Pacing::Predictive {
            paced.saturating_sub(self.return_pressure())
        } else {
            paced
        };
        admission::StartBudget {
            measured,
            paced,
            admitted,
        }
    }

    /// Spend once, under the same lock as a successful new reservation.
    pub fn started_demand(&mut self) {
        self.pacer.spend();
    }

    /// Complete snapshots supersede prior hints in predictive mode.
    pub fn clear_return_forecasts(&mut self) {
        self.returning.clear();
    }

    /// Advisory demand, never charged to a reservation.
    pub fn return_pressure(&self) -> Resources {
        let mut pressure = Resources::default();
        if let Some(load) = &self.load {
            let now = std::time::Instant::now();
            for (id, (peak, bps, until)) in &self.returning {
                if *until <= now {
                    continue;
                }
                let (Some(used), Some(hold)) = (load.covered.get(id), self.reservations.get(id))
                else {
                    continue;
                };
                let weighted = |x: u64| (u128::from(x) * u128::from(*bps)).div_ceil(10000) as u64;
                let gap = peak
                    .memory_bytes
                    .saturating_sub(hold.memory_bytes.max(*used));
                pressure.cpu_millis = pressure
                    .cpu_millis
                    .saturating_add(weighted(peak.cpu_millis));
                pressure.memory_bytes = pressure.memory_bytes.saturating_add(weighted(gap));
            }
        }
        pressure
    }
    /// Update an existing reservation's scalar resources (e.g. dynamic memory grow/shrink).
    /// When `allow_headroom` is true, running sandboxes may burst into `emergency_headroom`
    /// up to full physical `capacity`; shrinking always succeeds and frees capacity.
    pub fn replace(
        &mut self,
        id: &str,
        new_resources: Resources,
        allow_headroom: bool,
    ) -> Result<()> {
        new_resources.validate()?;
        let old = *self.reservations.get(id).ok_or(Error::NotFound)?;
        if old == new_resources {
            return Ok(());
        }
        let next_used = self.used.saturating_sub(old).checked_add(new_resources)?;
        if new_resources.cpu_millis > old.cpu_millis
            || new_resources.memory_bytes > old.memory_bytes
            || new_resources.disk_bytes > old.disk_bytes
        {
            let cap = if allow_headroom {
                self.capacity
            } else {
                self.schedulable_capacity()
            };
            if (self.load.is_none() && !next_used.fits(&cap))
                || (new_resources.cpu_millis > old.cpu_millis
                    && next_used.cpu_millis > cap.cpu_millis)
                || (new_resources.memory_bytes > old.memory_bytes
                    && next_used.memory_bytes > cap.memory_bytes)
                || (new_resources.disk_bytes > old.disk_bytes
                    && next_used.disk_bytes > cap.disk_bytes)
            {
                return Err(Error::NoCapacity);
            }
        }
        self.reservations.insert(id.into(), new_resources);
        self.used = next_used;
        Ok(())
    }
    // A replay needs no scalar write, but may still repair missing device ownership.
    fn next_usage(
        &self,
        id: &str,
        resources: Resources,
        check_capacity: bool,
    ) -> Result<Option<Resources>> {
        if resources.cpu_millis != 0 || resources.memory_bytes != 0 {
            resources.validate()?;
        }
        if let Some(existing) = self.reservations.get(id) {
            return if *existing == resources {
                Ok(None)
            } else {
                Err(Error::Conflict)
            };
        }
        if check_capacity && !resources.fits(&self.available()) {
            return Err(Error::NoCapacity);
        }
        self.used.checked_add(resources).map(Some)
    }

    fn record(&mut self, id: &str, resources: Resources, next: Option<Resources>) {
        if let Some(used) = next {
            self.reservations.insert(id.into(), resources);
            if self.load.is_some() {
                self.warming.insert(id.into(), std::time::Instant::now());
            }
            self.used = used;
        }
    }

    pub fn reserve(&mut self, id: &str, resources: Resources) -> Result<()> {
        resources.validate()?;
        let next = self.next_usage(id, resources, true)?;
        self.record(id, resources, next);
        Ok(())
    }
    pub fn release(&mut self, id: &str) -> Result<()> {
        let resources = self.reservations.remove(id).ok_or(Error::NotFound)?;
        self.used = self.used.saturating_sub(resources);
        self.starts.remove(id);
        self.warming.remove(id);
        self.returning.remove(id);
        if let Some(load) = &mut self.load {
            load.covered.remove(id);
        }
        Ok(())
    }
    /// Rebuild authoritative usage even after a capacity reduction.
    pub fn restore(&mut self, id: &str, resources: Resources) -> Result<()> {
        let next = self.next_usage(id, resources, false)?;
        self.record(id, resources, next);
        Ok(())
    }

    /// Reject invalid, conflicting or unavailable resources without changing either ledger.
    pub fn reserve_with_devices(
        &mut self,
        devices: &mut DeviceLedger,
        id: &str,
        resources: Resources,
        requests: &[DeviceRequest],
        allocated: &[DeviceAllocation],
    ) -> Result<()> {
        let next = self.next_usage(id, resources, true)?;
        devices.reserve(id, requests, allocated)?;
        self.record(id, resources, next);
        Ok(())
    }

    /// Restore existing usage regardless of current capacity or device health.
    /// Invalid allocations, conflicting ownership and overflow leave both ledgers intact.
    pub fn restore_with_devices(
        &mut self,
        devices: &mut DeviceLedger,
        id: &str,
        resources: Resources,
        allocated: &[DeviceAllocation],
    ) -> Result<()> {
        let next = self.next_usage(id, resources, false)?;
        devices.restore(id, allocated)?;
        self.record(id, resources, next);
        Ok(())
    }

    /// Return NotFound without releasing either side if one entry is missing.
    pub fn release_with_devices(&mut self, devices: &mut DeviceLedger, id: &str) -> Result<()> {
        let (owner, resources) = self.reservations.remove_entry(id).ok_or(Error::NotFound)?;
        if let Err(error) = devices.release(id) {
            self.reservations.insert(owner, resources);
            return Err(error);
        }
        self.used = self.used.saturating_sub(resources);
        self.starts.remove(id);
        self.warming.remove(id);
        self.returning.remove(id);
        if let Some(load) = &mut self.load {
            load.covered.remove(id);
        }
        Ok(())
    }

    /// Move a local hold to its runtime without re-admission. Missing holds or
    /// conflicting runtime reservations leave both owners unchanged.
    pub fn transfer_with_devices(
        &mut self,
        devices: &mut DeviceLedger,
        from: &str,
        to: &str,
    ) -> Result<()> {
        let resources = *self.reservations.get(from).ok_or(Error::NotFound)?;
        let target = self.reservations.get(to);
        if target.is_some_and(|old| *old != resources) {
            return Err(Error::Conflict);
        }
        devices.transfer(from, to)?;
        if from != to {
            if target.is_some() {
                // The runtime was already charged for the same resources.
                self.used = self.used.saturating_sub(resources);
            } else {
                self.reservations.insert(to.into(), resources);
            }
            self.reservations.remove(from);
            self.returning.remove(from);
            if let Some(start) = self.starts.remove(from) {
                self.starts.entry(to.to_owned()).or_insert(start);
            }
            if let Some(t) = self.warming.remove(from) {
                self.warming.entry(to.to_owned()).or_insert(t);
            }
            if let Some(load) = &mut self.load {
                load.covered.remove(from);
            }
        }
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
    /// SHA-256 of this execution's Execd bearer token. Pending records have no credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_token_hash: Option<[u8; 32]>,
}

/// The backend's terminal observation for one execution, retained before cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeFailure {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_failure: Option<probes::ProbeFailure>,
    pub reason: RuntimeFailureReason,
    pub exit_code: Option<i32>,
    pub message: String,
    /// Set exactly when reason is WorkspaceQuotaExceeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<WorkspaceQuota>,
}

/// External quota evidence carried by a workspace quota termination; it is
/// supplied by the requesting monitor and retained verbatim, not recomputed.
/// Boundary validation (canonical host_path, byte bounds, positive sample
/// time) happens where the termination request is parsed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceQuota {
    pub host_path: String,
    pub quota_bytes: u64,
    pub usage_bytes: u64,
    pub sampled_at_unix_millis: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RuntimeFailureReason {
    OomKilled,
    Exited,
    RuntimeStopped,
    Missing,
    ProbeFailed,
    DeadlineExceeded,
    WorkspaceQuotaExceeded,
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
    fn paired_accounting_preserves_replays_and_partial_entries() {
        use scheduling::{DeviceAllocation, DeviceKind, DeviceLedger, DeviceRequest};
        let mut scalar = ResourceLedger::new(r(2));
        let mut cards = DeviceLedger::default();
        let request = [DeviceRequest {
            kind: DeviceKind::Gpu,
            model: None,
            count: 1,
        }];
        let gpu = [DeviceAllocation {
            kind: DeviceKind::Gpu,
            id: 3,
            model: "card".into(),
        }];
        scalar.reserve("old", r(1)).unwrap();
        assert_eq!(
            scalar.reserve_with_devices(&mut cards, "old", r(1), &request, &gpu),
            Err(Error::NoCapacity)
        );
        assert_eq!(
            scalar.release_with_devices(&mut cards, "old"),
            Err(Error::NotFound)
        );
        assert!(scalar.contains("old"));
        assert_eq!(scalar.used(), r(1));
        cards.restore("other", &gpu).unwrap();
        assert_eq!(
            scalar.restore_with_devices(&mut cards, "old", r(1), &gpu),
            Err(Error::Conflict)
        );
        assert_eq!(
            scalar.restore_with_devices(&mut cards, "new", r(1), &gpu),
            Err(Error::Conflict)
        );
        assert!(!scalar.contains("new"));
        assert_eq!(
            scalar.release_with_devices(&mut cards, "other"),
            Err(Error::NotFound)
        );
        assert_eq!(cards.allocated().collect::<Vec<_>>(), vec![&gpu[0]]);
        cards.release("other").unwrap();
        scalar.set_capacity(r(0));
        for _ in 0..2 {
            scalar
                .restore_with_devices(&mut cards, "old", r(1), &gpu)
                .unwrap();
        }
        assert_eq!(scalar.used(), r(1));
        assert_eq!(
            scalar.restore_with_devices(&mut cards, "old", r(2), &[]),
            Err(Error::Conflict)
        );
        assert_eq!(
            scalar.restore_with_devices(&mut cards, "overflow", r(u64::MAX), &[]),
            Err(Error::NoCapacity)
        );
        assert_eq!(cards.release("overflow"), Err(Error::NotFound));
        scalar.release_with_devices(&mut cards, "old").unwrap();
        assert_eq!(
            scalar.release_with_devices(&mut cards, "old"),
            Err(Error::NotFound)
        );
        assert_eq!(scalar.used(), r(0));
        assert_eq!(cards.allocated().count(), 0);
    }

    #[test]
    fn transfer_merges_an_identical_runtime_charge_but_rejects_a_conflict() {
        let mut scalar = ResourceLedger::new(r(3));
        let mut cards = DeviceLedger::default();
        for (id, amount) in [("runtime", 2), ("hold", 1)] {
            scalar
                .reserve_with_devices(&mut cards, id, r(amount), &[], &[])
                .unwrap();
        }
        assert_eq!(
            scalar.transfer_with_devices(&mut cards, "hold", "runtime"),
            Err(Error::Conflict)
        );
        assert_eq!(scalar.used(), r(3));
        scalar.release_with_devices(&mut cards, "runtime").unwrap();
        scalar
            .restore_with_devices(&mut cards, "runtime", r(1), &[])
            .unwrap();
        scalar
            .transfer_with_devices(&mut cards, "hold", "runtime")
            .unwrap();
        assert_eq!(scalar.used(), r(1));
        assert!(!scalar.contains("hold"));
        assert!(cards.held("hold").is_none());
        scalar.release_with_devices(&mut cards, "runtime").unwrap();
        assert_eq!(scalar.used(), r(0));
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

    #[test]
    fn delegated_tenant_header_round_trips_unicode_and_rejects_encoded_traversal() {
        let len_256 = "a".repeat(MAX_TENANT_ID_BYTES);
        for (tenant, expected_encoded) in [
            ("team-a", Some("team-a")),
            ("org:team", Some("org:team")),
            ("team@example.com", Some("team@example.com")),
            ("100%team", Some("100%25team")),
            ("team a", Some("team%20a")),
            ("租户甲", Some("%E7%A7%9F%E6%88%B7%E7%94%B2")),
            ("café", Some("caf%C3%A9")),
            (len_256.as_str(), None),
        ] {
            let encoded = encode_delegated_tenant_header(tenant).unwrap();
            assert!(encoded.is_ascii());
            if let Some(expected) = expected_encoded {
                assert_eq!(encoded, expected);
            }
            assert_eq!(
                decode_delegated_tenant_header(encoded.as_bytes()).as_deref(),
                Some(tenant)
            );
        }

        assert_eq!(
            decode_delegated_tenant_header("租户甲".as_bytes()).as_deref(),
            Some("租户甲")
        );
        assert_eq!(
            decode_delegated_tenant_header(b"  caf\xc3\xa9\t").as_deref(),
            Some("café")
        );

        let len_257 = "a".repeat(MAX_TENANT_ID_BYTES + 1);
        let unicode_258 = "租".repeat(86);
        let unicode_258_encoded = unicode_258
            .as_bytes()
            .iter()
            .map(|b| format!("%{b:02X}"))
            .collect::<String>();
        for invalid in [
            b"".as_slice(),
            b"  ",
            b"%2E%2E",
            b"..%2Fescape",
            b"a%5Cb",
            b"%20team",
            b"team%0Aid",
            b"%ZZ",
            b"100%",
            b"%FF",
            &[0xFF, 0xFE],
            len_257.as_bytes(),
            unicode_258.as_bytes(),
            unicode_258_encoded.as_bytes(),
        ] {
            assert_eq!(
                decode_delegated_tenant_header(invalid),
                None,
                "expected invalid header {invalid:?}"
            );
        }

        for invalid in ["", "..", "a/b", len_257.as_str(), unicode_258.as_str()] {
            assert!(encode_delegated_tenant_header(invalid).is_err());
        }
    }

    #[test]
    fn emergency_headroom_single_point_floor_matches_golden_v3() {
        // 48 GiB with 1500 bps -> N_mem = 43,808,666,419, R_mem = 7,730,941,133
        let gross = 51_539_607_552u64;
        let (sched, headroom) = split_emergency_headroom_memory(gross, 1500);
        assert_eq!(sched, 43_808_666_419);
        assert_eq!(headroom, 7_730_941_133);
        assert_eq!(sched + headroom, gross);

        let mut ledger = ResourceLedger::new(Resources {
            cpu_millis: 30_000,
            memory_bytes: gross,
            disk_bytes: 107_374_182_400,
        });
        ledger.set_emergency_headroom_bps(1500);
        assert_eq!(ledger.schedulable_capacity().memory_bytes, 43_808_666_419);
        assert_eq!(ledger.emergency_headroom_bytes(), 7_730_941_133);
        assert_eq!(ledger.schedulable_capacity().cpu_millis, 30_000);
        assert_eq!(ledger.schedulable_capacity().disk_bytes, 107_374_182_400);

        // Cap at 5000 bps.
        ledger.set_emergency_headroom_bps(8000);
        assert_eq!(ledger.emergency_headroom_bps(), MAX_EMERGENCY_HEADROOM_BPS);
        assert_eq!(align_up_page(0), 0);
        assert_eq!(align_up_page(1), 4096);
        assert_eq!(align_up_page(4096), 4096);
        assert_eq!(align_up_page(4097), 8192);
        assert_eq!(align_down_page(493_921_239), 493_920_256);
        assert_eq!(align_down_page(246_960_619), 246_960_128);
        assert_eq!(align_down_page(987_842_478), 987_840_512);
    }
}
