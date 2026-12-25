//! Native Rust WP-1B `DynamicMemoryController`: single-writer decision loop for elastic memory.
//!
//! Responsibilities (v3.1 contract):
//! 1. Persistent single-writer binding `(node_id, node_session, boot_id, assignment_id,
//!    generation, runtime_id, sandbox_id, target_seq)` with monotonic `writer_epoch` fencing
//!    on takeover and cross-restart low-water window reset + handshake (`!calibrated => no shrink`).
//! 2. `sandboxd` `Stats` sampling (`250 ms` + `high_events` delta fast-path) with monotonic
//!    millisecond low-water hysteresis (`shrink=600, target=780, grow=860, high=920`).
//! 3. Native mTLS gRPC `ReportMemoryBatch` chunked strictly `<= 256 KiB` with `node_session` check.
//! 4. Strict accounting ordering:
//!    - `grow`: debit local `ResourceLedger` BEFORE `UpdateMemoryLimits`; on partial failure
//!      retain `max(old_booked, effective_max, target)`.
//!    - `shrink`: `UpdateMemoryLimits` kernel readback BEFORE Coordinator confirm and local credit;
//!      on partial failure retain `max(old_booked, effective_max)` and never credit.
//! 5. Local pressure fallback via `UpdateMemoryLimits(freeze=true)` verifying real `frozen 1`
//!    readback, with staged thaw by safety margin (`max_thaw_batch_size`, never thaw-all) and
//!    bounded freeze-hold escalation (never infinite freeze).

use crate::sandboxd::{
    elastic_high_bytes, memory_update_payload_digest, proto as sb_pb, ElasticMemoryCapabilities,
    Sandboxd, DEFAULT_ELASTIC_HIGH_PER_MILLE,
};
use crate::Adxlet;
use adx_core::{EnvironmentRecord, Error, Result, MEMORY_PAGE_SIZE_BYTES};
use adx_protocol::control as pb;
use adx_transport::rpc::RpcChannel;
use async_trait::async_trait;
use futures_util::stream::{self, StreamExt};
use prost::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

/// Maximum encoded byte size of a single `MemoryBatchRequest` (256 KiB).
pub const MAX_MEMORY_BATCH_BYTES: usize = 262_144;

/// Bounded concurrency for `sandboxd.Stats` and `UpdateMemoryLimits` fan-out (Bug R2-8).
const SANDBOXD_RPC_CONCURRENCY: usize = 24;

/// Independent high-priority freeze-deadline watchdog cadence (Bug R2-8).
const FREEZE_WATCHDOG_INTERVAL_MS: u64 = 100;

/// Proactive headstart before `max_freeze_hold_ms` so real kernel frozen duration stays strictly <= bound.
const FREEZE_DEADLINE_HEADSTART_MS: u64 = 350;

/// Default post-thaw cooldown preventing immediate re-freeze thrashing (Bug R2-5).
pub const DEFAULT_FREEZE_REENTRY_COOLDOWN_MS: u64 = 3_000;

fn default_freeze_reentry_cooldown_ms() -> u64 {
    DEFAULT_FREEZE_REENTRY_COOLDOWN_MS
}

fn read_cgroup_memory_current(dir: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(dir.join("memory.current")).ok()?;
    text.trim().parse::<u64>().ok()
}

/// Configuration for the native `DynamicMemoryController` (backward-compatible optional section
/// in `adxlet` config).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct DynamicMemoryConfig {
    pub enabled: bool,
    pub sample_interval_ms: u64,
    pub shrink_per_mille: u16,
    pub target_per_mille: u16,
    pub grow_per_mille: u16,
    pub high_per_mille: u16,
    pub low_water_duration_ms: u64,
    pub low_water_min_samples: u32,
    pub max_batch_bytes: usize,
    pub max_batch_items: usize,
    pub max_freeze_hold_ms: u64,
    pub thaw_safety_margin_bytes: u64,
    pub max_thaw_batch_size: usize,
    #[serde(default = "default_freeze_reentry_cooldown_ms")]
    pub freeze_reentry_cooldown_ms: u64,
    pub state_file: Option<PathBuf>,
}

impl Default for DynamicMemoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sample_interval_ms: 250,
            shrink_per_mille: 600,
            target_per_mille: 780,
            grow_per_mille: 860,
            high_per_mille: DEFAULT_ELASTIC_HIGH_PER_MILLE,
            low_water_duration_ms: 10_000,
            low_water_min_samples: 5,
            max_batch_bytes: MAX_MEMORY_BATCH_BYTES,
            max_batch_items: 128,
            max_freeze_hold_ms: 30_000,
            thaw_safety_margin_bytes: 128 * 1024 * 1024,
            max_thaw_batch_size: 1,
            freeze_reentry_cooldown_ms: DEFAULT_FREEZE_REENTRY_COOLDOWN_MS,
            state_file: None,
        }
    }
}

impl DynamicMemoryConfig {
    pub fn validate(&self) -> Result<()> {
        if self.sample_interval_ms == 0
            || self.shrink_per_mille == 0
            || self.shrink_per_mille >= self.target_per_mille
            || self.target_per_mille >= self.grow_per_mille
            || self.grow_per_mille > self.high_per_mille
            || self.high_per_mille > 1000
            || self.low_water_min_samples == 0
            || self.max_batch_bytes == 0
            || self.max_batch_bytes > MAX_MEMORY_BATCH_BYTES
            || self.max_batch_items == 0
            || self.max_freeze_hold_ms == 0
            || self.max_thaw_batch_size == 0
        {
            return Err(Error::Invalid(
                "invalid dynamic_memory configuration thresholds or limits".into(),
            ));
        }
        Ok(())
    }
}

/// Persistent per-environment binding serialized across controller restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentEnvBinding {
    pub environment_id: String,
    pub assignment_id: String,
    pub generation: u64,
    pub runtime_id: String,
    pub sandbox_id: String,
    pub lease_generation: u64,
    pub applied_seq: u64,
    pub target_seq: u64,
    #[serde(default)]
    pub coordinator_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_directive_fingerprint: Option<String>,
    pub confirmed_limit_bytes: u64,
    pub confirmed_high_bytes: u64,
    pub booked_bytes: u64,
    #[serde(default)]
    pub calibrated: bool,
}

/// On-disk single-writer binding state for `DynamicMemoryController`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentWriterState {
    pub node_id: String,
    pub node_session: String,
    pub boot_id: String,
    pub writer_epoch: u64,
    pub restart_session_epoch: u64,
    #[serde(default)]
    pub environments: BTreeMap<String, PersistentEnvBinding>,
}

/// Freeze escalation record emitted when a frozen sandbox reaches the bounded freeze deadline
/// without sufficient safety margin to thaw safely (Bug R2-5: immediately force-thawed while
/// keeping `memory.max`/`memory.high` capped and escalating high-urgency pressure to Coordinator).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreezeEscalation {
    pub environment_id: String,
    pub runtime_id: String,
    pub generation: u64,
    pub frozen_duration_ms: u64,
    pub booked_bytes: u64,
    pub forced_thawed: bool,
    pub reason: String,
}

/// Summary of one controller tick (useful for telemetry and deterministic testing).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    pub sampled: usize,
    pub batches_sent: usize,
    pub reports_sent: usize,
    pub confirms_sent: usize,
    pub grows_applied: usize,
    pub shrinks_applied: usize,
    pub partial_failures: usize,
    pub frozen_now: Vec<String>,
    pub thawed_now: Vec<String>,
    pub escalation_thawed: Vec<String>,
    pub escalations: Vec<FreezeEscalation>,
}

/// Abstraction over the single-writer cgroup v2 backend (`sandboxd` in production, mock in tests).
#[async_trait]
pub trait MemoryBackend: Send + Sync {
    async fn get_capabilities(&self) -> Result<ElasticMemoryCapabilities>;
    async fn stats(&self, runtime_id: &str) -> Result<sb_pb::StatsResponse>;
    async fn update_memory_limits(
        &self,
        runtime_id: &str,
        req: sb_pb::UpdateMemoryLimitsRequest,
    ) -> Result<sb_pb::UpdateMemoryLimitsResponse>;
    async fn sandbox_id(&self, runtime_id: &str) -> Option<String>;
    /// Real physical memory usage (`memory.current`) of the node's sandbox parent cgroup slice.
    /// Returns `None` when parent cgroup observation is unavailable.
    async fn parent_memory_current_bytes(&self) -> Option<u64> {
        None
    }
}

#[async_trait]
impl MemoryBackend for Sandboxd {
    async fn get_capabilities(&self) -> Result<ElasticMemoryCapabilities> {
        Sandboxd::get_capabilities(self).await
    }

    async fn stats(&self, runtime_id: &str) -> Result<sb_pb::StatsResponse> {
        Sandboxd::stats(self, runtime_id).await
    }

    async fn update_memory_limits(
        &self,
        runtime_id: &str,
        req: sb_pb::UpdateMemoryLimitsRequest,
    ) -> Result<sb_pb::UpdateMemoryLimitsResponse> {
        Sandboxd::update_memory_limits(self, runtime_id, req).await
    }

    async fn sandbox_id(&self, runtime_id: &str) -> Option<String> {
        // Inventory adoption recovers the backend ID even without a Start reply.
        crate::RuntimeDriver::sandbox_id(self, runtime_id).await
    }

    async fn parent_memory_current_bytes(&self) -> Option<u64> {
        Sandboxd::parent_memory_current_bytes(self)
    }
}

/// Abstraction over Coordinator's mTLS gRPC `ReportMemoryBatch` RPC.
#[async_trait]
pub trait MemoryCoordinatorClient: Send + Sync {
    async fn report_memory_batch(
        &self,
        req: pb::MemoryBatchRequest,
    ) -> Result<pb::MemoryBatchResponse>;
}

/// Production mTLS gRPC implementation of `MemoryCoordinatorClient`.
#[derive(Clone)]
pub struct GrpcMemoryCoordinatorClient {
    client: Arc<
        std::sync::RwLock<pb::coordinator_service_client::CoordinatorServiceClient<RpcChannel>>,
    >,
    timeout: Duration,
}

impl GrpcMemoryCoordinatorClient {
    pub fn new(channel: RpcChannel, timeout: Duration) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::Invalid("RPC timeout must be positive".into()));
        }
        Ok(Self {
            client: Arc::new(std::sync::RwLock::new(
                pb::coordinator_service_client::CoordinatorServiceClient::new(channel),
            )),
            timeout,
        })
    }

    pub fn reconnect(&self, channel: RpcChannel) -> Result<()> {
        *self
            .client
            .write()
            .map_err(|_| Error::Unavailable("memory batch client lock poisoned".into()))? =
            pb::coordinator_service_client::CoordinatorServiceClient::new(channel);
        Ok(())
    }
}

#[async_trait]
impl MemoryCoordinatorClient for GrpcMemoryCoordinatorClient {
    async fn report_memory_batch(
        &self,
        req: pb::MemoryBatchRequest,
    ) -> Result<pb::MemoryBatchResponse> {
        let mut client = self
            .client
            .read()
            .map_err(|_| Error::Unavailable("memory batch client lock poisoned".into()))?
            .clone();
        let mut request = tonic::Request::new(req);
        request.set_timeout(self.timeout);
        adx_observability::trace::inject_metadata(request.metadata_mut());
        tokio::time::timeout(self.timeout, client.report_memory_batch(request))
            .await
            .map_err(|_| Error::Unavailable("ReportMemoryBatch RPC timed out".into()))?
            .map_err(adx_protocol::dependency_status)
            .map(tonic::Response::into_inner)
    }
}

#[derive(Debug, Clone)]
struct RuntimeMemoryTrack {
    binding: PersistentEnvBinding,
    sample_seq: u64,
    last_high_events: u64,
    last_oom_events: u64,
    last_reported_usage_bytes: Option<u64>,
    last_reported_limit_bytes: u64,
    low_since_mono_ms: Option<u64>,
    low_samples: u32,
    frozen_since_mono_ms: Option<u64>,
    freeze_cooldown_until_mono_ms: Option<u64>,
    thaw_in_flight: bool,
    next_write_seq: u64,
    escalated: bool,
    pending_confirm: Option<PendingConfirm>,
}

#[derive(Debug, Clone)]
struct PendingConfirm {
    target_seq: u64,
    confirmed_limit_bytes: u64,
    confirmed_high_bytes: u64,
    observed_current_bytes: u64,
    is_shrink: bool,
}

struct ControllerInner {
    writer_state: PersistentWriterState,
    last_persisted_state: Option<PersistentWriterState>,
    tracks: BTreeMap<String, RuntimeMemoryTrack>,
    handshake_pending: bool,
    batch_counter: u64,
    op_counter: u64,
    frozen_order: VecDeque<String>,
}

/// Native single-writer dynamic memory controller attached to an `Adxlet`.
pub struct DynamicMemoryController {
    adxlet: Arc<Adxlet>,
    backend: Arc<dyn MemoryBackend>,
    coordinator: Arc<dyn MemoryCoordinatorClient>,
    config: DynamicMemoryConfig,
    parent_cgroup_path: Option<PathBuf>,
    sampler: Option<Mutex<adx_core::admission::Sampler>>,
    pool_pressure: Mutex<adx_core::admission::PoolRelief>,
    pacing: adx_core::admission::Pacing,
    node_id: String,
    node_session: String,
    boot_id: String,
    started_at: Instant,
    coordinator_epoch: AtomicU64,
    persist_writes: AtomicU64,
    inner: Mutex<ControllerInner>,
}

fn read_boot_id() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("boot-{}", uuid::Uuid::new_v4()))
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn make_op_id_32_hex(node_id: &str, writer_epoch: u64, seq: u64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(node_id.as_bytes());
    hasher.update(b":");
    hasher.update(writer_epoch.to_le_bytes());
    hasher.update(b":");
    hasher.update(seq.to_le_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(32);
    for b in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn load_writer_state(path: &Path) -> Result<Option<PersistentWriterState>> {
    match std::fs::read(path) {
        Ok(bytes) => {
            let state: PersistentWriterState = serde_json::from_slice(&bytes)
                .map_err(|e| Error::Invalid(format!("corrupt dynamic memory state file: {e}")))?;
            Ok(Some(state))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(Error::Unavailable(format!(
            "read dynamic memory state {}: {err}",
            path.display()
        ))),
    }
}

fn save_writer_state_atomic(path: &Path, state: &PersistentWriterState) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            Error::Unavailable(format!(
                "create dynamic memory state dir {}: {e}",
                parent.display()
            ))
        })?;
    }
    let bytes = serde_json::to_vec_pretty(state)
        .map_err(|e| Error::Invalid(format!("serialize dynamic memory state: {e}")))?;
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&tmp).map_err(|e| {
            Error::Unavailable(format!("create temp state file {}: {e}", tmp.display()))
        })?;
        f.write_all(&bytes)
            .and_then(|()| f.sync_all())
            .map_err(|e| Error::Unavailable(format!("write temp state file: {e}")))?;
    }
    std::fs::rename(&tmp, path)
        .map_err(|e| Error::Unavailable(format!("atomic rename dynamic memory state: {e}")))?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| Error::Unavailable(format!("sync dynamic memory state directory: {e}")))?;
    }
    Ok(())
}

impl DynamicMemoryController {
    /// Open or take over single-writer ownership for this node.
    ///
    /// On restart/takeover:
    /// - Monotonically advances `writer_epoch` and `restart_session_epoch` and persists them
    ///   immediately so any old writer's `UpdateMemoryLimits` is fenced by `sandboxd`.
    /// - Resets every environment's low-water window and marks `calibrated = false`, blocking
    ///   shrink until the Coordinator handshake reconciles pending directives.
    pub fn open(
        adxlet: Arc<Adxlet>,
        backend: Arc<dyn MemoryBackend>,
        coordinator: Arc<dyn MemoryCoordinatorClient>,
        config: DynamicMemoryConfig,
        node_id: String,
        node_session: String,
        initial_coordinator_epoch: u64,
    ) -> Result<Self> {
        config.validate()?;
        if node_id.trim().is_empty() || node_session.trim().is_empty() {
            return Err(Error::Invalid(
                "node_id and node_session required for DynamicMemoryController".into(),
            ));
        }
        let boot_id = read_boot_id();
        let previous = config
            .state_file
            .as_deref()
            .map(load_writer_state)
            .transpose()?
            .flatten();

        let (writer_epoch, restart_session_epoch, prev_envs) = match previous {
            Some(prev) => {
                if prev.node_id != node_id {
                    return Err(Error::Invalid(
                        "dynamic memory state belongs to another node".into(),
                    ));
                }
                let advance = |n: u64| {
                    n.checked_add(1)
                        .ok_or_else(|| Error::Invalid("dynamic memory epoch exhausted".into()))
                };
                (
                    advance(prev.writer_epoch)?,
                    advance(prev.restart_session_epoch)?,
                    prev.environments,
                )
            }
            None => (1, 1, BTreeMap::new()),
        };

        let mut tracks = BTreeMap::new();
        let mut persisted_envs = BTreeMap::new();
        for (env_id, mut binding) in prev_envs {
            // Cross-restart safety: reset low-water window & require re-handshake before shrink.
            binding.calibrated = false;
            persisted_envs.insert(env_id.clone(), binding.clone());
            let init_write_seq = binding.applied_seq;
            tracks.insert(
                env_id,
                RuntimeMemoryTrack {
                    last_reported_limit_bytes: binding.confirmed_limit_bytes,
                    binding,
                    sample_seq: 0,
                    last_high_events: 0,
                    last_oom_events: 0,
                    last_reported_usage_bytes: None,
                    low_since_mono_ms: None,
                    low_samples: 0,
                    frozen_since_mono_ms: None,
                    freeze_cooldown_until_mono_ms: None,
                    thaw_in_flight: false,
                    next_write_seq: init_write_seq,
                    escalated: false,
                    pending_confirm: None,
                },
            );
        }

        let writer_state = PersistentWriterState {
            node_id: node_id.clone(),
            node_session: node_session.clone(),
            boot_id: boot_id.clone(),
            writer_epoch,
            restart_session_epoch,
            environments: persisted_envs,
        };
        let last_persisted_state = if let Some(path) = &config.state_file {
            save_writer_state_atomic(path, &writer_state)?;
            Some(writer_state.clone())
        } else {
            None
        };

        Ok(Self {
            adxlet,
            backend,
            coordinator,
            config,
            parent_cgroup_path: None,
            pacing: adx_core::admission::Pacing::configured()?,
            sampler: None,
            pool_pressure: Mutex::new(Default::default()),
            node_id,
            node_session,
            boot_id,
            started_at: Instant::now(),
            coordinator_epoch: AtomicU64::new(initial_coordinator_epoch.max(1)),
            persist_writes: AtomicU64::new(0),
            inner: Mutex::new(ControllerInner {
                writer_state,
                last_persisted_state,
                tracks,
                handshake_pending: true,
                batch_counter: 0,
                op_counter: 0,
                frozen_order: VecDeque::new(),
            }),
        })
    }

    /// Number of on-disk `persist_state` writes (`fsync`s) executed after `open()`.
    /// Unchanged ticks perform zero disk writes (Bug R2-8).
    pub fn persist_write_count(&self) -> u64 {
        self.persist_writes.load(Ordering::Acquire)
    }

    #[inline]
    fn live_now_mono_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    #[inline]
    fn effective_freeze_deadline_ms(&self) -> u64 {
        let headstart = if self.config.max_freeze_hold_ms > FREEZE_DEADLINE_HEADSTART_MS + 100 {
            FREEZE_DEADLINE_HEADSTART_MS.max(self.config.sample_interval_ms)
        } else {
            self.config.sample_interval_ms
        };
        self.config
            .max_freeze_hold_ms
            .saturating_sub(headstart)
            .max(1)
    }

    /// Attach the node's sandbox parent cgroup slice path so physical `memory.current` headroom
    /// participates in staged thaw calculations (Bug R2-5).
    pub fn with_parent_cgroup_path(mut self, path: Option<PathBuf>) -> Self {
        self.sampler = path.as_ref().map(|_| Mutex::new(Default::default()));
        self.parent_cgroup_path = path;
        self
    }

    /// Update the observed Coordinator primary epoch used in `MemoryBatchRequest`.
    pub fn set_coordinator_epoch(&self, epoch: u64) {
        if epoch > 0 {
            self.coordinator_epoch.fetch_max(epoch, Ordering::AcqRel);
        }
    }

    pub fn boot_id(&self) -> &str {
        &self.boot_id
    }

    pub async fn writer_epoch(&self) -> u64 {
        self.inner.lock().await.writer_state.writer_epoch
    }

    pub async fn restart_session_epoch(&self) -> u64 {
        self.inner.lock().await.writer_state.restart_session_epoch
    }

    pub async fn binding_for(&self, env_id: &str) -> Option<PersistentEnvBinding> {
        self.inner
            .lock()
            .await
            .tracks
            .get(env_id)
            .map(|t| t.binding.clone())
    }

    /// Run one full sampling -> batch report/confirm -> apply -> freeze/staged-thaw cycle
    /// using the live monotonic clock (Bug R2-8: pre-emptively enforces freeze deadlines BEFORE
    /// `Stats()`, samples concurrently, freezes/thaws concurrently, and uses live monotonic clocks).
    pub async fn tick_once(&self) -> Result<TickReport> {
        // Step 0: Pre-emptively force-thaw any overdue frozen sandboxes BEFORE slow `Stats()`!
        let wd = self.enforce_freeze_deadlines_once().await;
        let now_mono_ms = self.live_now_mono_ms();
        let mut report = self.tick_inner(now_mono_ms, now_unix_ms(), true).await?;
        if !wd.escalation_thawed.is_empty() || !wd.escalations.is_empty() {
            report.batches_sent += wd.batches_sent;
            report.reports_sent += wd.reports_sent;
            report.escalation_thawed.extend(wd.escalation_thawed);
            report.escalations.extend(wd.escalations);
        }
        Ok(report)
    }

    /// Deterministic single-step driver with explicit monotonic and wall-clock timestamps.
    pub async fn tick_at(&self, now_mono_ms: u64, now_wall_ms: u64) -> Result<TickReport> {
        self.tick_inner(now_mono_ms, now_wall_ms, false).await
    }

    async fn tick_inner(
        &self,
        now_mono_ms: u64,
        now_wall_ms: u64,
        use_live_clock: bool,
    ) -> Result<TickReport> {
        let mut report = TickReport::default();
        let state = self.config.state_file.as_deref().filter(|_| {
            std::env::var_os("ADX_MODEL_BROKER").as_deref() == Some(std::ffi::OsStr::new("1"))
        });
        let mut metered_reports = Vec::new();
        let running: Vec<EnvironmentRecord> = self
            .adxlet
            .running_environments()
            .into_iter()
            .filter(|r| r.spec.is_elastic_memory() || (self.sampler.is_some() && r.spec.metered()))
            .collect();

        // Prune tracks whose environment is no longer running on this node.
        {
            let active_ids: BTreeSet<&str> = running.iter().map(|r| r.spec.id.as_str()).collect();
            let mut inner = self.inner.lock().await;
            inner
                .tracks
                .retain(|id, _| active_ids.contains(id.as_str()));
            inner
                .frozen_order
                .retain(|id| active_ids.contains(id.as_str()));
        }

        if running.is_empty() && self.sampler.is_none() {
            self.persist_state().await?;
            return Ok(report);
        }

        // Verify backend supports elastic memory controls before issuing any write.
        let caps = self.backend.get_capabilities().await?;
        if !caps.supports_elastic_memory() {
            return Err(Error::Invalid(
                "sandboxd lacks cgroup v2 elastic memory capabilities".into(),
            ));
        }

        let mut outgoing_reports: Vec<pb::MemoryReportItem> = Vec::new();
        let mut outgoing_confirms: Vec<pb::MemoryConfirmItem> = Vec::new();
        let mut record_by_env: BTreeMap<String, EnvironmentRecord> = BTreeMap::new();

        let observed_epoch = self
            .adxlet
            .observed_coordinator_epoch()
            .max(self.coordinator_epoch.load(Ordering::Acquire))
            .max(1);

        // 1) Bug R2-8: Concurrently sample every running elastic environment via `sandboxd.Stats`
        //    with bounded concurrency (`SANDBOXD_RPC_CONCURRENCY = 24`) instead of serial 80x loop!
        let backend = self.backend.clone();
        let mut sampled_rows: Vec<(EnvironmentRecord, sb_pb::StatsResponse, String)> =
            stream::iter(running)
                .map(|rec| {
                    let backend = backend.clone();
                    async move {
                        let runtime_id = rec.runtime.id.clone();
                        let stats = backend.stats(&runtime_id).await.ok()?;
                        let sandbox_id = if rec.spec.metered() {
                            String::new()
                        } else {
                            backend.sandbox_id(&runtime_id).await?
                        };
                        Some((rec, stats, sandbox_id))
                    }
                })
                .buffer_unordered(SANDBOXD_RPC_CONCURRENCY)
                .filter_map(|opt| async move { opt })
                .collect()
                .await;
        sampled_rows.sort_by(|a, b| a.0.spec.id.cmp(&b.0.spec.id));

        let sample_mono_ms = if use_live_clock {
            self.live_now_mono_ms()
        } else {
            now_mono_ms
        };
        let sample_wall_ms = if use_live_clock {
            now_unix_ms()
        } else {
            now_wall_ms
        };

        for (mut rec, mut stats, sandbox_id) in sampled_rows {
            // A limit-only runtime never participates in the elastic writer or
            // the Coordinator's credit protocol. Publish a local observation
            // fenced by runtime identity as well as assignment and node epoch.
            if rec.spec.metered() {
                if rec.assignment.node_id == self.node_id
                    && rec.assignment.generation > 0
                    && !rec.runtime.id.is_empty()
                    && stats.memory_limit_bytes == rec.spec.ceiling_memory_bytes()
                    && stats.memory_usage_bytes > 0
                    && !stats.memory_frozen
                {
                    metered_reports.push(pb::MemoryReportItem {
                        environment_id: rec.spec.id,
                        node_id: self.node_id.clone(),
                        runtime_id: rec.runtime.id.clone(),
                        urgency: "metered".into(),
                        assignment_id: format!("{}:{}", rec.runtime.id, stats.lease_generation),
                        generation: rec.assignment.generation,
                        node_session: self.node_session.clone(),
                        usage_bytes: stats.memory_usage_bytes,
                        ..Default::default()
                    });
                }
                continue;
            }
            if let Some((floor, ceiling)) = rec.spec.static_runsc_bounds() {
                // Project only the local copy. Never adopt stale or unleased runtimes.
                if stats.lease_generation == 0 || stats.memory_limit_bytes != ceiling {
                    continue;
                }
                let held = rec.spec.resources.memory_bytes;
                rec.spec.execution.demand_admission = true;
                rec.spec.execution.birth_memory_bytes = Some(held);
                rec.spec.execution.floor_memory_bytes = Some(floor);
                rec.spec.resources.memory_bytes = ceiling;
                if stats.memory_high_bytes == 0 {
                    stats.memory_high_bytes = held;
                }
            }
            if rec.spec.execution.demand_admission {
                // Wire v3 limit is a booking, not the kernel hard max, for demand instances.
                // Verify the actual cap separately before projecting the soft readback.
                if stats.memory_limit_bytes != rec.spec.ceiling_memory_bytes()
                    || stats.memory_high_bytes == 0
                    || stats.memory_high_bytes > stats.memory_limit_bytes
                {
                    return Err(Error::Conflict);
                }
                stats.memory_limit_bytes = stats.memory_high_bytes;
            }
            let env_id = rec.spec.id.clone();
            let runtime_id = rec.runtime.id.clone();
            report.sampled += 1;
            record_by_env.insert(env_id.clone(), rec.clone());

            let mut inner = self.inner.lock().await;
            let is_handshake = inner.handshake_pending;
            let track = inner.tracks.entry(env_id.clone()).or_insert_with(|| {
                let init_limit = if stats.memory_limit_bytes > 0 {
                    stats.memory_limit_bytes
                } else {
                    rec.spec.birth_memory_bytes()
                };
                let init_high = if stats.memory_high_bytes > 0 {
                    stats.memory_high_bytes
                } else {
                    elastic_high_bytes(init_limit, self.config.high_per_mille)
                };
                RuntimeMemoryTrack {
                    binding: PersistentEnvBinding {
                        environment_id: env_id.clone(),
                        assignment_id: format!(
                            "{}:{}:{}",
                            rec.spec.id, rec.assignment.node_id, rec.assignment.generation
                        ),
                        generation: rec.assignment.generation,
                        runtime_id: runtime_id.clone(),
                        sandbox_id: sandbox_id.clone(),
                        lease_generation: stats.lease_generation,
                        applied_seq: 0,
                        target_seq: 0,
                        coordinator_epoch: 0,
                        last_directive_fingerprint: None,
                        confirmed_limit_bytes: init_limit,
                        confirmed_high_bytes: init_high,
                        booked_bytes: init_limit,
                        calibrated: false,
                    },
                    sample_seq: 0,
                    last_high_events: stats.memory_high_events,
                    last_oom_events: stats.memory_oom_events,
                    last_reported_usage_bytes: None,
                    last_reported_limit_bytes: init_limit,
                    low_since_mono_ms: None,
                    low_samples: 0,
                    frozen_since_mono_ms: None,
                    freeze_cooldown_until_mono_ms: None,
                    thaw_in_flight: false,
                    next_write_seq: 0,
                    escalated: false,
                    pending_confirm: None,
                }
            });

            // Rebind cleanly if environment generation changed.
            if track.binding.generation != rec.assignment.generation
                || track.binding.runtime_id != runtime_id
            {
                let init_limit = if stats.memory_limit_bytes > 0 {
                    stats.memory_limit_bytes
                } else {
                    rec.spec.birth_memory_bytes()
                };
                let init_high = if stats.memory_high_bytes > 0 {
                    stats.memory_high_bytes
                } else {
                    elastic_high_bytes(init_limit, self.config.high_per_mille)
                };
                track.binding = PersistentEnvBinding {
                    environment_id: env_id.clone(),
                    assignment_id: format!(
                        "{}:{}:{}",
                        rec.spec.id, rec.assignment.node_id, rec.assignment.generation
                    ),
                    generation: rec.assignment.generation,
                    runtime_id: runtime_id.clone(),
                    sandbox_id: sandbox_id.clone(),
                    lease_generation: stats.lease_generation,
                    applied_seq: 0,
                    target_seq: 0,
                    coordinator_epoch: 0,
                    last_directive_fingerprint: None,
                    confirmed_limit_bytes: init_limit,
                    confirmed_high_bytes: init_high,
                    booked_bytes: init_limit,
                    calibrated: false,
                };
                track.sample_seq = 0;
                track.last_high_events = stats.memory_high_events;
                track.last_oom_events = stats.memory_oom_events;
                track.last_reported_usage_bytes = None;
                track.low_since_mono_ms = None;
                track.low_samples = 0;
                track.frozen_since_mono_ms = None;
                track.freeze_cooldown_until_mono_ms = None;
                track.thaw_in_flight = false;
                track.next_write_seq = 0;
                track.escalated = false;
                track.pending_confirm = None;
            } else {
                if stats.lease_generation > 0 {
                    track.binding.lease_generation = stats.lease_generation;
                }
                if !sandbox_id.is_empty() {
                    track.binding.sandbox_id = sandbox_id;
                }
            }

            if let Some(confirm) = &track.pending_confirm {
                outgoing_confirms.push(pb::MemoryConfirmItem {
                    environment_id: env_id.clone(),
                    assignment_id: track.binding.assignment_id.clone(),
                    generation: track.binding.generation,
                    runtime_id: track.binding.runtime_id.clone(),
                    node_id: self.node_id.clone(),
                    node_session: self.node_session.clone(),
                    target_seq: confirm.target_seq,
                    confirmed_limit_bytes: confirm.confirmed_limit_bytes,
                    confirmed_high_bytes: confirm.confirmed_high_bytes,
                    observed_current_bytes: confirm.observed_current_bytes,
                    epoch: observed_epoch,
                });
            }

            let high_delta = stats
                .memory_high_events
                .saturating_sub(track.last_high_events);
            let oom_delta = stats
                .memory_oom_events
                .saturating_sub(track.last_oom_events);
            track.last_high_events = stats.memory_high_events;
            track.last_oom_events = stats.memory_oom_events;

            let eff_limit = if stats.memory_limit_bytes > 0 {
                stats.memory_limit_bytes
            } else {
                track.binding.confirmed_limit_bytes
            };
            let eff_high = if stats.memory_high_bytes > 0 {
                stats.memory_high_bytes
            } else {
                elastic_high_bytes(eff_limit, self.config.high_per_mille)
            };

            // Update monotonic millisecond low-water hysteresis window.
            let is_high_pressure = high_delta > 0
                || oom_delta > 0
                || (eff_limit > 0
                    && u128::from(stats.memory_usage_bytes) * 1000
                        >= u128::from(eff_limit) * u128::from(self.config.grow_per_mille));
            let is_low_water = !stats.memory_frozen
                && !is_high_pressure
                && eff_limit > rec.spec.floor_memory_bytes()
                && u128::from(stats.memory_usage_bytes) * 1000
                    < u128::from(eff_limit) * u128::from(self.config.shrink_per_mille);

            if is_low_water && track.binding.calibrated {
                if track.low_since_mono_ms.is_none() {
                    track.low_since_mono_ms = Some(sample_mono_ms);
                    track.low_samples = 1;
                } else {
                    track.low_samples = track.low_samples.saturating_add(1);
                }
            } else {
                track.low_since_mono_ms = None;
                track.low_samples = 0;
            }

            let low_water_ready = track.binding.calibrated
                && is_low_water
                && track.low_samples >= self.config.low_water_min_samples
                && track.low_since_mono_ms.is_some_and(|start| {
                    sample_mono_ms.saturating_sub(start) >= self.config.low_water_duration_ms
                });

            let urgency = if oom_delta > 0 {
                "oom_event"
            } else if is_high_pressure {
                "high_event"
            } else if low_water_ready {
                "low_water"
            } else {
                "periodic"
            };

            let should_send = rec.spec.execution.demand_admission
                || is_handshake
                || !track.binding.calibrated
                || urgency != "periodic"
                || track.last_reported_usage_bytes != Some(stats.memory_usage_bytes)
                || track.last_reported_limit_bytes != eff_limit;

            if should_send {
                track.sample_seq = track.sample_seq.saturating_add(1);
                track.last_reported_usage_bytes = Some(stats.memory_usage_bytes);
                track.last_reported_limit_bytes = eff_limit;
                outgoing_reports.push(pb::MemoryReportItem {
                    environment_id: env_id.clone(),
                    assignment_id: track.binding.assignment_id.clone(),
                    generation: track.binding.generation,
                    runtime_id: track.binding.runtime_id.clone(),
                    node_id: self.node_id.clone(),
                    node_session: self.node_session.clone(),
                    sample_seq: track.sample_seq,
                    usage_bytes: stats.memory_usage_bytes,
                    memory_limit_bytes: eff_limit,
                    memory_high_bytes: eff_high,
                    high_event_triggered: high_delta > 0,
                    oom_events: stats.memory_oom_events,
                    observed_at_unix_seconds: sample_wall_ms / 1000,
                    observed_at_unix_ms: sample_wall_ms,
                    epoch: observed_epoch,
                    urgency: urgency.into(),
                });
            }
        }

        // 2) Send chunked mTLS gRPC `ReportMemoryBatch` (strictly <= 256 KiB per batch).
        let (restart_epoch, include_pending) = {
            let inner = self.inner.lock().await;
            (
                inner.writer_state.restart_session_epoch,
                inner.handshake_pending,
            )
        };

        let sample = if let Some(sampler) = &self.sampler {
            let dir = self.parent_cgroup_path.as_ref().ok_or_else(|| {
                Error::Invalid("demand admission needs sandbox_parent_cgroup".into())
            })?;
            let mut load = sampler
                .lock()
                .await
                .read(dir, sample_wall_ms)
                .map_err(|e| Error::Unavailable(format!("reading sandbox pool cgroup: {e}")))?;
            // An expired signal falls back to measured admission with no parking.
            let (hold_new_starts, post_reclaim_pressure) = {
                let gross = self.adxlet.capacity().memory_bytes;
                let limit = tokio::fs::read_to_string(dir.join("memory.max"))
                    .await
                    .map_err(|e| Error::Unavailable(format!("reading sandbox memory.max: {e}")))?;
                let capacity = match limit.trim() {
                    "max" => gross,
                    value => value.parse::<u64>().unwrap_or_default().min(gross),
                };
                use adx_core::admission::{reclaim_pool, ReliefAction};
                let signal = if let Some(path) = state {
                    crate::model_gate::Signal::read(path, sample_wall_ms, &self.node_session).await
                } else {
                    None
                };
                let held = signal
                    .as_ref()
                    .is_some_and(|s| s.hold(load.current_bytes, capacity));
                let waiting = signal
                    .as_ref()
                    .is_some_and(|s| metered_reports.iter().any(|r| s.matches(r)));
                let action = self.pool_pressure.lock().await.sample(
                    self.live_now_mono_ms(),
                    load.current_bytes,
                    capacity,
                    waiting || (state.is_none() && !metered_reports.is_empty()),
                );
                if let Some(path) = state {
                    if let Err(error) = crate::model_gate::publish(
                        path,
                        &self.node_session,
                        sample_wall_ms,
                        &metered_reports,
                        action,
                        held,
                    )
                    .await
                    {
                        adx_observability::warn!(error = %error, "could not publish node-local model admission sample");
                    }
                }
                if action != ReliefAction::Open {
                    load.blocked = true;
                    load.soft_cpu_psi_bps = None;
                }
                if action == ReliefAction::Reclaim {
                    let parent = dir.clone();
                    let _ =
                        tokio::task::spawn_blocking(move || reclaim_pool(&parent, capacity / 10))
                            .await;
                }
                (held, state.is_none() && action == ReliefAction::Checkpoint)
            };
            // Coordinator admits new assignments. Only a local restore can
            // proceed while the broker holds creates. Never soften a hard stop.
            let sample = pb::AdmissionLoad {
                post_reclaim_pressure,
                cpu_millis: load.cpu_millis,
                memory_current_bytes: load.current_bytes,
                blocked: load.blocked || hold_new_starts,
                soft_cpu_psi_bps: load.soft_cpu_psi_bps.filter(|_| {
                    !hold_new_starts && self.pacing != adx_core::admission::Pacing::Off
                }),
            };
            outgoing_reports.extend(metered_reports);
            self.adxlet
                .observe_admission(self.pacing, load, &outgoing_reports, hold_new_starts)?;
            Some(sample)
        } else {
            None
        };
        let batches = self
            .build_size_bounded_batches(
                observed_epoch,
                sample_wall_ms,
                restart_epoch,
                include_pending,
                outgoing_reports,
                outgoing_confirms,
            )
            .await;

        let mut follow_up_confirms: Vec<pb::MemoryConfirmItem> = Vec::new();
        let mut pressure_targets: Vec<String> = Vec::new();

        for mut batch in batches {
            batch.admission_load = sample;
            if batch.encoded_len() > self.config.max_batch_bytes.min(MAX_MEMORY_BATCH_BYTES) {
                return Err(Error::Invalid("oversized memory telemetry batch".into()));
            }
            report.batches_sent += 1;
            report.reports_sent += batch.reports.len();
            report.confirms_sent += batch.confirms.len();

            let resp = match self.coordinator.report_memory_batch(batch.clone()).await {
                Ok(resp) => resp,
                Err(err) => {
                    // Local pressure fallback if Coordinator is unreachable during high_event!
                    for item in &batch.reports {
                        if item.urgency == "high_event" || item.urgency == "oom_event" {
                            pressure_targets.push(item.environment_id.clone());
                        }
                    }
                    adx_observability::warn!(
                        node_id = %self.node_id,
                        %err,
                        "ReportMemoryBatch failed; applying local pressure fallback if needed"
                    );
                    break;
                }
            };

            if resp.node_session != self.node_session
                || resp.node_id != self.node_id
                || resp.batch_id != batch.batch_id
            {
                return Err(Error::Conflict);
            }
            if resp.epoch > 0 {
                self.set_coordinator_epoch(resp.epoch);
            }

            // 2a) Process confirm results FIRST (credit local ResourceLedger only after Coordinator confirms!).
            for cr in &resp.confirm_results {
                if cr.ok {
                    let mut inner = self.inner.lock().await;
                    if let Some(track) = inner.tracks.get_mut(&cr.environment_id) {
                        if track
                            .pending_confirm
                            .as_ref()
                            .is_some_and(|p| p.target_seq == cr.target_seq)
                        {
                            let was_shrink =
                                track.pending_confirm.as_ref().is_some_and(|p| p.is_shrink);
                            let rt_id = track.binding.runtime_id.clone();
                            track.pending_confirm = None;
                            track.binding.booked_bytes = cr.booked_bytes;
                            track.binding.target_seq = track.binding.target_seq.max(cr.target_seq);
                            track.binding.calibrated = true;
                            drop(inner);
                            if was_shrink {
                                let _ =
                                    self.adxlet
                                        .sync_booked_memory(&rt_id, cr.booked_bytes, true);
                            }
                        }
                    }
                }
            }

            // 2b) Reconcile pending directives from cross-restart handshake.
            if batch.include_pending_directives {
                let mut inner = self.inner.lock().await;
                inner.handshake_pending = false;
            }

            // Collect directives from both report_results and pending_directives (deduplicated by env_id,
            // preserving the highest `(coordinator_epoch, target_seq)` per environment).
            let resp_epoch = resp
                .epoch
                .max(self.coordinator_epoch.load(Ordering::Acquire));
            let mut directives: BTreeMap<String, (u64, String, u64, u64, u64, u64)> =
                BTreeMap::new();
            for dir in &resp.pending_directives {
                let mut inner = self.inner.lock().await;
                let Some(track) = inner.tracks.get_mut(&dir.environment_id) else {
                    continue;
                };
                if dir.generation != track.binding.generation
                    || dir.assignment_id != track.binding.assignment_id
                    || dir.booked_bytes == 0
                {
                    continue;
                }
                self.adxlet.sync_booked_memory(
                    &track.binding.runtime_id,
                    dir.booked_bytes,
                    true,
                )?;
                track.binding.booked_bytes = dir.booked_bytes;
                track.binding.calibrated = true;
                drop(inner);
                let dir_epoch = if dir.coordinator_epoch > 0 {
                    dir.coordinator_epoch
                } else {
                    resp_epoch
                };
                let replace = directives
                    .get(&dir.environment_id)
                    .is_none_or(|cur| (dir_epoch, dir.target_seq) >= (cur.0, cur.2));
                if replace {
                    directives.insert(
                        dir.environment_id.clone(),
                        (
                            dir_epoch,
                            dir.action.clone(),
                            dir.target_seq,
                            dir.target_limit_bytes,
                            dir.target_high_bytes,
                            dir.booked_bytes,
                        ),
                    );
                }
            }
            for rr in &resp.report_results {
                if !rr.ok || rr.code == "stale_sample_ignored" || rr.booked_bytes == 0 {
                    continue;
                }
                {
                    let mut inner = self.inner.lock().await;
                    let Some(track) = inner.tracks.get_mut(&rr.environment_id) else {
                        continue;
                    };
                    if rr.generation != track.binding.generation
                        || rr.sample_seq != track.sample_seq
                    {
                        continue;
                    }
                    // Reconciliation restores a birth reservation. Only an accepted
                    // reply for this execution can restore its current booking,
                    // including when there is no outstanding grow/shrink directive.
                    if !track.binding.calibrated
                        || (rr.action == "none"
                            && track.binding.booked_bytes != rr.booked_bytes
                            && track.pending_confirm.is_none())
                    {
                        self.adxlet.sync_booked_memory(
                            &track.binding.runtime_id,
                            rr.booked_bytes,
                            true,
                        )?;
                        track.binding.booked_bytes = rr.booked_bytes;
                        track.binding.calibrated = true;
                    }
                }
                if rr.action == "pressure_park_needed" {
                    pressure_targets.push(rr.environment_id.clone());
                    continue;
                }
                if rr.action == "grow" || rr.action == "shrink" {
                    let replace = directives
                        .get(&rr.environment_id)
                        .is_none_or(|cur| (resp_epoch, rr.target_seq) >= (cur.0, cur.2));
                    if replace {
                        directives.insert(
                            rr.environment_id.clone(),
                            (
                                resp_epoch,
                                rr.action.clone(),
                                rr.target_seq,
                                rr.target_limit_bytes,
                                rr.target_high_bytes,
                                rr.booked_bytes,
                            ),
                        );
                    }
                }
            }

            // 2c) Apply authorized grow / shrink directives strictly via `sandboxd.UpdateMemoryLimits`.
            for (
                env_id,
                (dir_epoch, action, target_seq, target_limit, target_high, booked_bytes),
            ) in directives
            {
                if target_limit == 0
                    || target_limit % MEMORY_PAGE_SIZE_BYTES != 0
                    || target_high % MEMORY_PAGE_SIZE_BYTES != 0
                {
                    continue;
                }
                let is_grow = action == "grow";
                let is_shrink = action == "shrink";
                let directive_fp = format!("{action}:{target_limit}:{target_high}");

                let (
                    runtime_id,
                    sandbox_id,
                    lease_gen,
                    writer_epoch,
                    expected_seq,
                    op_id,
                    old_booked,
                    assign_id,
                    generation,
                    calibrated,
                ) = {
                    let mut inner = self.inner.lock().await;
                    let we = inner.writer_state.writer_epoch;
                    let Some(track) = inner.tracks.get(&env_id) else {
                        continue;
                    };
                    if is_shrink && !track.binding.calibrated {
                        // Safety gate: never shrink an uncalibrated environment after restart!
                        continue;
                    }
                    // Astra Gate 2 P0-5: Strict monotonic `(coordinator_epoch, target_seq)` anti-replay!
                    // - Reject any older `coordinator_epoch < track.binding.coordinator_epoch`.
                    // - Within same epoch: reject ANY `target_seq < track.binding.target_seq`
                    //   unconditionally (even when `target_limit` differs!).
                    // - On exact same `(epoch, target_seq)`: only skip identical-fingerprint replay;
                    //   reject conflicting limits at the same sequence!
                    if dir_epoch > 0 && dir_epoch < track.binding.coordinator_epoch {
                        continue;
                    }
                    let same_epoch = dir_epoch == 0 || dir_epoch == track.binding.coordinator_epoch;
                    if same_epoch && track.binding.target_seq > 0 {
                        if target_seq < track.binding.target_seq {
                            continue;
                        }
                        if target_seq == track.binding.target_seq {
                            let same_fp = track.binding.last_directive_fingerprint.as_deref()
                                == Some(directive_fp.as_str())
                                || (track.binding.last_directive_fingerprint.is_none()
                                    && track.binding.confirmed_limit_bytes == target_limit
                                    && track.binding.confirmed_high_bytes == target_high);
                            if !same_fp {
                                adx_observability::warn!(
                                    environment_id = %env_id,
                                    dir_epoch,
                                    target_seq,
                                    directive_fp = %directive_fp,
                                    "rejecting conflicting duplicate (epoch, target_seq) memory directive"
                                );
                            }
                            continue;
                        }
                    }
                    inner.op_counter = inner.op_counter.saturating_add(1);
                    let op_seq = inner.op_counter;
                    let track = inner.tracks.get_mut(&env_id).expect("checked above");
                    track.next_write_seq = track
                        .next_write_seq
                        .max(track.binding.applied_seq)
                        .saturating_add(1);
                    let expected_seq = track.next_write_seq;
                    (
                        track.binding.runtime_id.clone(),
                        track.binding.sandbox_id.clone(),
                        track.binding.lease_generation,
                        we,
                        expected_seq,
                        make_op_id_32_hex(&self.node_id, we, op_seq),
                        track.binding.booked_bytes,
                        track.binding.assignment_id.clone(),
                        track.binding.generation,
                        track.binding.calibrated,
                    )
                };
                if is_shrink && !calibrated {
                    continue;
                }

                // GROW: Debit local `ResourceLedger` BEFORE applying cgroup limit!
                if is_grow {
                    let debit = old_booked.max(target_limit).max(booked_bytes);
                    if let Err(err) = self.adxlet.sync_booked_memory(&runtime_id, debit, true) {
                        adx_observability::warn!(
                            environment_id = %env_id,
                            %err,
                            "local ResourceLedger debit failed before grow; freezing for pressure"
                        );
                        pressure_targets.push(env_id.clone());
                        continue;
                    }
                }

                let Some(rec) = record_by_env.get(&env_id) else {
                    continue;
                };
                let soft_only = rec.spec.execution.demand_admission;
                let expected_max = if soft_only {
                    rec.spec.ceiling_memory_bytes()
                } else {
                    target_limit
                };
                if soft_only && (target_high != target_limit || target_limit > expected_max) {
                    continue;
                }
                let max_write = (!soft_only).then_some(target_limit);
                let update_req = sb_pb::UpdateMemoryLimitsRequest {
                    id: sandbox_id,
                    lease_generation: lease_gen,
                    writer_epoch,
                    expected_seq,
                    op_id,
                    payload_digest: memory_update_payload_digest(
                        max_write,
                        Some(target_high),
                        None,
                    ),
                    memory_max_bytes: max_write,
                    memory_high_bytes: Some(target_high),
                    freeze: None,
                };

                let update_res = self
                    .backend
                    .update_memory_limits(&runtime_id, update_req)
                    .await;

                match update_res {
                    Ok(u_resp)
                        if u_resp.applied
                            && u_resp.effective_memory_max_bytes == expected_max
                            && u_resp.effective_memory_high_bytes == target_high =>
                    {
                        let mut inner = self.inner.lock().await;
                        if let Some(track) = inner.tracks.get_mut(&env_id) {
                            track.binding.applied_seq = u_resp.applied_seq.max(expected_seq);
                            track.binding.target_seq = target_seq;
                            if dir_epoch > 0 {
                                track.binding.coordinator_epoch =
                                    track.binding.coordinator_epoch.max(dir_epoch);
                            }
                            track.binding.last_directive_fingerprint = Some(directive_fp.clone());
                            track.binding.confirmed_limit_bytes = target_limit;
                            track.binding.confirmed_high_bytes = target_high;
                            track.low_since_mono_ms = None;
                            track.low_samples = 0;
                            if is_grow {
                                track.binding.booked_bytes = target_limit;
                                report.grows_applied += 1;
                            } else if is_shrink {
                                // Retain old booked_bytes in ledger until Coordinator confirms shrink!
                                report.shrinks_applied += 1;
                            }
                            track.pending_confirm = Some(PendingConfirm {
                                target_seq,
                                confirmed_limit_bytes: target_limit,
                                confirmed_high_bytes: target_high,
                                observed_current_bytes: u_resp.current_bytes,
                                is_shrink,
                            });
                        }
                        follow_up_confirms.push(pb::MemoryConfirmItem {
                            environment_id: env_id.clone(),
                            assignment_id: assign_id,
                            generation,
                            runtime_id,
                            node_id: self.node_id.clone(),
                            node_session: self.node_session.clone(),
                            target_seq,
                            confirmed_limit_bytes: target_limit,
                            confirmed_high_bytes: target_high,
                            observed_current_bytes: u_resp.current_bytes,
                            epoch: self.coordinator_epoch.load(Ordering::Acquire).max(1),
                        });
                    }
                    Ok(u_resp) => {
                        // Partial failure (e.g. `code == "partial_applied"`) or mismatch:
                        // ALWAYS retain the LARGER value in local ResourceLedger and NEVER confirm!
                        report.partial_failures += 1;
                        let observed = if soft_only {
                            u_resp.effective_memory_high_bytes
                        } else {
                            u_resp.effective_memory_max_bytes
                        };
                        let conservative =
                            old_booked
                                .max(observed)
                                .max(if is_grow { target_limit } else { 0 });
                        let _ = self
                            .adxlet
                            .sync_booked_memory(&runtime_id, conservative, true);
                        let mut inner = self.inner.lock().await;
                        if let Some(track) = inner.tracks.get_mut(&env_id) {
                            track.binding.booked_bytes = conservative;
                            if observed > 0 {
                                track.binding.confirmed_limit_bytes = observed;
                            }
                            track.binding.confirmed_high_bytes = u_resp.effective_memory_high_bytes;
                        }
                    }
                    Err(_) => {
                        // Unknown transport outcome: retain conservative max!
                        report.partial_failures += 1;
                        let conservative = if is_grow {
                            old_booked.max(target_limit)
                        } else {
                            old_booked
                        };
                        let _ = self
                            .adxlet
                            .sync_booked_memory(&runtime_id, conservative, true);
                    }
                }
            }
        }

        // 3) Immediately flush newly produced confirms so Coordinator can release shrunk slots promptly.
        if !follow_up_confirms.is_empty() {
            let epoch = self.coordinator_epoch.load(Ordering::Acquire).max(1);
            let confirm_batches = self
                .build_size_bounded_batches(
                    epoch,
                    now_wall_ms,
                    0,
                    false,
                    Vec::new(),
                    follow_up_confirms,
                )
                .await;
            for cb in confirm_batches {
                report.batches_sent += 1;
                report.confirms_sent += cb.confirms.len();
                if let Ok(resp) = self.coordinator.report_memory_batch(cb).await {
                    if resp.node_session == self.node_session {
                        for cr in &resp.confirm_results {
                            if cr.ok {
                                let mut inner = self.inner.lock().await;
                                if let Some(track) = inner.tracks.get_mut(&cr.environment_id) {
                                    if track
                                        .pending_confirm
                                        .as_ref()
                                        .is_some_and(|p| p.target_seq == cr.target_seq)
                                    {
                                        let was_shrink = track
                                            .pending_confirm
                                            .as_ref()
                                            .is_some_and(|p| p.is_shrink);
                                        let rt_id = track.binding.runtime_id.clone();
                                        track.pending_confirm = None;
                                        track.binding.booked_bytes = cr.booked_bytes;
                                        track.binding.calibrated = true;
                                        drop(inner);
                                        if was_shrink {
                                            let _ = self.adxlet.sync_booked_memory(
                                                &rt_id,
                                                cr.booked_bytes,
                                                true,
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // 4) Bug R2-8: Concurrent local pressure fallback freeze via `UpdateMemoryLimits(freeze=true)`!
        //    Snapshot eligible targets under lock, execute concurrently outside lock, and stamp
        //    each frozen sandbox with its exact live monotonic clock immediately so the independent
        //    100ms watchdog tracks its true kernel freeze duration without waiting for slow peers.
        pressure_targets.retain(|id| {
            record_by_env
                .get(id)
                .is_some_and(|r| !r.spec.execution.demand_admission)
        });
        pressure_targets.sort();
        pressure_targets.dedup();
        let freeze_check_now_ms = if use_live_clock {
            self.live_now_mono_ms()
        } else {
            now_mono_ms
        };
        let mut freeze_jobs: Vec<(String, String, sb_pb::UpdateMemoryLimitsRequest, u64)> =
            Vec::new();
        if !pressure_targets.is_empty() {
            let mut inner = self.inner.lock().await;
            let we = inner.writer_state.writer_epoch;
            for env_id in pressure_targets {
                let eligible = inner.tracks.get(&env_id).is_some_and(|track| {
                    track.frozen_since_mono_ms.is_none()
                        && !track.thaw_in_flight
                        && !track
                            .freeze_cooldown_until_mono_ms
                            .is_some_and(|until| freeze_check_now_ms < until)
                });
                if !eligible {
                    continue;
                }
                inner.op_counter = inner.op_counter.saturating_add(1);
                let op_seq = inner.op_counter;
                let track = inner.tracks.get_mut(&env_id).expect("checked above");
                track.next_write_seq = track
                    .next_write_seq
                    .max(track.binding.applied_seq)
                    .saturating_add(1);
                let expected_seq = track.next_write_seq;
                let runtime_id = track.binding.runtime_id.clone();
                let freeze_req = sb_pb::UpdateMemoryLimitsRequest {
                    id: track.binding.sandbox_id.clone(),
                    lease_generation: track.binding.lease_generation,
                    writer_epoch: we,
                    expected_seq,
                    op_id: make_op_id_32_hex(&self.node_id, we, op_seq),
                    payload_digest: memory_update_payload_digest(None, None, Some(true)),
                    memory_max_bytes: None,
                    memory_high_bytes: None,
                    freeze: Some(true),
                };
                freeze_jobs.push((env_id, runtime_id, freeze_req, expected_seq));
            }
        }

        let mut just_frozen: BTreeSet<String> = BTreeSet::new();
        if !freeze_jobs.is_empty() {
            let frozen_results: Vec<String> = stream::iter(freeze_jobs)
                .map(
                    |(env_id, runtime_id, freeze_req, expected_seq)| async move {
                        // Record freeze start time right before RPC (kernel freezes cgroup.freeze=1
                        // at start of `UpdateMemoryLimits`, before sandboxd's `cgroup.events` poll).
                        let freeze_started_ms = if use_live_clock {
                            self.live_now_mono_ms()
                        } else {
                            now_mono_ms
                        };
                        if let Ok(f_resp) = self
                            .backend
                            .update_memory_limits(&runtime_id, freeze_req)
                            .await
                        {
                            if f_resp.applied && f_resp.frozen {
                                let mut inner = self.inner.lock().await;
                                if let Some(track) = inner.tracks.get_mut(&env_id) {
                                    track.binding.applied_seq = track
                                        .binding
                                        .applied_seq
                                        .max(f_resp.applied_seq)
                                        .max(expected_seq);
                                    track.next_write_seq =
                                        track.next_write_seq.max(track.binding.applied_seq);
                                    track.frozen_since_mono_ms = Some(freeze_started_ms);
                                    track.escalated = false;
                                    if !inner.frozen_order.iter().any(|id| id == &env_id) {
                                        inner.frozen_order.push_back(env_id.clone());
                                    }
                                    return Some(env_id);
                                }
                            }
                        }
                        None
                    },
                )
                .buffer_unordered(SANDBOXD_RPC_CONCURRENCY)
                .filter_map(|opt| async move { opt })
                .collect()
                .await;
            let mut frozen_sorted = frozen_results;
            frozen_sorted.sort();
            for env_id in frozen_sorted {
                just_frozen.insert(env_id.clone());
                report.frozen_now.push(env_id);
            }
        }

        // 5) Staged thaw by booked OR real physical parent cgroup safety margin, plus hard-enforced
        //    bounded freeze-hold force-thaw & escalation (concurrent, never thaw-all, never infinite freeze).
        let step5_mono_ms = if use_live_clock {
            self.live_now_mono_ms()
        } else {
            now_mono_ms
        };
        let step5_wall_ms = if use_live_clock {
            now_unix_ms()
        } else {
            now_wall_ms
        };
        self.evaluate_frozen_staged_thaw_and_escalation(
            step5_mono_ms,
            step5_wall_ms,
            use_live_clock,
            &just_frozen,
            &mut report,
        )
        .await;

        // 6) Persist updated bindings atomically ONLY when persistent state actually changed (zero no-op fsync!).
        self.persist_state().await?;

        Ok(report)
    }

    async fn observe_parent_memory_current_bytes(&self) -> Option<u64> {
        if let Some(bytes) = self.backend.parent_memory_current_bytes().await {
            return Some(bytes);
        }
        self.parent_cgroup_path
            .as_deref()
            .and_then(read_cgroup_memory_current)
    }

    /// Bug R2-8: Independent high-priority freeze-deadline enforcement pass.
    /// Safe to run concurrently with `tick_once()` (e.g. from the 100ms watchdog task):
    /// briefly locks `self.inner` ONLY to snapshot overdue frozen entries and mark `thaw_in_flight`,
    /// then concurrently executes `UpdateMemoryLimits(freeze=Some(false))` outside the lock!
    pub async fn enforce_freeze_deadlines_once(&self) -> TickReport {
        let mut report = TickReport::default();
        let now_mono_ms = self.live_now_mono_ms();
        let now_wall_ms = now_unix_ms();
        let effective_deadline_ms = self.effective_freeze_deadline_ms();
        let observed_epoch = self
            .adxlet
            .observed_coordinator_epoch()
            .max(self.coordinator_epoch.load(Ordering::Acquire))
            .max(1);

        struct OverdueJob {
            env_id: String,
            runtime_id: String,
            assignment_id: String,
            generation: u64,
            booked_bytes: u64,
            confirmed_limit_bytes: u64,
            confirmed_high_bytes: u64,
            last_usage_bytes: u64,
            last_oom_events: u64,
            held_ms: u64,
            expected_seq: u64,
            req: sb_pb::UpdateMemoryLimitsRequest,
        }

        let jobs: Vec<OverdueJob> = {
            let mut inner = self.inner.lock().await;
            let we = inner.writer_state.writer_epoch;
            let candidates: Vec<String> = inner.frozen_order.iter().cloned().collect();
            let mut out = Vec::new();
            for env_id in candidates {
                let overdue_held = inner.tracks.get(&env_id).and_then(|t| {
                    if t.thaw_in_flight {
                        return None;
                    }
                    let since = t.frozen_since_mono_ms?;
                    let held = now_mono_ms.saturating_sub(since);
                    (held >= effective_deadline_ms).then_some(held)
                });
                let Some(held_ms) = overdue_held else {
                    continue;
                };
                inner.op_counter = inner.op_counter.saturating_add(1);
                let op_seq = inner.op_counter;
                let track = inner.tracks.get_mut(&env_id).expect("checked above");
                track.thaw_in_flight = true;
                track.next_write_seq = track
                    .next_write_seq
                    .max(track.binding.applied_seq)
                    .saturating_add(1);
                let expected_seq = track.next_write_seq;
                out.push(OverdueJob {
                    env_id,
                    runtime_id: track.binding.runtime_id.clone(),
                    assignment_id: track.binding.assignment_id.clone(),
                    generation: track.binding.generation,
                    booked_bytes: track.binding.booked_bytes,
                    confirmed_limit_bytes: track.binding.confirmed_limit_bytes,
                    confirmed_high_bytes: track.binding.confirmed_high_bytes,
                    last_usage_bytes: track
                        .last_reported_usage_bytes
                        .unwrap_or(track.binding.booked_bytes),
                    last_oom_events: track.last_oom_events,
                    held_ms,
                    expected_seq,
                    req: sb_pb::UpdateMemoryLimitsRequest {
                        id: track.binding.sandbox_id.clone(),
                        lease_generation: track.binding.lease_generation,
                        writer_epoch: we,
                        expected_seq,
                        op_id: make_op_id_32_hex(&self.node_id, we, op_seq),
                        payload_digest: memory_update_payload_digest(None, None, Some(false)),
                        memory_max_bytes: None,
                        memory_high_bytes: None,
                        freeze: Some(false),
                    },
                });
            }
            out
        };

        if jobs.is_empty() {
            return report;
        }

        let results: Vec<(FreezeEscalation, Option<pb::MemoryReportItem>)> = stream::iter(jobs)
            .map(|job| async move {
                let reason = format!(
                    "watchdog freeze hold {}ms reached deadline {effective_deadline_ms}ms (max {}ms); force-thawing under existing memory.high cap",
                    job.held_ms,
                    self.config.max_freeze_hold_ms
                );
                adx_observability::warn!(
                    node_id = %self.node_id,
                    environment_id = %job.env_id,
                    runtime_id = %job.runtime_id,
                    generation = job.generation,
                    frozen_duration_ms = job.held_ms,
                    max_freeze_hold_ms = self.config.max_freeze_hold_ms,
                    booked_bytes = job.booked_bytes,
                    %reason,
                    "watchdog freeze deadline reached; force-thawing sandbox concurrently"
                );
                let rpc_res = self
                    .backend
                    .update_memory_limits(&job.runtime_id, job.req)
                    .await;
                let done_mono_ms = self.live_now_mono_ms();
                let mut forced_thawed = false;
                let mut alert_item = None;
                match rpc_res {
                    Ok(t_resp) if t_resp.applied && !t_resp.frozen => {
                        let sample_seq = {
                            let mut inner = self.inner.lock().await;
                            let mut next_sample_seq = 1u64;
                            if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                                track.thaw_in_flight = false;
                                track.binding.applied_seq = track
                                    .binding
                                    .applied_seq
                                    .max(t_resp.applied_seq)
                                    .max(job.expected_seq);
                                track.next_write_seq =
                                    track.next_write_seq.max(track.binding.applied_seq);
                                track.frozen_since_mono_ms = None;
                                track.escalated = true;
                                track.freeze_cooldown_until_mono_ms = Some(
                                    done_mono_ms
                                        .saturating_add(self.config.freeze_reentry_cooldown_ms),
                                );
                                track.sample_seq = track.sample_seq.saturating_add(1);
                                next_sample_seq = track.sample_seq;
                            }
                            inner.frozen_order.retain(|id| id != &job.env_id);
                            next_sample_seq
                        };
                        forced_thawed = true;
                        alert_item = Some(pb::MemoryReportItem {
                            environment_id: job.env_id.clone(),
                            assignment_id: job.assignment_id,
                            generation: job.generation,
                            runtime_id: job.runtime_id.clone(),
                            node_id: self.node_id.clone(),
                            node_session: self.node_session.clone(),
                            sample_seq,
                            usage_bytes: job.last_usage_bytes.max(job.confirmed_limit_bytes),
                            memory_limit_bytes: job.confirmed_limit_bytes,
                            memory_high_bytes: job.confirmed_high_bytes,
                            high_event_triggered: true,
                            oom_events: job.last_oom_events,
                            observed_at_unix_seconds: now_wall_ms / 1000,
                            observed_at_unix_ms: now_wall_ms,
                            epoch: observed_epoch,
                            urgency: "high_event".into(),
                        });
                    }
                    Ok(t_resp) => {
                        let mut inner = self.inner.lock().await;
                        if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                            track.thaw_in_flight = false;
                        }
                        adx_observability::error!(
                            node_id = %self.node_id,
                            environment_id = %job.env_id,
                            runtime_id = %job.runtime_id,
                            applied = t_resp.applied,
                            frozen = t_resp.frozen,
                            code = %t_resp.code,
                            "watchdog force-thaw readback did not confirm unfrozen; will retry next 100ms tick"
                        );
                    }
                    Err(err) => {
                        let mut inner = self.inner.lock().await;
                        if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                            track.thaw_in_flight = false;
                        }
                        adx_observability::error!(
                            node_id = %self.node_id,
                            environment_id = %job.env_id,
                            runtime_id = %job.runtime_id,
                            %err,
                            "watchdog force-thaw RPC failed; will retry next 100ms tick"
                        );
                    }
                }
                (
                    FreezeEscalation {
                        environment_id: job.env_id,
                        runtime_id: job.runtime_id,
                        generation: job.generation,
                        frozen_duration_ms: job.held_ms,
                        booked_bytes: job.booked_bytes,
                        forced_thawed,
                        reason,
                    },
                    alert_item,
                )
            })
            .buffer_unordered(SANDBOXD_RPC_CONCURRENCY)
            .collect()
            .await;

        let mut escalation_pressure_reports = Vec::new();
        for (esc, alert) in results {
            if esc.forced_thawed {
                report.escalation_thawed.push(esc.environment_id.clone());
            }
            if let Some(item) = alert {
                escalation_pressure_reports.push(item);
            }
            report.escalations.push(esc);
        }

        if !escalation_pressure_reports.is_empty() {
            let batches = self
                .build_size_bounded_batches(
                    observed_epoch,
                    now_wall_ms,
                    0,
                    false,
                    escalation_pressure_reports,
                    Vec::new(),
                )
                .await;
            for batch in batches {
                report.batches_sent += 1;
                report.reports_sent += batch.reports.len();
                if let Err(err) = self.coordinator.report_memory_batch(batch).await {
                    adx_observability::warn!(
                        node_id = %self.node_id,
                        %err,
                        "watchdog failed to push freeze-escalation pressure alert batch to Coordinator"
                    );
                }
            }
        }
        report
    }

    async fn evaluate_frozen_staged_thaw_and_escalation(
        &self,
        now_mono_ms: u64,
        now_wall_ms: u64,
        use_live_clock: bool,
        just_frozen: &BTreeSet<String>,
        report: &mut TickReport,
    ) {
        let cap_mem = self.adxlet.schedulable_capacity().memory_bytes;
        let gross_mem = self.adxlet.capacity().memory_bytes;
        let used_mem = self.adxlet.used().memory_bytes;
        let booked_margin = cap_mem.saturating_sub(used_mem);
        let parent_current = self.observe_parent_memory_current_bytes().await;
        // Bug R2-5: Combine booked headroom with real physical parent-cgroup headroom
        // (`gross - parent_memory_current - cushion`, keeping cushion >= max(10% * gross, 2 GiB)
        // on real nodes). Unfrozen sandboxes keep their existing `memory.max`/`memory.high`
        // untouched so kernel `memory.high` provides smooth backpressure with zero OOM.
        let physical_margin = parent_current.map_or(0, |cur| {
            let two_gib = 2u64 * 1024 * 1024 * 1024;
            let physical_cushion = (gross_mem / 10).max(two_gib.min(gross_mem / 2));
            gross_mem
                .saturating_sub(cur)
                .saturating_sub(physical_cushion)
        });
        let mut available_margin = booked_margin.max(physical_margin);
        let thawed_by_physical_headroom = booked_margin < self.config.thaw_safety_margin_bytes;
        let effective_deadline_ms = self.effective_freeze_deadline_ms();
        let observed_epoch = self.coordinator_epoch.load(Ordering::Acquire).max(1);

        struct ThawJob {
            env_id: String,
            runtime_id: String,
            assignment_id: String,
            generation: u64,
            booked_bytes: u64,
            confirmed_limit_bytes: u64,
            confirmed_high_bytes: u64,
            last_usage_bytes: u64,
            last_oom_events: u64,
            held_ms: u64,
            expected_seq: u64,
            is_escalation: bool,
            margin_at_plan: u64,
            req: sb_pb::UpdateMemoryLimitsRequest,
        }

        // Snapshot both staged-thaw and escalation-force-thaw candidates under lock (marking
        // `thaw_in_flight = true`), then execute ALL `UpdateMemoryLimits(freeze=false)` RPCs
        // CONCURRENTLY outside the lock (Bug R2-8)!
        let jobs: Vec<ThawJob> = {
            let mut inner = self.inner.lock().await;
            let we = inner.writer_state.writer_epoch;
            let candidates: Vec<String> = inner.frozen_order.iter().cloned().collect();
            let mut planned_staged = 0usize;
            let mut out = Vec::new();
            for env_id in candidates {
                let snap = inner.tracks.get(&env_id).and_then(|t| {
                    if t.thaw_in_flight {
                        return None;
                    }
                    let since = t.frozen_since_mono_ms?;
                    Some((since, t.binding.booked_bytes))
                });
                let Some((frozen_since, booked_bytes)) = snap else {
                    continue;
                };
                let held_ms = now_mono_ms.saturating_sub(frozen_since);
                let can_staged_thaw = !just_frozen.contains(&env_id)
                    && held_ms > 0
                    && planned_staged < self.config.max_thaw_batch_size
                    && available_margin >= self.config.thaw_safety_margin_bytes;
                let is_overdue = held_ms >= effective_deadline_ms;
                if !can_staged_thaw && !is_overdue {
                    continue;
                }
                let margin_at_plan = available_margin;
                if can_staged_thaw {
                    planned_staged += 1;
                    available_margin = available_margin.saturating_sub(booked_bytes);
                }
                inner.op_counter = inner.op_counter.saturating_add(1);
                let op_seq = inner.op_counter;
                let track = inner.tracks.get_mut(&env_id).expect("checked above");
                track.thaw_in_flight = true;
                track.next_write_seq = track
                    .next_write_seq
                    .max(track.binding.applied_seq)
                    .saturating_add(1);
                let expected_seq = track.next_write_seq;
                out.push(ThawJob {
                    env_id,
                    runtime_id: track.binding.runtime_id.clone(),
                    assignment_id: track.binding.assignment_id.clone(),
                    generation: track.binding.generation,
                    booked_bytes: track.binding.booked_bytes,
                    confirmed_limit_bytes: track.binding.confirmed_limit_bytes,
                    confirmed_high_bytes: track.binding.confirmed_high_bytes,
                    last_usage_bytes: track
                        .last_reported_usage_bytes
                        .unwrap_or(track.binding.booked_bytes),
                    last_oom_events: track.last_oom_events,
                    held_ms,
                    expected_seq,
                    is_escalation: !can_staged_thaw,
                    margin_at_plan,
                    req: sb_pb::UpdateMemoryLimitsRequest {
                        id: track.binding.sandbox_id.clone(),
                        lease_generation: track.binding.lease_generation,
                        writer_epoch: we,
                        expected_seq,
                        op_id: make_op_id_32_hex(&self.node_id, we, op_seq),
                        payload_digest: memory_update_payload_digest(None, None, Some(false)),
                        memory_max_bytes: None,
                        memory_high_bytes: None,
                        freeze: Some(false),
                    },
                });
            }
            out
        };

        if jobs.is_empty() {
            return;
        }

        enum ThawOutcome {
            StagedThawed(String),
            Escalated(FreezeEscalation, Option<pb::MemoryReportItem>),
            FailedStaged,
        }

        let outcomes: Vec<ThawOutcome> = stream::iter(jobs)
            .map(|job| async move {
                if job.is_escalation {
                    let reason = format!(
                        "freeze hold {}ms reached deadline {effective_deadline_ms}ms (max {}ms) with margin {}B < {}B (booked_margin={booked_margin}B, physical_margin={physical_margin}B); force-thawing under existing memory.high cap",
                        job.held_ms,
                        self.config.max_freeze_hold_ms,
                        job.margin_at_plan,
                        self.config.thaw_safety_margin_bytes
                    );
                    adx_observability::warn!(
                        node_id = %self.node_id,
                        environment_id = %job.env_id,
                        runtime_id = %job.runtime_id,
                        generation = job.generation,
                        frozen_duration_ms = job.held_ms,
                        max_freeze_hold_ms = self.config.max_freeze_hold_ms,
                        booked_bytes = job.booked_bytes,
                        available_margin = job.margin_at_plan,
                        booked_margin,
                        physical_margin,
                        %reason,
                        "freeze hold bound reached; force-thawing sandbox and escalating pressure alert"
                    );
                    let rpc_res = self
                        .backend
                        .update_memory_limits(&job.runtime_id, job.req)
                        .await;
                    let done_mono_ms = if use_live_clock {
                        self.live_now_mono_ms()
                    } else {
                        now_mono_ms
                    };
                    let mut forced_thawed = false;
                    let mut alert_item = None;
                    match rpc_res {
                        Ok(t_resp) if t_resp.applied && !t_resp.frozen => {
                            let sample_seq = {
                                let mut inner = self.inner.lock().await;
                                let mut next_sample_seq = 1u64;
                                if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                                    track.thaw_in_flight = false;
                                    track.binding.applied_seq = track
                                        .binding
                                        .applied_seq
                                        .max(t_resp.applied_seq)
                                        .max(job.expected_seq);
                                    track.next_write_seq =
                                        track.next_write_seq.max(track.binding.applied_seq);
                                    track.frozen_since_mono_ms = None;
                                    track.escalated = true;
                                    track.freeze_cooldown_until_mono_ms = Some(
                                        done_mono_ms
                                            .saturating_add(self.config.freeze_reentry_cooldown_ms),
                                    );
                                    track.sample_seq = track.sample_seq.saturating_add(1);
                                    next_sample_seq = track.sample_seq;
                                }
                                inner.frozen_order.retain(|id| id != &job.env_id);
                                next_sample_seq
                            };
                            forced_thawed = true;
                            alert_item = Some(pb::MemoryReportItem {
                                environment_id: job.env_id.clone(),
                                assignment_id: job.assignment_id,
                                generation: job.generation,
                                runtime_id: job.runtime_id.clone(),
                                node_id: self.node_id.clone(),
                                node_session: self.node_session.clone(),
                                sample_seq,
                                usage_bytes: job.last_usage_bytes.max(job.confirmed_limit_bytes),
                                memory_limit_bytes: job.confirmed_limit_bytes,
                                memory_high_bytes: job.confirmed_high_bytes,
                                high_event_triggered: true,
                                oom_events: job.last_oom_events,
                                observed_at_unix_seconds: now_wall_ms / 1000,
                                observed_at_unix_ms: now_wall_ms,
                                epoch: observed_epoch,
                                urgency: "high_event".into(),
                            });
                        }
                        Ok(t_resp) => {
                            let mut inner = self.inner.lock().await;
                            if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                                track.thaw_in_flight = false;
                            }
                            adx_observability::error!(
                                node_id = %self.node_id,
                                environment_id = %job.env_id,
                                runtime_id = %job.runtime_id,
                                applied = t_resp.applied,
                                frozen = t_resp.frozen,
                                code = %t_resp.code,
                                "bounded freeze force-thaw readback did not confirm unfrozen; will retry next tick"
                            );
                        }
                        Err(err) => {
                            let mut inner = self.inner.lock().await;
                            if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                                track.thaw_in_flight = false;
                            }
                            adx_observability::error!(
                                node_id = %self.node_id,
                                environment_id = %job.env_id,
                                runtime_id = %job.runtime_id,
                                %err,
                                "bounded freeze force-thaw RPC failed; will retry next tick"
                            );
                        }
                    }
                    ThawOutcome::Escalated(
                        FreezeEscalation {
                            environment_id: job.env_id,
                            runtime_id: job.runtime_id,
                            generation: job.generation,
                            frozen_duration_ms: job.held_ms,
                            booked_bytes: job.booked_bytes,
                            forced_thawed,
                            reason,
                        },
                        alert_item,
                    )
                } else {
                    let rpc_res = self
                        .backend
                        .update_memory_limits(&job.runtime_id, job.req)
                        .await;
                    let done_mono_ms = if use_live_clock {
                        self.live_now_mono_ms()
                    } else {
                        now_mono_ms
                    };
                    if let Ok(t_resp) = rpc_res {
                        if t_resp.applied && !t_resp.frozen {
                            let mut inner = self.inner.lock().await;
                            if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                                track.thaw_in_flight = false;
                                track.binding.applied_seq = track
                                    .binding
                                    .applied_seq
                                    .max(t_resp.applied_seq)
                                    .max(job.expected_seq);
                                track.next_write_seq =
                                    track.next_write_seq.max(track.binding.applied_seq);
                                track.frozen_since_mono_ms = None;
                                track.escalated = false;
                                if thawed_by_physical_headroom {
                                    track.freeze_cooldown_until_mono_ms = Some(
                                        done_mono_ms
                                            .saturating_add(self.config.freeze_reentry_cooldown_ms),
                                    );
                                }
                            }
                            inner.frozen_order.retain(|id| id != &job.env_id);
                            return ThawOutcome::StagedThawed(job.env_id);
                        }
                    }
                    let mut inner = self.inner.lock().await;
                    if let Some(track) = inner.tracks.get_mut(&job.env_id) {
                        track.thaw_in_flight = false;
                    }
                    ThawOutcome::FailedStaged
                }
            })
            .buffer_unordered(SANDBOXD_RPC_CONCURRENCY)
            .collect()
            .await;

        let mut escalation_pressure_reports: Vec<pb::MemoryReportItem> = Vec::new();
        for outcome in outcomes {
            match outcome {
                ThawOutcome::StagedThawed(env_id) => report.thawed_now.push(env_id),
                ThawOutcome::Escalated(esc, alert) => {
                    if esc.forced_thawed {
                        report.escalation_thawed.push(esc.environment_id.clone());
                    }
                    if let Some(item) = alert {
                        escalation_pressure_reports.push(item);
                    }
                    report.escalations.push(esc);
                }
                ThawOutcome::FailedStaged => {}
            }
        }
        report.thawed_now.sort();

        // Flush high-urgency pressure alerts to Coordinator for escalated sandboxes so W4
        // immediately observes persistent pressure and schedules parks/pacing.
        if !escalation_pressure_reports.is_empty() {
            let batches = self
                .build_size_bounded_batches(
                    observed_epoch,
                    now_wall_ms,
                    0,
                    false,
                    escalation_pressure_reports,
                    Vec::new(),
                )
                .await;
            for batch in batches {
                report.batches_sent += 1;
                report.reports_sent += batch.reports.len();
                if let Err(err) = self.coordinator.report_memory_batch(batch).await {
                    adx_observability::warn!(
                        node_id = %self.node_id,
                        %err,
                        "failed to push freeze-escalation pressure alert batch to Coordinator"
                    );
                }
            }
        }
    }

    async fn build_size_bounded_batches(
        &self,
        epoch: u64,
        sent_at_unix_ms: u64,
        restart_session_epoch: u64,
        include_pending_directives: bool,
        reports: Vec<pb::MemoryReportItem>,
        confirms: Vec<pb::MemoryConfirmItem>,
    ) -> Vec<pb::MemoryBatchRequest> {
        if reports.is_empty()
            && confirms.is_empty()
            && !include_pending_directives
            && self.sampler.is_none()
        {
            return Vec::new();
        }
        let mut inner = self.inner.lock().await;
        let max_bytes = self
            .config
            .max_batch_bytes
            .min(MAX_MEMORY_BATCH_BYTES)
            .saturating_sub(if self.sampler.is_some() { 40 } else { 0 });
        let max_items = self.config.max_batch_items.max(1);

        let mut batches: Vec<pb::MemoryBatchRequest> = Vec::new();
        let mut cur_reports: Vec<pb::MemoryReportItem> = Vec::new();
        let mut cur_confirms: Vec<pb::MemoryConfirmItem> = Vec::new();
        let mut first_batch = true;

        let make_batch = |batch_seq: u64,
                          r: Vec<pb::MemoryReportItem>,
                          c: Vec<pb::MemoryConfirmItem>,
                          first: bool| pb::MemoryBatchRequest {
            admission_load: None,
            metered: vec![],
            schema_version: 3,
            batch_id: format!("mb-{}-{batch_seq}", self.node_id),
            node_id: self.node_id.clone(),
            node_session: self.node_session.clone(),
            epoch,
            sent_at_unix_ms,
            reports: r,
            confirms: c,
            // The Coordinator stores the sample window per environment. Every
            // chunk has to fence its own rows, even after a partial retry.
            restart_session_epoch,
            include_pending_directives: first && include_pending_directives,
        };

        for item in confirms {
            cur_confirms.push(item);
            let probe = make_batch(
                inner.batch_counter + 1,
                cur_reports.clone(),
                cur_confirms.clone(),
                first_batch,
            );
            if (cur_reports.len() + cur_confirms.len() > max_items
                || probe.encoded_len() > max_bytes)
                && cur_confirms.len() > 1
            {
                let last = cur_confirms.pop().expect("non-empty confirms");
                inner.batch_counter += 1;
                batches.push(make_batch(
                    inner.batch_counter,
                    std::mem::take(&mut cur_reports),
                    std::mem::take(&mut cur_confirms),
                    first_batch,
                ));
                first_batch = false;
                cur_confirms.push(last);
            }
        }

        for item in reports {
            cur_reports.push(item);
            let probe = make_batch(
                inner.batch_counter + 1,
                cur_reports.clone(),
                cur_confirms.clone(),
                first_batch,
            );
            if (cur_reports.len() + cur_confirms.len() > max_items
                || probe.encoded_len() > max_bytes)
                && (cur_reports.len() + cur_confirms.len() > 1)
            {
                let last = cur_reports.pop().expect("non-empty reports");
                inner.batch_counter += 1;
                batches.push(make_batch(
                    inner.batch_counter,
                    std::mem::take(&mut cur_reports),
                    std::mem::take(&mut cur_confirms),
                    first_batch,
                ));
                first_batch = false;
                cur_reports.push(last);
            }
        }

        if !cur_reports.is_empty()
            || !cur_confirms.is_empty()
            || (first_batch && (include_pending_directives || self.sampler.is_some()))
        {
            inner.batch_counter += 1;
            batches.push(make_batch(
                inner.batch_counter,
                cur_reports,
                cur_confirms,
                first_batch,
            ));
        }

        // Keep the existing byte/item chunking. Fields 7 and 12 have
        // identical protobuf tag widths. Read-only rows bypass elastic writes.
        for batch in &mut batches {
            let (metered, reports) = std::mem::take(&mut batch.reports)
                .into_iter()
                .partition(|r| r.urgency == "metered");
            batch.metered = metered;
            batch.reports = reports;
        }
        batches
    }

    async fn persist_state(&self) -> Result<()> {
        let Some(path) = self.config.state_file.clone() else {
            return Ok(());
        };
        let snapshot = {
            let mut inner = self.inner.lock().await;
            inner.writer_state.environments = inner
                .tracks
                .iter()
                .map(|(k, v)| (k.clone(), v.binding.clone()))
                .collect();
            // Bug R2-8: Skip disk write & fsync completely when persisted state is unchanged!
            if inner.last_persisted_state.as_ref() == Some(&inner.writer_state) {
                return Ok(());
            }
            inner.writer_state.clone()
        };
        let snapshot_for_disk = snapshot.clone();
        tokio::task::spawn_blocking(move || save_writer_state_atomic(&path, &snapshot_for_disk))
            .await
            .map_err(|e| Error::Unavailable(format!("persist_state task failed: {e}")))??;
        self.persist_writes.fetch_add(1, Ordering::Release);
        self.inner.lock().await.last_persisted_state = Some(snapshot);
        Ok(())
    }

    /// Background control loop driven at `config.sample_interval_ms` (default 250 ms), paired
    /// with an independent high-priority 100 ms freeze-deadline watchdog task (Bug R2-8) so
    /// overdue frozen sandboxes are force-thawed concurrently without ever waiting on slow
    /// `Stats()` or `freeze` RPCs.
    pub async fn run(self: Arc<Self>) {
        let watchdog_self = self.clone();
        let watchdog_interval_ms = FREEZE_WATCHDOG_INTERVAL_MS
            .min(self.config.sample_interval_ms.max(10))
            .max(10);
        let watchdog = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(watchdog_interval_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if watchdog_self.adxlet.is_stopping() {
                    break;
                }
                let wd_report = watchdog_self.enforce_freeze_deadlines_once().await;
                if !wd_report.escalations.is_empty() || !wd_report.escalation_thawed.is_empty() {
                    adx_observability::warn!(
                        node_id = %watchdog_self.node_id,
                        escalation_thawed = wd_report.escalation_thawed.len(),
                        escalations = wd_report.escalations.len(),
                        "DynamicMemoryController 100ms freeze-deadline watchdog force-thawed overdue sandboxes"
                    );
                }
            }
        });

        let mut period = self.config.sample_interval_ms.max(10);
        if self.sampler.is_some() && self.pacing != adx_core::admission::Pacing::Off {
            period = period.min(100);
        }
        let mut interval = tokio::time::interval(Duration::from_millis(period));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if self.adxlet.is_stopping() {
                break;
            }
            match self.tick_once().await {
                Ok(report) => {
                    if !report.escalations.is_empty()
                        || !report.escalation_thawed.is_empty()
                        || !report.frozen_now.is_empty()
                        || !report.thawed_now.is_empty()
                    {
                        adx_observability::warn!(
                            node_id = %self.node_id,
                            sampled = report.sampled,
                            frozen_now = report.frozen_now.len(),
                            staged_thawed = report.thawed_now.len(),
                            escalation_thawed = report.escalation_thawed.len(),
                            escalations = report.escalations.len(),
                            "DynamicMemoryController pressure/thaw/escalation tick summary"
                        );
                    }
                }
                Err(err) => {
                    adx_observability::warn!(
                        node_id = %self.node_id,
                        %err,
                        "DynamicMemoryController tick failed"
                    );
                }
            }
        }
        watchdog.abort();
    }
}
