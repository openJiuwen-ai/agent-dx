//! Node-local admission and serial Environment lifecycle ownership.

#[cfg(test)]
extern crate self as adxlet;

pub mod activity;
pub mod admin;
pub mod checkpoint;
pub mod control_stream;
mod controller;
pub mod dynamic_memory;
pub mod egress_config;
pub mod egress_control;
mod elasticity_exec;
pub mod execd_history;
mod local;
mod model_gate;
pub use local::LocalReservation;
pub mod jiuwenbox;
pub mod journal;
pub mod managed_mounts;
pub mod metrics;
pub mod network_baseline;
pub mod node_reconciliation;
pub mod pressure_pause;
pub mod proxy;
pub mod readiness;
mod reconciliation;
pub use pressure_pause::{EscalationMode, PressurePauseLedger, PressurePauseOptions};
pub use reconciliation::ReconciliationStats;
pub mod resources;
pub mod routes;
pub mod rpc;
pub mod runtime_control;
pub mod runtime_logs;
pub mod runtime_router;
pub mod sandboxd;
pub mod upgrade;

use adx_core::scheduling::{validate_device_assignment, Device, DeviceAllocation, DeviceLedger};
use adx_core::{
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error, ResourceLedger,
    Resources, Result,
};
use adx_protocol::control::NodeAdmissionBlocker;
use async_trait::async_trait;
pub use controller::EnvironmentHandle;
use resources::{DiskSamples, PressureGate, PressureResources};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Coordinator has committed the record to cluster storage.
    Published,
    /// A local durable degradation journal accepted it; cluster routing is stale.
    Journaled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationResult {
    /// True only for the controller command that performed the initial start.
    pub newly_created: bool,
    pub record: EnvironmentRecord,
    pub durability: Durability,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetiredDeleteFence {
    Failed(u64),
    Revision(u64),
}

#[derive(Clone)]
struct RetiredEnvironment {
    generation: u64,
    result: Option<OperationResult>,
    coordinator_delete_fence: Option<RetiredDeleteFence>,
    expires_at: Instant,
}

/// Highest Coordinator primary epoch this node process has observed. Commands
/// whose epoch trails this record come from a deposed primary and are rejected.
#[derive(Debug, Default)]
pub(crate) struct CoordinatorEpochFence {
    max: std::sync::atomic::AtomicU64,
}

/// Outcome of fencing one node command against the observed primary epochs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EpochFence {
    /// Command accepted; carries the highest observed epoch after acceptance.
    Accepted(u64),
    /// Command epoch trails the recorded maximum: a late command from a
    /// deposed Coordinator primary.
    Stale { command: u64, observed: u64 },
}

impl CoordinatorEpochFence {
    /// Record an epoch observed in a RegisterNode or InspectNode response.
    /// Zero is the proto default for an absent field and never lowers the record.
    pub(crate) fn observe(&self, epoch: u64) {
        self.max
            .fetch_max(epoch, std::sync::atomic::Ordering::Relaxed);
    }

    /// Fence one node command. An absent epoch (zero) cannot fence and is
    /// accepted without advancing the record; a command epoch equal to or
    /// above the record is accepted and advances it.
    pub(crate) fn fence(&self, epoch: u64) -> EpochFence {
        if epoch == 0 {
            return EpochFence::Accepted(self.max.load(std::sync::atomic::Ordering::Relaxed));
        }
        let observed = self
            .max
            .fetch_max(epoch, std::sync::atomic::Ordering::Relaxed);
        if epoch < observed {
            EpochFence::Stale {
                command: epoch,
                observed,
            }
        } else {
            EpochFence::Accepted(epoch)
        }
    }

    pub(crate) fn observed(&self) -> u64 {
        self.max.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeObservation {
    pub environment_id: String,
    pub runtime_id: String,
    pub generation: u64,
    pub tenant_id: String,
    pub running: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeStatus {
    pub running: bool,
    pub failure: Option<adx_core::RuntimeFailure>,
}

/// Identity of the immutable deployment root used by default-profile executions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeRootfsIdentity {
    pub path: String,
    pub sha256: String,
}

/// Inputs scoped to one Start/Restore. Forward the entire launch through adapters.
/// Replaying the same execution must reuse the original token. Drivers may return
/// a cached address without updating the credentials of the running Execd.
/// Only callers without a control endpoint may omit the token. Never persist it in the spec.
#[derive(Clone, Copy)]
pub struct RuntimeLaunch<'a> {
    pub spec: &'a EnvironmentSpec,
    pub control_token: Option<&'a str>,
}

impl<'a> From<&'a EnvironmentSpec> for RuntimeLaunch<'a> {
    fn from(spec: &'a EnvironmentSpec) -> Self {
        Self {
            spec,
            control_token: None,
        }
    }
}

#[async_trait]
pub trait RuntimeDriver: Send + Sync {
    fn execd_history(&self) -> Option<&Arc<crate::execd_history::History>> {
        None
    }

    /// Deployment-owned (default RootFS, EROFS bootstrap) paths for fresh VMs.
    fn vm_artifacts(&self) -> Option<(&str, &str)> {
        None
    }

    /// Unknown or non-local defaults cannot establish cross-node rootfs compatibility.
    fn runtime_rootfs_identity(&self) -> Option<RuntimeRootfsIdentity> {
        None
    }

    /// Whether a successful restore keeps caller-owned checkpoint input files.
    /// Unknown drivers conservatively retain their input until execution stops.
    fn retains_checkpoint_files(&self, _runtime_class: &str) -> bool {
        true
    }

    /// Whether a running capture keeps its newly written files as runtime input.
    /// Drivers can distinguish capture output from asynchronous restore input.
    fn retains_capture_files(&self, runtime_class: &str) -> bool {
        self.retains_checkpoint_files(runtime_class)
    }

    /// Backend sandbox identifier for the runtime, when the backend exposes one.
    async fn sandbox_id(&self, _runtime_id: &str) -> Option<String> {
        None
    }

    /// Cold restart of an existing execution bound to a verified historical tree.
    async fn restart_with_execd(
        &self,
        _launch: RuntimeLaunch<'_>,
        _record: &adx_core::EnvironmentRecord,
        _tree: &crate::execd_history::VerifiedTree,
        _deadline: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        Err(Error::Conflict)
    }

    /// Cached verified cgroup v2 memory lease captured from `sandboxd.Start`.
    fn memory_lease(&self, _runtime_id: &str) -> Option<sandboxd::SandboxMemoryLease> {
        None
    }

    /// Drop restore peak (`exec + peak -> exec`) via `sandboxd.UpdateMemoryLimits`
    /// ONLY after verified `shim_ack_generation >= target_generation`.
    #[allow(clippy::too_many_arguments)]
    async fn drop_restore_peak_after_shim_ack(
        &self,
        _runtime_id: &str,
        _writer_epoch: u64,
        _expected_seq: u64,
        _op_id: &str,
        _exec_memory_bytes: u64,
        _shim_ack_generation: u64,
        _target_generation: u64,
    ) -> Result<sandboxd::proto::UpdateMemoryLimitsResponse> {
        Err(Error::Invalid(
            "runtime does not support elastic memory peak drop".into(),
        ))
    }

    /// Prepare and start within the create deadline rather than the node RPC cap.
    async fn start_with_deadline(
        &self,
        launch: RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        deadline: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        tokio::time::timeout_at(
            deadline,
            self.start(launch, runtime_id, generation, devices),
        )
        .await
        .map_err(|_| Error::Unavailable("runtime start deadline exceeded".into()))?
    }
    async fn restore_from_with_deadline(
        &self,
        launch: RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        source: RestoreSource<'_>,
        deadline: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        tokio::time::timeout_at(
            deadline,
            self.restore_from(
                launch,
                runtime_id,
                generation,
                devices,
                source.path,
                source.origin,
            ),
        )
        .await
        .map_err(|_| Error::Unavailable("runtime restore deadline exceeded".into()))?
    }
    async fn wait_exit(&self, _runtime_id: &str) -> Result<adx_core::RuntimeFailure> {
        std::future::pending().await
    }
    async fn stats(&self, _runtime_id: &str) -> Result<metrics::RuntimeUsage> {
        Err(Error::Unavailable("runtime usage is unavailable".into()))
    }
    async fn checkpoint_supported(&self, _runtime: &str) -> Result<()> {
        Err(Error::Invalid(
            "runtime does not support checkpoint/restore".into(),
        ))
    }
    /// Immutable execution requirements captured before checkpointing. An empty
    /// profile is unknown, not evidence of cross-node restore compatibility.
    fn recovery_profile(
        &self,
        _spec: &EnvironmentSpec,
        _verified: Option<&execd_history::VerifiedTree>,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        Ok(Default::default())
    }
    async fn checkpoint(
        &self,
        _runtime_id: &str,
        _path: &std::path::Path,
        _timeout: Duration,
    ) -> Result<()> {
        Err(Error::Invalid("runtime does not support checkpoint".into()))
    }
    /// Capture a local recovery point while keeping the same execution alive.
    async fn checkpoint_running(
        &self,
        _runtime_id: &str,
        _path: &std::path::Path,
        _timeout: Duration,
    ) -> Result<()> {
        Err(Error::Invalid(
            "runtime does not support running checkpoint".into(),
        ))
    }
    async fn restore(
        &self,
        _launch: RuntimeLaunch<'_>,
        _runtime_id: &str,
        _generation: u64,
        _devices: &[DeviceAllocation],
        _path: &std::path::Path,
    ) -> Result<std::net::IpAddr> {
        Err(Error::Invalid("runtime does not support restore".into()))
    }
    async fn restore_from(
        &self,
        launch: RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &std::path::Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
    ) -> Result<std::net::IpAddr> {
        if origin.is_some() {
            return Err(Error::Invalid(
                "runtime does not support snapshot cloning".into(),
            ));
        }
        self.restore(launch, runtime_id, generation, devices, path)
            .await
    }
    /// Restore with an explicit elastic memory envelope (`booked_memory_bytes` + `restore_peak_bytes`).
    async fn restore_from_with_memory(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &std::path::Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
        _memory: RestoreMemoryEnvelope,
    ) -> Result<std::net::IpAddr> {
        self.restore_from(launch, runtime_id, generation, devices, path, origin)
            .await
    }
    /// Read-only inventory of managed runtimes. Failure is never an empty list.
    async fn inventory(&self) -> Result<Vec<RuntimeObservation>> {
        Err(Error::Unavailable(
            "runtime inventory is unsupported".into(),
        ))
    }
    /// Reclaim native executions whose platform identity cannot be recovered.
    /// Called after validating a complete current node catalog. Implementations
    /// serialize collection against creation of each backend ID. Known executions
    /// are handled by their controller queues; at most `budget` unowned IDs are attempted.
    async fn reconcile_unowned_executions(
        &self,
        _catalog: &[EnvironmentRecord],
        _budget: usize,
    ) -> Result<()> {
        Ok(())
    }
    /// Rediscover executions using the validated, complete current node catalog.
    /// The caller closes admission and drains accepted operations before this call.
    async fn reconcile_inventory(
        &self,
        _catalog: &[EnvironmentRecord],
    ) -> Result<Vec<RuntimeObservation>> {
        self.inventory().await
    }
    /// Correlate the supplied platform execution identity with a backend-generated
    /// ID. A failed Start is terminal for this execution; a late backend must be
    /// removed by targeted cleanup retries, never adopted as a successful create.
    async fn start(
        &self,
        launch: RuntimeLaunch<'_>,
        runtime_id: &str,
        ownership_generation: u64,
        devices: &[DeviceAllocation],
    ) -> Result<std::net::IpAddr>;
    async fn is_running(&self, runtime_id: &str) -> Result<bool>;
    /// Observe terminal details before removing the backend. An unavailable
    /// observation is not proof that an execution exited.
    async fn observe(&self, runtime_id: &str) -> Result<RuntimeStatus> {
        Ok(RuntimeStatus {
            running: self.is_running(runtime_id).await?,
            failure: None,
        })
    }
    /// Use the same effective network as create/restore when replacing an ACL.
    async fn apply_network(&self, id: &str, spec: &EnvironmentSpec) -> Result<()> {
        if spec.access.is_some() {
            return Err(Error::Invalid(
                "runtime does not support selective egress".into(),
            ));
        }
        let options = &spec.execution;
        self.set_network_policy(
            id,
            options.network.as_ref(),
            &options.ports,
            options.tunnel_http_port,
        )
        .await
    }
    /// Atomically replace the complete runtime network policy. `None` clears it.
    async fn set_network_policy(
        &self,
        _runtime_id: &str,
        _policy: Option<&adx_core::execution::NetworkPolicy>,
        _ports: &[u16],
        _tunnel_http_port: Option<u16>,
    ) -> Result<()> {
        Err(Error::Invalid(
            "runtime does not support network policy updates".into(),
        ))
    }
    /// Idempotent. Confirm observed resources absent and serialize accepted starts.
    /// A transport-lost create may materialize later; such backends must collect
    /// late resources on repeated authoritative reconciliation before reuse.
    async fn remove(&self, runtime_id: &str) -> Result<()>;
}

pub struct RestoreSource<'a> {
    pub path: &'a std::path::Path,
    pub origin: Option<&'a adx_core::runtime::RuntimeIdentity>,
}

/// Optional elastic memory envelope for checkpoint restore (`exec + peak`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RestoreMemoryEnvelope {
    pub booked_memory_bytes: Option<u64>,
    pub restore_peak_bytes: u64,
}

impl RestoreMemoryEnvelope {
    pub fn effective_exec_bytes(&self, spec: &EnvironmentSpec) -> u64 {
        let floor = spec.floor_memory_bytes();
        let ceiling = spec.ceiling_memory_bytes();
        self.booked_memory_bytes
            .filter(|v| *v > 0)
            .unwrap_or_else(|| spec.birth_memory_bytes())
            .clamp(floor, ceiling)
    }

    pub fn effective_restore_limit_bytes(&self, spec: &EnvironmentSpec) -> u64 {
        let exec = self.effective_exec_bytes(spec);
        let raw = exec.saturating_add(self.restore_peak_bytes);
        if raw >= adx_core::MEMORY_PAGE_SIZE_BYTES {
            adx_core::align_up_page(raw)
        } else {
            raw
        }
    }
}

/// Initial scalar resources reserved in the node-local `ResourceLedger` for an environment.
/// For elastic specs, this uses `birth_memory_bytes()` rather than `ceiling` so high-density
/// nodes can admit more sandboxes than static ceiling capacity.
pub fn initial_booked_resources(spec: &EnvironmentSpec) -> Resources {
    spec.admission_resources()
}

#[async_trait]
pub trait Readiness: Send + Sync {
    async fn probe_failure(
        &self,
        _record: &EnvironmentRecord,
    ) -> Result<Option<adx_core::probes::ProbeFailure>> {
        Ok(None)
    }
    /// Register the expected execution before Start or restore can report Ready.
    fn expect_runtime(&self, _record: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
    async fn activity(&self, _record: &EnvironmentRecord) -> Result<(u64, u64)> {
        Err(Error::Unavailable("runtime activity is unavailable".into()))
    }
    /// Check mandatory service health without requiring idle activity support.
    /// Implementations with runtime status also aggregate reported guest services.
    async fn required_service_health(&self, record: &EnvironmentRecord) -> Result<()> {
        if record.spec.required_services().next().is_some() {
            self.activity(record).await.map(|_| ())
        } else {
            Ok(())
        }
    }
    /// Actively verify the same execution's Execd endpoint from this node.
    async fn check_data_plane(&self, record: &EnvironmentRecord) -> Result<()> {
        self.wait_ready(record).await
    }
    /// Runtime execution and the platform runtime service must both be ready.
    async fn wait_ready(&self, record: &EnvironmentRecord) -> Result<()>;
}

#[async_trait]
pub trait Routes: Send + Sync {
    /// Control new CONNECT admission for an unavailable execution.
    async fn set_runtime_unavailable(
        &self,
        _record: &EnvironmentRecord,
        _closed: bool,
    ) -> Result<()> {
        Err(Error::Unavailable(
            "runtime admission is unsupported".into(),
        ))
    }
    /// Whether runtime admission is closed for this execution. A closed gate
    /// remains observable while its binding is suspended.
    async fn runtime_admission(&self, _record: &EnvironmentRecord) -> Option<bool> {
        None
    }

    /// Close new business streams and wait for already accepted streams to end.
    /// A caller-supplied deadline bounds the wait; failure may leave admission
    /// closed, so callers retaining a Running execution must reopen it.
    async fn drain(&self, _record: &EnvironmentRecord) -> Result<()> {
        Err(Error::Unavailable("proxy draining is unavailable".into()))
    }
    /// Close new business stream admission only if the observed idle version still matches.
    async fn quiesce(
        &self,
        record: &EnvironmentRecord,
        session: &str,
        revision: u64,
    ) -> Result<bool> {
        let (current_session, current_revision, active) = self.activity(record).await?;
        Ok(current_session == session && current_revision == revision && active == 0)
    }
    async fn reopen(&self, record: &EnvironmentRecord) -> Result<()> {
        self.activate(record).await
    }
    /// (process session, cumulative activity revision, active streams).
    async fn activity_changed(
        &self,
        _record: &EnvironmentRecord,
        _previous: Option<(String, u64, u64)>,
    ) -> Result<(String, u64, u64)> {
        std::future::pending().await
    }
    async fn activity(&self, _record: &EnvironmentRecord) -> Result<(String, u64, u64)> {
        Err(Error::Unavailable("proxy activity is unavailable".into()))
    }
    async fn begin_reconcile(&self) -> Result<()> {
        Ok(())
    }
    async fn finish_reconcile(&self) -> Result<()> {
        Ok(())
    }
    /// Commit the recovered catalog before controllers perform lifecycle work.
    async fn complete_reconcile(&self) -> Result<()> {
        Ok(())
    }
    async fn relay_takeover_complete(&self) -> bool {
        false
    }
    async fn takeover_buffering(&self) -> bool {
        false
    }
    async fn ensure_synced(&self) -> Result<()> {
        Ok(())
    }
    /// Preserve ownership/version while withholding a temporarily unavailable route.
    async fn suspend(&self, _record: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
    /// Seed a complete recovery snapshot without exposing the execution yet.
    /// An already synchronized live session may retain its existing bindings.
    async fn seed_recovery(&self, record: &EnvironmentRecord) -> Result<()> {
        self.suspend(record).await
    }

    async fn retire_orphan(&self, _runtime: &RuntimeObservation) -> Result<()> {
        Err(Error::Unavailable(
            "orphan binding retirement is unsupported".into(),
        ))
    }
    /// Return after the local binding is applied, not merely enqueued.
    async fn activate(&self, record: &EnvironmentRecord) -> Result<()>;
    /// Restore the route of a Running execution after runtime readiness is verified.
    async fn recover_running(&self, record: &EnvironmentRecord) -> Result<()> {
        self.activate(record).await
    }
    /// Close local admission and retire sessions for this assignment identity.
    async fn retire(&self, record: &EnvironmentRecord) -> Result<()>;
}

#[async_trait]
pub trait StateSink: Send + Sync {
    /// Check a fresh authoritative catalog before discarding a result whose
    /// bounded receipt is gone. Offline/custom sinks cannot revoke ownership.
    async fn has_current_assignment(&self, _record: &EnvironmentRecord) -> Result<bool> {
        Err(Error::Unavailable(
            "authoritative assignment lookup unavailable".into(),
        ))
    }

    /// Resolve managed mounts only after Coordinator grants this concrete attempt.
    /// Custom/offline sinks cannot authorize a referenced Volume.
    async fn prepare_execution(
        &self,
        record: &EnvironmentRecord,
        _previous_runtime_id: &str,
    ) -> Result<EnvironmentSpec> {
        if record
            .spec
            .execution
            .mounts
            .iter()
            .any(|mount| matches!(mount.source, adx_core::execution::MountSource::Volume(_)))
        {
            return Err(Error::Unavailable(
                "Volume execution requires Coordinator authorization".into(),
            ));
        }
        Ok(record.spec.clone())
    }

    /// Persist cleanup evidence with the result; a journal must retain both.
    async fn commit_releasing(
        &self,
        record: &EnvironmentRecord,
        _stopped_runtime_ids: &[String],
    ) -> Result<Durability> {
        self.commit(record).await
    }

    /// Normal path: Coordinator -> cluster store. On outage, return Journaled only
    /// after a durable local append. Reject stale assignment generations and
    /// revisions. Repeated commits of an identical record are idempotent.
    async fn commit(&self, record: &EnvironmentRecord) -> Result<Durability>;

    /// Commit a deleted record together with checkpoint artifacts that may be
    /// removed only after Coordinator durably accepts this transition.
    ///
    /// The default preserves existing sinks that do not own checkpoint
    /// cleanup. Production sinks override this to carry the artifacts through
    /// the Coordinator commit.
    async fn commit_deleted(
        &self,
        record: &EnvironmentRecord,
        _cleanup_artifacts: &[adx_core::CheckpointArtifact],
        stopped_runtime_ids: &[String],
    ) -> Result<Durability> {
        self.commit_releasing(record, stopped_runtime_ids).await
    }
}

pub(crate) struct Admission {
    stopping: Arc<std::sync::atomic::AtomicBool>,
    ledger: ResourceLedger,
    devices: DeviceLedger,
    devices_valid_until: Option<Instant>,
    valid_until: Option<Instant>,
    maintenance: bool,
    pressure_blockers: [Option<NodeAdmissionBlocker>; 2],
    // Broker backpressure is for new work. A local resume still needs
    // current unblocked load, runtime health, capacity and device checks.
    hold_new_starts: bool,
    sandboxd_healthy: bool,
    runtime_classes: Option<std::collections::BTreeSet<String>>,
}

impl Admission {
    fn allocation_blockers(&self) -> impl Iterator<Item = NodeAdmissionBlocker> {
        use NodeAdmissionBlocker as Blocker;

        let used = self.ledger.charged();
        let capacity = self.ledger.capacity();
        [
            self.maintenance.then_some(Blocker::Maintenance),
            self.pressure_blockers[0],
            self.pressure_blockers[1],
            (!self.sandboxd_healthy).then_some(Blocker::SandboxdUnhealthy),
            (used.cpu_millis > capacity.cpu_millis).then_some(Blocker::CpuOvercommit),
            (used.memory_bytes > capacity.memory_bytes).then_some(Blocker::MemoryOvercommit),
            (used.disk_bytes > capacity.disk_bytes).then_some(Blocker::DiskOvercommit),
            self.runtime_classes
                .as_ref()
                .is_some_and(|classes| classes.is_empty())
                .then_some(Blocker::RuntimeUnavailable),
            self.valid_until
                .is_none()
                .then_some(Blocker::ResourceObservationMissing),
        ]
        .into_iter()
        .flatten()
    }

    fn check_runtime(&self, runtime_class: &str) -> Result<()> {
        if self.stopping.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Unavailable("node is stopping".into()));
        }
        if self.maintenance
            || self.pressure_blockers.iter().any(Option::is_some)
            || !self.sandboxd_healthy
            || self
                .runtime_classes
                .as_ref()
                .is_some_and(|classes| !classes.contains(runtime_class))
            || self.valid_until.is_none()
        {
            return Err(Error::NoCapacity);
        }
        Ok(())
    }

    fn reserve(&mut self, id: &str, spec: &EnvironmentSpec, assignment: &Assignment) -> Result<()> {
        self.check_runtime(&spec.runtime_class)?;
        if spec.execution.demand_admission
            && (self.hold_new_starts
                || !self.ledger.load_ready()
                || !self.ledger.fits_start(spec, self.ledger.available()))
        {
            return Err(Error::NoCapacity);
        }
        if !spec.scheduling.devices.is_empty() && self.devices_valid_until.is_none() {
            return Err(Error::NoCapacity);
        }
        self.ledger.reserve_with_devices(
            &mut self.devices,
            id,
            initial_booked_resources(spec),
            &spec.scheduling.devices,
            &assignment.devices,
        )?;
        self.ledger.track_start(id, spec);
        Ok(())
    }
    fn reserve_restore(
        &mut self,
        id: &str,
        spec: &EnvironmentSpec,
        assignment: &Assignment,
        envelope: Option<RestoreMemoryEnvelope>,
    ) -> Result<()> {
        self.check_runtime(&spec.runtime_class)?;
        if spec.execution.demand_admission
            && (!self.ledger.load_ready() || !self.ledger.fits_start(spec, self.ledger.available()))
        {
            return Err(Error::NoCapacity);
        }
        if !spec.scheduling.devices.is_empty() && self.devices_valid_until.is_none() {
            return Err(Error::NoCapacity);
        }
        let mut resources = initial_booked_resources(spec);
        if let Some(env) = envelope.filter(|_| !spec.metered()) {
            resources.memory_bytes = env.effective_restore_limit_bytes(spec);
        }
        self.ledger.reserve_with_devices(
            &mut self.devices,
            id,
            resources,
            &spec.scheduling.devices,
            &assignment.devices,
        )?;
        self.ledger.track_start(id, spec);
        Ok(())
    }
    fn replace_booked_memory(
        &mut self,
        id: &str,
        new_memory_bytes: u64,
        allow_headroom: bool,
    ) -> Result<()> {
        let Some(mut current) = self.ledger.reservation(id) else {
            return Err(Error::NotFound);
        };
        current.memory_bytes = new_memory_bytes;
        self.ledger.replace(id, current, allow_headroom)
    }
    fn release(&mut self, id: &str) -> Result<()> {
        self.ledger.release_with_devices(&mut self.devices, id)
    }

    fn restore(&mut self, id: &str, record: &EnvironmentRecord) -> Result<()> {
        let initial = initial_booked_resources(&record.spec);
        // R2-1: For elastic-memory sandboxes, live booked memory in the local ledger
        // legitimately diverges from birth (e.g., transient `exec + peak` during restore
        // or dynamic grow/shrink via `DynamicMemoryController`). Preserve the live memory
        // booking during periodic reconciliation instead of failing with `Error::Conflict`.
        let target = if record.spec.is_elastic_memory() {
            match self.ledger.reservation(id) {
                Some(existing)
                    if existing.cpu_millis == initial.cpu_millis
                        && existing.disk_bytes == initial.disk_bytes
                        && existing.memory_bytes > 0 =>
                {
                    existing
                }
                _ => initial,
            }
        } else {
            initial
        };
        self.ledger.restore_with_devices(
            &mut self.devices,
            id,
            target,
            &record.assignment.devices,
        )?;
        self.ledger.track_start(id, &record.spec);
        Ok(())
    }
}

/// Default per-adxlet limit for concurrent lifecycle checkpoints (tightened from 100 to 4).
pub const DEFAULT_MAX_CONCURRENT_CHECKPOINTS: usize = 4;

#[derive(Clone, Default)]
struct DiskGauge {
    success: bool,
    last: Option<(u8, u64)>,
}

#[derive(Default)]
struct PressureBoard {
    state: resources::NodePressureState,
    disks: Vec<DiskGauge>,
}

pub(crate) struct Services {
    stopping: Arc<std::sync::atomic::AtomicBool>,
    timer_handoff: Mutex<Option<controller::run_timer::TimerHandoff>>,
    runtime: Arc<dyn RuntimeDriver>,
    runtime_control: Option<runtime_control::RuntimeControlClient>,
    readiness: Arc<dyn Readiness>,
    routes: Arc<dyn Routes>,
    sink: Arc<dyn StateSink>,
    admission: Arc<Mutex<Admission>>,
    pressure: Arc<RwLock<PressureBoard>>,
    pressure_signal: watch::Sender<()>,
    pressure_pause_options: PressurePauseOptions,
    pressure_pause_ledger: Arc<Mutex<PressurePauseLedger>>,
    local_changes: Arc<Mutex<std::collections::BTreeSet<String>>>,
    local_change_requested: Arc<tokio::sync::Notify>,
    operation_timeout: Duration,
    checkpoint: Option<Arc<checkpoint::CheckpointServices>>,
    checkpoint_slots: Arc<tokio::sync::Semaphore>,
    snapshots: Option<Arc<dyn checkpoint::SnapshotCatalog>>,
    metrics: metrics::Metrics,
    health_failure_threshold: Option<u32>,
    upgrade: Arc<upgrade::UpgradeGate>,
    /// The node's handle on its Egress data plane once the node
    /// configuration carries an `egress` section; access-managed
    /// environments cannot start or resume without it.
    egress: Option<Arc<egress_control::EgressControl>>,
    /// Only map lookup holds the node lock. Each controller serializes its
    /// own installs and releases with Relay replay through a separate slot.
    egress_bindings: Mutex<BTreeMap<String, EgressSlot>>,
}

// A queued replay can outlive removal from the map. Clearing the slot
// before teardown prevents that replay from reviving an old execution.
type EgressSlot = Arc<tokio::sync::Mutex<Option<EgressBinding>>>;

struct EgressBinding {
    identity: adx_core::runtime::RuntimeIdentity,
    sandbox_ip: Option<std::net::IpAddr>,
    config: adx_core::inline_access::EnvironmentAccessConfig,
}

impl Services {
    async fn execution(
        &self,
        record: &EnvironmentRecord,
        action: &str,
    ) -> Result<upgrade::ExecutionLease> {
        self.upgrade
            .enter(&record.spec.id, record.assignment.generation, action)
            .await
    }

    pub(crate) async fn activate_route(&self, record: &EnvironmentRecord) -> Result<()> {
        let _execution = self.execution(record, "route").await?;
        self.routes.activate(record).await
    }

    async fn reopen_route(&self, record: &EnvironmentRecord) -> Result<()> {
        let _execution = self.execution(record, "route").await?;
        self.routes.reopen(record).await
    }

    /// Ordinary sandboxes stay DIRECT. Keep the desired binding on a
    /// transient failure so both Relay replay and controller recovery can
    /// retry it. Failed starts withdraw it through normal cleanup.
    async fn ensure_egress_ready(&self, record: &EnvironmentRecord) -> Result<()> {
        let Some(config) = &record.spec.access else {
            return Ok(());
        };
        let control = self.egress.as_ref().ok_or_else(|| {
            Error::Invalid(
                "access-managed environment requires the egress data plane; configure egress"
                    .into(),
            )
        })?;
        let slot = self
            .egress_bindings
            .lock()
            .expect("shared state lock poisoned")
            .entry(record.spec.id.clone())
            .or_default()
            .clone();
        let mut current = slot.lock().await;
        let binding = current.insert(EgressBinding {
            identity: execution_identity(record),
            sandbox_ip: record.runtime.ip,
            config: config.clone(),
        });
        Box::pin(binding.install(control)).await
    }

    async fn forget_egress(&self, environment_id: &str, runtime_id: Option<&str>) {
        let slot = self
            .egress_bindings
            .lock()
            .expect("shared state lock poisoned")
            .get(environment_id)
            .cloned();
        if let Some(slot) = slot {
            let mut current = slot.lock().await;
            if runtime_id.is_some_and(|id| {
                current
                    .as_ref()
                    .is_none_or(|binding| binding.identity.runtime_id != id)
            }) {
                return;
            }
            *current = None;
            self.egress_bindings
                .lock()
                .expect("shared state lock poisoned")
                .remove(environment_id);
        }
    }

    async fn drop_egress(&self, environment_id: &str) -> Result<()> {
        let control = self
            .egress
            .as_ref()
            .ok_or_else(|| Error::Unavailable("egress control is not configured".into()))?;
        self.forget_egress(environment_id, None).await;
        control.drop_environment(environment_id).await
    }

    async fn drop_egress_binding(&self, environment_id: &str) {
        if let Some(control) = &self.egress {
            self.forget_egress(environment_id, None).await;
            control.drop_binding_for_restart(environment_id).await;
        }
    }

    async fn drop_egress_runtime(&self, runtime: &RuntimeObservation) {
        if let Some(control) = &self.egress {
            self.forget_egress(&runtime.environment_id, Some(&runtime.runtime_id))
                .await;
            control.drop_runtime(&runtime.runtime_id).await;
        }
    }
}

impl EgressBinding {
    async fn install(&self, control: &egress_control::EgressControl) -> Result<()> {
        control
            .install(&self.identity, self.sandbox_ip, self.config.clone())
            .await
    }
}

/// The execution identity of a node record: what the data plane binds an
/// access configuration to.
fn execution_identity(record: &EnvironmentRecord) -> adx_core::runtime::RuntimeIdentity {
    adx_core::runtime::RuntimeIdentity {
        environment_id: record.spec.id.clone(),
        runtime_id: record.runtime.id.clone(),
        ownership_generation: record.assignment.generation,
    }
}

type EnvironmentDirectory = BTreeMap<String, (EnvironmentSpec, Assignment, EnvironmentHandle)>;
use reconciliation::AuthorityTasks;

#[derive(Clone)]
pub struct Adxlet {
    admin_state: Arc<admin::AdminState>,
    recovery_complete: Arc<std::sync::atomic::AtomicBool>,
    last_recovery_error: Arc<Mutex<String>>,
    node_id: String,
    local_holds: Arc<Mutex<BTreeMap<String, local::LocalHold>>>,
    draining: Arc<std::sync::atomic::AtomicBool>,
    stopping: Arc<std::sync::atomic::AtomicBool>,
    lifecycle_ready: Arc<tokio::sync::RwLock<bool>>,
    recovery: Arc<tokio::sync::Mutex<()>>,
    preserve_actions: Arc<tokio::sync::RwLock<()>>,
    authority_reconciling: Arc<std::sync::atomic::AtomicBool>,
    authority_initialized: Arc<std::sync::atomic::AtomicBool>,
    inspection_references: Arc<Mutex<Arc<node_reconciliation::references::Published>>>,
    reporting_fenced: Arc<std::sync::atomic::AtomicBool>,
    /// Set once at startup when node pressure sampling is configured; the
    /// metrics gauge family exists exactly when this is set.
    pressure_configured: Arc<std::sync::atomic::AtomicBool>,
    coordinator_epoch: Arc<CoordinatorEpochFence>,
    retired_environments: Arc<Mutex<BTreeMap<String, RetiredEnvironment>>>,
    services: Arc<Services>,
    environments: Arc<Mutex<EnvironmentDirectory>>,
    reconciliation_overflow: Arc<std::sync::atomic::AtomicBool>,
    reconciliation_generation: Arc<std::sync::atomic::AtomicU64>,
    live_reconciliation: Arc<tokio::sync::Mutex<reconciliation::LiveState>>,
    reconciliation_counters: Arc<reconciliation::Counters>,
    authority_tasks: Arc<Mutex<AuthorityTasks>>,
    authority_progress: Arc<tokio::sync::Notify>,
    reconciliation_requested: Arc<tokio::sync::Notify>,
    elasticity_restored: Arc<Mutex<BTreeMap<String, elasticity_exec::ElasticityRestoredState>>>,
    /// Per-`runtime_id` async serializer preventing overlapping restore retries and timeout
    /// cleanups from racing on `RuntimeControlHub` / `sandboxd` / `Admission` (Bug R2-14).
    elasticity_restore_locks: Arc<Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    elasticity_drop_seq: Arc<std::sync::atomic::AtomicU64>,
    /// Monotonic single-writer orchestrator lease fence `(orch_lease_epoch, owner)` (P0-2).
    orch_lease_fence: Arc<Mutex<(u64, String)>>,
    /// Unresolved local ResourceLedger sync discrepancies recorded for reconciliation (P0-5).
    ledger_drift_pending: Arc<Mutex<BTreeMap<String, String>>>,
}

impl Adxlet {
    pub fn checkpoint_storage_alias(&self) -> Option<&str> {
        self.services
            .checkpoint
            .as_ref()
            .map(|c| c.store.storage_alias())
    }
    /// Record a Coordinator primary epoch from a RegisterNode or InspectNode
    /// response (also available to tests and diagnostics).
    pub fn observe_coordinator_epoch(&self, epoch: u64) {
        self.coordinator_epoch.observe(epoch);
    }
    /// Fence a node command against the observed Coordinator primary epochs.
    pub(crate) fn fence_coordinator_epoch(&self, epoch: u64) -> EpochFence {
        self.coordinator_epoch.fence(epoch)
    }
    /// Highest Coordinator primary epoch this node has observed (diagnostics, tests).
    pub fn observed_coordinator_epoch(&self) -> u64 {
        self.coordinator_epoch.observed()
    }
    /// Strictly fence elasticity RPCs against monotonic `(orch_lease_epoch, orch_lease_owner)`
    /// so in-flight RPCs from a deposed orchestrator primary cannot execute on `adxlet` (P0-2).
    pub fn fence_orch_lease(&self, epoch: u64, owner: &str) -> Result<()> {
        let mut guard = self
            .orch_lease_fence
            .lock()
            .expect("orch_lease_fence lock poisoned");
        let (cur_epoch, ref cur_owner) = *guard;
        if cur_epoch > 0 {
            if epoch == 0 || epoch < cur_epoch {
                return Err(Error::Conflict);
            }
            if epoch == cur_epoch
                && !cur_owner.is_empty()
                && !owner.trim().is_empty()
                && owner != cur_owner
            {
                return Err(Error::Conflict);
            }
        }
        if epoch > cur_epoch {
            *guard = (epoch, owner.trim().to_owned());
        } else if epoch > 0
            && epoch == cur_epoch
            && cur_owner.is_empty()
            && !owner.trim().is_empty()
        {
            guard.1 = owner.trim().to_owned();
        }
        Ok(())
    }
    /// Snapshot of unresolved local ResourceLedger sync drifts pending reconciliation (P0-5).
    pub fn ledger_drift_pending(&self) -> BTreeMap<String, String> {
        self.ledger_drift_pending
            .lock()
            .expect("ledger_drift_pending lock poisoned")
            .clone()
    }
    pub fn new(
        node_id: String,
        runtime: Arc<dyn RuntimeDriver>,
        readiness: Arc<dyn Readiness>,
        routes: Arc<dyn Routes>,
        sink: Arc<dyn StateSink>,
    ) -> Self {
        let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let local_change_requested = Arc::new(tokio::sync::Notify::new());
        Self {
            admin_state: Arc::default(),
            recovery_complete: Arc::default(),
            last_recovery_error: Arc::default(),
            node_id,
            local_holds: Arc::default(),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stopping: stopping.clone(),
            lifecycle_ready: Arc::new(tokio::sync::RwLock::new(true)),
            recovery: Arc::default(),
            preserve_actions: Arc::default(),
            authority_reconciling: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            authority_initialized: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            inspection_references: Arc::default(),
            reporting_fenced: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            pressure_configured: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            coordinator_epoch: Arc::new(CoordinatorEpochFence::default()),
            retired_environments: Arc::default(),
            services: Arc::new(Services {
                stopping: stopping.clone(),
                timer_handoff: Mutex::new(None),
                runtime,
                runtime_control: None,
                readiness,
                routes,
                sink,
                admission: Arc::new(Mutex::new(Admission {
                    stopping,
                    ledger: ResourceLedger::new(Resources::default()),
                    devices: DeviceLedger::default(),
                    devices_valid_until: None,
                    valid_until: None,
                    maintenance: false,
                    pressure_blockers: [None; 2],
                    hold_new_starts: false,
                    sandboxd_healthy: true,
                    runtime_classes: None,
                })),
                pressure: Arc::new(RwLock::new(PressureBoard::default())),
                pressure_signal: watch::channel(()).0,
                pressure_pause_options: PressurePauseOptions::default(),
                pressure_pause_ledger: Arc::new(Mutex::new(PressurePauseLedger::default())),
                local_changes: Arc::default(),
                local_change_requested: local_change_requested.clone(),
                operation_timeout: Duration::from_secs(30),
                checkpoint: None,
                checkpoint_slots: Arc::new(tokio::sync::Semaphore::new(
                    DEFAULT_MAX_CONCURRENT_CHECKPOINTS,
                )),
                snapshots: None,
                metrics: metrics::Metrics::default(),
                health_failure_threshold: None,
                upgrade: Arc::new(upgrade::UpgradeGate::unmanaged()),
                egress: None,
                egress_bindings: Mutex::new(BTreeMap::new()),
            }),
            environments: Arc::default(),
            reconciliation_overflow: Arc::default(),
            reconciliation_generation: Arc::default(),
            live_reconciliation: Arc::default(),
            reconciliation_counters: Arc::default(),
            authority_tasks: Arc::default(),
            authority_progress: Arc::default(),
            reconciliation_requested: local_change_requested,
            elasticity_restored: Arc::default(),
            elasticity_restore_locks: Arc::default(),
            elasticity_drop_seq: Arc::default(),
            orch_lease_fence: Arc::default(),
            ledger_drift_pending: Arc::default(),
        }
    }

    /// Records that node pressure sampling is configured. The metrics gauge
    /// family exists exactly when this is set; a configured node whose
    /// sampling keeps failing stays visible through the gauge values
    /// (never-observed stamp plus a growing failure count) instead of
    /// vanishing together with the series.
    pub fn mark_pressure_configured(&self, resources: resources::PressureResources) {
        self.configure_pressure(resources, &[]);
    }

    pub fn configure_pressure(&self, resources: PressureResources, paths: &[std::path::PathBuf]) {
        for (disk, path) in paths.iter().enumerate() {
            adx_observability::info!(disk, path = %path.display(), "pressure disk configured");
        }
        let mut board = self
            .services
            .pressure
            .write()
            .expect("pressure board lock poisoned");
        board.state.memory.enabled = resources.memory_enabled;
        board.state.disk.enabled = resources.disk_enabled;
        board.disks.resize(paths.len(), DiskGauge::default());
        self.pressure_configured.store(
            resources.any_enabled(),
            std::sync::atomic::Ordering::Release,
        );
        drop(board);
        if !paths.is_empty() {
            self.services
                .admission
                .lock()
                .expect("shared state lock poisoned")
                .pressure_blockers[0] = Some(NodeAdmissionBlocker::PressureRecovery);
        }
    }

    /// Injects static admission configuration for pressure-triggered pauses.
    pub fn with_pressure_pause_options(mut self, options: PressurePauseOptions) -> Result<Self> {
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .pressure_pause_options = options;
        Ok(self)
    }

    /// Attach the node's handle on its Egress data plane. Configure before
    /// obtaining any Environment handles; access-managed environments
    /// cannot start or resume without it once attached here.
    pub fn with_egress(mut self, control: Arc<egress_control::EgressControl>) -> Result<Self> {
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .egress = Some(control);
        Ok(self)
    }

    /// Replay every live binding after Relay restarts. Bound concurrent
    /// connections and finish other environments even if one is refused.
    pub async fn replay_egress_adoption(&self) -> Result<()> {
        use futures_util::{stream, StreamExt};

        let Some(control) = &self.services.egress else {
            return Ok(());
        };
        let slots: Vec<_> = self
            .services
            .egress_bindings
            .lock()
            .expect("shared state lock poisoned")
            .values()
            .cloned()
            .collect();
        let mut installs = stream::iter(slots)
            .map(|slot| async move {
                let current = slot.lock().await;
                match current.as_ref() {
                    Some(binding) => binding.install(control).await,
                    None => Ok(()),
                }
            })
            .buffer_unordered(8);
        let mut result = Ok(());
        while let Some(outcome) = installs.next().await {
            result = result.and(outcome);
        }
        result
    }

    pub fn with_runtime_control(
        mut self,
        control: runtime_control::RuntimeControlClient,
    ) -> Result<Self> {
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .runtime_control = Some(control);
        Ok(self)
    }

    pub fn with_snapshot_catalog(
        mut self,
        catalog: Arc<dyn checkpoint::SnapshotCatalog>,
    ) -> Result<Self> {
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .snapshots = Some(catalog);
        Ok(self)
    }

    /// Limit concurrent lifecycle checkpoints before creating Environment handles.
    /// Returns Invalid for a zero limit or a value exceeding semaphore capacity.
    pub fn with_max_concurrent_checkpoints(mut self, limit: usize) -> Result<Self> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit) {
            return Err(Error::Invalid(
                "max_concurrent_checkpoints is out of range".into(),
            ));
        }
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .checkpoint_slots = Arc::new(tokio::sync::Semaphore::new(limit));
        Ok(self)
    }

    pub fn with_checkpointing(
        mut self,
        store: Arc<dyn checkpoint::CheckpointAccess>,
        cooperation: Arc<dyn checkpoint::CheckpointCooperation>,
    ) -> Result<Self> {
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .checkpoint = Some(Arc::new(checkpoint::CheckpointServices {
            store,
            cooperation,
        }));
        Ok(self)
    }

    pub async fn sync_proxy(&self) -> Result<()> {
        if self.is_stopping() {
            return Err(Error::Unavailable("node is exiting".into()));
        }
        let _recovery = self.recovery.lock().await;
        if self.is_stopping() {
            return Err(Error::Unavailable("node is exiting".into()));
        }
        self.services.routes.ensure_synced().await
    }

    pub fn with_health_check(mut self, failure_threshold: Option<u32>) -> Result<Self> {
        if failure_threshold == Some(0) {
            return Err(Error::Invalid(
                "health failure threshold must be positive".into(),
            ));
        }
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .health_failure_threshold = failure_threshold;
        Ok(self)
    }

    pub async fn pause_lifecycle(&self) {
        *self.lifecycle_ready.write().await = false;
    }

    fn observe_admission(
        &self,
        pacing: adx_core::admission::Pacing,
        load: adx_core::admission::Load,
        reports: &[adx_protocol::control::MemoryReportItem],
        hold_new_starts: bool,
    ) -> Result<()> {
        let mut admission = self
            .services
            .admission
            .lock()
            .map_err(|_| Error::Unavailable("node admission state unavailable".into()))?;
        // Use the same startup coverage rule as Coordinator. Only Coordinator
        // spends start credits. The worker still enforces local capacity.
        admission.hold_new_starts = hold_new_starts;
        admission.ledger.set_pacing(pacing);
        admission.ledger.observe_load(
            load,
            reports
                .iter()
                .map(|r| (r.runtime_id.as_str(), r.usage_bytes)),
        );
        Ok(())
    }

    pub fn update_capacity(&self, resources: Resources, valid_for: Duration) -> Result<()> {
        if valid_for.is_zero() {
            return Err(Error::Invalid("capacity lifetime must be positive".into()));
        }
        let until = Instant::now()
            .checked_add(valid_for)
            .ok_or_else(|| Error::Invalid("capacity lifetime overflow".into()))?;
        let mut admission = self
            .services
            .admission
            .lock()
            .expect("shared state lock poisoned");
        admission.ledger.set_capacity(resources);
        admission.valid_until = Some(until);
        Ok(())
    }

    /// Replace the live sandboxd runtime inventory used by local admission.
    pub fn update_runtime_classes(&self, classes: Vec<String>) -> Result<()> {
        let mut available = std::collections::BTreeSet::new();
        for class in classes {
            if class.trim().is_empty() || !available.insert(class) {
                return Err(Error::Invalid("invalid or duplicate runtime class".into()));
            }
        }
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .runtime_classes = Some(available);
        Ok(())
    }

    /// Apply sandboxd health without changing maintenance or resource admission.
    /// Returns Unavailable if the admission state cannot be locked.
    pub fn set_sandboxd_healthy(&self, healthy: bool) -> Result<()> {
        let changed = {
            let mut admission = self
                .services
                .admission
                .lock()
                .map_err(|_| Error::Unavailable("node admission state unavailable".into()))?;
            let changed = admission.sandboxd_healthy != healthy;
            admission.sandboxd_healthy = healthy;
            changed
        };
        if changed {
            self.reconciliation_requested.notify_one();
        }
        Ok(())
    }

    /// Refresh physical inventory without erasing allocations, including cards
    /// that disappeared or became unhealthy while an execution still holds them.
    pub fn update_devices(&self, devices: Vec<Device>, valid_for: Duration) -> Result<()> {
        if valid_for.is_zero() {
            return Err(Error::Invalid("device lifetime must be positive".into()));
        }
        let until = Instant::now()
            .checked_add(valid_for)
            .ok_or_else(|| Error::Invalid("device lifetime overflow".into()))?;
        let mut admission = self
            .services
            .admission
            .lock()
            .expect("shared state lock poisoned");
        admission.devices.update(devices)?;
        admission.devices_valid_until = Some(until);
        Ok(())
    }

    /// Configure before obtaining any Environment handles.
    pub fn with_operation_timeout(mut self, duration: Duration) -> Result<Self> {
        if duration.is_zero() {
            return Err(Error::Invalid("operation timeout must be positive".into()));
        }
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .operation_timeout = duration;
        Ok(self)
    }

    /// Close admission for process shutdown without deleting Environments.
    /// Existing work and node reporting may continue. Returns Unavailable if
    /// the admission state cannot be locked; the shutdown gate remains closed.
    pub fn begin_shutdown(&self) -> Result<()> {
        self.stopping
            .store(true, std::sync::atomic::Ordering::Release);
        self.services
            .admission
            .lock()
            .map_err(|_| Error::Unavailable("node admission state unavailable".into()))?
            .maintenance = true;
        Ok(())
    }

    pub fn is_stopping(&self) -> bool {
        self.stopping.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn set_maintenance(&self, maintenance: bool) {
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .maintenance = maintenance;
    }

    /// Publishes one pressure observation round to all consumers. The
    /// admission bit keeps the historical two-state formula, the board is
    /// written unconditionally so it always shows the present, and the
    /// payload-free signal rings only when either resource level is high.
    pub fn set_pressure_state(&self, update: &resources::PressureUpdate) {
        self.publish_pressure(update, update.state.high_resources(), None);
    }

    pub fn set_disk_pressure(&self, gate: &mut PressureGate, samples: DiskSamples) {
        let (update, high) = gate.record_disks(&samples);
        self.publish_pressure(&update, high, Some(&samples));
    }

    // Partial observations can close admission without changing the last
    // complete snapshot used for reporting and pressure-triggered pause.
    fn publish_pressure(
        &self,
        update: &resources::PressureUpdate,
        [memory_high, disk_high]: [bool; 2],
        samples: Option<&DiskSamples>,
    ) {
        use NodeAdmissionBlocker as Blocker;
        let blockers = if update.accepting {
            // Failed observations can retain an old HIGH level while reopening the gate.
            [None; 2]
        } else if memory_high || disk_high {
            [
                memory_high.then_some(Blocker::MemoryPressure),
                disk_high.then_some(Blocker::DiskPressure),
            ]
        } else {
            // A closed gate waits for all enabled resources to reach low water.
            [Some(Blocker::PressureRecovery), None]
        };
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .pressure_blockers = blockers;
        let mut board = self
            .services
            .pressure
            .write()
            .expect("pressure board lock poisoned");
        board.state = update.state.clone();
        if let Some(samples) = samples {
            for (i, gauge) in board.disks.iter_mut().enumerate() {
                let usage = samples.disks.get(i).and_then(|r| r.as_ref().ok()).copied();
                gauge.success = usage.is_some();
                gauge.last = usage.or(gauge.last);
            }
            if update.state.consecutive_failures != 0 {
                return;
            }
        }
        drop(board);
        if update.state.has_high_pressure() {
            let _ = self.services.pressure_signal.send(());
        }
    }

    /// The latest published pressure snapshot.
    pub fn pressure_state(&self) -> resources::NodePressureState {
        self.services
            .pressure
            .read()
            .expect("pressure board lock poisoned")
            .state
            .clone()
    }

    /// Subscribes to the high-pressure wake-up signal.
    pub fn pressure_signal(&self) -> watch::Receiver<()> {
        self.services.pressure_signal.subscribe()
    }

    fn authority_pending(&self) -> bool {
        self.reporting_fenced
            .load(std::sync::atomic::Ordering::Acquire)
            || self
                .authority_reconciling
                .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn accepting_allocations(&self) -> bool {
        self.node_allocation_blocker().is_none()
            && self
                .services
                .admission
                .lock()
                .expect("shared state lock poisoned")
                .allocation_blockers()
                .next()
                .is_none()
    }

    fn node_allocation_blocker(&self) -> Option<NodeAdmissionBlocker> {
        use NodeAdmissionBlocker as Blocker;

        if self.authority_pending() {
            Some(Blocker::Reconciling)
        } else if self.is_stopping() {
            Some(Blocker::Stopping)
        } else if !self.services.upgrade.accepting_allocations() {
            Some(Blocker::Upgrading)
        } else if !self.lifecycle_ready.try_read().is_ok_and(|ready| *ready) {
            Some(Blocker::NodeNotReady)
        } else {
            None
        }
    }

    fn allocation_blockers(&self) -> Vec<i32> {
        let mut blockers = Vec::new();
        let admission = if let Some(blocker) = self.node_allocation_blocker() {
            blockers.push(i32::from(blocker));
            // Admission is already closed. Include current resource reasons
            // only if the ledger can be sampled without delaying the heartbeat.
            let Ok(admission) = self.services.admission.try_lock() else {
                return blockers;
            };
            admission
        } else {
            self.services
                .admission
                .lock()
                .expect("shared state lock poisoned")
        };
        blockers.extend(admission.allocation_blockers().map(i32::from));
        blockers
    }

    pub fn used(&self) -> Resources {
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .ledger
            .used()
    }

    /// Physical node capacity currently observed in the local Admission ledger.
    pub fn capacity(&self) -> Resources {
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .ledger
            .capacity()
    }

    /// Net schedulable capacity after subtracting `emergency_headroom_bps`.
    pub fn schedulable_capacity(&self) -> Resources {
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .ledger
            .schedulable_capacity()
    }

    /// Configure the local Admission ledger's emergency memory headroom (0..=5000 bps).
    pub fn set_emergency_headroom_bps(&self, bps: u32) -> Result<()> {
        if bps > adx_core::MAX_EMERGENCY_HEADROOM_BPS {
            return Err(Error::Invalid(format!(
                "emergency_headroom_bps {bps} exceeds max {}",
                adx_core::MAX_EMERGENCY_HEADROOM_BPS
            )));
        }
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .ledger
            .set_emergency_headroom_bps(bps);
        Ok(())
    }

    /// Dynamically synchronize an environment's booked memory in the local `ResourceLedger`.
    /// Grow calls debit before raising cgroup limits (may use `emergency_headroom`);
    /// shrink and restore-peak drops credit only after kernel readback confirmation.
    pub fn sync_booked_memory(
        &self,
        runtime_id: &str,
        new_memory_bytes: u64,
        allow_headroom: bool,
    ) -> Result<()> {
        self.services
            .admission
            .lock()
            .expect("shared state lock poisoned")
            .replace_booked_memory(runtime_id, new_memory_bytes, allow_headroom)
    }

    /// Snapshot all currently Running environments owned by this node for dynamic memory control.
    pub fn running_environments(&self) -> Vec<EnvironmentRecord> {
        let handles: Vec<_> = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .values()
            .map(|(_, _, handle)| handle.clone())
            .collect();
        handles
            .into_iter()
            .filter_map(|handle| {
                let (record, _) = handle.view();
                (record.state == EnvironmentState::Running && record.resources_held)
                    .then_some(record)
            })
            .collect()
    }

    fn retired_environment(&self, id: &str) -> Option<RetiredEnvironment> {
        let now = Instant::now();
        let mut retired = self
            .retired_environments
            .lock()
            .expect("shared state lock poisoned");
        retired.retain(|_, value| value.expires_at > now);
        retired.get(id).cloned()
    }

    fn prune_retired_environments(&self) {
        let now = Instant::now();
        self.retired_environments
            .lock()
            .expect("shared state lock poisoned")
            .retain(|_, value| value.expires_at > now);
    }

    fn remember_retired(&self, assignment: &Assignment, result: Option<OperationResult>) {
        self.remember_retired_with_fence(assignment, result, None);
    }

    fn remember_retired_with_fence(
        &self,
        assignment: &Assignment,
        result: Option<OperationResult>,
        coordinator_delete_fence: Option<RetiredDeleteFence>,
    ) {
        let now = Instant::now();
        let expires_at = now
            .checked_add(self.services.operation_timeout.saturating_mul(2))
            .unwrap_or(now);
        self.retired_environments
            .lock()
            .expect("shared state lock poisoned")
            .entry(assignment.environment_id.clone())
            .and_modify(|retired| {
                if assignment.generation > retired.generation {
                    retired.generation = assignment.generation;
                    retired.result = result.clone();
                    retired.coordinator_delete_fence = coordinator_delete_fence;
                } else if assignment.generation == retired.generation && result.is_some() {
                    retired.result = result.clone();
                    if coordinator_delete_fence.is_some() {
                        retired.coordinator_delete_fence = coordinator_delete_fence;
                    }
                }
                retired.expires_at = retired.expires_at.max(expires_at);
            })
            .or_insert(RetiredEnvironment {
                generation: assignment.generation,
                result,
                coordinator_delete_fence,
                expires_at,
            });
    }

    fn release_published_controller(&self, result: &OperationResult) {
        self.release_published_controller_with_fence(result, None);
    }

    pub(crate) fn release_published_controller_with_fence(
        &self,
        result: &OperationResult,
        coordinator_delete_fence: Option<RetiredDeleteFence>,
    ) {
        if result.record.state != adx_core::EnvironmentState::Deleted
            || result.record.resources_held
            || result.durability != Durability::Published
        {
            return;
        }
        let assignment = &result.record.assignment;
        self.remember_retired_with_fence(
            assignment,
            Some(result.clone()),
            coordinator_delete_fence,
        );
        let mut environments = self
            .environments
            .lock()
            .expect("shared state lock poisoned");
        if environments
            .get(&assignment.environment_id)
            .is_some_and(|(_, owner, _)| owner == assignment)
        {
            environments.remove(&assignment.environment_id);
        }
    }

    pub fn environment(
        &self,
        spec: EnvironmentSpec,
        assignment: Assignment,
    ) -> Result<EnvironmentHandle> {
        if self.is_stopping() {
            return Err(Error::Unavailable("node is stopping".into()));
        }
        if self.is_draining() {
            return Err(Error::Unavailable("node is draining".into()));
        }
        spec.validate()?;
        if spec.lifecycle.idle_action == adx_core::lifecycle::IdleAction::Pause
            || spec.lifecycle.pause.is_some()
            || spec.run_policy.as_ref().is_some_and(|policy| {
                policy.action == adx_core::environment_control::RunExpiryAction::Pause
            })
        {
            let checkpoint =
                self.services.checkpoint.as_ref().ok_or_else(|| {
                    Error::Invalid("pause policy requires checkpoint storage".into())
                })?;
            checkpoint
                .store
                .validate_policy(spec.lifecycle.pause.clone().unwrap_or_default().storage)?;
        }
        validate_device_assignment(&spec.scheduling.devices, &assignment.devices)?;
        if assignment.node_id != self.node_id
            || assignment.environment_id != spec.id
            || assignment.generation == 0
        {
            return Err(Error::Conflict);
        }
        let now = Instant::now();
        let mut retired = self
            .retired_environments
            .lock()
            .expect("shared state lock poisoned");
        retired.retain(|_, value| value.expires_at > now);
        let retired_generation = retired.get(&spec.id).map(|value| value.generation);
        if retired_generation.is_some_and(|generation| assignment.generation <= generation) {
            return Err(Error::Conflict);
        }
        let mut environments = self
            .environments
            .lock()
            .expect("shared state lock poisoned");
        if let Some((existing, owner, handle)) = environments.get(&spec.id) {
            if *existing == spec && *owner == assignment {
                return Ok(handle.clone());
            }
            // Keep the deleted controller long enough to replay a lost delete
            // response. A strictly newer confirmed owner may replace it; the
            // retired generation still fences every delayed old assignment.
            if retired_generation.is_none_or(|generation| {
                owner.generation > generation || assignment.generation <= generation
            }) {
                return Err(Error::Conflict);
            }
            environments.remove(&spec.id);
        }
        if self.authority_pending() {
            return Err(Error::Unavailable(
                "node authority reconciliation pending".into(),
            ));
        }
        retired.remove(&spec.id);
        self.services
            .upgrade
            .record_action(&spec.id, assignment.generation, "create")?;
        // The registry lock makes controller creation atomic across concurrent callers.
        let held = self.adopt_local(&spec, &assignment)?;
        let handle = controller::spawn(
            spec.clone(),
            assignment.clone(),
            self.services.clone(),
            held,
        );
        environments.insert(spec.id.clone(), (spec, assignment, handle.clone()));
        Ok(handle)
    }
}

impl Adxlet {
    /// Best effort across independent environments; each expiration is serialized
    /// with that environment's accepted lifecycle operations.
    pub async fn expire_checkpoints(&self) -> Result<()> {
        self.prune_retired_environments();
        let gate = self.lifecycle_ready.read().await;
        if !*gate || self.is_draining() || self.is_stopping() {
            return Ok(());
        }
        let handles: Vec<_> = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .values()
            .map(|(_, _, h)| h.clone())
            .collect();
        let now = checkpoint::now()?;
        let mut failure = None;
        for h in handles {
            match h.expire_checkpoint(now).await {
                Ok(Some(result)) => self.release_published_controller(&result),
                Ok(None) => (),
                Err(error) => failure = Some(error),
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl Adxlet {
    /// Wake runtime failure or checkpoint cooperation in the serial controller. The controller
    /// fences execution identity before acting on a queued notification.
    pub async fn observe_runtime_event(
        &self,
        identity: &adx_core::runtime::RuntimeIdentity,
    ) -> Result<()> {
        let gate = self.lifecycle_ready.read().await;
        if !*gate || self.is_draining() || self.is_stopping() {
            return Ok(());
        }
        let handle = self
            .environments
            .lock()
            .map_err(|_| Error::Unavailable("environment directory lock poisoned".into()))?
            .get(&identity.environment_id)
            .map(|(_, _, handle)| handle.clone());
        if let Some(handle) = handle {
            self.services
                .local_changes
                .lock()
                .expect("local change queue poisoned")
                .insert(identity.environment_id.clone());
            self.reconciliation_requested.notify_one();
            handle.observe_runtime(identity.clone()).await?;
        } else {
            // A backend can report an execution that has no local controller.
            // Resample inventory before fresh authority rather than treating the
            // notification itself as permission to remove it.
            self.reconciliation_overflow
                .store(true, std::sync::atomic::Ordering::Release);
            self.reconciliation_requested.notify_one();
        }
        Ok(())
    }
    pub fn retained_runtime_ids(&self) -> Option<std::collections::HashSet<String>> {
        if !self
            .authority_initialized
            .load(std::sync::atomic::Ordering::Acquire)
            || !self.lifecycle_ready.try_read().is_ok_and(|ready| *ready)
        {
            return None;
        }
        Some(
            self.environments
                .lock()
                .expect("shared state lock poisoned")
                .values()
                .filter_map(|(_, _, handle)| handle.retained_runtime_id())
                .collect(),
        )
    }
    pub async fn sample_metrics(&self) -> Result<()> {
        let handles: Vec<_> = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .values()
            .map(|(_, _, handle)| handle.clone())
            .collect();
        let mut pending = tokio::task::JoinSet::new();
        let mut handles = handles.into_iter();
        loop {
            while pending.len() < 32 {
                let Some(handle) = handles.next() else {
                    break;
                };
                let (record, durability) = handle.view();
                if record.state == EnvironmentState::Deleted
                    && !record.resources_held
                    && durability == Some(Durability::Published)
                {
                    self.release_published_controller(&OperationResult {
                        newly_created: false,
                        record,
                        durability: Durability::Published,
                    });
                    continue;
                }
                if record.state != EnvironmentState::Running {
                    continue;
                }
                let services = self.services.clone();
                pending.spawn(async move {
                    if let Ok(Ok(usage)) = tokio::time::timeout(
                        services.operation_timeout,
                        services.runtime.stats(&record.runtime.id),
                    )
                    .await
                    {
                        handle.record_usage(&services.metrics, &record, usage);
                    }
                });
            }
            if pending.join_next().await.is_none() {
                return Ok(());
            }
        }
    }
    pub async fn monitor_environments(&self) -> Result<()> {
        self.prune_retired_environments();
        let gate = self.lifecycle_ready.read().await;
        if !*gate || self.is_draining() || self.is_stopping() {
            return Ok(());
        }
        let handles: Vec<_> = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .values()
            .map(|(_, _, h)| h.clone())
            .collect();
        let mut error = None;
        for chunk in handles.chunks(32) {
            let mut tasks = tokio::task::JoinSet::new();
            for handle in chunk {
                let handle = handle.clone();
                tasks.spawn(async move { handle.tick().await });
            }
            while let Some(result) = tasks.join_next().await {
                match result {
                    Ok(Ok(Some(result))) => self.release_published_controller(&result),
                    Ok(Ok(None)) => (),
                    Ok(Err(e)) => error = Some(e),
                    Err(e) => error = Some(Error::Unavailable(format!("lifecycle monitor: {e}"))),
                }
            }
        }
        error.map_or(Ok(()), Err)
    }
}

#[test]
fn a_broker_hold_blocks_creates_but_only_measured_pressure_blocks_local_restore() {
    use adx_core::admission::{Load, Pacing};
    let hooks = Arc::new(admin::tests::Hooks::default());
    let worker = admin::tests::manager(hooks.clone(), hooks);
    let mut record = admin::tests::record();
    record.spec.execution.demand_admission = true;
    let spec = &record.spec;
    let assignment = &record.assignment;
    for (stamp, pressure, hold, create_ok, resume_ok) in [
        (100, false, true, false, true),
        (200, true, true, false, false),
        (300, true, false, false, false),
        (400, false, false, true, true),
    ] {
        worker
            .observe_admission(
                Pacing::Progressive,
                Load::new(stamp, 0, 0, pressure),
                &[],
                hold,
            )
            .unwrap();
        let mut state = worker.services.admission.lock().unwrap();
        let created = state.reserve("new", spec, assignment);
        assert_eq!(created.is_ok(), create_ok);
        if create_ok {
            state.release("new").unwrap();
        }
        let restored = state.reserve_restore("old", spec, assignment, None);
        assert_eq!(restored.is_ok(), resume_ok);
        if resume_ok {
            state.release("old").unwrap();
        }
    }
}

#[test]
fn paced_worker_does_not_recharge_an_observed_start() {
    use adx_core::admission::{Load, Pacing};
    use adx_protocol::control::MemoryReportItem;

    let hooks = Arc::new(admin::tests::Hooks::default());
    let worker = admin::tests::manager(hooks.clone(), hooks);
    let start = Resources {
        cpu_millis: 20,
        memory_bytes: 30,
        disk_bytes: 0,
    };
    worker
        .observe_admission(Pacing::Progressive, Load::new(1, 0, 0, false), &[], false)
        .unwrap();
    worker
        .services
        .admission
        .lock()
        .unwrap()
        .ledger
        .reserve("r", start)
        .unwrap();
    let mut sample = Load::new(101, 20, 30, true);
    sample.soft_cpu_psi_bps = Some(1200);
    let report = MemoryReportItem {
        runtime_id: "r".into(),
        usage_bytes: 30,
        ..Default::default()
    };
    worker
        .observe_admission(Pacing::Progressive, sample, &[report], false)
        .unwrap();
    let state = worker.services.admission.lock().unwrap();
    assert!(state.ledger.load_ready());
    assert_eq!(state.ledger.charged(), start);
}

#[cfg(test)]
mod coordinator_epoch_fence_tests {
    use super::*;

    #[test]
    fn command_below_the_observed_epoch_is_rejected() {
        let fence = CoordinatorEpochFence::default();
        fence.observe(5);
        assert_eq!(
            fence.fence(4),
            EpochFence::Stale {
                command: 4,
                observed: 5
            },
            "a command from an already superseded primary must be rejected"
        );
        assert_eq!(
            fence.observed(),
            5,
            "a rejected command must not advance the record"
        );
    }

    #[test]
    fn equal_or_higher_epoch_is_accepted_and_advances_the_record() {
        let fence = CoordinatorEpochFence::default();
        fence.observe(3);
        assert_eq!(fence.fence(3), EpochFence::Accepted(3));
        assert_eq!(fence.fence(9), EpochFence::Accepted(9));
        assert_eq!(fence.observed(), 9);
        assert_eq!(
            fence.fence(4),
            EpochFence::Stale {
                command: 4,
                observed: 9
            }
        );
    }

    #[test]
    fn absent_epoch_zero_is_accepted_without_advancing_the_record() {
        let fence = CoordinatorEpochFence::default();
        assert_eq!(
            fence.fence(0),
            EpochFence::Accepted(0),
            "an absent field must not reject before any epoch is observed"
        );
        fence.observe(7);
        assert_eq!(
            fence.fence(0),
            EpochFence::Accepted(7),
            "an absent field must not reject an observed node"
        );
        assert_eq!(
            fence.observed(),
            7,
            "an absent epoch must neither raise nor lower the record"
        );
    }
}
