//! Optional HIXL rH2H transport runtime.
//!
//! The public boundary in this module owns only transport resources. AFS
//! grants, chunk identity, and source-window authorization stay in the node
//! control plane. When the `hixl` feature is enabled, one dedicated owner
//! thread performs every native call so the ACL context never crosses a Rust
//! task boundary.

#![allow(unsafe_code)]

#[cfg(any(feature = "hixl", test))]
use std::collections::HashSet;
use std::fmt;
#[cfg(feature = "hixl")]
use std::sync::Mutex;
#[cfg(feature = "hixl")]
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, RwLock};
#[cfg(feature = "hixl")]
use std::thread;
#[cfg(feature = "hixl")]
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[cfg(feature = "hixl")]
const HIXL_SUCCESS: u32 = 0;
#[cfg(any(feature = "hixl", test))]
const HIXL_TIMEOUT: u32 = 103_901;
/// Mirrors AFS_HIXL_QUARANTINED: native ownership is uncertain and teardown is forbidden.
#[cfg(any(feature = "hixl", test))]
const HIXL_QUARANTINED: u32 = u32::MAX;
const HIXL_UNSUPPORTED: u32 = 103_905;
const HIXL_RESOURCE_EXHAUSTED: u32 = 203_900;
/// Relay HBM budget: `buffer_pool_count 脳 buffer_pool_size_mib 脳 2 MiB`.
const MAX_POOL_BYTES: usize = 512 * 1024 * 1024;
/// Maximum number of slots in either Host pool on a lane. Mirrors the native limit.
pub const MAX_HOST_SLOTS_PER_POOL: usize = 4096;
/// Combined receive and export registrations for direct RoCE on one lane.
pub const MAX_DIRECT_REGISTRATIONS: usize = 4000;
#[cfg(feature = "hixl")]
const ERR_BYTES: usize = 512;
/// Maximum descriptors in one native transfer batch. Mirrors `AFS_HIXL_MAX_BATCH_WINDOWS`.
pub const MAX_BATCH_WINDOWS: usize = 64;
/// Upper bound on outstanding native READs per lane. Zero keeps TransferSync.
pub const MAX_READER_ASYNC_DEPTH: usize = 4;

/// Fixed capacity of each local HIXL receive or export slot, in bytes.
pub const WINDOW_BYTES: usize = 4 * 1024 * 1024;
/// Default number of local receive slots.
pub const DEFAULT_RECEIVE_SLOTS: usize = 256;
/// Default number of source export slots.
pub const DEFAULT_EXPORT_SLOTS: usize = 256;

mod group;
pub use group::{GroupHostBudget, HixlRuntimeGroup, validate_group_options};

/// Link and window memory mode used by the Host-to-Host data path.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadTransport {
    #[default]
    Roce,
    /// Startup request only. The owner resolves it before publishing an engine.
    AutoDirect,
    Hccs,
    /// HCCS direct transfer between Host Fabric windows.
    HccsFabric,
    /// A5 device UB CTP between registered classic Host windows.
    UbCtp,
}

/// Local UB CTP link preference, independent of the wire transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkPriority {
    Peer2Net,
    Peer2Peer,
}

impl ReadTransport {
    /// Public link name, independent of the window memory mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Roce => "roce",
            Self::AutoDirect => "auto",
            Self::UbCtp => "ub-ctp",
            Self::Hccs | Self::HccsFabric => "hccs",
        }
    }

    /// Whether this mode uses the HCCS link.
    #[must_use]
    pub const fn is_hccs(self) -> bool {
        matches!(self, Self::Hccs | Self::HccsFabric)
    }

    #[cfg(any(feature = "hixl", test))]
    const fn requires_super_pod_id(self) -> bool {
        self.is_hccs() || matches!(self, Self::UbCtp)
    }

    /// Whether the engine allocates Host Fabric windows.
    #[must_use]
    pub const fn is_fabric_mem(self) -> bool {
        matches!(self, Self::HccsFabric)
    }
}

impl fmt::Display for ReadTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Where the SDK expands a FabricMem transfer task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FabricMemUnfold {
    Aicpu,
    Host,
}

/// Explicit local FabricMem overrides. An omitted value delegates to the SDK.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FabricMemOptions {
    pub unfold: Option<FabricMemUnfold>,
    pub task_streams: Option<u16>,
    pub max_capacity_tb: Option<u16>,
    pub start_address_tb: Option<u16>,
    pub max_transfer_count_per_batch: Option<u16>,
}

impl FabricMemOptions {
    /// Check mode, ranges and the unfold/stream combination before startup.
    ///
    /// # Errors
    /// Returns a configuration diagnostic if an override is invalid.
    pub fn validate(self, fabric_mem: bool) -> Result<(), &'static str> {
        if !fabric_mem && self != Self::default() {
            return Err("hixl.fabric_mem_* SDK overrides require fabric_mem = true");
        }
        if self
            .task_streams
            .is_some_and(|value| !(1..=8).contains(&value))
        {
            return Err("hixl.fabric_mem_task_streams must be in 1..=8");
        }
        if self.task_streams.is_some_and(|value| value > 1)
            && self.unfold != Some(FabricMemUnfold::Host)
        {
            return Err(
                "hixl.fabric_mem_task_streams greater than 1 requires fabric_mem_unfold = 'host'",
            );
        }
        if self
            .max_capacity_tb
            .is_some_and(|value| !(1..=1024).contains(&value))
        {
            return Err("hixl.fabric_mem_max_capacity_tb must be in 1..=1024");
        }
        if self.start_address_tb.is_some_and(|value| value > 1024) {
            return Err("hixl.fabric_mem_start_address_tb must be in 0..=1024");
        }
        if self
            .max_transfer_count_per_batch
            .is_some_and(|value| !(1..=1920).contains(&value))
        {
            return Err("hixl.fabric_mem_max_transfer_count_per_batch must be in 1..=1920");
        }
        Ok(())
    }
}

/// Parameters for one fixed HIXL runtime generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeOptions {
    pub device_id: i32,
    pub engine_id: String,
    /// Optional local SDK device listener port; the peer engine_id port is separate.
    pub device_listen_port: Option<u16>,
    pub receive_slots: usize,
    pub export_slots: usize,
    pub transport: ReadTransport,
    pub link_priority: Option<LinkPriority>,
    /// Maximum outstanding READ batches on this lane; zero selects synchronous READ.
    pub reader_async_depth: usize,
    /// Share ordinary Host receive pages for snapshot replies, including unregistered relay slots.
    pub reader_shared_slots: bool,
    pub fabric_mem_options: FabricMemOptions,
    /// Enable the native Device buffer pool. Required for HCCS relay; forbidden for FabricMem and UB CTP.
    pub buffer_pool: bool,
    pub buffer_pool_count: usize,
    pub buffer_pool_size_mib: usize,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            device_id: 0,
            engine_id: "127.0.0.1:7920".to_owned(),
            device_listen_port: None,
            receive_slots: DEFAULT_RECEIVE_SLOTS,
            export_slots: DEFAULT_EXPORT_SLOTS,
            transport: ReadTransport::Roce,
            link_priority: None,
            reader_async_depth: 0,
            reader_shared_slots: false,
            fabric_mem_options: FabricMemOptions::default(),
            buffer_pool: false,
            buffer_pool_count: 4,
            buffer_pool_size_mib: 8,
        }
    }
}

// Matches kAllocationAlignment in the native FabricMem allocator.
const FABRIC_SLAB_ALIGNMENT: u64 = 1024 * 1024 * 1024;

impl RuntimeOptions {
    /// Host bytes charged for one generation, including each Fabric slab's padding.
    fn host_pool_bytes(&self) -> Option<u64> {
        let window = WINDOW_BYTES as u64;
        let pool_bytes = |slots| {
            let bytes = window.checked_mul(u64::try_from(slots).ok()?)?;
            if self.transport.is_fabric_mem() {
                bytes.checked_next_multiple_of(FABRIC_SLAB_ALIGNMENT)
            } else {
                Some(bytes)
            }
        };
        pool_bytes(self.receive_slots)?.checked_add(pool_bytes(self.export_slots)?)
    }

    /// Direct transfers use zero dimensions in both the ABI and identity.
    fn buffer_pool_dims(&self) -> (usize, usize) {
        if self.buffer_pool {
            (self.buffer_pool_count, self.buffer_pool_size_mib)
        } else {
            (0, 0)
        }
    }

    fn relay_hbm_budget_bytes(&self) -> usize {
        if !self.buffer_pool {
            return 0;
        }
        // HIXL allocates two Device pools, each count * size MiB. Validation
        // rejects overflow and budgets above 512 MiB before any native entry.
        self.buffer_pool_count
            .saturating_mul(self.buffer_pool_size_mib)
            .saturating_mul(2 * 1024 * 1024)
    }
}

/// Stable engine identity returned after initialization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineInfo {
    pub engine_id: String,
    pub generation: u64,
    /// Capacity advertised during lane negotiation, distinct from a transfer length.
    pub window_bytes: usize,
    pub transport: ReadTransport,
    /// Canonical relay dimensions; both are zero for all direct modes.
    pub buffer_pool_count: usize,
    pub buffer_pool_size_mib: usize,
    /// SDK-reported hardware super-pod ID for HCCS and UB CTP; absent for RoCE.
    pub hccs_domain_id: Option<u64>,
}

/// An authenticated remote window descriptor backed by a fixed ACL Host slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportWindow {
    pub slot_id: u64,
    pub generation: u64,
    pub address: u64,
    pub length: usize,
}

/// Exclusive writable reservation for one export slot before publication.
///
/// The slot may contain bytes from a previous reservation. Publish only the
/// prefix filled by this reservation, and release it through
/// [`HixlRuntime::release_exports`] once the peer can no longer access it.
/// For a remote WRITE, hold no Rust slice into the slot until the peer has
/// confirmed completion. Quarantine the export generation if completion
/// cannot be established.
#[derive(Debug)]
pub struct ReservedExport {
    window: ExportWindow,
    address: *mut u8,
}

impl ReservedExport {
    /// Wraps a pinned allocation for its exclusive reservation holder.
    ///
    /// # Safety
    ///
    /// Starting at non-null `address`, `window.length` initialized bytes
    /// must be valid for reads and writes within one allocation and fit in an
    /// `isize`. Keep that memory pinned and exclusive until all borrows end
    /// and this reservation can no longer be used to access the bytes.
    pub unsafe fn from_raw(window: ExportWindow, address: *mut u8) -> Self {
        Self { window, address }
    }

    pub fn window(&self) -> &ExportWindow {
        &self.window
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: `from_raw` guarantees initialized, exclusive pinned memory;
        // `&mut self` prevents overlapping slices from this reservation.
        unsafe { std::slice::from_raw_parts_mut(self.address, self.window.length) }
    }
}

/// Completed HIXL read data and timing details from its ACL owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HixlReadOutcome {
    pub bytes: Vec<u8>,
    pub timing: HixlReadTiming,
}

/// Per-read durations measured on the local reader process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HixlReadTiming {
    /// Time from enqueueing the read command until the ACL owner dequeues it.
    pub owner_queue: Duration,
    /// Native HIXL transfer duration, absent if the transport cannot report it.
    pub sdk_transfer: Option<Duration>,
    /// Time spent in the async submission call, not its completion latency.
    pub async_submit: Option<Duration>,
    /// Submitted but not yet reaped batches including this one, on the same lane.
    pub async_inflight: Option<usize>,
    /// Copy from the pinned Host windows into the returned buffer, off the
    /// ACL owner thread; the windows are copied concurrently.
    pub output_copy: Option<Duration>,
}

/// Runtime lifecycle state exposed to health and diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeState {
    Stopped,
    Running,
    Quarantined,
    /// Native cleanup failed; every data-plane operation is refused, but
    /// shutdown may be retried because the native cleanup steps are
    /// idempotent.
    ShutdownFailed,
    Shutdown,
}

impl fmt::Display for RuntimeState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Stopped => "stopped",
            Self::Running => "running",
            Self::Quarantined => "quarantined",
            Self::ShutdownFailed => "shutdown-failed",
            Self::Shutdown => "shutdown",
        };
        formatter.write_str(name)
    }
}

/// A bounded, redacted status snapshot. It intentionally omits raw VAs and
/// grant material.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeStatus {
    pub state: RuntimeState,
    pub generation: u64,
    /// Host pool bytes, including Fabric slab padding, until cleanup succeeds.
    pub allocated_bytes: usize,
    /// Payload bytes of quarantined slots, or all Host pool bytes when the
    /// entire generation is quarantined.
    pub quarantined_bytes: usize,
    /// Fixed source-export pool capacity for this generation.
    pub export_slots: usize,
    pub receive_slots_in_use: usize,
    pub export_slots_in_use: usize,
    pub transport: ReadTransport,
    /// Configured capacity of both internal HIXL HBM pools, not measured usage.
    pub relay_hbm_budget_bytes: usize,
    /// SDK-reported hardware super-pod ID for HCCS and UB CTP; absent for RoCE.
    pub hccs_domain_id: Option<u64>,
}

/// A transport operation phase used in structured HIXL errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HixlPhase {
    Start,
    Initialize,
    Connect,
    Disconnect,
    PrepareExport,
    ReleaseExport,
    SubmitRead,
    CompleteRead,
    WriteBatch,
    Quarantine,
    Shutdown,
}

impl fmt::Display for HixlPhase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Start => "start",
            Self::Initialize => "initialize",
            Self::Connect => "connect",
            Self::Disconnect => "disconnect",
            Self::PrepareExport => "prepare_export",
            Self::ReleaseExport => "release_export",
            Self::SubmitRead => "submit_read",
            Self::CompleteRead => "complete_read",
            Self::WriteBatch => "write_batch",
            Self::Quarantine => "quarantine",
            Self::Shutdown => "shutdown",
        };
        formatter.write_str(name)
    }
}

/// Error category independent of the native HIXL numeric status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HixlErrorKind {
    Unsupported,
    InvalidArgument,
    InvalidState,
    ResourceExhausted,
    DeadlineExceeded,
    NativeFailure,
    EnginePoisoned,
    ShutdownIncomplete,
    Internal,
}

impl fmt::Display for HixlErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Unsupported => "unsupported",
            Self::InvalidArgument => "invalid_argument",
            Self::InvalidState => "invalid_state",
            Self::ResourceExhausted => "resource_exhausted",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::NativeFailure => "native_failure",
            Self::EnginePoisoned => "engine_poisoned",
            Self::ShutdownIncomplete => "shutdown_incomplete",
            Self::Internal => "internal",
        };
        formatter.write_str(name)
    }
}

/// A classified startup refusal. A raw SDK status alone never grants fallback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartupFallback {
    FeatureMissing,
    ModuleMissing,
    DependencyMissing,
    NoVisibleDevice,
    VersionUnsupported,
    TransportUnsupported,
    EngineUnsupported,
}

impl StartupFallback {
    #[must_use]
    pub fn reason(self) -> &'static str {
        match self {
            Self::FeatureMissing => "feature_missing",
            Self::ModuleMissing => "module_missing",
            Self::DependencyMissing => "dependency_missing",
            Self::NoVisibleDevice => "no_visible_device",
            Self::VersionUnsupported => "version_unsupported",
            Self::TransportUnsupported => "transport_unsupported",
            Self::EngineUnsupported => "engine_unsupported",
        }
    }

    #[must_use]
    pub fn step(self) -> &'static str {
        match self {
            Self::FeatureMissing => "build",
            Self::ModuleMissing | Self::DependencyMissing => "module_load",
            Self::NoVisibleDevice => "device_count",
            Self::VersionUnsupported => "version_check",
            Self::TransportUnsupported => "soc_check",
            Self::EngineUnsupported => "engine_initialize",
        }
    }

    /// Published only after a null failed-start handle and successful group rollback.
    #[must_use]
    pub fn cleanup(self) -> &'static str {
        match self {
            Self::FeatureMissing | Self::ModuleMissing | Self::DependencyMissing => "not_needed",
            _ => "complete",
        }
    }
}

/// Structured caller-visible HIXL failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HixlError {
    pub phase: HixlPhase,
    pub native_status: Option<u32>,
    pub startup_fallback: Option<StartupFallback>,
    pub kind: HixlErrorKind,
    pub message: String,
    /// For batch transfer errors, true means the native operation may still
    /// access its windows. The name is retained for existing READ callers.
    pub read_may_be_in_flight: bool,
}

impl HixlError {
    fn new(
        phase: HixlPhase,
        kind: HixlErrorKind,
        native_status: Option<u32>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            phase,
            native_status,
            startup_fallback: None,
            kind,
            message: message.into(),
            read_may_be_in_flight: false,
        }
    }

    fn unavailable(phase: HixlPhase, reason: StartupFallback, message: impl Into<String>) -> Self {
        let mut error = Self::new(phase, HixlErrorKind::Unsupported, None, message);
        error.startup_fallback = Some(reason);
        error
    }

    #[cfg(not(feature = "hixl"))]
    fn unsupported(phase: HixlPhase, message: impl Into<String>) -> Self {
        if phase == HixlPhase::Start {
            return Self::unavailable(phase, StartupFallback::FeatureMissing, message);
        }
        Self::new(
            phase,
            HixlErrorKind::Unsupported,
            Some(HIXL_UNSUPPORTED),
            message,
        )
    }

    #[cfg(any(feature = "hixl", test))]
    fn with_read_in_flight(mut self) -> Self {
        self.read_may_be_in_flight = true;
        self
    }
}

impl fmt::Display for HixlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.native_status {
            Some(status) => write!(
                formatter,
                "HIXL {} {} (native status {}): {}",
                self.phase, self.kind, status, self.message
            ),
            None => write!(
                formatter,
                "HIXL {} {}: {}",
                self.phase, self.kind, self.message
            ),
        }
    }
}

impl std::error::Error for HixlError {}

#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Debug)]
struct NativeCallError {
    status: Option<u32>,
    message: String,
    accepted: bool,
}

#[cfg(any(feature = "hixl", test))]
impl NativeCallError {
    #[cfg(test)]
    fn new(status: Option<u32>, message: &str) -> Self {
        Self {
            status,
            message: message.to_owned(),
            accepted: false,
        }
    }
}

#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct NativeReadTiming {
    sdk_transfer: Option<Duration>,
}

/// A read-only view of one completed direct READ window. Keeping any view
/// alive pins the entire batch. The final drop waits for queue space, not
/// for the ACL owner to finish recycling the slots.
#[derive(Clone)]
pub struct HixlPinnedSlot {
    #[cfg(feature = "hixl")]
    _batch: Arc<ReceiveBatch>,
    #[cfg(feature = "hixl")]
    slot: PinnedSlot,
    #[cfg(not(feature = "hixl"))]
    unavailable: std::convert::Infallible,
}

impl fmt::Debug for HixlPinnedSlot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HixlPinnedSlot")
            .field("length", &self.as_ref().len())
            .finish_non_exhaustive()
    }
}

impl AsRef<[u8]> for HixlPinnedSlot {
    fn as_ref(&self) -> &[u8] {
        #[cfg(not(feature = "hixl"))]
        {
            match self.unavailable {}
        }
        #[cfg(feature = "hixl")]
        {
            // SAFETY: A successful SDK READ initialized this checked range in one Host
            // allocation. The shared batch excludes reuse and shutdown while
            // borrowed. Disconnect preserves the pool; quarantine retains it.
            unsafe {
                std::slice::from_raw_parts(
                    std::ptr::with_exposed_provenance(self.slot.address),
                    self.slot.length,
                )
            }
        }
    }
}

#[cfg(feature = "hixl")]
struct ReceiveBatch {
    runtime: Arc<HixlRuntime>,
    slots: Vec<usize>,
}

#[cfg(feature = "hixl")]
impl Drop for ReceiveBatch {
    fn drop(&mut self) {
        // Enqueue before returning the caller's permit: a subsequent READ
        // must follow this batch on the same bounded owner FIFO.
        let slots = std::mem::take(&mut self.slots);
        let command = Command::RecycleReceives { slots };
        if self.runtime.sender.send(command).is_err() {
            self.runtime.fence_lost_owner();
        }
    }
}

#[cfg(any(feature = "hixl", test))]
enum ReadTarget {
    Copy(Vec<u8>),
    Pinned,
}

/// One receive slot a completed READ left pinned for its caller to copy.
#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PinnedSlot {
    slot_id: usize,
    address: usize,
    length: usize,
}

/// A READ that finished on the ACL owner and still holds its receive slots.
#[cfg(any(feature = "hixl", test))]
#[derive(Debug)]
struct PinnedRead {
    output: Vec<u8>,
    slots: Vec<PinnedSlot>,
    timing: HixlReadTiming,
}

#[cfg(any(feature = "hixl", test))]
impl PinnedRead {
    fn slot_ids(&self) -> Vec<usize> {
        self.slots.iter().map(|slot| slot.slot_id).collect()
    }
}

#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct NativeTransferWindow {
    slot_id: u64,
    remote_addr: u64,
    len: usize,
}

/// Slot IDs, native descriptors and caller-owned output must stay associated until completion.
#[cfg(any(feature = "hixl", test))]
struct ReadPlan {
    slots: Vec<usize>,
    windows: Vec<NativeTransferWindow>,
    addresses: Vec<u64>,
    output: Vec<u8>,
    owner_queue: Duration,
}

#[cfg(any(feature = "hixl", test))]
impl ReadPlan {
    fn finish<B: NativeBackend>(
        self,
        core: &mut RuntimeCore<B>,
        timing: NativeReadTiming,
    ) -> Result<PinnedRead, HixlError> {
        core.pin_completed(
            &self.slots,
            &self.windows,
            &self.addresses,
            self.output,
            self.owner_queue,
            timing.sdk_transfer,
        )
    }
}

/// The only fakeable boundary in unit tests: every implementation below this
/// trait represents the external CANN/HIXL/ACL side of the transport.
#[cfg(any(feature = "hixl", test))]
trait NativeBackend: Send + 'static {
    #[cfg(feature = "hixl")]
    fn start(options: &mut RuntimeOptions) -> Result<Self, HixlError>
    where
        Self: Sized;
    fn hccs_domain_id(&self) -> Option<u64>;
    fn connect(&mut self, peer: &str, timeout_ms: u32) -> Result<(), NativeCallError>;
    fn disconnect(&mut self, peer: &str, timeout_ms: u32) -> Result<(), NativeCallError>;
    fn reserve_export(
        &mut self,
        slot_id: u64,
        generation: u64,
        length: usize,
    ) -> Result<u64, NativeCallError>;
    fn release_export(&mut self, slot_id: u64, generation: u64) -> Result<(), NativeCallError>;
    fn release_receives(&mut self, slot_ids: &[u64]) -> Result<(), NativeCallError>;
    /// Fills `addresses` with completed receive slots pinned until release.
    fn read_sync_batch(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        addresses: &mut [u64],
        timeout_ms: u32,
    ) -> Result<NativeReadTiming, NativeCallError>;
    #[cfg(feature = "hixl")]
    fn submit_read(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        timeout_ms: u32,
    ) -> Result<u64, NativeCallError>;
    #[cfg(feature = "hixl")]
    fn poll_read(
        &mut self,
        id: u64,
        addresses: &mut [u64],
    ) -> Result<Option<NativeReadTiming>, NativeCallError>;
    fn write_batch(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        bytes: &[u8],
        timeout_ms: u32,
    ) -> Result<(), NativeCallError>;
    fn shutdown(&mut self) -> Result<(), NativeCallError>;
}

#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotState {
    Free,
    Active,
    Quarantined,
}

#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Debug)]
struct ExportSlot {
    generation: u64,
    state: SlotState,
}

#[cfg(any(feature = "hixl", test))]
#[derive(Clone, Debug)]
struct ReceiveSlot {
    state: SlotState,
}

/// Synchronous state machine executed exclusively by the ACL owner thread.
#[cfg(any(feature = "hixl", test))]
struct RuntimeCore<B> {
    backend: B,
    options: RuntimeOptions,
    info: EngineInfo,
    state: RuntimeState,
    connected_peers: HashSet<String>,
    exports: Vec<ExportSlot>,
    receives: Vec<ReceiveSlot>,
    host_pool_bytes: usize,
    quarantined_bytes: usize,
}

#[cfg(any(feature = "hixl", test))]
fn fresh_generation() -> Result<u64, HixlError> {
    let mut entropy = [0_u8; 8];
    getrandom::fill(&mut entropy).map_err(|error| {
        HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::Internal,
            None,
            format!("cannot generate a fresh HIXL engine generation: {error}"),
        )
    })?;
    Ok(u64::from_ne_bytes(entropy).max(1))
}

#[cfg(any(feature = "hixl", test))]
fn reserve_slot_states<T>(count: usize, pool: &str) -> Result<Vec<T>, HixlError> {
    let mut slots = Vec::new();
    slots.try_reserve_exact(count).map_err(|error| {
        HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::ResourceExhausted,
            Some(HIXL_RESOURCE_EXHAUSTED),
            format!("cannot reserve HIXL {pool} slot state: {error}"),
        )
    })?;
    Ok(slots)
}

#[cfg(any(feature = "hixl", test))]
impl<B: NativeBackend> RuntimeCore<B> {
    #[cfg(test)]
    fn new(backend: B, options: RuntimeOptions) -> Result<Self, HixlError> {
        Self::new_with_generation(|_| Ok(backend), options, fresh_generation()?)
    }

    fn new_with_generation(
        start_backend: impl FnOnce(&mut RuntimeOptions) -> Result<B, HixlError>,
        mut options: RuntimeOptions,
        generation: u64,
    ) -> Result<Self, HixlError> {
        let host_pool_bytes = validate_options(&options)?;
        let mut exports = reserve_slot_states(options.export_slots, "export")?;
        let mut receives = reserve_slot_states(options.receive_slots, "receive")?;
        let backend = start_backend(&mut options)?;
        if options.transport == ReadTransport::AutoDirect {
            return Err(HixlError::new(
                HixlPhase::Initialize,
                HixlErrorKind::NativeFailure,
                None,
                "HIXL direct transport was not resolved at startup",
            ));
        }
        if options.transport == ReadTransport::UbCtp {
            options.device_listen_port = None;
        }
        let hccs_domain_id = if options.transport.requires_super_pod_id() {
            Some(backend.hccs_domain_id().ok_or_else(|| {
                HixlError::new(
                    HixlPhase::Initialize,
                    HixlErrorKind::Unsupported,
                    Some(HIXL_UNSUPPORTED),
                    "HCCS and UB CTP require a verifiable SDK super-pod identity",
                )
            })?)
        } else {
            None
        };
        // Capacity is already reserved. Do not touch every metadata page until
        // the native allocation has actually succeeded.
        exports.resize(
            options.export_slots,
            ExportSlot {
                generation: 0,
                state: SlotState::Free,
            },
        );
        receives.resize(
            options.receive_slots,
            ReceiveSlot {
                state: SlotState::Free,
            },
        );
        let (buffer_pool_count, buffer_pool_size_mib) = options.buffer_pool_dims();
        Ok(Self {
            backend,
            info: EngineInfo {
                engine_id: options.engine_id.clone(),
                generation,
                window_bytes: WINDOW_BYTES,
                transport: options.transport,
                hccs_domain_id,
                buffer_pool_count,
                buffer_pool_size_mib,
            },
            state: RuntimeState::Running,
            connected_peers: HashSet::new(),
            exports,
            receives,
            options,
            host_pool_bytes,
            quarantined_bytes: 0,
        })
    }

    fn info(&self) -> EngineInfo {
        self.info.clone()
    }

    fn status(&self) -> RuntimeStatus {
        RuntimeStatus {
            state: self.state,
            transport: self.options.transport,
            relay_hbm_budget_bytes: self.options.relay_hbm_budget_bytes(),
            hccs_domain_id: self.info.hccs_domain_id,
            generation: self.info.generation,
            allocated_bytes: if self.state == RuntimeState::Shutdown {
                0
            } else {
                self.host_pool_bytes
            },
            quarantined_bytes: self.quarantined_bytes,
            export_slots: self.options.export_slots,
            receive_slots_in_use: self
                .receives
                .iter()
                .filter(|slot| slot.state != SlotState::Free)
                .count(),
            export_slots_in_use: self
                .exports
                .iter()
                .filter(|slot| slot.state != SlotState::Free)
                .count(),
        }
    }

    fn connect(&mut self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        self.ensure_running(HixlPhase::Connect)?;
        validate_peer(peer, HixlPhase::Connect)?;
        if self.connected_peers.contains(peer) {
            return Ok(());
        }
        let timeout_ms = deadline_timeout_ms(deadline, HixlPhase::Connect)?;
        if let Err(error) = self.backend.connect(peer, timeout_ms) {
            if error.accepted || error.status == Some(HIXL_QUARANTINED) {
                self.quarantine_generation();
                return Err(HixlError::new(
                    HixlPhase::Connect,
                    HixlErrorKind::EnginePoisoned,
                    error.status,
                    error.message,
                ));
            }
            return Err(map_native_error(
                HixlPhase::Connect,
                error,
                HixlErrorKind::NativeFailure,
            ));
        }
        self.connected_peers.insert(peer.to_owned());
        Ok(())
    }

    fn disconnect(&mut self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        let phase = HixlPhase::Disconnect;
        self.ensure_running(phase)?;
        if self.options.transport != ReadTransport::UbCtp {
            return Err(HixlError::new(
                phase,
                HixlErrorKind::Unsupported,
                Some(HIXL_UNSUPPORTED),
                "per-peer disconnect requires UB CTP",
            ));
        }
        validate_peer(peer, phase)?;
        if !self.connected_peers.contains(peer) {
            return Ok(());
        }
        let timeout_ms =
            deadline_timeout_ms(deadline, phase).inspect_err(|_| self.quarantine_generation())?;
        if let Err(error) = self.backend.disconnect(peer, timeout_ms) {
            self.quarantine_generation();
            return Err(HixlError::new(
                phase,
                HixlErrorKind::EnginePoisoned,
                error.status,
                error.message,
            ));
        }
        self.connected_peers.remove(peer);
        Ok(())
    }

    /// Pins a free slot for its caller to fill directly.
    fn reserve_export_slot(
        &mut self,
        length: usize,
        deadline: Instant,
    ) -> Result<ExportWindow, HixlError> {
        let (slot_id, generation) = self.claim_export_slot(length, deadline)?;
        let native = self
            .backend
            .reserve_export(slot_id as u64, generation, length);
        self.finish_export(slot_id, generation, length, native)
    }

    fn reserve_exports(
        &mut self,
        lengths: &[usize],
        deadline: Instant,
    ) -> Result<Vec<ExportWindow>, HixlError> {
        if lengths.is_empty() || lengths.len() > MAX_BATCH_WINDOWS {
            return Err(HixlError::new(
                HixlPhase::PrepareExport,
                HixlErrorKind::InvalidArgument,
                None,
                "invalid export batch size",
            ));
        }
        let mut windows = Vec::with_capacity(lengths.len());
        for &length in lengths {
            match self.reserve_export_slot(length, deadline) {
                Ok(window) => windows.push(window),
                Err(error) => {
                    // Nothing was published. If rollback fails, release_export fences the lane.
                    for window in windows {
                        self.release_export(window.slot_id, window.generation)?;
                    }
                    return Err(error);
                }
            }
        }
        Ok(windows)
    }

    fn release_exports(&mut self, slots: &[(u64, u64)]) -> Result<(), HixlError> {
        for &(slot, generation) in slots {
            self.release_export(slot, generation)?;
        }
        Ok(())
    }

    fn claim_export_slot(
        &mut self,
        length: usize,
        deadline: Instant,
    ) -> Result<(usize, u64), HixlError> {
        self.ensure_running(HixlPhase::PrepareExport)?;
        if length == 0 || length > WINDOW_BYTES {
            return Err(HixlError::new(
                HixlPhase::PrepareExport,
                HixlErrorKind::InvalidArgument,
                None,
                format!("export length must be 1..{WINDOW_BYTES} bytes"),
            ));
        }
        let _ = deadline_timeout_ms(deadline, HixlPhase::PrepareExport)?;
        let slot_id = self
            .exports
            .iter()
            .enumerate()
            .find(|(_, slot)| slot.state == SlotState::Free)
            .map(|(slot_id, _)| slot_id)
            .ok_or_else(|| {
                HixlError::new(
                    HixlPhase::PrepareExport,
                    HixlErrorKind::ResourceExhausted,
                    Some(HIXL_RESOURCE_EXHAUSTED),
                    "all export slots are pinned",
                )
            })?;
        let generation = self.exports[slot_id]
            .generation
            .checked_add(1)
            .ok_or_else(|| {
                HixlError::new(
                    HixlPhase::PrepareExport,
                    HixlErrorKind::Internal,
                    None,
                    "export slot generation exhausted",
                )
            })?;
        self.exports[slot_id].generation = generation;
        self.exports[slot_id].state = SlotState::Active;
        Ok((slot_id, generation))
    }

    fn finish_export(
        &mut self,
        slot_id: usize,
        generation: u64,
        length: usize,
        native: Result<u64, NativeCallError>,
    ) -> Result<ExportWindow, HixlError> {
        let address = match native {
            Ok(address) if address != 0 && usize::try_from(address).is_ok() => address,
            Ok(_) => {
                self.quarantine_slot(false, slot_id);
                return Err(HixlError::new(
                    HixlPhase::PrepareExport,
                    HixlErrorKind::EnginePoisoned,
                    None,
                    "native export returned an unusable address",
                ));
            }
            Err(error) => {
                if error.accepted {
                    self.quarantine_slot(false, slot_id);
                    return Err(HixlError::new(
                        HixlPhase::PrepareExport,
                        HixlErrorKind::EnginePoisoned,
                        error.status,
                        error.message,
                    ));
                }
                self.exports[slot_id].state = SlotState::Free;
                return Err(map_native_error(
                    HixlPhase::PrepareExport,
                    error,
                    HixlErrorKind::NativeFailure,
                ));
            }
        };
        Ok(ExportWindow {
            slot_id: slot_id as u64,
            generation,
            address,
            length,
        })
    }

    fn release_export(&mut self, slot_id: u64, generation: u64) -> Result<(), HixlError> {
        self.ensure_running(HixlPhase::ReleaseExport)?;
        let slot_index = usize::try_from(slot_id).map_err(|_| {
            HixlError::new(
                HixlPhase::ReleaseExport,
                HixlErrorKind::InvalidArgument,
                None,
                "unknown export slot",
            )
        })?;
        if slot_index >= self.exports.len() {
            return Err(HixlError::new(
                HixlPhase::ReleaseExport,
                HixlErrorKind::InvalidArgument,
                None,
                "unknown export slot",
            ));
        }
        if self.exports[slot_index].generation != generation || generation == 0 {
            return Err(HixlError::new(
                HixlPhase::ReleaseExport,
                HixlErrorKind::InvalidArgument,
                None,
                "export generation does not match the current slot",
            ));
        }
        if self.exports[slot_index].state == SlotState::Free {
            return Ok(());
        }
        if self.exports[slot_index].state == SlotState::Quarantined {
            return Err(HixlError::new(
                HixlPhase::ReleaseExport,
                HixlErrorKind::EnginePoisoned,
                None,
                "quarantined export slot cannot be reused",
            ));
        }
        if let Err(error) = self.backend.release_export(slot_id, generation) {
            self.quarantine_slot(false, slot_index);
            return Err(HixlError::new(
                HixlPhase::ReleaseExport,
                HixlErrorKind::EnginePoisoned,
                error.status,
                error.message,
            ));
        }
        self.exports[slot_index].state = SlotState::Free;
        Ok(())
    }

    fn free_receives(&mut self, slots: &[usize]) {
        for &slot_id in slots {
            self.receives[slot_id].state = SlotState::Free;
        }
    }

    fn quarantine_receives(&mut self, slots: &[usize]) {
        for &slot_id in slots {
            self.quarantine_slot(true, slot_id);
        }
    }

    fn validate_transfer(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        phase: HixlPhase,
    ) -> Result<usize, HixlError> {
        self.ensure_running(phase)?;
        validate_peer(peer, phase)?;
        if !self.connected_peers.contains(peer) {
            return Err(HixlError::new(
                phase,
                HixlErrorKind::InvalidState,
                None,
                "HIXL transfer peer is not connected",
            ));
        }
        let invalid =
            |message| HixlError::new(phase, HixlErrorKind::InvalidArgument, None, message);
        if windows.is_empty() || windows.len() > self.receives.len() {
            return Err(invalid(
                "HIXL batch window count is outside the local transfer pool",
            ));
        }
        windows.iter().try_fold(0_usize, |total, &(address, len)| {
            let valid_range = u64::try_from(len)
                .ok()
                .is_some_and(|len| address.checked_add(len).is_some());
            if address == 0 || len == 0 || len > WINDOW_BYTES || !valid_range {
                return Err(invalid(
                    "HIXL batch address and length are outside the exported window",
                ));
            }
            total
                .checked_add(len)
                .ok_or_else(|| invalid("HIXL batch byte count overflows"))
        })
    }

    fn reserve_transfer_slots(
        &mut self,
        windows: &[(u64, usize)],
        phase: HixlPhase,
    ) -> Result<(Vec<usize>, Vec<NativeTransferWindow>), HixlError> {
        let mut slots = Vec::with_capacity(windows.len());
        for _ in windows {
            let Some(slot_id) = self
                .receives
                .iter()
                .position(|slot| slot.state == SlotState::Free)
            else {
                self.free_receives(&slots);
                return Err(HixlError::new(
                    phase,
                    HixlErrorKind::ResourceExhausted,
                    Some(HIXL_RESOURCE_EXHAUSTED),
                    "all local transfer slots are in use or quarantined",
                ));
            };
            self.receives[slot_id].state = SlotState::Active;
            slots.push(slot_id);
        }
        let native_windows = windows
            .iter()
            .zip(&slots)
            .map(|((remote_addr, len), slot_id)| NativeTransferWindow {
                slot_id: *slot_id as u64,
                remote_addr: *remote_addr,
                len: *len,
            })
            .collect();
        Ok((slots, native_windows))
    }

    fn write_batch(
        &mut self,
        peer: &str,
        windows: &[(u64, usize)],
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<(), HixlError> {
        let phase = HixlPhase::WriteBatch;
        if self.validate_transfer(peer, windows, phase)? != bytes.len() {
            return Err(HixlError::new(
                phase,
                HixlErrorKind::InvalidArgument,
                None,
                "batch WRITE payload length differs from the submitted windows",
            ));
        }
        let (slots, native_windows) = self.reserve_transfer_slots(windows, phase)?;
        let timeout_ms = self.transfer_timeout(deadline, phase, &slots)?;
        self.backend
            .write_batch(&native_windows, peer, bytes, timeout_ms)
            .map_err(|error| self.transfer_failure(&slots, phase, error))?;
        self.free_receives(&slots);
        Ok(())
    }

    fn transfer_timeout(
        &mut self,
        deadline: Instant,
        phase: HixlPhase,
        slots: &[usize],
    ) -> Result<u32, HixlError> {
        deadline_timeout_ms(deadline, phase).inspect_err(|_| self.free_receives(slots))
    }

    /// A synchronous SDK failure after dispatch does not prove DMA has stopped.
    fn transfer_failure(
        &mut self,
        slots: &[usize],
        phase: HixlPhase,
        error: NativeCallError,
    ) -> HixlError {
        if !error.accepted {
            self.free_receives(slots);
            return map_native_error(phase, error, HixlErrorKind::NativeFailure);
        }
        self.quarantine_receives(slots);
        let kind = if error.status == Some(HIXL_TIMEOUT) {
            HixlErrorKind::DeadlineExceeded
        } else {
            HixlErrorKind::EnginePoisoned
        };
        HixlError::new(phase, kind, error.status, error.message).with_read_in_flight()
    }

    fn prepare_read(
        &mut self,
        peer: &str,
        windows: &[(u64, usize)],
        target: ReadTarget,
        owner_queue: Duration,
    ) -> Result<ReadPlan, HixlError> {
        let phase = HixlPhase::SubmitRead;
        let total = self.validate_transfer(peer, windows, phase)?;
        let output = match target {
            ReadTarget::Copy(output) => {
                if !output.is_empty() || output.capacity() < total {
                    return Err(HixlError::new(
                        phase,
                        HixlErrorKind::InvalidArgument,
                        None,
                        "batch READ output cannot hold the submitted windows",
                    ));
                }
                output
            }
            ReadTarget::Pinned => {
                if !self.options.reader_shared_slots || windows.len() > MAX_BATCH_WINDOWS {
                    return Err(HixlError::new(
                        phase,
                        HixlErrorKind::InvalidArgument,
                        None,
                        "pinned READ requires shared receive slots and one bounded batch",
                    ));
                }
                Vec::new()
            }
        };
        let (slots, native_windows) = self.reserve_transfer_slots(windows, phase)?;
        Ok(ReadPlan {
            addresses: vec![0; slots.len()],
            slots,
            windows: native_windows,
            output,
            owner_queue,
        })
    }

    /// Reads every window in one blocking SDK call; leave completed slots pinned for the caller.
    fn read_batch(
        &mut self,
        peer: &str,
        windows: &[(u64, usize)],
        target: ReadTarget,
        deadline: Instant,
        owner_queue: Duration,
    ) -> Result<PinnedRead, HixlError> {
        let phase = HixlPhase::SubmitRead;
        let mut plan = self.prepare_read(peer, windows, target, owner_queue)?;
        let timeout_ms = self.transfer_timeout(deadline, phase, &plan.slots)?;
        let timing = self
            .backend
            .read_sync_batch(&plan.windows, peer, &mut plan.addresses, timeout_ms)
            .map_err(|error| self.transfer_failure(&plan.slots, phase, error))?;
        plan.finish(self, timing)
    }

    fn pin_completed(
        &mut self,
        slots: &[usize],
        windows: &[NativeTransferWindow],
        addresses: &[u64],
        output: Vec<u8>,
        owner_queue: Duration,
        sdk_transfer: Option<Duration>,
    ) -> Result<PinnedRead, HixlError> {
        let invalid = |core: &mut Self| {
            core.quarantine_receives(slots);
            HixlError::new(
                HixlPhase::CompleteRead,
                HixlErrorKind::EnginePoisoned,
                None,
                "native READ returned incomplete or invalid slot addresses",
            )
        };
        if slots.is_empty() || slots.len() != windows.len() || slots.len() != addresses.len() {
            return Err(invalid(self));
        }
        let mut pinned = Vec::with_capacity(slots.len());
        for ((&slot_id, window), address) in slots.iter().zip(windows).zip(addresses) {
            let address = usize::try_from(*address).map_err(|_| invalid(self))?;
            if address == 0
                || address.checked_add(window.len).is_none()
                || window.slot_id != slot_id as u64
                || !(1..=WINDOW_BYTES).contains(&window.len)
            {
                return Err(invalid(self));
            }
            pinned.push(PinnedSlot {
                slot_id,
                address,
                length: window.len,
            });
        }
        Ok(PinnedRead {
            output,
            slots: pinned,
            timing: HixlReadTiming {
                owner_queue,
                sdk_transfer,
                output_copy: None,
                async_submit: None,
                async_inflight: None,
            },
        })
    }

    fn release_receives(&mut self, slots: &[usize]) -> Result<(), HixlError> {
        self.ensure_running(HixlPhase::CompleteRead)?;
        let mut seen = HashSet::new();
        if slots.is_empty()
            || !slots.iter().all(|&id| {
                self.receives
                    .get(id)
                    .is_some_and(|slot| slot.state == SlotState::Active)
                    && seen.insert(id)
            })
        {
            return Err(HixlError::new(
                HixlPhase::CompleteRead,
                HixlErrorKind::InvalidArgument,
                None,
                "expected distinct pinned receive slots",
            ));
        }
        // Several completed reads may be returned together. Acknowledge each
        // native batch before reusing its slots; never quarantine a freed batch.
        let mut remaining = slots;
        while !remaining.is_empty() {
            let (batch, rest) = remaining.split_at(remaining.len().min(MAX_BATCH_WINDOWS));
            let ids = batch.iter().map(|&id| id as u64).collect::<Vec<_>>();
            if let Err(error) = self.backend.release_receives(&ids) {
                self.quarantine_receives(remaining);
                return Err(HixlError::new(
                    HixlPhase::CompleteRead,
                    HixlErrorKind::EnginePoisoned,
                    error.status,
                    error.message,
                ));
            }
            self.free_receives(batch);
            remaining = rest;
        }
        Ok(())
    }

    fn shutdown(&mut self) -> Result<(), HixlError> {
        if self.state == RuntimeState::Shutdown {
            return Ok(());
        }
        if self.state == RuntimeState::Quarantined
            || self
                .exports
                .iter()
                .any(|slot| slot.state != SlotState::Free)
            || self
                .receives
                .iter()
                .any(|slot| slot.state != SlotState::Free)
        {
            return Err(HixlError::new(
                HixlPhase::Shutdown,
                HixlErrorKind::ShutdownIncomplete,
                None,
                "native engine or Host pool still has an admitted reference",
            ));
        }
        if let Err(error) = self.backend.shutdown() {
            // Only failures with a known outcome can retry the unfinished steps.
            if error.status == Some(HIXL_QUARANTINED) {
                self.quarantine_generation();
            } else {
                self.state = RuntimeState::ShutdownFailed;
            }
            return Err(HixlError::new(
                HixlPhase::Shutdown,
                HixlErrorKind::ShutdownIncomplete,
                error.status,
                error.message,
            ));
        }
        self.state = RuntimeState::Shutdown;
        Ok(())
    }

    fn quarantine(&mut self) -> Result<(), HixlError> {
        if self.state == RuntimeState::Shutdown {
            return Err(HixlError::new(
                HixlPhase::Quarantine,
                HixlErrorKind::InvalidState,
                None,
                "cannot quarantine a shut down HIXL generation",
            ));
        }
        if self.state == RuntimeState::ShutdownFailed {
            // Data-plane entry is already closed; keeping the state retryable
            // lets a later shutdown attempt still reclaim native resources.
            return Ok(());
        }
        self.quarantine_generation();
        Ok(())
    }

    fn quarantine_generation(&mut self) {
        for state in self
            .exports
            .iter_mut()
            .map(|slot| &mut slot.state)
            .chain(self.receives.iter_mut().map(|slot| &mut slot.state))
        {
            if *state == SlotState::Active {
                *state = SlotState::Quarantined;
            }
        }
        self.quarantined_bytes = self.host_pool_bytes;
        self.state = RuntimeState::Quarantined;
    }

    fn ensure_running(&self, phase: HixlPhase) -> Result<(), HixlError> {
        match self.state {
            RuntimeState::Running => Ok(()),
            RuntimeState::Quarantined => Err(HixlError::new(
                phase,
                HixlErrorKind::EnginePoisoned,
                None,
                "HIXL generation is quarantined after an uncertain native operation",
            )),
            RuntimeState::ShutdownFailed => Err(HixlError::new(
                phase,
                HixlErrorKind::ShutdownIncomplete,
                None,
                "HIXL generation failed to clean up; only shutdown may be retried",
            )),
            RuntimeState::Shutdown | RuntimeState::Stopped => Err(HixlError::new(
                phase,
                HixlErrorKind::InvalidState,
                None,
                format!("runtime is {}", self.state),
            )),
        }
    }

    /// Marks one receive or export slot quarantined, billing its window once,
    /// and stops admitting new work on the whole generation.
    fn quarantine_slot(&mut self, receive: bool, slot_id: usize) {
        let slot = if receive {
            &mut self.receives[slot_id].state
        } else {
            &mut self.exports[slot_id].state
        };
        if *slot != SlotState::Quarantined {
            *slot = SlotState::Quarantined;
            self.quarantined_bytes = self
                .quarantined_bytes
                .saturating_add(WINDOW_BYTES)
                .min(self.host_pool_bytes);
        }
        self.state = RuntimeState::Quarantined;
    }
}

fn validate_options(options: &RuntimeOptions) -> Result<usize, HixlError> {
    options
        .fabric_mem_options
        .validate(options.transport.is_fabric_mem())
        .map_err(|message| {
            HixlError::new(
                HixlPhase::Initialize,
                HixlErrorKind::InvalidArgument,
                None,
                message,
            )
        })?;
    if options.reader_shared_slots && options.transport.is_fabric_mem() {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "reader_shared_slots cannot use FabricMem windows",
        ));
    }
    if options.reader_async_depth > MAX_READER_ASYNC_DEPTH.min(options.receive_slots)
        || (options.reader_async_depth != 0 && options.buffer_pool)
    {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "reader_async_depth requires direct transfer and cannot exceed four or the receive slot count",
        ));
    }
    if options.transport != ReadTransport::UbCtp && options.link_priority.is_some() {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "HIXL link_priority requires ub-ctp",
        ));
    }
    if options.transport == ReadTransport::UbCtp
        && (options.buffer_pool || options.device_listen_port.is_some())
    {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "HIXL UB CTP forbids buffer_pool and device_listen_port",
        ));
    }
    if options.transport.is_fabric_mem() && options.device_listen_port.is_some() {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "HIXL FabricMem does not support device_listen_port",
        ));
    }
    if options.device_listen_port == Some(0) {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "hixl.device_listen_port must be 1..=65535 when configured",
        ));
    }
    if options.device_id < 0
        || options.engine_id.is_empty()
        || options.engine_id.contains('\0')
        || !(1..=MAX_HOST_SLOTS_PER_POOL).contains(&options.receive_slots)
        || !(1..=MAX_HOST_SLOTS_PER_POOL).contains(&options.export_slots)
        || (options.buffer_pool
            && (!(1..=64).contains(&options.buffer_pool_count)
                || !(1..=64).contains(&options.buffer_pool_size_mib)))
    {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "invalid HIXL runtime options",
        ));
    }
    if options.transport == ReadTransport::Hccs && !options.buffer_pool {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "HIXL HCCS requires the Device buffer pool",
        ));
    }
    if matches!(
        options.transport,
        ReadTransport::HccsFabric | ReadTransport::AutoDirect
    ) && options.buffer_pool
    {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::InvalidArgument,
            None,
            "HIXL FabricMem and automatic direct selection cannot use the Device buffer pool",
        ));
    }
    let slots = options
        .receive_slots
        .checked_add(options.export_slots)
        .ok_or_else(|| {
            HixlError::new(
                HixlPhase::Initialize,
                HixlErrorKind::InvalidArgument,
                None,
                "HIXL pool slot count overflows",
            )
        })?;
    let host_pool_bytes = options
        .host_pool_bytes()
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| {
            HixlError::new(
                HixlPhase::Initialize,
                HixlErrorKind::InvalidArgument,
                None,
                "HIXL Host pool byte count overflows",
            )
        })?;
    if matches!(
        options.transport,
        ReadTransport::Roce | ReadTransport::UbCtp | ReadTransport::AutoDirect
    ) && !options.buffer_pool
        && slots > MAX_DIRECT_REGISTRATIONS
    {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::ResourceExhausted,
            Some(HIXL_RESOURCE_EXHAUSTED),
            format!("HIXL direct Host pool exceeds {MAX_DIRECT_REGISTRATIONS} SDK registrations"),
        ));
    }
    if options.relay_hbm_budget_bytes() > MAX_POOL_BYTES {
        return Err(HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::ResourceExhausted,
            Some(HIXL_RESOURCE_EXHAUSTED),
            "HIXL BufferPool exceeds the 512 MiB combined HBM budget",
        ));
    }
    Ok(host_pool_bytes)
}

#[cfg(any(feature = "hixl", test))]
fn validate_peer(peer: &str, phase: HixlPhase) -> Result<(), HixlError> {
    if peer.is_empty() || peer.contains('\0') {
        return Err(HixlError::new(
            phase,
            HixlErrorKind::InvalidArgument,
            None,
            "HIXL peer engine id must be non-empty and NUL-free",
        ));
    }
    Ok(())
}

#[cfg(any(feature = "hixl", test))]
fn deadline_timeout_ms(deadline: Instant, phase: HixlPhase) -> Result<u32, HixlError> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(HixlError::new(
            phase,
            HixlErrorKind::DeadlineExceeded,
            Some(HIXL_TIMEOUT),
            "HIXL operation deadline has elapsed",
        ));
    }
    let millis = remaining.as_millis().min(i32::MAX as u128) as u32;
    Ok(millis.max(1))
}

#[cfg(any(feature = "hixl", test))]
fn map_native_error(
    phase: HixlPhase,
    error: NativeCallError,
    default_kind: HixlErrorKind,
) -> HixlError {
    let kind = if phase == HixlPhase::Initialize && error.accepted {
        HixlErrorKind::ShutdownIncomplete
    } else {
        match error.status {
            Some(HIXL_TIMEOUT) => HixlErrorKind::DeadlineExceeded,
            Some(HIXL_RESOURCE_EXHAUSTED) => HixlErrorKind::ResourceExhausted,
            Some(HIXL_UNSUPPORTED) => HixlErrorKind::Unsupported,
            _ => default_kind,
        }
    };
    HixlError::new(phase, kind, error.status, error.message)
}

#[cfg(feature = "hixl")]
enum Command {
    Connect {
        peer: String,
        deadline: Instant,
        reply: SyncSender<Result<(), HixlError>>,
    },
    Disconnect {
        peer: String,
        deadline: Instant,
        reply: SyncSender<Result<(), HixlError>>,
    },
    ReserveExports {
        lengths: Vec<usize>,
        deadline: Instant,
        reply: SyncSender<Result<Vec<ExportWindow>, HixlError>>,
    },
    ReleaseExports {
        slots: Vec<(u64, u64)>,
        reply: SyncSender<Result<(), HixlError>>,
    },
    ReadBatch {
        peer: String,
        windows: Vec<(u64, usize)>,
        target: ReadTarget,
        queued_at: Instant,
        deadline: Instant,
        reply: SyncSender<Result<PinnedRead, HixlError>>,
    },
    WriteBatch {
        peer: String,
        windows: Vec<(u64, usize)>,
        bytes: Vec<u8>,
        deadline: Instant,
        reply: SyncSender<Result<(), HixlError>>,
    },
    RecycleReceives {
        slots: Vec<usize>,
    },
    ReleaseReceives {
        slots: Vec<usize>,
        reply: SyncSender<Result<(), HixlError>>,
    },
    Quarantine {
        reply: SyncSender<Result<(), HixlError>>,
    },
    Shutdown {
        reply: SyncSender<Result<(), HixlError>>,
    },
}

/// What the local SDK reported when this lane started, not proof of peer connectivity.
/// Feature bits are diagnostic only: `Some(false)` includes unrecognized IDs,
/// and `None` means there was no usable response. Support does not imply enablement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HixlCapabilities {
    pub linux_kernel: Option<String>,
    pub hdk: Option<String>,
    pub cann_runtime: Option<String>,
    pub hixl: Option<String>,
    pub soc: Option<String>,
    pub auto_connect: Option<bool>,
    pub client_server_comm: Option<bool>,
    /// Selected Host Fabric allocator, absent for ordinary Host windows.
    pub allocator: Option<&'static str>,
}

/// A started HIXL runtime and its dedicated ACL owner thread.
pub struct HixlRuntime {
    capabilities: HixlCapabilities,
    info: EngineInfo,
    #[cfg(feature = "hixl")]
    sender: SyncSender<Command>,
    status: Arc<RwLock<RuntimeStatus>>,
    #[cfg(feature = "hixl")]
    owner: Mutex<Option<JoinHandle<()>>>,
}

impl HixlRuntime {
    /// Starts one fixed pool generation. Without the optional native feature,
    /// this method always returns a structured `Unsupported` error.
    pub fn start(options: RuntimeOptions) -> Result<Arc<Self>, HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = options;
            Err(HixlError::unsupported(
                HixlPhase::Start,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            validate_options(&options).map_err(|mut error| {
                error.phase = HixlPhase::Start;
                error
            })?;
            let capacity = options
                .receive_slots
                .checked_add(options.export_slots)
                .and_then(|slots| slots.checked_add(8))
                .ok_or_else(|| {
                    HixlError::new(
                        HixlPhase::Start,
                        HixlErrorKind::ResourceExhausted,
                        None,
                        "HIXL command budget overflow",
                    )
                })?;
            let generation = fresh_generation()?;
            let (sender, receiver) = mpsc::sync_channel(capacity);
            let (startup_sender, startup_receiver) = mpsc::sync_channel(1);
            let status = Arc::new(RwLock::new(RuntimeStatus {
                transport: options.transport,
                relay_hbm_budget_bytes: options.relay_hbm_budget_bytes(),
                hccs_domain_id: None,
                state: RuntimeState::Stopped,
                generation: 0,
                allocated_bytes: 0,
                quarantined_bytes: 0,
                export_slots: 0,
                receive_slots_in_use: 0,
                export_slots_in_use: 0,
            }));
            let owner_status = Arc::clone(&status);
            let owner_options = options.clone();
            let owner = thread::Builder::new()
                .name("afs-hixl-acl-owner".to_owned())
                .spawn(move || {
                    let result = RuntimeCore::new_with_generation(
                        RealNative::start,
                        owner_options,
                        generation,
                    );
                    match result {
                        Ok(mut core) => {
                            let info = core.info();
                            let capabilities = std::mem::take(&mut core.backend.capabilities);
                            update_status(&owner_status, core.status());
                            if startup_sender.send(Ok((info, capabilities))).is_err() {
                                return;
                            }
                            owner_loop(core, receiver, owner_status);
                        }
                        Err(error) => {
                            let _ = startup_sender.send(Err(error));
                        }
                    }
                })
                .map_err(|error| {
                    HixlError::new(
                        HixlPhase::Start,
                        HixlErrorKind::Internal,
                        None,
                        format!("failed to spawn HIXL ACL owner: {error}"),
                    )
                })?;
            let (info, capabilities) = match startup_receiver.recv() {
                Ok(Ok(info)) => info,
                Ok(Err(error)) => {
                    let _ = owner.join();
                    return Err(error);
                }
                Err(error) => {
                    let _ = owner.join();
                    return Err(HixlError::new(
                        HixlPhase::Start,
                        HixlErrorKind::Internal,
                        None,
                        format!("HIXL ACL owner stopped before startup: {error}"),
                    ));
                }
            };
            Ok(Arc::new(Self {
                capabilities,
                info,
                sender,
                status,
                owner: Mutex::new(Some(owner)),
            }))
        }
    }

    /// Returns the immutable startup probe without entering the SDK again.
    #[must_use]
    pub fn capabilities(&self) -> &HixlCapabilities {
        &self.capabilities
    }

    #[must_use]
    pub fn info(&self) -> EngineInfo {
        self.info.clone()
    }

    #[must_use]
    pub fn status(&self) -> RuntimeStatus {
        match self.status.read() {
            Ok(status) => status.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    pub fn connect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = (peer, deadline);
            Err(HixlError::unsupported(
                HixlPhase::Connect,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let (reply, receiver) = mpsc::sync_channel(1);
            self.send(
                Command::Connect {
                    peer: peer.to_owned(),
                    deadline,
                    reply,
                },
                HixlPhase::Connect,
            )?;
            recv_reply(receiver, HixlPhase::Connect)
        }
    }

    /// Closes one UB CTP link after earlier owner commands. Missing peers succeed.
    /// An expired deadline or failed native close quarantines the generation.
    pub fn disconnect(&self, peer: &str, deadline: Instant) -> Result<(), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = (peer, deadline);
            Err(HixlError::unsupported(
                HixlPhase::Disconnect,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let (reply, receiver) = mpsc::sync_channel(1);
            // Like slot release, closing an admitted link must survive queue pressure
            // and wait for the owner's verdict even if the deadline elapses.
            self.release_slots(
                Command::Disconnect {
                    peer: peer.to_owned(),
                    deadline,
                    reply,
                },
                receiver,
                HixlPhase::Disconnect,
            )
        }
    }

    /// Pins a batch of slots in one owner-thread command. On failure, unpublished
    /// slots are returned to the pool or fenced if native cleanup is uncertain.
    pub fn reserve_exports(
        &self,
        lengths: Vec<usize>,
        deadline: Instant,
    ) -> Result<Vec<ReservedExport>, HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = (lengths, deadline);
            Err(HixlError::unsupported(
                HixlPhase::PrepareExport,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let (reply, receiver) = mpsc::sync_channel(1);
            self.send(
                Command::ReserveExports {
                    lengths,
                    deadline,
                    reply,
                },
                HixlPhase::PrepareExport,
            )?;
            let windows = recv_reply(receiver, HixlPhase::PrepareExport)?;
            Ok(windows
                .into_iter()
                .map(|window| {
                    // finish_export validated that this native address fits a pointer.
                    let address = window.address as usize;
                    // SAFETY: the owner pinned exclusive initialized memory for each
                    // reservation and retains it through shutdown until it is released.
                    unsafe {
                        ReservedExport::from_raw(
                            window,
                            std::ptr::with_exposed_provenance_mut(address),
                        )
                    }
                })
                .collect())
        }
    }

    /// Returns a batch of slot generations to the pool in one owner command.
    /// Waits for owner queue space and for the owner's release result.
    /// A failed release stops the batch; callers must fence uncertain slots.
    ///
    /// # Safety
    /// All Rust borrows must have ended, reservations may no longer be used,
    /// and no native transfer may still access any of these slots.
    ///
    /// ```compile_fail,E0133
    /// use afs_transport::hixl::HixlRuntime;
    /// fn release_by_id(runtime: &HixlRuntime, slot_id: u64, generation: u64) {
    ///     runtime.release_exports(vec![(slot_id, generation)]).unwrap();
    /// }
    /// ```
    pub unsafe fn release_exports(&self, slots: Vec<(u64, u64)>) -> Result<(), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = slots;
            Err(HixlError::unsupported(
                HixlPhase::ReleaseExport,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let (reply, receiver) = mpsc::sync_channel(1);
            self.release_slots(
                Command::ReleaseExports { slots, reply },
                receiver,
                HixlPhase::ReleaseExport,
            )
        }
    }

    /// Reserves capacity for one native multi-window batch. The result stays
    /// empty until every byte has been copied from the completed receive slots.
    pub fn prepare_read_batch_buffer(&self, len: usize) -> Result<Vec<u8>, HixlError> {
        let limit = WINDOW_BYTES * MAX_BATCH_WINDOWS;
        if len == 0 || len > limit {
            return Err(HixlError::new(
                HixlPhase::SubmitRead,
                HixlErrorKind::InvalidArgument,
                None,
                format!("batch read buffer length must be in 1..={limit} bytes"),
            ));
        }
        let mut output = Vec::new();
        output.try_reserve_exact(len).map_err(|error| {
            HixlError::new(
                HixlPhase::SubmitRead,
                HixlErrorKind::ResourceExhausted,
                Some(HIXL_RESOURCE_EXHAUSTED),
                format!("cannot reserve HIXL batch read output buffer: {error}"),
            )
        })?;
        Ok(output)
    }

    /// Reads all windows in one native batch into an empty reserved vector.
    /// The ACL owner handles the transfer; callers copy the pinned slots in
    /// order outside the owner thread and publish only a complete buffer.
    pub fn read_batch_timed_into(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        output: Vec<u8>,
        deadline: Instant,
    ) -> Result<HixlReadOutcome, HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = (peer, windows, output, deadline);
            Err(HixlError::unsupported(
                HixlPhase::SubmitRead,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let mut pinned = self.submit_read(peer, windows, ReadTarget::Copy(output), deadline)?;
            let copy_started = Instant::now();
            let length = pinned.slots.iter().map(|slot| slot.length).sum();
            let copied = copy_pinned(&pinned.slots, &mut pinned.output, length);
            let output_copy = copy_started.elapsed();
            self.release_pinned(pinned.slot_ids());
            copied?;
            Ok(HixlReadOutcome {
                bytes: pinned.output,
                timing: HixlReadTiming {
                    output_copy: Some(output_copy),
                    ..pinned.timing
                },
            })
        }
    }

    /// Reads `(remote_address, length)` windows in order without an output
    /// copy. The last view or clone queues all receive slots for release together.
    /// Keep remote exports reserved through completion, as for copied reads.
    ///
    /// # Errors
    /// Rejects disabled slot sharing, empty or oversized batches and invalid windows.
    /// Admission, deadline and transfer errors follow `read_batch_timed_into`;
    /// an uncertain transfer requires quarantining the remote exports.
    pub fn read_pinned_batch(
        self: &Arc<Self>,
        peer: &str,
        windows: &[(u64, usize)],
        deadline: Instant,
    ) -> Result<(Vec<HixlPinnedSlot>, HixlReadTiming), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = (peer, windows, deadline);
            Err(HixlError::unsupported(
                HixlPhase::SubmitRead,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let pinned = self.submit_read(peer, windows, ReadTarget::Pinned, deadline)?;
            // Construct the queueing guard only on the caller, never in a
            // reply the owner might itself have to destroy on send failure.
            let batch = Arc::new(ReceiveBatch {
                runtime: Arc::clone(self),
                slots: pinned.slot_ids(),
            });
            let views = pinned
                .slots
                .into_iter()
                .map(|slot| HixlPinnedSlot {
                    _batch: Arc::clone(&batch),
                    slot,
                })
                .collect();
            Ok((views, pinned.timing))
        }
    }

    #[cfg(feature = "hixl")]
    fn submit_read(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        target: ReadTarget,
        deadline: Instant,
    ) -> Result<PinnedRead, HixlError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        let queued_at = Instant::now();
        self.send(
            Command::ReadBatch {
                peer: peer.to_owned(),
                windows: windows.to_vec(),
                target,
                queued_at,
                deadline,
                reply,
            },
            HixlPhase::SubmitRead,
        )?;
        recv_reply(receiver, HixlPhase::CompleteRead)
    }

    /// Writes `bytes` into `windows` on an already connected peer using one HIXL WRITE.
    /// Each window is `(remote_address, length)`, and the lengths must sum to
    /// the payload size. Keep the peer windows reserved until completion is
    /// known. An uncertain error sets `read_may_be_in_flight` and fences
    /// the local generation. The caller must quarantine the peer exports in that case.
    /// Success reports transport completion only.
    pub fn write_batch(
        &self,
        peer: &str,
        windows: &[(u64, usize)],
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            let _ = (peer, windows, bytes, deadline);
            Err(HixlError::unsupported(
                HixlPhase::WriteBatch,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let (reply, receiver) = mpsc::sync_channel(1);
            self.send(
                Command::WriteBatch {
                    peer: peer.to_owned(),
                    windows: windows.to_vec(),
                    bytes,
                    deadline,
                    reply,
                },
                HixlPhase::WriteBatch,
            )?;
            recv_reply(receiver, HixlPhase::WriteBatch)
        }
    }

    /// Keep responsibility for these slots until the owner accepts release.
    /// Completed bytes stay valid even when native release quarantines a slot.
    #[cfg(feature = "hixl")]
    fn release_pinned(&self, slots: Vec<usize>) {
        let (reply, receiver) = mpsc::sync_channel(1);
        let _ = self.release_slots(
            Command::ReleaseReceives { slots, reply },
            receiver,
            HixlPhase::CompleteRead,
        );
    }

    #[cfg(feature = "hixl")]
    fn release_slots(
        &self,
        command: Command,
        receiver: Receiver<Result<(), HixlError>>,
        phase: HixlPhase,
    ) -> Result<(), HixlError> {
        // These slots were already admitted. Wait for queue space and for
        // the result without locking status, which the owner updates first.
        let message = match self.sender.send(command) {
            Ok(()) => match receiver.recv() {
                Ok(result) => return result,
                Err(_) => "HIXL ACL owner dropped the release reply",
            },
            Err(_) => "HIXL ACL owner queue closed before slot release",
        };

        self.fence_lost_owner();
        Err(HixlError::new(
            phase,
            HixlErrorKind::EnginePoisoned,
            None,
            message,
        ))
    }

    #[cfg(feature = "hixl")]
    fn fence_lost_owner(&self) {
        // A disconnected owner cannot prove native cleanup. RealNative
        // retains the engine and entire Host pool on owner loss.
        let mut status = match self.status.write() {
            Ok(status) => status,
            Err(poisoned) => poisoned.into_inner(),
        };
        if status.state != RuntimeState::Shutdown {
            status.state = RuntimeState::Quarantined;
            status.quarantined_bytes = status.allocated_bytes;
        }
    }

    pub fn shutdown(&self) -> Result<(), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            Err(HixlError::unsupported(
                HixlPhase::Shutdown,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            if self.status().state == RuntimeState::Shutdown {
                return Ok(());
            }
            let (reply, receiver) = mpsc::sync_channel(1);
            self.send(Command::Shutdown { reply }, HixlPhase::Shutdown)?;
            let result = recv_reply(receiver, HixlPhase::Shutdown);
            if result.is_ok() {
                let owner = match self.owner.lock() {
                    Ok(mut owner) => owner.take(),
                    Err(poisoned) => poisoned.into_inner().take(),
                };
                if let Some(owner) = owner
                    && owner.join().is_err()
                {
                    return Err(HixlError::new(
                        HixlPhase::Shutdown,
                        HixlErrorKind::Internal,
                        None,
                        "HIXL ACL owner panicked during shutdown",
                    ));
                }
            }
            result
        }
    }

    /// Retains the current engine and all admitted Host-pool generations after
    /// an external control-plane outcome becomes unknown. This never claims a
    /// native drain and therefore rejects all future work and shutdown cleanup.
    pub fn quarantine(&self) -> Result<(), HixlError> {
        #[cfg(not(feature = "hixl"))]
        {
            Err(HixlError::unsupported(
                HixlPhase::Quarantine,
                "afs-transport was built without the hixl feature",
            ))
        }
        #[cfg(feature = "hixl")]
        {
            let (reply, receiver) = mpsc::sync_channel(1);
            self.send(Command::Quarantine { reply }, HixlPhase::Quarantine)?;
            recv_reply(receiver, HixlPhase::Quarantine)
        }
    }

    #[cfg(feature = "hixl")]
    fn send(&self, command: Command, phase: HixlPhase) -> Result<(), HixlError> {
        self.sender.try_send(command).map_err(|error| {
            HixlError::new(
                phase,
                match error {
                    TrySendError::Full(_) => HixlErrorKind::ResourceExhausted,
                    TrySendError::Disconnected(_) => HixlErrorKind::InvalidState,
                },
                None,
                "HIXL ACL owner queue is full or closed",
            )
        })
    }
}

#[cfg(feature = "hixl")]
fn recv_reply<T>(
    receiver: Receiver<Result<T, HixlError>>,
    phase: HixlPhase,
) -> Result<T, HixlError> {
    match receiver.recv() {
        Ok(result) => result,
        Err(error) => {
            let mut failure = HixlError::new(
                phase,
                HixlErrorKind::EnginePoisoned,
                None,
                format!("HIXL ACL owner dropped the operation reply: {error}"),
            );
            failure.read_may_be_in_flight =
                matches!(phase, HixlPhase::CompleteRead | HixlPhase::WriteBatch);
            Err(failure)
        }
    }
}

#[cfg(feature = "hixl")]
fn update_status(target: &RwLock<RuntimeStatus>, status: RuntimeStatus) {
    match target.write() {
        Ok(mut target) => *target = status,
        Err(poisoned) => *poisoned.into_inner() = status,
    }
}

#[cfg(feature = "hixl")]
fn owner_loop<B: NativeBackend>(
    mut core: RuntimeCore<B>,
    receiver: Receiver<Command>,
    status: Arc<RwLock<RuntimeStatus>>,
) {
    let mut pipeline = async_reads::ReadPipeline::new(core.options.reader_async_depth);
    while let Some(command) = pipeline.next(&mut core, &receiver, &status) {
        let should_stop = match command {
            Command::Connect {
                peer,
                deadline,
                reply,
            } => {
                let result = core.connect(&peer, deadline);
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::Disconnect {
                peer,
                deadline,
                reply,
            } => {
                let result = core.disconnect(&peer, deadline);
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::ReserveExports {
                lengths,
                deadline,
                reply,
            } => {
                let result = core.reserve_exports(&lengths, deadline);
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::ReleaseExports { slots, reply } => {
                let result = core.release_exports(&slots);
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::ReadBatch {
                peer,
                windows,
                target,
                queued_at,
                deadline,
                reply,
            } => {
                if core.options.reader_async_depth != 0 {
                    pipeline.submit(
                        &mut core,
                        async_reads::QueuedRead {
                            peer,
                            windows,
                            target,
                            queued_at,
                            deadline,
                            reply,
                        },
                    );
                    update_status(&status, core.status());
                    continue;
                }
                let owner_queue = Instant::now().saturating_duration_since(queued_at);
                let mut admitted = core.status();
                if admitted.state == RuntimeState::Running {
                    admitted.receive_slots_in_use = admitted
                        .receive_slots_in_use
                        .saturating_add(windows.len())
                        .min(core.options.receive_slots);
                    update_status(&status, admitted);
                }
                let result = core.read_batch(&peer, &windows, target, deadline, owner_queue);
                update_status(&status, core.status());
                if let Err(mpsc::SendError(Ok(pinned))) = reply.send(result) {
                    let _ = core.release_receives(&pinned.slot_ids());
                    update_status(&status, core.status());
                }
                false
            }
            Command::WriteBatch {
                peer,
                windows,
                bytes,
                deadline,
                reply,
            } => {
                let result = core.write_batch(&peer, &windows, &bytes, deadline);
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::RecycleReceives { mut slots } => {
                pipeline.collect_recycles(&receiver, &mut slots);
                if core.release_receives(&slots).is_err() && core.state == RuntimeState::Running {
                    // No caller can retry an invalid return. Fence rather than reuse it.
                    core.quarantine_generation();
                }
                update_status(&status, core.status());
                false
            }
            Command::ReleaseReceives { slots, reply } => {
                let result = core.release_receives(&slots);
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::Quarantine { reply } => {
                let result = core.quarantine();
                update_status(&status, core.status());
                let _ = reply.send(result);
                false
            }
            Command::Shutdown { reply } => {
                let result = core.shutdown();
                update_status(&status, core.status());
                let stop = result.is_ok();
                let _ = reply.send(result);
                stop
            }
        };
        if should_stop {
            break;
        }
    }
    // Last-producer drop also covers startup errors in the embedding process.
    // Core shutdown independently rejects any active or uncertain reference.
    if core.state != RuntimeState::Shutdown {
        let _ = core.shutdown();
        update_status(&status, core.status());
    }
}

#[cfg(feature = "hixl")]
mod async_ffi;
#[cfg(feature = "hixl")]
mod async_reads;
#[cfg(feature = "hixl")]
mod ffi;

#[cfg(feature = "hixl")]
struct RealNative {
    capabilities: HixlCapabilities,
    api: &'static ffi::Api,
    handle: Option<std::ptr::NonNull<std::ffi::c_void>>,
    hccs_domain_id: Option<u64>,
}

/// A native runtime the C ABI retained after an incomplete startup cleanup.
///
/// The bridge marks such a runtime poisoned and refuses to shut it down, so no
/// code path may free, disconnect or reuse it. The record keeps the pointer
/// reachable for the process lifetime instead of dropping it silently; only
/// process exit releases the device resources it holds.
#[cfg(feature = "hixl")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RetainedStart {
    /// Address of the retained native runtime. It is reported for diagnostics
    /// and never dereferenced.
    address: usize,
    /// Native status that failed the start.
    status: Option<u32>,
}

/// Failed-start runtimes of this process. They are never freed.
#[cfg(feature = "hixl")]
static RETAINED_STARTS: Mutex<Vec<RetainedStart>> = Mutex::new(Vec::new());

// Tests that intentionally retain a handle share the process-wide diagnostic list.
#[cfg(all(test, feature = "hixl"))]
static RETAINED_START_TEST: Mutex<()> = Mutex::new(());

/// Number of native runtimes retained after an incomplete startup cleanup. A
/// nonzero value means the process must exit to release their device
/// resources.
#[cfg(all(feature = "hixl", test))]
fn retained_start_count() -> usize {
    match RETAINED_STARTS.lock() {
        Ok(retained) => retained.len(),
        Err(poisoned) => poisoned.into_inner().len(),
    }
}

/// Retained failed-start generations for diagnostics.
#[cfg(all(feature = "hixl", test))]
fn retained_starts() -> Vec<RetainedStart> {
    match RETAINED_STARTS.lock() {
        Ok(retained) => retained.to_vec(),
        Err(poisoned) => poisoned.into_inner().to_vec(),
    }
}

#[cfg(feature = "hixl")]
fn retain_failed_start(handle: *mut std::ffi::c_void, status: Option<u32>) -> usize {
    let mut retained = match RETAINED_STARTS.lock() {
        Ok(retained) => retained,
        Err(poisoned) => poisoned.into_inner(),
    };
    retained.push(RetainedStart {
        address: handle as usize,
        status,
    });
    retained.len()
}

/// Error for a native start that failed. A non-null handle means the bridge
/// kept its resources; the error reports that retention and names the record
/// so the residual generation can be traced.
#[cfg(feature = "hixl")]
fn failed_start_error(
    handle: *mut std::ffi::c_void,
    status: u32,
    message: String,
) -> NativeCallError {
    if handle.is_null() {
        return NativeCallError {
            status: Some(status),
            message,
            accepted: false,
        };
    }
    let retained = retain_failed_start(handle, Some(status));
    NativeCallError {
        status: Some(status),
        message: format!(
            "{message}; startup cleanup incomplete, native runtime {retained} retained with its \
             device resources until process exit"
        ),
        accepted: true,
    }
}

/// The bridge marks the failing call in byte 0 of the ABI v1 reserved area.
/// ACL, HIXL and bridge refusals can have the same numeric status. Only a
/// known step/status pair is safe; untagged modules fail closed on errors.
#[cfg(feature = "hixl")]
fn classify_start_failure(step: u8, error: NativeCallError) -> HixlError {
    let phase = HixlPhase::Initialize;
    let label = match step {
        1 => "acl/init",
        2 | 3 => "acl/device_count",
        4 => "acl/set_device",
        5 => "acl/create_context",
        6 => "acl/set_context",
        7 => "bridge/version_check",
        8 => "bridge/soc_check",
        9 => "acl/super_pod_id",
        10 => "hixl/engine_initialize",
        11 => "bridge/window_registration",
        12 => "bridge/fabric_provider",
        _ => "bridge/unknown",
    };
    let message = format!("{label}: {}", error.message);
    let status = if matches!(step, 3 | 7 | 8) && error.status == Some(HIXL_UNSUPPORTED) {
        None // synthetic refusal, not an SDK error
    } else {
        error.status
    };
    if error.accepted {
        return HixlError::new(phase, HixlErrorKind::ShutdownIncomplete, status, message);
    }
    if error.status == Some(HIXL_UNSUPPORTED) {
        let refusal = match step {
            3 => Some(StartupFallback::NoVisibleDevice),
            7 => Some(StartupFallback::VersionUnsupported),
            8 => Some(StartupFallback::TransportUnsupported),
            10 => Some(StartupFallback::EngineUnsupported),
            _ => None,
        };
        if let Some(reason) = refusal {
            let mut failure = HixlError::unavailable(phase, reason, message);
            failure.native_status = status;
            return failure;
        }
    }
    let kind = match (step, status) {
        (10, Some(HIXL_TIMEOUT)) => HixlErrorKind::DeadlineExceeded,
        (10 | 11, Some(HIXL_RESOURCE_EXHAUSTED)) => HixlErrorKind::ResourceExhausted,
        _ => HixlErrorKind::NativeFailure,
    };
    HixlError::new(phase, kind, status, message)
}

#[cfg(feature = "hixl")]
// SAFETY: RealNative is only moved into and accessed by the dedicated owner
// thread. Native HIXL and ACL handles are never shared across Rust threads.
unsafe impl Send for RealNative {}

#[cfg(feature = "hixl")]
impl RealNative {
    fn start_with_api(
        options: &mut RuntimeOptions,
        api: &'static ffi::Api,
    ) -> Result<Self, HixlError> {
        let startup_error = |message| {
            HixlError::new(
                HixlPhase::Initialize,
                HixlErrorKind::NativeFailure,
                None,
                message,
            )
        };
        let engine_id = std::ffi::CString::new(options.engine_id.as_str()).map_err(|error| {
            startup_error(format!("engine id contains an interior NUL: {error}"))
        })?;
        if options.reader_async_depth != 0 && !api.supports_async_read() {
            return Err(startup_error(
                "reader_async_depth requires a module with async READ submission and polling"
                    .into(),
            ));
        }
        let port = options.device_listen_port.map(u32::from).unwrap_or(0);
        let mut handle = std::ptr::null_mut();
        let mut hccs_domain_id = 0;
        let mut capabilities = ffi::Capabilities::default();
        let mut error = ErrorBuffer::default();
        let mut selected = 0;
        let fixed_transport = match options.transport {
            ReadTransport::AutoDirect => None,
            ReadTransport::Roce => Some(1),
            ReadTransport::Hccs => Some(2),
            ReadTransport::HccsFabric => Some(3),
            ReadTransport::UbCtp => Some(4),
        };
        let status = if let Some(transport) = fixed_transport {
            let start = if options.reader_shared_slots {
                api.reply_receives
                    .as_ref()
                    .ok_or_else(|| {
                        startup_error(
                            "reader_shared_slots requires afs_hixl_start_reply_receives_v1".into(),
                        )
                    })?
                    .afs_hixl_start_reply_receives_v1
            } else {
                api.afs_hixl_start_v1
            };
            let (buffer_pool_count, buffer_pool_size_mib) = options.buffer_pool_dims();
            let fabric_options = (options.fabric_mem_options != FabricMemOptions::default())
                .then(|| ffi::FabricOptions::from(options.fabric_mem_options));
            // SAFETY: the validated inputs and ABI v1 outputs live for the synchronous call.
            unsafe {
                start(
                    options.device_id,
                    engine_id.as_ptr(),
                    port,
                    WINDOW_BYTES,
                    options.receive_slots,
                    options.export_slots,
                    transport,
                    buffer_pool_count,
                    buffer_pool_size_mib,
                    fabric_options
                        .as_ref()
                        .map_or(std::ptr::null(), std::ptr::from_ref),
                    match options.link_priority {
                        None => 0,
                        Some(LinkPriority::Peer2Net) => 1,
                        Some(LinkPriority::Peer2Peer) => 2,
                    },
                    &mut capabilities,
                    &mut hccs_domain_id,
                    &mut handle,
                    error.ptr(),
                    ERR_BYTES,
                )
            }
        } else {
            let auto = api.auto_direct.as_ref().ok_or_else(|| {
                startup_error("transport = auto requires afs_hixl_start_auto_direct_v1".into())
            })?;
            // SAFETY: all outputs, including the selected mode, are distinct writable
            // locals. The engine ID and error buffer outlive the synchronous ABI call.
            unsafe {
                (auto.afs_hixl_start_auto_direct_v1)(
                    options.device_id,
                    engine_id.as_ptr(),
                    port,
                    WINDOW_BYTES,
                    options.receive_slots,
                    options.export_slots,
                    u32::from(options.reader_shared_slots),
                    &mut selected,
                    &mut capabilities,
                    &mut hccs_domain_id,
                    &mut handle,
                    error.ptr(),
                    ERR_BYTES,
                )
            }
        };
        if status != HIXL_SUCCESS || handle.is_null() {
            // The native bridge intentionally retains a non-null failed-start
            // handle when cleanup is incomplete. It is recorded below and
            // never destroyed or reused, and preferred mode must not treat it
            // as a safe capability refusal.
            return Err(classify_start_failure(
                capabilities.reserved[0],
                failed_start_error(handle, status, error.message()),
            ));
        }
        if fixed_transport.is_none() {
            options.transport = match selected {
                1 => ReadTransport::Roce,
                4 => ReadTransport::UbCtp,
                _ => {
                    // A live handle with an invalid mode cannot safely be reused or
                    // treated as a clean capability refusal.
                    return Err(classify_start_failure(
                        0,
                        failed_start_error(
                            handle,
                            status,
                            format!("invalid auto transport {selected}"),
                        ),
                    ));
                }
            };
        }
        let handle = std::ptr::NonNull::new(handle)
            .ok_or_else(|| startup_error("native HIXL returned a null runtime handle".into()))?;
        Ok(Self {
            capabilities: HixlCapabilities::from(&capabilities),
            api,
            handle: Some(handle),
            hccs_domain_id: options
                .transport
                .requires_super_pod_id()
                .then_some(hccs_domain_id),
        })
    }
}

#[cfg(feature = "hixl")]
impl NativeBackend for RealNative {
    fn start(options: &mut RuntimeOptions) -> Result<Self, HixlError> {
        Self::start_with_api(options, ffi::api()?)
    }

    fn hccs_domain_id(&self) -> Option<u64> {
        self.hccs_domain_id
    }

    fn connect(&mut self, peer: &str, timeout_ms: u32) -> Result<(), NativeCallError> {
        let peer = native_peer(peer)?;
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut error = ErrorBuffer::default();
        // SAFETY: the handle, NUL-terminated peer, and writable error buffer are live;
        // the owner thread has exclusive access to the native engine.
        let status = unsafe {
            (self.api.afs_hixl_connect)(
                handle.as_ptr(),
                peer.as_ptr(),
                timeout_ms,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, false)
    }

    fn disconnect(&mut self, peer: &str, timeout_ms: u32) -> Result<(), NativeCallError> {
        let peer = native_peer(peer)?;
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut error = ErrorBuffer::default();
        // SAFETY: the ACL owner exclusively holds the engine and the peer and
        // writable error buffer remain live throughout this synchronous call.
        let status = unsafe {
            (self.api.afs_hixl_disconnect)(
                handle.as_ptr(),
                peer.as_ptr(),
                timeout_ms,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, false)
    }

    fn reserve_export(
        &mut self,
        slot_id: u64,
        generation: u64,
        length: usize,
    ) -> Result<u64, NativeCallError> {
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut output = ffi::Window::default();
        let mut error = ErrorBuffer::default();
        // SAFETY: output and error buffers remain live for the synchronous
        // call, and native retains neither pointer.
        let status = unsafe {
            (self.api.afs_hixl_reserve_export)(
                handle.as_ptr(),
                slot_id,
                generation,
                length,
                &mut output,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, false)?;
        if output.address == 0 || u64::try_from(length).ok() != Some(output.length) {
            return Err(NativeCallError {
                status: None,
                message: "native HIXL returned an invalid export window".to_owned(),
                accepted: false,
            });
        }
        Ok(output.address)
    }

    fn release_export(&mut self, slot_id: u64, generation: u64) -> Result<(), NativeCallError> {
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut error = ErrorBuffer::default();
        // SAFETY: the owner thread exclusively owns the valid native handle and
        // writable error buffer for this synchronous release call.
        let status = unsafe {
            (self.api.afs_hixl_release_export)(
                handle.as_ptr(),
                slot_id,
                generation,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, false)
    }

    fn submit_read(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        timeout_ms: u32,
    ) -> Result<u64, NativeCallError> {
        self.submit_async_read(windows, peer, timeout_ms)
    }

    fn poll_read(
        &mut self,
        id: u64,
        addresses: &mut [u64],
    ) -> Result<Option<NativeReadTiming>, NativeCallError> {
        self.poll_async_read(id, addresses)
    }

    fn read_sync_batch(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        addresses: &mut [u64],
        timeout_ms: u32,
    ) -> Result<NativeReadTiming, NativeCallError> {
        let peer = native_peer(peer)?;
        let descriptors = batch_descriptors(windows)?;
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut error = ErrorBuffer::default();
        let mut dispatch_started = 0_u32;
        let mut sdk_transfer_ns = 0_u64;
        if addresses.len() != descriptors.len() {
            return Err(NativeCallError {
                status: None,
                message: "native HIXL batch READ needs one address per window".to_owned(),
                accepted: false,
            });
        }
        // SAFETY: the owner thread owns the runtime for the entire blocking
        // call, and `addresses` holds one writable entry per descriptor.
        let status = unsafe {
            (self.api.afs_hixl_read_sync_batch)(
                handle.as_ptr(),
                peer.as_ptr(),
                descriptors.as_ptr(),
                descriptors.len(),
                addresses.as_mut_ptr(),
                timeout_ms,
                &mut dispatch_started,
                &mut sdk_transfer_ns,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, dispatch_started != 0)?;
        Ok(NativeReadTiming {
            sdk_transfer: Some(Duration::from_nanos(sdk_transfer_ns)),
        })
    }

    fn release_receives(&mut self, slot_ids: &[u64]) -> Result<(), NativeCallError> {
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut error = ErrorBuffer::default();
        // SAFETY: `slot_ids` and the error buffer remain live for the
        // synchronous call, and native retains neither pointer.
        let status = unsafe {
            (self.api.afs_hixl_release_receives)(
                handle.as_ptr(),
                slot_ids.as_ptr(),
                slot_ids.len(),
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, true)
    }

    fn write_batch(
        &mut self,
        windows: &[NativeTransferWindow],
        peer: &str,
        bytes: &[u8],
        timeout_ms: u32,
    ) -> Result<(), NativeCallError> {
        let peer = native_peer(peer)?;
        let descriptors = batch_descriptors(windows)?;
        let handle = self.handle.ok_or_else(native_not_initialized)?;
        let mut dispatch_started = 0_u32;
        let mut error = ErrorBuffer::default();
        // SAFETY: the owner thread exclusively accesses the runtime. All Rust
        // pointers are valid for the call, and native DMA uses only copied
        // bytes in native-owned slots that remain allocated on uncertainty.
        let status = unsafe {
            (self.api.afs_hixl_write_batch)(
                handle.as_ptr(),
                peer.as_ptr(),
                descriptors.as_ptr(),
                descriptors.len(),
                bytes.as_ptr(),
                bytes.len(),
                timeout_ms,
                &mut dispatch_started,
                error.ptr(),
                ERR_BYTES,
            )
        };
        error.check_status(status, dispatch_started != 0)
    }

    fn shutdown(&mut self) -> Result<(), NativeCallError> {
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };
        let mut error = ErrorBuffer::default();
        // SAFETY: the owner thread has exclusive access and shutdown consumes the
        // native engine only after the Rust state machine proves no slot is active.
        let status =
            unsafe { (self.api.afs_hixl_shutdown)(handle.as_ptr(), error.ptr(), ERR_BYTES) };
        error.check_status(status, true).inspect_err(|_| {
            self.handle = Some(handle);
        })?;
        // SAFETY: native shutdown completed successfully and no caller can issue
        // another command after this method returns.
        unsafe { (self.api.afs_hixl_destroy)(handle.as_ptr()) };
        Ok(())
    }
}

/// Copies receive slots out of pinned Host memory on any thread but the ACL
/// owner, separate from the reader validation pool.
#[cfg(feature = "hixl")]
fn copy_pool() -> Option<&'static rayon_core::ThreadPool> {
    static POOL: std::sync::OnceLock<Option<rayon_core::ThreadPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map_or(4, |parallel| parallel.get())
            .clamp(1, 8);
        rayon_core::ThreadPoolBuilder::new()
            .num_threads(workers)
            .thread_name(|index| format!("afs-hixl-copy-{index}"))
            .build()
            .ok()
    })
    .as_ref()
}

#[cfg(feature = "hixl")]
fn copy_slot(address: usize, out: &mut [std::mem::MaybeUninit<u8>]) {
    // SAFETY: the completed receive slot contains at least out.len() bytes
    // and stays pinned until every copy returns. The separate output vector
    // provides a disjoint destination for each slot.
    unsafe {
        std::ptr::copy_nonoverlapping(
            std::ptr::with_exposed_provenance::<u8>(address),
            out.as_mut_ptr().cast::<u8>(),
            out.len(),
        );
    }
}

// Match reverse reads: a full 4 MiB slot can use all eight copy workers.
#[cfg(feature = "hixl")]
fn pinned_copy_chunk(slot_count: usize, length: usize) -> Option<usize> {
    (slot_count == 1 && length >= 2 * 1024 * 1024).then_some(512 * 1024)
}

/// Fills the reserved output and publishes its length only after every slot
/// has been copied. The slots must tile the requested length in order.
#[cfg(feature = "hixl")]
fn copy_pinned(slots: &[PinnedSlot], output: &mut Vec<u8>, length: usize) -> Result<(), HixlError> {
    let untiled = || {
        HixlError::new(
            HixlPhase::CompleteRead,
            HixlErrorKind::Internal,
            None,
            "pinned receive slots do not tile the output",
        )
    };
    let tiled = slots
        .iter()
        .try_fold(0_usize, |total, slot| total.checked_add(slot.length));
    if tiled != Some(length) {
        return Err(untiled());
    }
    let mut remaining = output
        .spare_capacity_mut()
        .get_mut(..length)
        .ok_or_else(untiled)?;
    let chunk = pinned_copy_chunk(slots.len(), length);
    let parallel = slots.len() > 1 || chunk.is_some();
    if let Some(pool) = parallel.then(copy_pool).flatten() {
        pool.scope(move |scope| {
            if let Some(width) = chunk {
                let base = slots[0].address;
                for (index, out) in remaining.chunks_mut(width).enumerate() {
                    let address = base + index * width;
                    scope.spawn(move |_| copy_slot(address, out));
                }
            } else {
                for slot in slots {
                    let (out, tail) = std::mem::take(&mut remaining).split_at_mut(slot.length);
                    remaining = tail;
                    scope.spawn(move |_| copy_slot(slot.address, out));
                }
            }
        });
    } else {
        for slot in slots {
            let (out, tail) = std::mem::take(&mut remaining).split_at_mut(slot.length);
            remaining = tail;
            copy_slot(slot.address, out);
        }
    }
    // SAFETY: the spare-capacity split above assigned every byte of the
    // requested range to exactly one slot, and all copy tasks have joined.
    unsafe { output.set_len(length) };
    Ok(())
}

#[cfg(feature = "hixl")]
fn native_peer(peer: &str) -> Result<std::ffi::CString, NativeCallError> {
    std::ffi::CString::new(peer).map_err(|error| NativeCallError {
        status: None,
        message: format!("peer engine id contains an interior NUL: {error}"),
        accepted: false,
    })
}

#[cfg(feature = "hixl")]
fn native_not_initialized() -> NativeCallError {
    NativeCallError {
        status: None,
        message: "native HIXL runtime is not initialized".to_owned(),
        accepted: false,
    }
}

#[cfg(feature = "hixl")]
fn batch_descriptors(
    windows: &[NativeTransferWindow],
) -> Result<Vec<ffi::BatchWindow>, NativeCallError> {
    if windows.is_empty() || windows.len() > MAX_BATCH_WINDOWS {
        return Err(NativeCallError {
            status: None,
            message: format!("native HIXL batch window count must be 1..={MAX_BATCH_WINDOWS}"),
            accepted: false,
        });
    }
    windows
        .iter()
        .map(|window| {
            Ok(ffi::BatchWindow {
                slot_id: window.slot_id,
                remote_address: window.remote_addr,
                length: u64::try_from(window.len).map_err(|_| NativeCallError {
                    status: None,
                    message: "native HIXL batch READ length does not fit the ABI".to_owned(),
                    accepted: false,
                })?,
            })
        })
        .collect()
}

#[cfg(feature = "hixl")]
#[derive(Clone)]
struct ErrorBuffer([u8; ERR_BYTES]);

#[cfg(feature = "hixl")]
impl Default for ErrorBuffer {
    fn default() -> Self {
        Self([0; ERR_BYTES])
    }
}

#[cfg(feature = "hixl")]
impl ErrorBuffer {
    fn ptr(&mut self) -> *mut std::ffi::c_char {
        self.0.as_mut_ptr().cast()
    }

    fn check_status(&self, status: u32, accepted: bool) -> Result<(), NativeCallError> {
        if status == HIXL_SUCCESS {
            return Ok(());
        }
        Err(NativeCallError {
            status: Some(status),
            message: self.message(),
            accepted,
        })
    }

    fn message(&self) -> String {
        let bytes = self
            .0
            .iter()
            .take_while(|byte| **byte != 0)
            .copied()
            .collect::<Vec<_>>();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

#[cfg(feature = "hixl")]
impl Drop for RealNative {
    fn drop(&mut self) {
        // A dropped owner is not evidence that HIXL has drained. Intentionally
        // leak an uncertain native generation instead of Disconnect/Deregister/
        // FreeHost reuse after a timeout or failed completion.
        let _ = self.handle.take();
    }
}

#[cfg(test)]
mod tests;
