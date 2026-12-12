//! Client-side OwnerFs HIXL sessions and read-ahead windows.
//!
//! The Home fills accessor-owned slots for reads and pulls from them for writes.
//! A lease bounds concurrent work on its lane until the operation completes.

mod batch;
mod lane_sessions;
use lane_sessions::LaneSessions;

mod read_session;
mod reverse;
mod write;
mod write_budget;
pub(super) use read_session::{OwnerReadSession, WindowRead};

use super::hixl::{
    bind_engine, connect_lane, engine_transport_parameters, lane_is_valid, remaining,
};
use crate::config::{
    DataMode, MAX_OWNERFS_HIXL_READ_GROUP_BYTES, MAX_OWNERFS_HIXL_SLOTS_PER_POOL,
    MAX_OWNERFS_HIXL_WINDOWS_PER_HOME,
};
use crate::node::data_plane::hixl::{
    HixlMetrics, Operation, SlotChecksum, TransferRuntime, observe_optional,
};
use crate::node::rpc::OwnerRpcMetrics;
use crate::node::rpc::hixl::is_unsupported;
use afs_protocol::node_data::{
    HixlLane, OwnerCloseHixlRequest, OwnerHandle, OwnerHixlSlot, OwnerNegotiateHixlReply,
    OwnerNegotiateHixlRequest, RootAccess, owner_files_client::OwnerFilesClient,
};
use afs_transport::grpc::error_status::status_to_error;
use afs_transport::hixl::{HixlRuntimeGroup, MAX_BATCH_WINDOWS};
use prost::bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedMutexGuard};
use tonic::transport::Channel;

const MAX_OWNER_HIXL_HOMES: usize = 64;
const MAX_OWNER_HIXL_ENGINES: usize = MAX_OWNER_HIXL_HOMES * 16;
/// Home closes a session after 30 s without traffic; reuse stays below that.
const MAX_SESSION_IDLE: Duration = Duration::from_secs(20);
/// Cache an explicit lack of support for this Home generation.
const UNSUPPORTED_RETRY: Duration = Duration::from_secs(60);
/// Home closes a session after 30 s without activity; a pool unused this long
/// keeps nothing Home still serves and may be evicted.
const HOME_POOL_IDLE: Duration = Duration::from_secs(60);
/// OwnerFs HIXL transfer policy shared by every open of this process.
#[derive(Clone, Copy, Debug)]
pub struct OwnerHixlPolicy {
    pub mode: DataMode,
    pub snapshot_reads: bool,
    pub buffered_writes: bool,
    pub max_group_bytes: usize,
    pub max_inflight: usize,
    pub host_budget_bytes: u64,
    pub min_file_bytes: u64,
    /// Auto compares this threshold with the current write, not the file size.
    pub min_write_bytes: usize,
    /// Local receive slots of each lane: one native batch READ needs one per slot.
    pub receive_slots: usize,
    /// Maximum number of concurrent read and write windows for one Home.
    pub sessions_per_home: usize,
    /// Reader reuse limit. Home closes its own inactive sessions separately.
    pub session_idle: Duration,
    /// Read-only opens above the OPEN prefetch limit and at most this long are
    /// served from directory batches; 0 disables batches.
    pub batch_max_file_bytes: u64,
}

/// Writable Open checks the write capability before a file handle exists.
#[derive(Clone, Copy)]
enum LeaseUse {
    Probe,
    Reverse,
}

/// Process-wide reader state: lane sessions by Home, engine bindings and window budget.
pub struct OwnerHixlReader {
    // Most nodes never see an indeterminate write; keep their read hot path lock-free here.
    uncertain_files: std::sync::OnceLock<StdMutex<UncertainFiles>>,
    native: Arc<dyn TransferRuntime>,
    reverse_exports: Option<Arc<dyn crate::node::data_plane::hixl::ExportProvider>>,
    reverse_reads: bool,
    reverse_writes: bool,
    snapshot_profile: bool,
    node_id: String,
    policy: OwnerHixlPolicy,
    timeout: Duration,
    budget: Arc<WindowBudget>,
    homes: StdMutex<HashMap<String, Arc<HomePool>>>,
    /// Homes with a background warm in flight; a second warm of one is skipped.
    warming: StdMutex<HashSet<String>>,
    engines: StdMutex<HashMap<SocketAddr, (String, u64)>>,
    next_read: AtomicU64,
    metrics: Option<HixlMetrics>,
    owner_metrics: Option<OwnerRpcMetrics>,
}

// Late Home writes have no completion deadline. Never evict an identity on a
// timer or on close; at capacity conservatively bypass all reusable read data.
const MAX_UNCERTAIN_FILES: usize = 4096;

#[derive(Default)]
struct UncertainFiles {
    by_home: HashMap<String, HashSet<Vec<u8>>>,
    count: usize,
    all: bool,
}

impl UncertainFiles {
    fn mark(&mut self, home: &str, identity: &[u8]) {
        if self.all {
            return;
        }
        if self
            .by_home
            .get(home)
            .is_some_and(|ids| ids.contains(identity))
        {
            return;
        }
        if self.count == MAX_UNCERTAIN_FILES || identity.is_empty() {
            self.by_home.clear();
            self.all = true;
        } else {
            self.by_home
                .entry(home.to_owned())
                .or_default()
                .insert(identity.to_vec());
            self.count += 1;
        }
    }
}

impl OwnerHixlReader {
    /// Construction fails for a non-HIXL mode, an invalid deadline or an empty runtime.
    pub fn new(
        native: Arc<HixlRuntimeGroup>,
        node_id: String,
        policy: OwnerHixlPolicy,
        timeout: Duration,
    ) -> afs_error::Result<Self> {
        let exports = crate::node::data_plane::hixl::runtime_export_provider(native.clone());
        let mut reader = Self::from_runtime(native, node_id, policy, timeout)?;
        reader.reverse_exports = Some(exports);
        Ok(reader)
    }

    pub(super) fn from_runtime(
        native: Arc<dyn TransferRuntime>,
        node_id: String,
        policy: OwnerHixlPolicy,
        timeout: Duration,
    ) -> afs_error::Result<Self> {
        if !matches!(policy.mode, DataMode::Auto | DataMode::Hixl)
            || timeout.is_zero()
            || timeout > Duration::from_secs(300)
            || native.lane_count() > policy.sessions_per_home
            || native.lane_count() == 0
            || !(1..=MAX_OWNERFS_HIXL_READ_GROUP_BYTES).contains(&policy.max_group_bytes)
            || !(1..=MAX_OWNERFS_HIXL_SLOTS_PER_POOL).contains(&policy.receive_slots)
            || !(1..=2).contains(&policy.max_inflight)
            || !(1..=MAX_OWNERFS_HIXL_WINDOWS_PER_HOME).contains(&policy.sessions_per_home)
            || !(Duration::from_millis(1)..=MAX_SESSION_IDLE).contains(&policy.session_idle)
        {
            return Err(afs_error::Error::coded(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL mode, deadline, policy or runtime is invalid",
            ));
        }
        Ok(Self {
            native,
            reverse_exports: None,
            reverse_reads: false,
            reverse_writes: false,
            snapshot_profile: false,
            uncertain_files: Default::default(),
            node_id,
            budget: Arc::new(WindowBudget::new(policy.host_budget_bytes)),
            policy,
            timeout,
            homes: StdMutex::new(HashMap::new()),
            warming: StdMutex::new(HashSet::new()),
            engines: StdMutex::new(HashMap::new()),
            next_read: AtomicU64::new(1),
            metrics: None,
            owner_metrics: None,
        })
    }

    pub(crate) fn with_snapshot_profile(mut self, enabled: bool) -> Self {
        self.snapshot_profile = enabled && self.native.info().transport.is_fabric_mem();
        self
    }

    pub(crate) fn with_reverse_policy(mut self, reads: bool, writes: bool) -> Self {
        self.reverse_reads = reads;
        self.reverse_writes = writes;
        self
    }

    fn operation_deadline(&self) -> afs_error::Result<Instant> {
        Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| protocol_error("OwnerFs HIXL deadline overflow"))
    }

    pub fn with_metrics(mut self, metrics: HixlMetrics) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn with_owner_metrics(mut self, metrics: OwnerRpcMetrics) -> Self {
        self.owner_metrics = Some(metrics);
        self
    }

    fn observe(&self, phase: Operation, elapsed: Duration, success: bool) {
        observe_optional(self.metrics.as_ref(), phase, elapsed, success);
    }

    fn count(&self, outcome: ReadOutcome) {
        if let Some(metrics) = &self.metrics {
            metrics.observe_ownerfs_read(outcome.label());
        }
    }

    fn slot_bytes(&self) -> usize {
        self.native.info().window_bytes
    }

    fn next_read_id(&self) -> afs_error::Result<String> {
        let sequence = self
            .next_read
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| {
                afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                    "OwnerFs HIXL read identity space exhausted",
                )
            })?;
        Ok(format!(
            "{}-{}-{sequence}",
            self.node_id,
            self.native.info().generation
        ))
    }

    /// The Home's session pool. A full table first evicts idle pools:
    /// unsupported Homes and Homes not read from for `HOME_POOL_IDLE`.
    /// `None` means every pool is in use.
    fn home_pool(&self, home: &str) -> Option<Arc<HomePool>> {
        let mut homes = self
            .homes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pool) = homes.get(home) {
            return Some(pool.clone());
        }
        if homes.len() >= MAX_OWNER_HIXL_HOMES {
            homes.retain(|_, pool| Arc::strong_count(pool) > 1 || !pool.is_idle());
        }
        if homes.len() >= MAX_OWNER_HIXL_HOMES {
            return None;
        }
        let pool = Arc::new(HomePool::new(
            self.policy.sessions_per_home,
            self.native.lane_count(),
        ));
        homes.insert(home.to_owned(), pool.clone());
        Some(pool)
    }

    /// Prepares the shared lane sessions in the background.
    /// A native connection outlives its session: a later renegotiation only
    /// exchanges identities.
    /// Failures are logged and left to the read path, which retries on demand.
    fn warm(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
        home: String,
        client: OwnerFilesClient<Channel>,
        access: RootAccess,
    ) {
        if !self
            .warming
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(home.clone())
        {
            return;
        }
        let reader = self.clone();
        handle.spawn(async move {
            let warmed = match Instant::now().checked_add(reader.timeout) {
                Some(deadline) => reader.warm_lanes(&home, &client, &access, deadline).await,
                None => Err(protocol_error("OwnerFs HIXL deadline overflow")),
            };
            reader
                .warming
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&home);
            match warmed {
                Ok(true) => afs_logging::info!("ownerfs.hixl_prewarm_connected";
                    "home" => home.as_str(),
                ),
                Ok(false) => afs_logging::info!("ownerfs.hixl_prewarm_unavailable";
                    "home" => home.as_str(),
                ),
                Err(error) => afs_logging::warn!("ownerfs.hixl_prewarm_failed";
                    "home" => home.as_str(),
                    "code" => error.code().to_string(),
                    "error" => error.to_string(),
                ),
            }
        });
    }

    /// Leases one of the Home's control sessions, negotiating it when absent,
    /// stale or about to expire on Home. `None` means Home lacks the
    /// capability. A permit bounds windows in flight per Home. The slot guard
    /// protects this window's tickets; other slots can share its lane session.
    async fn acquire(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
    ) -> afs_error::Result<Option<HomeLease>> {
        self.acquire_for(home, client, access, deadline, LeaseUse::Probe)
            .await
    }

    async fn acquire_for(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        purpose: LeaseUse,
    ) -> afs_error::Result<Option<HomeLease>> {
        let pool = self.home_pool(home).ok_or_else(|| {
            afs_error::Error::coded(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "OwnerFs HIXL Home session table is full",
            )
        })?;
        if pool.unsupported(&access.home_session_id) {
            return Ok(None);
        }
        let admission = || {
            afs_error::Error::coded(
                afs_error::CLIENT_DEADLINE_EXCEEDED,
                "OwnerFs HIXL Home admission exceeded the read deadline",
            )
        };
        let budget = remaining(deadline)?;
        let acquire = pool.permits.clone().acquire_owned();
        let started = Instant::now();
        let acquisition = tokio::time::timeout(budget, acquire).await;
        self.observe(
            Operation::WindowPermitWait,
            started.elapsed(),
            matches!(&acquisition, Ok(Ok(_))),
        );
        let permit = acquisition
            .map_err(|_| admission())?
            .map_err(|_| protocol_error("OwnerFs HIXL Home pool is closed"))?;
        if let Some(metrics) = &self.metrics {
            metrics.observe_shared_read_permits_in_use(
                self.policy.sessions_per_home - pool.permits.available_permits(),
            );
        }
        self.acquire_lane(pool, home, client, access, deadline, permit, purpose)
            .await
    }

    async fn establish(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        lane: usize,
    ) -> afs_error::Result<Option<HomeSession>> {
        if !self.reverse_reads {
            return Ok(None);
        }
        let info = self
            .native
            .infos()
            .into_iter()
            .nth(lane)
            .ok_or_else(|| protocol_error("Home-initiated HIXL lane is absent"))?;
        let parameters = engine_transport_parameters(&info)?;
        let lane_count = u32::try_from(self.native.lane_count())
            .map_err(|_| protocol_error("OwnerFs HIXL lane count overflow"))?;
        let mut request = afs_tracing::request_with_current_context(OwnerNegotiateHixlRequest {
            access: Some(access.clone()),
            client_engine_id: info.engine_id.clone(),
            reverse_reads: self.reverse_reads,
            reverse_writes: self.reverse_writes,
            snapshot_profile: self.offers_snapshot_profile(&info),
            client_engine_generation: info.generation,
            protocol_version: parameters.protocol_version,
            transport: parameters.transport as i32,
            memory_kind: parameters.memory_kind as i32,
            buffer_pool_count: parameters.buffer_pool_count,
            buffer_pool_size_mib: parameters.buffer_pool_size_mib,
            hccs_domain_id: parameters.hccs_domain_id,
            lane_count,
            lane_id: u32::try_from(lane)
                .map_err(|_| protocol_error("OwnerFs HIXL lane ID overflow"))?,
            slot_checksum_algorithms: SlotChecksum::OFFER
                .iter()
                .map(|algorithm| algorithm.wire() as i32)
                .collect(),
        });
        request.set_timeout(remaining(deadline)?);
        let mut client = client.clone();
        let started = Instant::now();
        let response = client
            .negotiate_hixl(request)
            .await
            .map_err(status_to_error);
        self.observe(Operation::Negotiate, started.elapsed(), response.is_ok());
        let reply = match response {
            Ok(reply) => reply.into_inner(),
            Err(error) if is_unsupported(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        // Home registered this session when it answered; every failure from
        // here on must close it instead of leaving it to the Home TTL.
        let session = HomeSession {
            local_generation: info.generation,
            write_budget: write_budget::WriteTicketBudget::default(),
            lane,
            last_home_activity: StdMutex::new(started),
            reply,
            client,
            poisoned: Arc::new(AtomicBool::new(false)),
            unresolved_io: AtomicBool::new(false),
        };
        if let Err(error) = self
            .admit_negotiated(home, &session.reply, access, deadline, lane)
            .await
        {
            session.poisoned.store(true, Ordering::Release);
            let _ = close_session(&session, self.timeout).await;
            return Err(error);
        }
        Ok(Some(session))
    }

    /// Validates the complete reply, then binds and connects the selected lane.
    async fn admit_negotiated(
        &self,
        home: &str,
        reply: &OwnerNegotiateHixlReply,
        access: &RootAccess,
        deadline: Instant,
        lane: usize,
    ) -> afs_error::Result<()> {
        self.validate_negotiation(reply, access)?;
        let remote = reply
            .lanes
            .get(lane)
            .ok_or_else(|| protocol_error("OwnerFs HIXL lane is not negotiated"))?;
        bind_engine(
            &mut self
                .engines
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            &remote.engine_id,
            (home.to_owned(), remote.engine_generation),
            MAX_OWNER_HIXL_ENGINES,
        )?;
        let started = Instant::now();
        let connected = connect_lane(
            self.native.clone(),
            lane,
            remote.engine_id.clone(),
            deadline,
        )
        .await;
        self.observe(Operation::Connect, started.elapsed(), connected.is_ok());
        connected
    }

    fn offers_snapshot_profile(&self, info: &afs_transport::hixl::EngineInfo) -> bool {
        self.snapshot_profile
            && self.reverse_reads
            && self.policy.snapshot_reads
            && info.transport.is_fabric_mem()
    }

    fn validate_negotiation(
        &self,
        reply: &OwnerNegotiateHixlReply,
        access: &RootAccess,
    ) -> afs_error::Result<()> {
        let local = self.native.infos();
        let parameters = engine_transport_parameters(&self.native.info())?;
        if reply.reverse_reads != self.reverse_reads
            || (reply.reverse_writes && !self.reverse_writes)
            || (reply.snapshot_profile
                && (!self.offers_snapshot_profile(&self.native.info())
                    || SlotChecksum::from_reply(reply.slot_checksum_algorithm)
                        != Some(SlotChecksum::Crc32c)))
            || reply.session_id == 0
            || !parameters.matches_wire(
                reply.protocol_version,
                reply.transport,
                reply.memory_kind,
                reply.buffer_pool_count,
                reply.buffer_pool_size_mib,
                reply.hccs_domain_id,
            )
            || SlotChecksum::from_reply(reply.slot_checksum_algorithm).is_none()
            || reply.home_session_id != access.home_session_id
            || local.is_empty()
            || reply.lanes.len() != local.len()
        {
            return Err(protocol_error(
                "OwnerFs HIXL negotiation identity or capability is invalid",
            ));
        }
        let mut endpoints = HashSet::new();
        for (index, lane) in reply.lanes.iter().enumerate() {
            let windows = self.windows_per_lane(index, reply.lanes.len());
            if !lane_is_valid(lane, index, &mut endpoints)
                || u64::from(lane.export_slots) < windows as u64
            {
                return Err(protocol_error(
                    "OwnerFs HIXL lane identity or capacity is invalid",
                ));
            }
        }
        Ok(())
    }

    fn windows_per_lane(&self, index: usize, lanes: usize) -> usize {
        // Slots are assigned round robin by index. Avoid underflow even if
        // runtime lane information changes after policy validation.
        self.policy.sessions_per_home / lanes
            + usize::from(index < self.policy.sessions_per_home % lanes)
    }

    fn read_lane(
        &self,
        session: &HomeSession,
    ) -> afs_error::Result<(usize, HixlLane, usize, usize)> {
        let lane_id = session.lane;
        let remote = session
            .reply
            .lanes
            .get(lane_id)
            .cloned()
            .ok_or_else(|| protocol_error("OwnerFs HIXL lane is not negotiated"))?;
        let slot_bytes = usize::try_from(remote.window_bytes)
            .map_err(|_| protocol_error("OwnerFs HIXL remote window overflow"))?
            .min(self.slot_bytes());
        let slots = window_slots(
            usize::try_from(remote.export_slots).unwrap_or(0),
            self.policy.receive_slots,
            self.windows_per_lane(lane_id, session.reply.lanes.len()),
        );
        Ok((lane_id, remote, slot_bytes, slots))
    }

    /// Fetches one verified window. Runs as an owned task: the caller may stop
    /// waiting, but the task keeps the budget and completes Release or fencing.
    async fn fetch(
        self: Arc<Self>,
        request: FetchRequest,
        budget: Option<BudgetLease>,
    ) -> afs_error::Result<Fetched> {
        let started = Instant::now();
        let result = self.fetch_inner(&request, budget).await;
        if let Some(metrics) = &self.owner_metrics {
            metrics.observe("client", "read_hixl_window", started.elapsed());
        }
        result
    }

    async fn fetch_inner(
        &self,
        request: &FetchRequest,
        budget: Option<BudgetLease>,
    ) -> afs_error::Result<Fetched> {
        let deadline = request.deadline;
        let Some(lease) = self
            .acquire_for(
                &request.home,
                &request.client,
                &request.access,
                deadline,
                LeaseUse::Reverse,
            )
            .await?
        else {
            return Ok(Fetched::Fallback);
        };
        let (_, _, slot_bytes, slots) = self.read_lane(&lease.session)?;
        let length = request.size.min(slot_bytes.saturating_mul(slots));
        if length == 0 {
            return Err(protocol_error("OwnerFs HIXL window capacity is empty"));
        }
        self.fetch_reverse(request, length, budget, lease).await
    }
}

#[derive(Clone, Copy)]
enum ReadOutcome {
    WindowHit,
    Fetch,
    PrefetchHit,
    Fallback,
    /// A READ served from the open's directory-batch slice.
    BatchHit,
    /// A READ waited for a directory batch in flight.
    BatchWait,
    /// A READ started a directory batch.
    BatchFetch,
    /// A batch-eligible READ took its single-file path.
    BatchFallback,
}

impl ReadOutcome {
    fn label(self) -> &'static str {
        match self {
            Self::WindowHit => "window_hit",
            Self::Fetch => "fetch",
            Self::PrefetchHit => "prefetch_hit",
            Self::Fallback => "fallback",
            Self::BatchHit => "batch_hit",
            Self::BatchWait => "batch_wait",
            Self::BatchFetch => "batch_fetch",
            Self::BatchFallback => "batch_fallback",
        }
    }
}

/// One Home's window admission slots and per-lane control sessions.
struct HomePool {
    lanes: LaneSessions,
    permits: Arc<tokio::sync::Semaphore>,
    slots: Vec<Arc<Mutex<()>>>,
    unsupported_until: StdMutex<Option<(String, Instant)>>,
}

impl HomePool {
    fn new(sessions: usize, lane_count: usize) -> Self {
        let sessions = sessions.max(1);
        Self {
            permits: Arc::new(tokio::sync::Semaphore::new(sessions)),
            lanes: LaneSessions::new(lane_count),
            slots: (0..sessions).map(|_| Arc::new(Mutex::new(()))).collect(),
            unsupported_until: StdMutex::new(None),
        }
    }

    fn unsupported(&self, generation: &str) -> bool {
        self.unsupported_until
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(|(session, until)| session == generation && Instant::now() < *until)
    }

    fn remember_unsupported(&self, generation: &str) {
        self.set_unsupported(
            Instant::now()
                .checked_add(UNSUPPORTED_RETRY)
                .map(|until| (generation.to_owned(), until)),
        );
    }

    fn set_unsupported(&self, until: Option<(String, Instant)>) {
        *self
            .unsupported_until
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = until;
    }

    /// No active slot, pending release, or unresolved DMA fence may be evicted.
    fn is_idle(&self) -> bool {
        if !self.lanes.is_idle() {
            return false;
        }
        self.slots.iter().all(|slot| slot.try_lock().is_ok())
    }
}

/// Divide a lane's export slots among its admitted windows.
fn window_slots(remote_export_slots: usize, receive_slots: usize, windows: usize) -> usize {
    (remote_export_slots / windows.max(1))
        .min(receive_slots)
        .min(MAX_BATCH_WINDOWS)
}

struct HomeSession {
    local_generation: u64,
    write_budget: write_budget::WriteTicketBudget,
    last_home_activity: StdMutex<Instant>,
    lane: usize,
    reply: OwnerNegotiateHixlReply,
    client: OwnerFilesClient<Channel>,
    poisoned: Arc<AtomicBool>,
    /// Unknown DMA permanently fences this lane for the lifetime of this
    /// runtime. Even an acknowledged Unknown report only retains exports;
    /// a new Home authorization does not establish DMA completion.
    unresolved_io: AtomicBool,
}

impl HomeSession {
    fn home_idle(&self) -> Duration {
        self.last_home_activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .elapsed()
    }

    // Use the start of an acknowledged RPC as a lower bound on when Home saw it.
    // Replies on a shared wire can arrive out of order.
    fn record_home_activity(&self, started: Instant) {
        let mut last = self
            .last_home_activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *last = (*last).max(started);
    }
}

/// The guard and semaphore permit live through completion or quarantine.
struct HomeLease {
    reverse_credit: Option<write_budget::WriteTicketReservation>,
    session: Arc<HomeSession>,
    _guard: OwnedMutexGuard<()>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FetchPurpose {
    Demand,
    ProfileSnapshot,
    Snapshot,
    Prefetch,
}

struct FetchRequest {
    purpose: FetchPurpose,
    home: String,
    client: OwnerFilesClient<Channel>,
    access: RootAccess,
    handle: Vec<u8>,
    offset: u64,
    size: usize,
    deadline: Instant,
}

#[derive(Clone, Copy)]
struct SnapshotCapacity {
    slot: usize,
    limit: usize,
}

struct FetchedWindow {
    offset: u64,
    bytes: Bytes,
    eof: bool,
    profile: Option<SnapshotCapacity>,
}

enum Fetched {
    Window(FetchedWindow),
    /// Home lacks the capability; Auto may try the next backend.
    Fallback,
}

fn unresolved_session() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_UNAVAILABLE,
        "OwnerFs HIXL read session is fenced",
    )
}

fn unsupported_read() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_UNSUPPORTED,
        "OwnerFs HIXL read is unsupported by Home",
    )
}

fn protocol_error(message: &'static str) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_PROTOCOL_VIOLATION, message)
}

async fn close_session(session: &HomeSession, timeout: Duration) -> afs_error::Result<()> {
    // A lost Close may already have changed Home state. Keep the local fence
    // until the caller receives a drained reply and replaces the grant.
    session.poisoned.store(true, Ordering::Release);
    let mut request = afs_tracing::request_with_current_context(OwnerCloseHixlRequest {
        session_id: session.reply.session_id,
        home_session_id: session.reply.home_session_id.clone(),
    });
    request.set_timeout(timeout);
    let mut client = session.client.clone();
    let reply = tokio::time::timeout(timeout, client.close_hixl(request))
        .await
        .map_err(|_| {
            afs_error::Error::coded(
                afs_error::CLIENT_DEADLINE_EXCEEDED,
                "OwnerFs HIXL Close RPC timed out",
            )
        })?
        .map_err(status_to_error)?
        .into_inner();
    if !reply.drained {
        return Err(afs_error::Error::coded(
            afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE,
            "OwnerFs HIXL Home session remains unresolved",
        ));
    }
    Ok(())
}

/// Shared byte budget for cached and prefetching windows.
struct WindowBudget {
    limit: u64,
    used: AtomicU64,
}

impl WindowBudget {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            used: AtomicU64::new(0),
        }
    }

    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<BudgetLease> {
        let bytes = u64::try_from(bytes).ok()?;
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .ok()?;
        Some(BudgetLease {
            budget: self.clone(),
            bytes,
        })
    }
}

struct BudgetLease {
    budget: Arc<WindowBudget>,
    bytes: u64,
}

impl BudgetLease {
    /// Charges the backing allocation until its final shared slice drops.
    fn into_bytes(mut self, bytes: Vec<u8>) -> Bytes {
        let charge = u64::try_from(bytes.capacity())
            .unwrap_or(u64::MAX)
            .min(self.bytes);
        self.budget
            .used
            .fetch_sub(self.bytes - charge, Ordering::AcqRel);
        self.bytes = charge;
        Bytes::from_owner(BudgetedBytes {
            bytes,
            _lease: self,
        })
    }
}

impl Drop for BudgetLease {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

struct BudgetedBytes {
    bytes: Vec<u8>,
    _lease: BudgetLease,
}

impl AsRef<[u8]> for BudgetedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
