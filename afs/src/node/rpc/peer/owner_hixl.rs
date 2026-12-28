//! Client-side OwnerFs HIXL sessions and read-ahead windows.
//!
//! Only read-only remote opens are eligible. A READ that misses the open's
//! window asks Home to prepare `[offset, offset + size)` of that open handle,
//! pulls every exported slot through one native batch READ, verifies each slot
//! digest and parks the release on the request slot: the next prepare using
//! that slot carries it, or an idle flush sends it. The verified bytes become
//! the open's window: later READs inside it are local copies. Like the OPEN
//! prefetch, a window is the Home content at prepare time, reused only by the
//! same open and dropped at release or after this node writes the same file.

mod batch;
mod health;
mod probe;
mod routing;
use health::{Health, Outcome, Scope};
mod lane_sessions;
mod links;
use lane_sessions::LaneSessions;

mod read_session;
mod window_bytes;
use window_bytes::WindowBytes;
mod write;
mod write_budget;
pub(super) use read_session::{OwnerReadSession, ReadTarget, WindowRead};

use super::hixl::{
    bind_engine, connect_lane, engine_transport_parameters, lane_is_valid, remaining,
};
use crate::config::{
    DataMode, MAX_OWNERFS_HIXL_READ_GROUP_BYTES, MAX_OWNERFS_HIXL_SLOTS_PER_POOL,
    MAX_OWNERFS_HIXL_WINDOWS_PER_HOME,
};
use crate::node::data_plane::hixl::{
    Completion, HixlMetrics, Operation, ReadBody, ReadWindow, SlotChecksum, TransferRuntime,
    checked_slot_length, observe_optional, read_batch,
};
use crate::node::rpc::OwnerRpcMetrics;
use crate::node::rpc::hixl::is_unsupported;
use afs_protocol::node_data::{
    HixlLane, HixlReleaseOutcome, OwnerCloseHixlRequest, OwnerHandle, OwnerHixlSlot,
    OwnerNegotiateHixlReply, OwnerNegotiateHixlRequest, OwnerPrepareBatchHixlReply,
    OwnerPrepareReadHixlReply, OwnerPrepareReadHixlRequest, OwnerReleaseHixlReadRequest,
    RootAccess, owner_files_client::OwnerFilesClient,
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
pub(crate) const MAX_SESSION_IDLE: Duration = Duration::from_secs(20);
/// Home closes a session after 30 s without activity; a pool unused this long
/// keeps nothing Home still serves and may be evicted.
const HOME_POOL_IDLE: Duration = Duration::from_secs(60);
const PREPARE_ATTEMPTS: usize = 3;

const RELEASE_ATTEMPTS: usize = 3;
/// A parked release that no prepare of its session carries within this long
/// is sent on its own, so idle slots return to Home promptly.
const RELEASE_PARK: Duration = Duration::from_millis(10);
/// Keep background retries below the Home's 30-second idle session TTL.
const RELEASE_RETRY_BUDGET: Duration = Duration::from_secs(20);
const RELEASE_RETRY_RPC_TIMEOUT: Duration = Duration::from_secs(1);
const RELEASE_RETRY_MIN_BACKOFF: Duration = Duration::from_millis(500);
const RELEASE_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// OwnerFs HIXL transfer policy shared by every open of this process.
#[derive(Clone, Copy, Debug)]
pub struct OwnerHixlPolicy {
    pub mode: DataMode,
    pub snapshot_reads: bool,
    pub reader_shared_slots: bool,
    pub max_group_bytes: usize,
    pub max_inflight: usize,
    pub host_budget_bytes: u64,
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
enum LeaseUse<'a> {
    Read,
    /// ProbeHixl cannot piggyback an ordinary read's pending Release.
    ReadProbe,
    Write(Option<&'a OwnerHandle>),
}

/// Process-wide reader state: lane sessions by Home, engine bindings and window budget.
pub struct OwnerHixlReader {
    // Most nodes never see an indeterminate write; keep their read hot path lock-free here.
    pub(super) uncertain_files: Arc<UncertainWrites>,
    native: Arc<dyn TransferRuntime>,
    // One physical receive pool per lane, shared across Homes and opens.
    receive_permits: Vec<Arc<tokio::sync::Semaphore>>,
    // Bound a single read and reserve progress capacity even with smaller peer slots.
    max_read_slots: usize,
    retained_slots: Vec<Arc<tokio::sync::Semaphore>>,
    node_id: String,
    policy: OwnerHixlPolicy,
    timeout: Duration,
    budget: Arc<WindowBudget>,
    homes: StdMutex<HomeTable>,
    /// Homes with a background warm in flight; a second warm of one is skipped.
    warming: StdMutex<HashSet<String>>,
    probe_permits: tokio::sync::Semaphore,
    engines: StdMutex<HashMap<SocketAddr, (String, u64)>>,
    links: links::Outbound,
    next_read: AtomicU64,
    release_park: Duration,
    metrics: Option<HixlMetrics>,
    owner_metrics: Option<OwnerRpcMetrics>,
}

// Late Home writes have no completion deadline. Never evict an identity on a
// timer or on close; at capacity conservatively bypass all reusable read data.
const MAX_UNCERTAIN_FILES: usize = 4096;

#[derive(Default)]
pub(super) struct UncertainWrites(std::sync::OnceLock<StdMutex<UncertainFiles>>);

impl UncertainWrites {
    pub(super) fn contains(&self, home: &str, session: &str, identity: &[u8]) -> bool {
        self.0.get().is_some_and(|files| {
            files
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(home, session, identity)
        })
    }

    pub(super) fn blocks_write(&self, file: &super::RemoteFile) -> bool {
        self.0.get().is_some_and(|files| {
            files
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .blocks_write(
                    &file.owner_node_id,
                    &file.owner_session_id,
                    &file.identity.0,
                )
        })
    }

    pub(super) fn mark(&self, file: &super::RemoteFile) {
        self.0
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mark(
                &file.owner_node_id,
                &file.owner_session_id,
                &file.identity.0,
            );
    }
}

#[derive(Default)]
struct UncertainFiles {
    by_home: HashMap<String, HomeFences>,
    count: usize,
    bypass_cache: bool,
}

// Cache disablement is global; write conflicts are not. Keep compact keys
// scoped to an authenticated Home. Exhaustion only fences that Home, never
// unrelated nodes, and never silently forgets an unresolved append.
#[derive(Default)]
struct HomeFences {
    files: HashSet<blake3::Hash>,
    blocked_sessions: HashSet<blake3::Hash>,
    saturated: bool,
}

impl HomeFences {
    fn key(session: &str, identity: &[u8]) -> blake3::Hash {
        let mut hash = blake3::Hasher::new();
        hash.update(&(session.len() as u64).to_le_bytes());
        hash.update(session.as_bytes());
        hash.update(identity);
        hash.finalize()
    }

    fn blocks(&self, session: &str, identity: &[u8]) -> bool {
        self.saturated
            || (!self.blocked_sessions.is_empty()
                && self
                    .blocked_sessions
                    .contains(&blake3::hash(session.as_bytes())))
            || self.files.contains(&Self::key(session, identity))
    }
}

impl UncertainFiles {
    fn contains(&self, home: &str, session: &str, identity: &[u8]) -> bool {
        self.bypass_cache || self.blocks_write(home, session, identity)
    }

    fn blocks_write(&self, home: &str, session: &str, identity: &[u8]) -> bool {
        self.by_home
            .get(home)
            .is_some_and(|scope| scope.blocks(session, identity))
    }

    fn mark(&mut self, home: &str, session: &str, identity: &[u8]) {
        if self.blocks_write(home, session, identity) {
            return;
        }
        self.count = self.count.saturating_add(1);
        self.bypass_cache |= self.count > MAX_UNCERTAIN_FILES || identity.is_empty();
        let scope = self.by_home.entry(home.to_owned()).or_default();
        if scope.files.len() + scope.blocked_sessions.len() >= 2 * MAX_UNCERTAIN_FILES {
            *scope = HomeFences {
                saturated: true,
                ..Default::default()
            };
        } else if identity.is_empty() {
            scope
                .blocked_sessions
                .insert(blake3::hash(session.as_bytes()));
        } else {
            scope.files.insert(HomeFences::key(session, identity));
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
        Self::from_runtime(native, node_id, policy, timeout)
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
        // Use the configured group rather than the native ABI ceiling. All
        // Homes on a lane must be able to make progress, including peers
        // whose smaller slots require more descriptors per byte.
        let max_read_slots = if policy.reader_shared_slots {
            policy
                .max_group_bytes
                .div_ceil(native.info().window_bytes.max(1))
                .min(MAX_BATCH_WINDOWS)
        } else {
            MAX_BATCH_WINDOWS
        };
        let reserve = if policy.receive_slots >= max_read_slots * (policy.max_inflight + 1) {
            max_read_slots * policy.max_inflight
        } else {
            max_read_slots
        };
        Ok(Self {
            max_read_slots,
            retained_slots: (0..native.lane_count())
                .map(|_| {
                    Arc::new(tokio::sync::Semaphore::new(
                        policy.receive_slots.saturating_sub(reserve),
                    ))
                })
                .collect(),
            receive_permits: (0..native.lane_count())
                .map(|_| Arc::new(tokio::sync::Semaphore::new(policy.receive_slots)))
                .collect(),
            native,
            uncertain_files: Default::default(),
            node_id,
            budget: Arc::new(WindowBudget::new(policy.host_budget_bytes)),
            policy,
            timeout,
            homes: StdMutex::default(),
            warming: StdMutex::new(HashSet::new()),
            probe_permits: tokio::sync::Semaphore::new(4),
            engines: StdMutex::new(HashMap::new()),
            links: links::Outbound::default(),
            next_read: AtomicU64::new(1),
            release_park: RELEASE_PARK,
            metrics: None,
            owner_metrics: None,
        })
    }

    fn operation_deadline(&self) -> afs_error::Result<Instant> {
        Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| protocol_error("OwnerFs HIXL deadline overflow"))
    }

    #[cfg(test)]
    fn with_release_park(mut self, park: Duration) -> Self {
        self.release_park = park;
        self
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

    /// Only the factory's authenticated Meta lookup may replace a generation.
    /// Remember one registration per trusted Home, independent of pool eviction.
    pub(crate) fn observe_home(
        &self,
        home: &str,
        epoch: u64,
        session: &str,
    ) -> afs_error::Result<()> {
        let mut homes = self
            .homes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if session.is_empty()
            || epoch == 0
            || homes
                .registrations
                .get(home)
                .is_some_and(|(known, id)| epoch < *known || (epoch == *known && id != session))
        {
            return Err(afs_error::Error::coded(
                afs_error::NODE_OWNER_STALE_HANDLE,
                "stale HIXL Home registration",
            ));
        }
        homes
            .registrations
            .insert(home.to_owned(), (epoch, session.to_owned()));
        if let Some(pool) = homes.pools.get(home) {
            pool.health().activate(session);
        }
        Ok(())
    }

    /// Only an idle, unreferenced pool can be displaced under table pressure.
    /// Keep recent cooldowns and active recovery, not dormant failures forever.
    /// `None` means every pool is in use.
    fn home_pool(&self, home: &str) -> Option<Arc<HomePool>> {
        let mut homes = self
            .homes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pool) = homes.pools.get(home) {
            return Some(pool.clone());
        }
        if homes.pools.len() >= MAX_OWNER_HIXL_HOMES {
            homes
                .pools
                .retain(|_, pool| Arc::strong_count(pool) > 1 || !pool.is_idle());
        }
        if homes.pools.len() >= MAX_OWNER_HIXL_HOMES {
            return None;
        }
        let pool = Arc::new(HomePool::new(
            self.policy.sessions_per_home,
            self.native.lane_count(),
        ));
        if let Some((_, generation)) = homes.registrations.get(home) {
            pool.health().activate(generation);
        }
        homes.pools.insert(home.to_owned(), pool.clone());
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
        self.acquire_for(home, client, access, deadline, LeaseUse::Read)
            .await
    }

    async fn acquire_for(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        purpose: LeaseUse<'_>,
    ) -> afs_error::Result<Option<HomeLease>> {
        let Some(pool) = self.home_pool(home) else {
            return Ok(None);
        };
        let scope = purpose.scope();
        let start = Instant::now();
        let until = start + remaining(deadline)? / 3;
        if !pool.allow(&access.home_session_id, scope) {
            if pool.lanes.has_unresolved_dma() {
                return Err(unresolved_session());
            }
            return Ok(None);
        }
        self.acquire_inner(pool, home, client, access, until, purpose, Some(start))
            .await
    }

    async fn acquire_probe(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        purpose: LeaseUse<'_>,
    ) -> afs_error::Result<Option<HomeLease>> {
        let Some(pool) = self.home_pool(home) else {
            return Ok(None);
        };
        if !pool.health().current(&access.home_session_id) {
            return Ok(None);
        }
        self.acquire_inner(pool, home, client, access, deadline, purpose, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn acquire_inner(
        &self,
        pool: Arc<HomePool>,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        purpose: LeaseUse<'_>,
        started_at: Option<Instant>,
    ) -> afs_error::Result<Option<HomeLease>> {
        let probe_capacity = || {
            afs_error::Error::coded(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "OwnerFs HIXL probe could not obtain a Home permit before its deadline",
            )
        };
        let budget = match remaining(deadline) {
            Err(_) if started_at.is_none() => return Err(probe_capacity()),
            result => result?,
        };
        let acquire = pool.permits.clone().acquire_owned();
        let started = Instant::now();
        let acquisition = tokio::time::timeout(budget, acquire).await;
        self.observe(
            Operation::WindowPermitWait,
            started.elapsed(),
            matches!(&acquisition, Ok(Ok(_))),
        );
        let permit = match acquisition {
            Ok(permit) => permit.map_err(|_| protocol_error("OwnerFs HIXL Home pool is closed"))?,
            Err(_) if started_at.is_none() => return Err(probe_capacity()),
            Err(_) => return Ok(None), // No permit means no file task can be dispatched.
        };
        // A ready permit may win the timeout race even after the deadline.
        if started_at.is_none() && Instant::now() >= deadline {
            return Err(probe_capacity());
        }
        if let Some(metrics) = &self.metrics {
            metrics.observe_shared_read_permits_in_use(
                self.policy.sessions_per_home - pool.permits.available_permits(),
            );
        }
        self.acquire_lane(
            pool, home, client, access, deadline, permit, purpose, started_at,
        )
        .await
    }

    async fn establish(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        lane: usize,
    ) -> afs_error::Result<routing::Establishment> {
        let info = self.native.info();
        let parameters = engine_transport_parameters(&info)?;
        let lane_count = u32::try_from(self.native.lane_count())
            .map_err(|_| protocol_error("OwnerFs HIXL lane count overflow"))?;
        let mut request = afs_tracing::request_with_current_context(OwnerNegotiateHixlRequest {
            access: Some(access.clone()),
            client_engine_id: info.engine_id.clone(),
            client_engine_generation: info.generation,
            protocol_version: parameters.protocol_version,
            transport: parameters.transport as i32,
            memory_kind: parameters.memory_kind as i32,
            buffer_pool_count: parameters.buffer_pool_count,
            buffer_pool_size_mib: parameters.buffer_pool_size_mib,
            hccs_domain_id: parameters.hccs_domain_id,
            lane_count,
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
            Err(error) if is_unsupported(&error) => return Ok(routing::Establishment::Unsupported),
            Err(error) => return Err(error),
        };
        // Home registered this session when it answered; every failure from
        // here on must close it instead of leaving it to the Home TTL.
        let session = Arc::new(HomeSession {
            write_budget: write_budget::WriteTicketBudget::default(),
            lane,
            last_home_activity: StdMutex::new(started),
            reply,
            client,
            poisoned: Arc::new(AtomicBool::new(false)),
            release_fenced: AtomicBool::new(false),
            unresolved_io: AtomicBool::new(false),
            retired: AtomicBool::new(false),
        });
        // Home has already charged its quota. Cancellation while Connect is
        // pending must release the unused control grant just like a rejection.
        let mut cleanup = CloseUnpublished {
            session: Some(session.clone()),
            metrics: self.metrics.as_ref(),
        };
        let connected = self
            .admit_negotiated(
                home,
                &session.reply,
                access,
                deadline,
                lane,
                Some(&session.client),
            )
            .await?;
        if !connected {
            return Ok(routing::Establishment::ConnectFailed);
        }
        cleanup.session = None;
        Ok(routing::Establishment::Ready(session))
    }

    /// Validates the complete reply, then binds and connects the selected lane.
    async fn admit_negotiated(
        &self,
        home: &str,
        reply: &OwnerNegotiateHixlReply,
        access: &RootAccess,
        deadline: Instant,
        lane: usize,
        client: Option<&OwnerFilesClient<Channel>>,
    ) -> afs_error::Result<bool> {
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
        let connected = if self.native.info().transport == afs_transport::hixl::ReadTransport::UbCtp
        {
            let client = client.ok_or_else(|| protocol_error("missing UB CTP link control"))?;
            self.links
                .connect(self.native.clone(), client.clone(), reply, lane, deadline)
                .await
        } else {
            connect_lane(
                self.native.clone(),
                lane,
                remote.engine_id.clone(),
                deadline,
            )
            .await
        };
        self.observe(Operation::Connect, started.elapsed(), connected.is_ok());
        // Only the HIXL-specific connection step can decline the route. Invalid
        // negotiation, binding, authentication or generic control RPC errors propagate.
        match connected {
            Ok(()) => Ok(true),
            Err(error)
                if matches!(
                    error.code(),
                    afs_error::NODE_TRANSFER_UNAVAILABLE
                        | afs_error::IO_TIMEOUT
                        | afs_error::NODE_TRANSFER_UNSUPPORTED
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    fn validate_negotiation(
        &self,
        reply: &OwnerNegotiateHixlReply,
        access: &RootAccess,
    ) -> afs_error::Result<()> {
        let local = self.native.infos();
        let parameters = engine_transport_parameters(&self.native.info())?;
        if reply.session_id == 0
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
            if engine_transport_parameters(&local[index])? != parameters
                || !lane_is_valid(lane, index, &mut endpoints)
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
        let retain = budget.is_some();
        self.fetch_with_retention(request, budget, retain).await
    }

    async fn fetch_with_retention(
        self: Arc<Self>,
        request: FetchRequest,
        budget: Option<BudgetLease>,
        retain: bool,
    ) -> afs_error::Result<Fetched> {
        let started = Instant::now();
        let result = self.fetch_inner(&request, budget, retain).await;
        if let Some(metrics) = &self.owner_metrics {
            metrics.observe("client", "read_hixl_window", started.elapsed());
        }
        result
    }

    async fn fetch_inner(
        &self,
        request: &FetchRequest,
        budget: Option<BudgetLease>,
        retain: bool,
    ) -> afs_error::Result<Fetched> {
        let deadline = request.deadline;
        let Some(mut lease) = self
            .acquire(&request.home, &request.client, &request.access, deadline)
            .await?
        else {
            return Ok(Fetched::Fallback);
        };
        if request.direct && !lease.session.reply.direct_io_supported {
            return Ok(Fetched::Fallback);
        }
        let (lane_id, remote, slot_bytes, slots) = self.read_lane(&lease.session)?;
        let slots = slots.min(self.max_read_slots);
        let capacity = slot_bytes.saturating_mul(slots);
        let length = request.size.min(capacity);
        if length == 0 {
            return Err(protocol_error("OwnerFs HIXL window capacity is empty"));
        }
        let prepare = OwnerPrepareReadHixlRequest {
            session_id: lease.session.reply.session_id,
            read_id: self.next_read_id()?,
            access: Some(request.access.clone()),
            handle: Some(OwnerHandle {
                opaque: request.handle.clone(),
            }),
            offset: request.offset,
            length: length as u64,
            lane_id: u32::try_from(lane_id)
                .map_err(|_| protocol_error("OwnerFs HIXL lane overflow"))?,
            slot_bytes: slot_bytes as u64,
            prior_release: lease.prior_release(),
        };
        let attempt = ReadTicket::for_prepare(&lease.session, &prepare.read_id, &remote);
        let reply = match self
            .prepare(
                &mut lease,
                &attempt,
                &prepare,
                prepare.prior_release.as_ref(),
                deadline,
                |mut client, command| async move { client.prepare_read_hixl(command).await },
            )
            .await
        {
            Ok(reply) => reply,
            Err(error) if is_unsupported(&error) => {
                lease.session.poisoned.store(true, Ordering::Release);
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let checksum = SlotChecksum::from_reply(lease.session.reply.slot_checksum_algorithm)
            .ok_or_else(|| protocol_error("OwnerFs HIXL slot checksum is not negotiated"))?;
        if let Err(error) = validate_prepare(&prepare, &reply, &remote, slot_bytes, slots, checksum)
        {
            self.reject_prepare(&mut lease, &attempt).await;
            return Err(error);
        }
        if reply.read == 0 {
            return Ok(Fetched::Window(FetchedWindow {
                offset: request.offset,
                bytes: WindowBytes::Flat(Bytes::new()),
                eof: true,
            }));
        }
        let eof = reply.eof;
        // The receive lease protects local bytes independently of SDK registration.
        let retain = self.policy.reader_shared_slots
            && self.policy.snapshot_reads
            && retain
            && budget.is_some();
        let ticket = (&reply).into();
        let bytes = self
            .pull_slots(
                lease,
                lane_id,
                reply.engine_id,
                reply.slots,
                ticket,
                checksum,
                retain,
                deadline,
            )
            .await?;
        Ok(Fetched::Window(FetchedWindow {
            offset: request.offset,
            bytes: WindowBytes::from_read(bytes, budget),
            eof,
        }))
    }

    /// Releases or parks the Owner ticket after the shared batch pull.
    #[allow(clippy::too_many_arguments)]
    async fn pull_slots(
        &self,
        mut lease: HomeLease,
        lane_id: usize,
        engine: String,
        slots: Vec<OwnerHixlSlot>,
        ticket: ReadTicket,
        checksum: SlotChecksum,
        retain: bool,
        deadline: Instant,
    ) -> afs_error::Result<ReadBody> {
        let retention = self.retained_slots.get(lane_id).filter(|_| retain).cloned();
        let windows = slots
            .into_iter()
            .map(|slot| ReadWindow {
                address: slot.address,
                length: slot.length,
                checksum: slot.checksum,
            })
            .collect();
        match read_batch(
            &self.native,
            &self.receive_permits,
            retention,
            self.metrics.as_ref(),
            lane_id,
            engine,
            windows,
            checksum,
            deadline,
        )
        .await
        {
            Ok(bytes) => {
                lease.complete_data(Outcome::Success);
                lease.park(ticket);
                Ok(bytes)
            }
            Err(failure) => {
                lease.complete_data(routing::transfer_outcome(&failure.error));
                if !failure.reuse_session {
                    lease.session.poisoned.store(true, Ordering::Release);
                }
                let outcome = match failure.completion {
                    Completion::NotSubmitted => HixlReleaseOutcome::NotSubmitted,
                    Completion::Completed => HixlReleaseOutcome::Completed,
                    Completion::Unknown => HixlReleaseOutcome::Unknown,
                };
                self.release_detached(lease, ticket, outcome, false);
                Err(failure.error)
            }
        }
    }

    async fn prepare<Req: Clone, Reply, SendReply>(
        &self,
        lease: &mut HomeLease,
        attempt: &ReadTicket,
        request: &Req,
        prior_release: Option<&OwnerReleaseHixlReadRequest>,
        deadline: Instant,
        send: impl Fn(OwnerFilesClient<Channel>, tonic::Request<Req>) -> SendReply,
    ) -> afs_error::Result<Reply>
    where
        SendReply: std::future::Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
    {
        let started = Instant::now();
        let mut possibly_admitted = false;
        let result = prepare_with_retry(
            &lease.session.client,
            request,
            deadline,
            send,
            &mut possibly_admitted,
        )
        .await;
        if result.is_ok() {
            lease.session.record_home_activity(started);
        }
        self.observe(Operation::Prepare, started.elapsed(), result.is_ok());
        if let Err(error) = &result {
            // Retries share one admission. A deadline before the first send
            // has no transport evidence, nor does successful cleanup erase it.
            if possibly_admitted && prepare_transport_failure(error) {
                lease.complete_data(Outcome::Failure);
            }
            lease.restore_prior_release(prior_release);
            // The lease stays held until cleanup finishes. A later request must
            // not close this session or reuse it while an export may still exist.
            let recovered = possibly_admitted && self.cancel_prepare(lease, attempt).await;
            let recovered_transport_failure = recovered
                && (retries_prepare(error) || error.code() == afs_error::CLIENT_DEADLINE_EXCEEDED);
            if (possibly_admitted && !recovered)
                || (fences_session(error) && !recovered_transport_failure)
            {
                lease.session.poisoned.store(true, Ordering::Release);
            }
        }
        result
    }

    /// Fences a session that returned an invalid reply. Only the locally
    /// known attempt identity is safe to use for cleanup.
    async fn reject_prepare(&self, lease: &mut HomeLease, attempt: &ReadTicket) {
        lease.session.poisoned.store(true, Ordering::Release);
        self.cancel_prepare(lease, attempt).await;
    }

    async fn cancel_prepare(&self, lease: &mut HomeLease, attempt: &ReadTicket) -> bool {
        let request = attempt.release(HixlReleaseOutcome::NotSubmitted, false);
        let started = Instant::now();
        let result = release_slots(&lease.session, &request, self.timeout).await;
        self.observe(Operation::Release, started.elapsed(), result.is_ok());
        if result.is_err() {
            lease.guard.cleanup = Some(request);
        }
        result.is_ok()
    }

    /// Reports the outcome in the background while holding this window's lease.
    /// Other windows may proceed on a healthy lane. A failed Release keeps the
    /// original ticket attached to this slot for retry, including an Unknown
    /// report that tells Home to retain the exports.
    fn release_detached(
        &self,
        mut lease: HomeLease,
        reply: ReadTicket,
        outcome: HixlReleaseOutcome,
        content_validated: bool,
    ) {
        let request = reply.release(outcome, content_validated);
        if outcome == HixlReleaseOutcome::Unknown {
            lease.session.unresolved_io.store(true, Ordering::Release);
            lease.session.poisoned.store(true, Ordering::Release);
        }
        let timeout = self.timeout;
        let metrics = self.metrics.clone();
        let task = async move {
            let started = Instant::now();
            let result = release_slots(&lease.session, &request, timeout).await;
            observe_optional(
                metrics.as_ref(),
                Operation::Release,
                started.elapsed(),
                result.is_ok(),
            );
            if result.is_err() {
                lease.guard.cleanup = Some(request);
                lease.session.poisoned.store(true, Ordering::Release);
            }
            drop(lease);
        };
        tokio::spawn(task);
    }
}

#[derive(Clone, Copy)]
enum ReadOutcome {
    WindowHit,
    Fetch,
    PrefetchHit,
    Fallback,
    /// A continuation could not be dispatched after a non-EOF prefix.
    PartialUnavailable,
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
            Self::PartialUnavailable => "partial_unavailable",
            Self::BatchHit => "batch_hit",
            Self::BatchWait => "batch_wait",
            Self::BatchFetch => "batch_fetch",
            Self::BatchFallback => "batch_fallback",
        }
    }
}

#[derive(Default)]
struct HomeSlot {
    session: Option<Arc<HomeSession>>,
    touched: Option<Instant>,
    write_window: Option<write::WriteWindow>,
    /// Completed release of the session's last read, not yet acknowledged by Home.
    parked: Option<ReadTicket>,
    /// Keep the new attempt separate from a release carried by Prepare.
    cleanup: Option<OwnerReleaseHixlReadRequest>,
    /// A ticket starts one bounded background flush, even when a failed
    /// Prepare carries it and then parks it again.
    scheduled_release: Option<String>,
}

impl HomeSlot {
    fn has_pending_read_release(&self) -> bool {
        self.parked.is_some() || self.cleanup.is_some()
    }

    fn next_release_id(&self) -> Option<&str> {
        self.parked
            .as_ref()
            .map(|ticket| ticket.read_id.as_str())
            .or_else(|| {
                self.cleanup
                    .as_ref()
                    .map(|request| request.read_id.as_str())
            })
    }

    async fn flush_parked(
        &mut self,
        session: &HomeSession,
        timeout: Duration,
        metrics: Option<&HixlMetrics>,
    ) -> afs_error::Result<()> {
        let parked = self
            .parked
            .as_ref()
            .map(|ticket| ticket.release(HixlReleaseOutcome::Completed, true));
        let mut failed = None;
        for (carried, request) in [(true, parked), (false, self.cleanup.clone())] {
            let Some(request) = request else {
                continue;
            };
            let started = Instant::now();
            let result = release_slots(session, &request, timeout).await;
            observe_optional(
                metrics,
                Operation::Release,
                started.elapsed(),
                result.is_ok(),
            );
            match result {
                Ok(ReadReleaseAck::SessionRetired) => {
                    // The acknowledgement covers every ticket for this grant.
                    self.parked = None;
                    self.cleanup = None;
                    failed = None;
                    break;
                }
                Ok(ReadReleaseAck::Accepted) => {}
                Err(error) => {
                    failed.get_or_insert(error);
                    continue;
                }
            }
            if carried {
                self.parked = None;
            } else {
                self.cleanup = None;
            }
        }
        if let Some(error) = failed {
            return Err(error);
        }
        if self.write_window.is_none() {
            self.session = None;
        }
        Ok(())
    }
}

#[derive(Default)]
struct HomeTable {
    pools: HashMap<String, Arc<HomePool>>,
    registrations: HashMap<String, (u64, String)>,
}

/// One Home's window admission slots and per-lane control sessions.
struct HomePool {
    lanes: LaneSessions,
    permits: Arc<tokio::sync::Semaphore>,
    slots: Vec<Arc<Mutex<HomeSlot>>>,
    health: StdMutex<Health>,
    scheduled: [AtomicBool; 2],
    probe_active: AtomicBool,
}

impl HomePool {
    fn new(sessions: usize, lane_count: usize) -> Self {
        let sessions = sessions.max(1);
        Self {
            permits: Arc::new(tokio::sync::Semaphore::new(sessions)),
            lanes: LaneSessions::new(lane_count),
            slots: (0..sessions)
                .map(|_| Arc::new(Mutex::new(HomeSlot::default())))
                .collect(),
            health: StdMutex::default(),
            scheduled: Default::default(),
            probe_active: AtomicBool::new(false),
        }
    }

    fn health(&self) -> std::sync::MutexGuard<'_, Health> {
        self.health
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// No active slot, pending release, or unresolved DMA fence may be evicted.
    fn is_idle(&self) -> bool {
        if self.probe_active.load(Ordering::Acquire)
            || self
                .scheduled
                .iter()
                .any(|flag| flag.load(Ordering::Acquire))
            || self.health().pins_pool(Instant::now())
            || !self.lanes.is_idle()
        {
            return false;
        }
        self.slots.iter().all(|slot| {
            slot.try_lock().is_ok_and(|slot| {
                !slot.has_pending_read_release()
                    && slot.write_window.is_none()
                    && slot.session.as_ref().is_none_or(|session| {
                        !session.unresolved_io.load(Ordering::Acquire)
                            && !session.release_fenced.load(Ordering::Acquire)
                            && slot
                                .touched
                                .is_none_or(|touched| touched.elapsed() >= HOME_POOL_IDLE)
                    })
            })
        })
    }
}

/// Divide a lane's export slots among its admitted windows.
fn window_slots(remote_export_slots: usize, receive_slots: usize, windows: usize) -> usize {
    (remote_export_slots / windows.max(1))
        .min(receive_slots)
        .min(MAX_BATCH_WINDOWS)
}

struct HomeSession {
    write_budget: write_budget::WriteTicketBudget,
    last_home_activity: StdMutex<Instant>,
    lane: usize,
    reply: OwnerNegotiateHixlReply,
    client: OwnerFilesClient<Channel>,
    poisoned: Arc<AtomicBool>,
    /// Release or Close was not acknowledged. Rotate only after all
    /// leases and pending Releases for this lane drop their references.
    release_fenced: AtomicBool,
    /// Unknown DMA permanently fences this lane for the lifetime of this
    /// runtime. Even an acknowledged Unknown report only retains exports;
    /// a new Home authorization does not establish DMA completion.
    unresolved_io: AtomicBool,
    /// Home confirmed this grant has no published slots and is already gone.
    retired: AtomicBool,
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

/// Admission drains failed attempts before reusing a slot; one validated
/// window may stay parked for the next Prepare. The guard unlocks before the
/// permit returns.
struct HomeLease {
    session: Arc<HomeSession>,
    guard: OwnedMutexGuard<HomeSlot>,
    flush: ParkedFlush,
    attempt: Option<health::Token>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl HomeLease {
    /// The parked release, carried by this lease's next prepare.
    fn prior_release(&mut self) -> Option<OwnerReleaseHixlReadRequest> {
        self.guard
            .parked
            .take()
            .map(|ticket| ticket.release(HixlReleaseOutcome::Completed, true))
    }

    /// Parks a carried release again when its prepare got no reply: Home may
    /// or may not have applied it, and a repeat hits the release tombstone.
    fn restore_prior_release(&mut self, release: Option<&OwnerReleaseHixlReadRequest>) {
        if let Some(release) = release {
            self.guard.parked = Some(ReadTicket {
                session_id: release.session_id,
                read_id: release.read_id.clone(),
                engine_generation: release.engine_generation,
            });
        }
    }

    /// Parks a validated read's release for the session's next prepare.
    fn park(&mut self, ticket: ReadTicket) {
        self.guard.parked = Some(ticket);
    }
}

impl Drop for HomeLease {
    /// A release still parked when the lease ends is flushed unless a later
    /// lease of the slot carries it first.
    fn drop(&mut self) {
        if let Some(window) = &self.guard.write_window
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let slot = OwnedMutexGuard::mutex(&self.guard).clone();
            runtime.spawn(self.flush.clone().run_write(
                slot,
                window.token().to_owned(),
                window.expires(),
            ));
        }
        let Some(read_id) = self.guard.next_release_id() else {
            if self.guard.write_window.is_none() {
                self.guard.session = None;
            }
            return;
        };
        if self.guard.scheduled_release.as_deref() == Some(read_id) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let read_id = read_id.to_owned();
        self.guard.scheduled_release = Some(read_id.clone());
        let deadline = tokio::time::Instant::now() + RELEASE_RETRY_BUDGET;
        let slot = OwnedMutexGuard::mutex(&self.guard).clone();
        runtime.spawn(self.flush.clone().run(slot, read_id, deadline));
    }
}

/// Sends a parked release that no prepare carried within the park interval.
#[derive(Clone)]
struct ParkedFlush {
    pool: Arc<HomePool>,
    park: Duration,
    timeout: Duration,
    metrics: Option<HixlMetrics>,
}

impl ParkedFlush {
    async fn run(
        self,
        slot: Arc<Mutex<HomeSlot>>,
        read_id: String,
        deadline: tokio::time::Instant,
    ) {
        let flush = async {
            let mut delay = self.park;
            let mut backoff = RELEASE_RETRY_MIN_BACKOFF;
            let timeout = self.timeout.min(RELEASE_RETRY_RPC_TIMEOUT);
            loop {
                tokio::time::sleep(delay).await;
                delay = backoff;
                backoff = (backoff * 2).min(RELEASE_RETRY_MAX_BACKOFF);
                let Ok(_permit) = self.pool.permits.clone().acquire_owned().await else {
                    return;
                };
                // A foreground request can carry or re-park this ticket.
                // Drop the permit and check again after the backoff.
                let Ok(mut guard) = slot.clone().try_lock_owned() else {
                    continue;
                };
                if guard.scheduled_release.as_ref() != Some(&read_id)
                    || !guard.has_pending_read_release()
                {
                    return;
                }
                let Some(session) = guard.session.clone() else {
                    return;
                };
                match guard
                    .flush_parked(&session, timeout, self.metrics.as_ref())
                    .await
                {
                    Ok(()) => return,
                    Err(error) => {
                        session.release_fenced.store(true, Ordering::Release);
                        if !retries_release(&error) {
                            return;
                        }
                    }
                }
            }
        };
        // A deadline leaves the ticket parked without asserting that Home
        // released its exports. Home can still fence the unconfirmed session.
        let _ = tokio::time::timeout_at(deadline, flush).await;
        // Hand a still-parked ticket back to the foreground. Never clear a newer task's marker.
        let mut guard = slot.lock().await;
        if guard.scheduled_release.as_ref() == Some(&read_id) {
            if guard.has_pending_read_release()
                && let Some(session) = &guard.session
            {
                session.release_fenced.store(true, Ordering::Release);
            }
            guard.scheduled_release = None;
        }
    }
}

struct FetchRequest {
    direct: bool,
    home: String,
    client: OwnerFilesClient<Channel>,
    access: RootAccess,
    handle: Vec<u8>,
    offset: u64,
    size: usize,
    deadline: Instant,
}

struct FetchedWindow {
    offset: u64,
    bytes: WindowBytes,
    eof: bool,
}

enum Fetched {
    Window(FetchedWindow),
    /// Admission declined before any file Prepare or body transfer.
    Fallback,
}

fn unresolved_session() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_UNAVAILABLE,
        "OwnerFs HIXL read session is fenced",
    )
}

fn protocol_error(message: &'static str) -> afs_error::Error {
    afs_error::Error::coded(afs_error::CLIENT_PROTOCOL_VIOLATION, message)
}

fn fences_session(error: &afs_error::Error) -> bool {
    matches!(
        error.code(),
        afs_error::NODE_TRANSFER_UNAVAILABLE
            | afs_error::NODE_TRANSFER_INVALID
            | afs_error::NODE_TRANSFER_INTERNAL
            | afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE
            | afs_error::NODE_TRANSFER_CORRUPT_DATA
            | afs_error::CLIENT_REMOTE_STATUS
            | afs_error::CLIENT_PROTOCOL_VIOLATION
            | afs_error::CLIENT_PROTOCOL_INVALID_ERROR_DETAIL
            | afs_error::CLIENT_CONNECTION_UNAVAILABLE
            | afs_error::CLIENT_DEADLINE_EXCEEDED
            | afs_error::CLIENT_WORKER_FAILED
    )
}

/// Only a lost transport outcome replays the identical attempt; Home answers
/// it from the admitted record.
fn retries_prepare(error: &afs_error::Error) -> bool {
    matches!(
        error.kind(),
        afs_error::ErrorKind::Unavailable | afs_error::ErrorKind::DeadlineExceeded
    ) && error.code() != afs_error::NODE_TRANSFER_UNAVAILABLE
        && error.code() != afs_error::NODE_OWNER_GRANT_UNAVAILABLE
}

/// Retry eligibility is broader than evidence of a lost Prepare reply.
/// In particular, a typed Home refusal is not a transport failure.
fn prepare_transport_failure(error: &afs_error::Error) -> bool {
    matches!(
        error.code(),
        afs_error::CLIENT_CONNECTION_UNAVAILABLE | afs_error::CLIENT_DEADLINE_EXCEEDED
    ) || (error.code() == afs_error::CLIENT_REMOTE_STATUS && retries_prepare(error))
}

fn uncertain_prepare(error: &afs_error::Error) -> bool {
    retries_prepare(error)
        || error.code() == afs_error::CLIENT_PROTOCOL_INVALID_ERROR_DETAIL
        || (error.code() == afs_error::CLIENT_REMOTE_STATUS
            && matches!(
                error.kind(),
                afs_error::ErrorKind::Cancelled
                    | afs_error::ErrorKind::Unknown
                    | afs_error::ErrorKind::Internal
                    | afs_error::ErrorKind::DataLoss
            ))
}

async fn prepare_with_retry<Req: Clone, Reply, SendReply>(
    client: &OwnerFilesClient<Channel>,
    prepare: &Req,
    deadline: Instant,
    send: impl Fn(OwnerFilesClient<Channel>, tonic::Request<Req>) -> SendReply,
    possibly_admitted: &mut bool,
) -> afs_error::Result<Reply>
where
    SendReply: std::future::Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    let mut last = None;
    for _ in 0..PREPARE_ATTEMPTS {
        let mut command = afs_tracing::request_with_current_context(prepare.clone());
        command.set_timeout(remaining(deadline)?);
        match send(client.clone(), command).await {
            Ok(reply) => return Ok(reply.into_inner()),
            Err(status) => {
                let error = status_to_error(status);
                *possibly_admitted |= uncertain_prepare(&error);
                if !retries_prepare(&error) {
                    return Err(error);
                }
                last = Some(error);
            }
        }
    }
    Err(last.unwrap_or_else(|| protocol_error("OwnerFs HIXL prepare produced no result")))
}

fn validate_prepare(
    request: &OwnerPrepareReadHixlRequest,
    reply: &OwnerPrepareReadHixlReply,
    lane: &afs_protocol::node_data::HixlLane,
    slot_bytes: usize,
    max_slots: usize,
    checksum: SlotChecksum,
) -> afs_error::Result<()> {
    if reply.session_id != request.session_id
        || reply.read_id != request.read_id
        || reply.lane_id != request.lane_id
        || reply.read > request.length
        || reply.eof != (reply.read < request.length)
    {
        return Err(protocol_error(
            "OwnerFs HIXL prepare reply identity differs",
        ));
    }
    if reply.read == 0 {
        return if reply.slots.is_empty() {
            Ok(())
        } else {
            Err(protocol_error("OwnerFs HIXL empty read carries slots"))
        };
    }
    if reply.engine_id != lane.engine_id
        || reply.engine_generation != lane.engine_generation
        || reply.slots.is_empty()
        || reply.slots.len() > max_slots
    {
        return Err(protocol_error("OwnerFs HIXL prepare reply lane differs"));
    }
    let mut total = 0_u64;
    for slot in &reply.slots {
        checked_slot_length(
            slot.address,
            slot.slot_generation,
            slot.length,
            slot.checksum.len(),
            slot_bytes,
            checksum,
        )?;
        total = total
            .checked_add(slot.length)
            .ok_or_else(|| protocol_error("OwnerFs HIXL slot length overflow"))?;
    }
    if total != reply.read {
        return Err(protocol_error("OwnerFs HIXL slots do not cover the read"));
    }
    Ok(())
}

/// Identifies a read attempt for release, even before its Prepare replies.
struct ReadTicket {
    session_id: u64,
    read_id: String,
    engine_generation: u64,
}

impl ReadTicket {
    fn for_prepare(session: &HomeSession, read_id: &str, lane: &HixlLane) -> Self {
        Self {
            session_id: session.reply.session_id,
            read_id: read_id.to_owned(),
            engine_generation: lane.engine_generation,
        }
    }

    fn release(
        &self,
        outcome: HixlReleaseOutcome,
        content_validated: bool,
    ) -> OwnerReleaseHixlReadRequest {
        OwnerReleaseHixlReadRequest {
            session_id: self.session_id,
            read_id: self.read_id.clone(),
            engine_generation: self.engine_generation,
            outcome: outcome as i32,
            content_validated,
        }
    }
}

impl From<&OwnerPrepareReadHixlReply> for ReadTicket {
    fn from(reply: &OwnerPrepareReadHixlReply) -> Self {
        Self {
            session_id: reply.session_id,
            read_id: reply.read_id.clone(),
            engine_generation: reply.engine_generation,
        }
    }
}

impl From<&OwnerPrepareBatchHixlReply> for ReadTicket {
    fn from(reply: &OwnerPrepareBatchHixlReply) -> Self {
        Self {
            session_id: reply.session_id,
            read_id: reply.read_id.clone(),
            engine_generation: reply.engine_generation,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadReleaseAck {
    Accepted,
    SessionRetired,
}

async fn release_slots(
    session: &HomeSession,
    request: &OwnerReleaseHixlReadRequest,
    timeout: Duration,
) -> afs_error::Result<ReadReleaseAck> {
    let started = Instant::now();
    let pinned = request.outcome == HixlReleaseOutcome::Unknown as i32;
    let mut last = None;
    for _ in 0..RELEASE_ATTEMPTS {
        let mut command = afs_tracing::request_with_current_context(request.clone());
        command.set_timeout(timeout);
        let mut client = session.client.clone();
        let error = match tokio::time::timeout(timeout, client.release_hixl_read(command)).await {
            Ok(Ok(response)) => {
                let response = response.into_inner();
                if response.session_retired {
                    if pinned || !response.consumed || !response.already_released {
                        return Err(protocol_error(
                            "OwnerFs HIXL invalid session retirement reply",
                        ));
                    }
                    session.retired.store(true, Ordering::Release);
                    session.poisoned.store(true, Ordering::Release);
                    return Ok(ReadReleaseAck::SessionRetired);
                }
                if response.consumed == pinned {
                    return Err(protocol_error(
                        "OwnerFs HIXL release result differs from the reported outcome",
                    ));
                }
                session.record_home_activity(started);
                return Ok(ReadReleaseAck::Accepted);
            }
            Ok(Err(status)) => status_to_error(status),
            Err(_) => afs_error::Error::coded(
                afs_error::CLIENT_DEADLINE_EXCEEDED,
                "OwnerFs HIXL read release RPC timed out",
            ),
        };
        if !retries_release(&error) {
            return Err(error);
        }
        last = Some(error);
    }
    Err(last.unwrap_or_else(|| protocol_error("OwnerFs HIXL release produced no result")))
}

fn retries_release(error: &afs_error::Error) -> bool {
    matches!(
        error.kind(),
        afs_error::ErrorKind::Unavailable | afs_error::ErrorKind::DeadlineExceeded
    )
}

/// A successful Negotiate that has not yet been published to a lane. No
/// Prepare can use it, so a best-effort Close never races a file operation.
struct CloseUnpublished<'a> {
    session: Option<Arc<HomeSession>>,
    metrics: Option<&'a HixlMetrics>,
}

impl Drop for CloseUnpublished<'_> {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        session.poisoned.store(true, Ordering::Release);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            // During runtime teardown Home's idle expiry is the last resort.
            return;
        };
        let metrics = self.metrics.cloned();
        runtime.spawn(async move {
            // Independent of the exhausted admission deadline. Never make a
            // foreground fallback wait for cleanup or grant it extra I/O time.
            let started = Instant::now();
            let result = close_session(&session, RELEASE_RETRY_RPC_TIMEOUT).await;
            observe_optional(
                metrics.as_ref(),
                Operation::Close,
                started.elapsed(),
                result.is_ok(),
            );
        });
    }
}

async fn close_session(session: &HomeSession, timeout: Duration) -> afs_error::Result<()> {
    // A lost Close may already have changed Home state. Keep the local fence
    // until the caller receives a drained reply and replaces the grant.
    session.release_fenced.store(true, Ordering::Release);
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
