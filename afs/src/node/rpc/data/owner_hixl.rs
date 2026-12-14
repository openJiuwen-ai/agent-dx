//! Home-initiated OwnerFs HIXL operations and authenticated sessions.

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use afs_protocol::node_data::{
    OwnerCloseHixlReply, OwnerCloseHixlRequest, OwnerNegotiateHixlReply, OwnerNegotiateHixlRequest,
};
use afs_transport::grpc::error_status::{coded_status, error_to_status};
use afs_transport::hixl::{EngineInfo, HixlRuntimeGroup};
use tonic::{Response, Status};

use super::hixl::{negotiated_lanes, next_session_id, runtime_status, validate_client_engine};
use super::{presented_access, remote_file_for_handle, time_ns};
use crate::node::data_plane::hixl::{
    ExportProvider, HixlMetrics, Operation, PendingExport, SlotChecksum, runtime_export_provider,
};
use crate::node::rpc::OwnerRpcMetrics;
use crate::node::vfs::ownerfs::files::RemoteFile;
use crate::node::vfs::ownerfs::root::{PresentedRootAccess, RootId};
use crate::node::vfs::ownerfs::{
    OwnerFsPeerExecutor, PeerBatchDirectory, PeerBatchDirectoryVersion, PeerBatchFile,
};

mod batch_push;
mod reverse;
pub(super) use reverse::validate_reverse_endpoint;
#[cfg(test)]
mod reverse_tests;

const MAX_OWNER_HIXL_SESSIONS: usize = 64;
const MAX_SESSIONS_PER_PEER: usize = crate::config::MAX_OWNERFS_HIXL_SESSIONS_PER_HOME;
const OWNER_HIXL_SESSION_TTL: Duration = Duration::from_secs(30);
const OWNER_HIXL_EXPORT_DEADLINE: Duration = Duration::from_secs(5);
/// Bounds the Home source pool that reads the slots of a window concurrently.
const MAX_OWNER_SOURCE_THREADS: usize = 8;
/// Files one directory batch packs at most; bounds the reply size.
const MAX_OWNER_HIXL_BATCH_FILES: usize = 1024;
/// Maximum entries in a complete HIXL directory snapshot.
pub(crate) const MAX_OWNER_HIXL_BATCH_SCAN: usize = 4096;
/// Longest parent path or anchor name a directory batch accepts (Linux PATH_MAX).
const MAX_OWNER_HIXL_BATCH_PATH_BYTES: usize = 4096;
/// Snapshots retained by one service (shared by its clones).
const MAX_OWNER_HIXL_BATCH_SNAPSHOTS: usize = 8;
/// Sum of name vector and per-name allocations allowed during collection.
const MAX_OWNER_HIXL_BATCH_SNAPSHOT_BYTES: usize = 1024 * 1024;

/// The file boundary for Home-initiated HIXL operations. Production delegates to the
/// OwnerFs peer executor so each transfer uses the regular file-operation authority.
pub(crate) trait OwnerWindowSource: Send + Sync {
    fn authorize_transport(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
    ) -> afs_error::Result<()>;
    fn authorize_write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> afs_error::Result<()>;
    fn write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        data: &[u8],
        options: crate::node::vfs::types::WriteOptions,
    ) -> afs_error::Result<usize>;

    fn read(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> afs_error::Result<usize>;
    /// The same read for a caller that copies concurrently: implementations
    /// should not serialize it behind the open handle.
    fn read_positional(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> afs_error::Result<usize> {
        self.read(peer, access, file, offset, out)
    }

    /// Opens a root-relative directory for a directory batch after validating
    /// the grant for reading. The directory keeps the root admitted.
    fn batch_directory(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        parent: &OsStr,
    ) -> afs_error::Result<Box<dyn OwnerBatchDirectory>>;
}

/// Identity and version of one regular file a batch packs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct BatchEntry {
    pub(crate) identity: Vec<u8>,
    pub(crate) size: u64,
    pub(crate) mtime_ns: u64,
    pub(crate) ctime_ns: u64,
}

/// One Home directory of a directory batch.
pub(crate) trait OwnerBatchDirectory: Send + Sync {
    /// Identity and change timestamps of the open directory.
    fn version(&self) -> afs_error::Result<PeerBatchDirectoryVersion>;
    /// Complete entry names in byte order, or `None` on budget exhaustion.
    fn names_bounded(
        &self,
        max_entries: usize,
        max_bytes: usize,
    ) -> afs_error::Result<Option<Vec<OsString>>>;
    /// The entry without following a final symlink; `None` unless it is a
    /// regular file.
    fn stat(&self, name: &OsStr) -> afs_error::Result<Option<BatchEntry>>;
    /// Opens a regular file read-only without following a final symlink.
    fn open(&self, name: &OsStr) -> afs_error::Result<Box<dyn OwnerBatchSource>>;
}

/// One file opened by a directory batch.
pub(crate) trait OwnerBatchSource: Send {
    /// The version of this open, from its `fstat`.
    fn entry(&self) -> &BatchEntry;
    fn read_at(&self, offset: u64, out: &mut [u8]) -> afs_error::Result<usize>;
}

impl OwnerWindowSource for OwnerFsPeerExecutor {
    fn authorize_transport(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
    ) -> afs_error::Result<()> {
        OwnerFsPeerExecutor::authorize_transport(self, peer, access)
    }

    fn authorize_write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> afs_error::Result<()> {
        self.authorize_data_write(peer, access, file)
    }

    fn write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        data: &[u8],
        options: crate::node::vfs::types::WriteOptions,
    ) -> afs_error::Result<usize> {
        self.write_with_options(peer, access, file, offset, data, options)
    }

    fn read(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> afs_error::Result<usize> {
        OwnerFsPeerExecutor::read(self, peer, access, file, offset, out)
    }

    fn read_positional(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> afs_error::Result<usize> {
        // The duplicated descriptor keeps the copy off the open-handle lock.
        OwnerFsPeerExecutor::peer_read_positional(self, peer, access, file, offset, out)
    }

    fn batch_directory(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        parent: &OsStr,
    ) -> afs_error::Result<Box<dyn OwnerBatchDirectory>> {
        Ok(Box::new(self.peer_batch_directory(peer, access, parent)?))
    }
}

fn wire_entry(entry: &crate::node::vfs::ownerfs::PeerBatchEntry) -> BatchEntry {
    BatchEntry {
        identity: entry.identity.0.clone(),
        size: entry.size,
        mtime_ns: time_ns(entry.mtime),
        ctime_ns: time_ns(entry.ctime),
    }
}

impl OwnerBatchDirectory for PeerBatchDirectory {
    fn version(&self) -> afs_error::Result<PeerBatchDirectoryVersion> {
        PeerBatchDirectory::version(self)
    }

    fn names_bounded(
        &self,
        max_entries: usize,
        max_bytes: usize,
    ) -> afs_error::Result<Option<Vec<OsString>>> {
        PeerBatchDirectory::names_bounded(self, max_entries, max_bytes)
    }

    fn stat(&self, name: &OsStr) -> afs_error::Result<Option<BatchEntry>> {
        Ok(PeerBatchDirectory::stat(self, name)?
            .as_ref()
            .map(wire_entry))
    }

    fn open(&self, name: &OsStr) -> afs_error::Result<Box<dyn OwnerBatchSource>> {
        let file = PeerBatchDirectory::open(self, name)?;
        let entry = wire_entry(file.entry());
        Ok(Box::new(ExecutorBatchSource { file, entry }))
    }
}

struct ExecutorBatchSource {
    file: PeerBatchFile,
    entry: BatchEntry,
}

impl OwnerBatchSource for ExecutorBatchSource {
    fn entry(&self) -> &BatchEntry {
        &self.entry
    }

    fn read_at(&self, offset: u64, out: &mut [u8]) -> afs_error::Result<usize> {
        self.file.read_at(offset, out)
    }
}

/// Bounded OwnerFs window registry over the shared HIXL export provider.
#[derive(Clone)]
pub struct OwnerHixlService {
    provider: Arc<dyn ExportProvider>,
    reverse_native: Option<Arc<dyn crate::node::data_plane::hixl::TransferRuntime>>,
    reverse_reads: bool,
    reverse_writes: bool,
    snapshot_profile: bool,
    lane_count: usize,
    source: Arc<dyn OwnerWindowSource>,
    transfers: Arc<HomeTransfers>,
    batch_snapshots: Arc<Mutex<VecDeque<BatchDirectorySnapshot>>>,
    metrics: Option<HixlMetrics>,
    owner_metrics: Option<OwnerRpcMetrics>,
    trusted_peers: Option<Arc<HashSet<String>>>,
    buffered_writes: bool,
    /// Slot algorithms from the most recent negotiation offer.
    #[cfg(test)]
    offered_checksums: Arc<Mutex<Vec<i32>>>,
}

#[derive(Default)]
struct HomeTransfers {
    registry: Mutex<Registry>,
    preparing: AtomicUsize,
}

struct BatchDirectorySnapshot {
    root: RootId,
    parent: OsString,
    epoch: u64,
    generation: u64,
    home_session: String,
    version: PeerBatchDirectoryVersion,
    // None records an over-budget directory at this version.
    names: Option<Arc<Vec<OsString>>>,
}

impl BatchDirectorySnapshot {
    fn belongs_to(&self, access: &PresentedRootAccess, parent: &OsStr) -> bool {
        self.root == access.id && self.parent.as_os_str() == parent
    }

    fn matches(&self, access: &PresentedRootAccess, version: PeerBatchDirectoryVersion) -> bool {
        self.epoch == access.epoch
            && self.generation == access.access_generation
            && self.home_session == access.home_session_id
            && self.version == version
    }
}

struct PreparingExport<'a>(&'a AtomicUsize);

impl Drop for PreparingExport<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl OwnerHixlService {
    /// Creates the Home window service over the process HIXL runtime group.
    pub fn new(runtime: Arc<HixlRuntimeGroup>, executor: OwnerFsPeerExecutor) -> Self {
        let mut service =
            Self::from_parts(runtime_export_provider(runtime.clone()), Arc::new(executor));
        service.reverse_native = Some(runtime);
        service
    }

    #[cfg(test)]
    pub(crate) fn with_reverse_native_for_test(
        mut self,
        runtime: Arc<dyn crate::node::data_plane::hixl::TransferRuntime>,
    ) -> Self {
        self.reverse_native = Some(runtime);
        self
    }

    pub(crate) fn from_parts(
        provider: Arc<dyn ExportProvider>,
        source: Arc<dyn OwnerWindowSource>,
    ) -> Self {
        Self {
            lane_count: provider.lane_infos().len(),
            reverse_native: None,
            reverse_reads: false,
            reverse_writes: false,
            snapshot_profile: false,
            provider,
            source,
            transfers: Arc::new(HomeTransfers::default()),
            batch_snapshots: Arc::new(Mutex::new(VecDeque::new())),
            metrics: None,
            owner_metrics: None,
            trusted_peers: None,
            buffered_writes: cfg!(test),
            #[cfg(test)]
            offered_checksums: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Slot algorithms the most recent negotiation offered.
    #[cfg(test)]
    pub(crate) fn negotiated_slot_checksums(&self) -> Vec<i32> {
        self.offered_checksums
            .lock()
            .ok()
            .map(|offer| offer.clone())
            .unwrap_or_default()
    }

    pub(crate) fn with_snapshot_profile(mut self, enabled: bool) -> Self {
        self.snapshot_profile = enabled;
        self
    }

    pub(crate) fn with_reverse_policy(mut self, reads: bool, writes: bool) -> Self {
        self.reverse_reads = reads;
        self.reverse_writes = writes;
        self
    }

    pub(crate) fn with_policy(mut self, trusted_peers: &[String], buffered_writes: bool) -> Self {
        self.trusted_peers = Some(Arc::new(trusted_peers.iter().cloned().collect()));
        self.buffered_writes = buffered_writes;
        self
    }

    pub(super) fn check_peer(&self, peer: &str) -> Result<(), Status> {
        if self
            .trusted_peers
            .as_ref()
            .is_some_and(|peers| !peers.contains(peer))
        {
            return Err(unsupported_status(
                "peer is not enabled for HIXL registered slots",
            ));
        }
        Ok(())
    }

    pub fn with_metrics(mut self, metrics: HixlMetrics) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn with_owner_metrics(mut self, metrics: OwnerRpcMetrics) -> Self {
        self.owner_metrics = Some(metrics);
        self
    }

    fn observe(&self, phase: Operation, started: Instant, success: bool) {
        if let Some(metrics) = &self.metrics {
            metrics.observe(phase, started.elapsed(), success);
        }
    }

    /// Runs one blocking control step off the async runtime and reports it
    /// into the bounded metrics.
    async fn spawn_phase<T, F>(&self, phase: Operation, work: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, Status> + Send + 'static,
    {
        let started = Instant::now();
        let result = tokio::task::spawn_blocking(work)
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        self.observe(phase, started, result.is_ok());
        result
    }

    /// Closes idle sessions and retries outstanding quarantines.
    pub async fn expire(&self) -> Result<(), Status> {
        let service = self.clone();
        self.spawn_phase(Operation::Expire, move || {
            let mut registry = service.lock_registry()?;
            registry.expire_sessions();
            service.quarantine_pending(&mut registry, false)?;
            service.retry_lane_quarantines(&mut registry)
        })
        .await
    }

    /// Stops admission and waits for admitted operations until `timeout`.
    /// A timeout quarantines the runtime.
    pub async fn drain(&self, timeout: Duration) -> Result<(), Status> {
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL drain deadline overflow",
            )
        })?;
        self.drain_until(deadline).await
    }

    /// Drains admitted Home workers within the Node's budget.
    pub(crate) async fn drain_until(&self, deadline: Instant) -> Result<(), Status> {
        loop {
            let service = self.clone();
            let pending = tokio::task::spawn_blocking(move || {
                let mut registry = service.lock_registry()?;
                registry.draining = true;
                let pending = service.transfers.preparing.load(Ordering::Acquire) != 0;
                if pending && Instant::now() >= deadline {
                    let message = match service.quarantine_pending(&mut registry, true) {
                        Ok(()) => "OwnerFs HIXL drain deadline exceeded; pending slots retained".into(),
                        Err(error) => format!("OwnerFs HIXL drain deadline exceeded; runtime quarantine failed: {error}"),
                    };
                    return Err(coded_status(
                        afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE,
                        message,
                    ));
                }
                Ok(pending)
            })
            .await
            .map_err(|error| Status::internal(error.to_string()))??;
            if !pending {
                return Ok(());
            }
            tokio::time::sleep(
                Duration::from_millis(10).min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
    }

    pub async fn negotiate(
        &self,
        peer: String,
        request: OwnerNegotiateHixlRequest,
    ) -> Result<Response<OwnerNegotiateHixlReply>, Status> {
        let service = self.clone();
        self.spawn_phase(Operation::Negotiate, move || {
            service.negotiate_blocking(&peer, request)
        })
        .await
        .map(Response::new)
    }

    pub async fn close(
        &self,
        peer: String,
        request: OwnerCloseHixlRequest,
    ) -> Result<Response<OwnerCloseHixlReply>, Status> {
        let service = self.clone();
        self.spawn_phase(Operation::Close, move || {
            service.close_blocking(&peer, request)
        })
        .await
        .map(Response::new)
    }

    fn lock_registry(&self) -> Result<std::sync::MutexGuard<'_, Registry>, Status> {
        self.transfers
            .registry
            .lock()
            .map_err(|_| Status::internal("OwnerFs HIXL registry lock is poisoned"))
    }

    /// Register a new worker while holding the same lock that freezes admission.
    fn track_prepare(
        &self,
        _admission: &std::sync::MutexGuard<'_, Registry>,
    ) -> PreparingExport<'_> {
        self.transfers.preparing.fetch_add(1, Ordering::Relaxed);
        PreparingExport(&self.transfers.preparing)
    }

    fn negotiate_blocking(
        &self,
        peer: &str,
        request: OwnerNegotiateHixlRequest,
    ) -> Result<OwnerNegotiateHixlReply, Status> {
        validate_client_engine(
            request.protocol_version,
            &request.client_engine_id,
            request.client_engine_generation,
        )?;
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        let started = Instant::now();
        let authorized = self.source.authorize_transport(peer, &access);
        self.observe(Operation::Authorize, started, authorized.is_ok());
        authorized.map_err(error_to_status)?;

        let (parameters, lanes) = negotiated_lanes(self.provider.as_ref(), request.lane_count)?;
        if !parameters.matches_wire(
            request.protocol_version,
            request.transport,
            request.memory_kind,
            request.buffer_pool_count,
            request.buffer_pool_size_mib,
            request.hccs_domain_id,
        ) {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "HIXL version, memory, transport, pool or domain does not match the local mode",
            ));
        }
        let lane_infos = self.provider.lane_infos();
        let checksum = SlotChecksum::negotiate(&request.slot_checksum_algorithms);
        #[cfg(test)]
        if let Ok(mut offer) = self.offered_checksums.lock() {
            offer.clone_from(&request.slot_checksum_algorithms);
        }

        let reverse = self.reverse_peer(&request, &lane_infos)?;
        let selected_lane = reverse.as_ref().map(|endpoint| endpoint.lane);
        let buffered_write = reverse
            .as_ref()
            .is_some_and(|endpoint| endpoint.buffered_write);
        let snapshot_profile = reverse
            .as_ref()
            .is_some_and(|endpoint| endpoint.snapshot_profile);
        let _connecting = if let Some(endpoint) = &reverse {
            let connecting = {
                let registry = self.lock_registry()?;
                registry.ensure_negotiation_admitted(lanes.len(), selected_lane)?;
                self.track_prepare(&registry)
            };
            self.connect_reverse_peer(endpoint)?;
            Some(connecting)
        } else {
            None
        };

        let mut registry = self.lock_registry()?;
        registry.expire_sessions();
        self.quarantine_pending(&mut registry, false)?;
        registry.ensure_negotiation_admitted(lanes.len(), selected_lane)?;
        if registry.sessions.values().filter(|s| !s.closed).count() >= MAX_OWNER_HIXL_SESSIONS {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "OwnerFs HIXL session capacity is exhausted",
            ));
        }
        if registry
            .sessions
            .values()
            .filter(|s| !s.closed && s.peer == peer)
            .count()
            >= MAX_SESSIONS_PER_PEER
        {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "OwnerFs HIXL session capacity for this peer is exhausted",
            ));
        }
        // Keep recent session closures replayable without charging drained
        // sessions to the live quota. IDs never repeat, so an evicted request
        // fails closed; never evict a session with an admitted operation.
        if registry.sessions.len() >= 2 * MAX_OWNER_HIXL_SESSIONS {
            let oldest = registry
                .sessions
                .iter()
                .filter(|(_, s)| s.closed && !s.has_pending_operations())
                .min_by_key(|(_, s)| s.last_used)
                .map(|(&id, _)| id)
                .ok_or_else(|| {
                    coded_status(
                        afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                        "OwnerFs HIXL sessions are still draining",
                    )
                })?;
            registry.sessions.remove(&oldest);
        }
        let session_id = registry.next_session_id()?;
        registry.sessions.insert(
            session_id,
            Session {
                peer: peer.to_owned(),
                home_session_id: access.home_session_id.clone(),
                reverse,
                reverse_receipts: HashMap::new(),
                batch_receipts: HashMap::new(),
                closed: false,
                last_used: Instant::now(),
                checksum,
            },
        );
        Ok(OwnerNegotiateHixlReply {
            session_id,
            home_session_id: access.home_session_id,
            protocol_version: parameters.protocol_version,
            transport: parameters.transport as i32,
            memory_kind: parameters.memory_kind as i32,
            buffer_pool_count: parameters.buffer_pool_count,
            buffer_pool_size_mib: parameters.buffer_pool_size_mib,
            hccs_domain_id: parameters.hccs_domain_id,
            lanes,
            slot_checksum_algorithm: checksum.wire() as i32,
            buffered_write_supported: buffered_write,
            reverse_reads: self.reverse_reads,
            reverse_writes: buffered_write,
            snapshot_profile,
        })
    }

    fn authorize_read(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> Result<(), Status> {
        let started = Instant::now();
        let result = self.source.read(peer, access, file, 0, &mut []);
        self.observe(Operation::Authorize, started, result.is_ok());
        result.map(|_| ()).map_err(error_to_status)
    }

    /// Packs whole small files of one directory into export slots. The grant
    /// is validated once for reading the root, the same right a peer OPEN for
    /// reading needs; every packed file is opened, checked against the version
    /// it was planned with and read whole. A file that fails is zeroed and
    /// left out of the reply instead of failing the batch.
    fn batch_directory_names(
        &self,
        directory: &dyn OwnerBatchDirectory,
        access: &PresentedRootAccess,
        parent: &OsStr,
    ) -> afs_error::Result<Option<Arc<Vec<OsString>>>> {
        let collect = || {
            directory
                .names_bounded(
                    MAX_OWNER_HIXL_BATCH_SCAN,
                    MAX_OWNER_HIXL_BATCH_SNAPSHOT_BYTES,
                )
                .map(|names| names.map(Arc::new))
        };
        // Bound key allocations too. The caller already bounds the parent path.
        if access.id.0.len() > MAX_OWNER_HIXL_BATCH_PATH_BYTES
            || access.home_session_id.len() > MAX_OWNER_HIXL_BATCH_PATH_BYTES
        {
            return collect();
        }
        // The caller has reopened the directory under a current read grant.
        // All filesystem work stays outside the snapshot lock.
        let version = directory.version().ok();
        if let Ok(mut snapshots) = self.batch_snapshots.lock()
            && let Some(index) = snapshots
                .iter()
                .position(|item| item.belongs_to(access, parent))
            && let Some(snapshot) = snapshots.remove(index)
            && version.is_some_and(|version| snapshot.matches(access, version))
        {
            let names = snapshot.names.clone();
            snapshots.push_back(snapshot);
            return Ok(names);
        }

        let names = collect()?;
        // Never publish a snapshot from a failed stamp check, a concurrent
        // mutation during enumeration. Cache a stable over-budget result too.
        if let Some(version) = version
            && directory.version().ok() == Some(version)
            && let Ok(mut snapshots) = self.batch_snapshots.lock()
        {
            snapshots.retain(|item| !item.belongs_to(access, parent));
            if snapshots.len() == MAX_OWNER_HIXL_BATCH_SNAPSHOTS {
                snapshots.pop_front();
            }
            snapshots.push_back(BatchDirectorySnapshot {
                root: access.id.clone(),
                parent: parent.to_owned(),
                epoch: access.epoch,
                generation: access.access_generation,
                home_session: access.home_session_id.clone(),
                version,
                names: names.clone(),
            });
        }
        Ok(names)
    }

    fn batch_directory(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        parent: &OsStr,
    ) -> afs_error::Result<Box<dyn OwnerBatchDirectory>> {
        let started = Instant::now();
        let directory = self.source.batch_directory(peer, access, parent);
        self.observe(Operation::Authorize, started, directory.is_ok());
        directory
    }

    fn close_blocking(
        &self,
        peer: &str,
        request: OwnerCloseHixlRequest,
    ) -> Result<OwnerCloseHixlReply, Status> {
        if request.session_id == 0 || request.home_session_id.is_empty() {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL close identity is incomplete",
            ));
        }
        let mut registry = self.lock_registry()?;
        let drained = if request.session_id < registry.next_session
            && !registry.sessions.contains_key(&request.session_id)
        {
            // Only issued grants that no longer have pending operations can leave the registry.
            // There is no live state to mutate.
            true
        } else {
            let session =
                registry.bound_session(request.session_id, peer, &request.home_session_id)?;
            session.closed = true;
            session.last_used = Instant::now();
            !session.has_pending_operations()
        };
        self.quarantine_pending(&mut registry, false)?;
        Ok(OwnerCloseHixlReply { drained })
    }

    fn quarantine_pending(&self, registry: &mut Registry, force: bool) -> Result<(), Status> {
        // Failed runtime quarantine leaves admission fenced and is retried.
        if !force && (!registry.admission_frozen || registry.runtime_quarantined) {
            return Ok(());
        }
        registry.admission_frozen = true;
        if registry.runtime_quarantined {
            return Ok(());
        }
        self.provider.quarantine().map_err(runtime_status)?;
        registry.runtime_quarantined = true;
        Ok(())
    }

    fn quarantine_lane(&self, registry: &mut Registry, lane: usize) -> Result<(), Status> {
        if self.lane_count == 1 || registry.admission_frozen {
            return self.quarantine_pending(registry, true);
        }
        let quarantined = registry.lane_quarantines.entry(lane).or_default();
        if !*quarantined {
            self.provider
                .quarantine_lane(lane)
                .map_err(runtime_status)?;
            *quarantined = true;
        }
        Ok(())
    }

    fn retry_lane_quarantines(&self, registry: &mut Registry) -> Result<(), Status> {
        if registry.runtime_quarantined {
            return Ok(());
        }
        let mut first_error = None;
        for (&lane, quarantined) in &mut registry.lane_quarantines {
            if !*quarantined {
                match self.provider.quarantine_lane(lane) {
                    Ok(()) => *quarantined = true,
                    Err(error) => {
                        first_error.get_or_insert_with(|| runtime_status(error));
                    }
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

#[derive(Default)]
struct BatchPlan {
    slots: Vec<PlannedSlot>,
    /// First entry after the packed range; empty at the end of the directory.
    next: Vec<u8>,
}

#[derive(Default)]
struct PlannedSlot {
    files: Vec<PlannedFile>,
    used: usize,
}

struct PlannedFile {
    name: OsString,
    entry: BatchEntry,
    offset: usize,
    length: usize,
}

/// Packs eligible regular files in name order from the anchor, whole files
/// only and never across a slot. Stops when no slot is left for the next
/// file or at the file limit; that entry becomes `next`.
fn plan_batch(
    directory: &dyn OwnerBatchDirectory,
    names: &[OsString],
    anchor: &[u8],
    min_file_bytes: u64,
    max_file_bytes: u64,
    slot_bytes: usize,
    max_slots: usize,
) -> BatchPlan {
    let start = names.partition_point(|name| name.as_bytes() < anchor);
    let mut plan = BatchPlan::default();
    let mut files = 0_usize;
    for name in &names[start..] {
        if files == MAX_OWNER_HIXL_BATCH_FILES {
            plan.next = name.as_bytes().to_vec();
            break;
        }
        // An entry that vanished or cannot be examined is skipped like any
        // other ineligible entry; the reader reads it on its own path.
        let Ok(Some(entry)) = directory.stat(name) else {
            continue;
        };
        if entry.size <= min_file_bytes || entry.size > max_file_bytes {
            continue;
        }
        let Ok(length) = usize::try_from(entry.size) else {
            continue;
        };
        let fits = plan.slots.last().is_some_and(|slot| {
            slot.used
                .checked_add(length)
                .is_some_and(|end| end <= slot_bytes)
        });
        if !fits {
            if plan.slots.len() == max_slots {
                plan.next = name.as_bytes().to_vec();
                break;
            }
            plan.slots.push(PlannedSlot::default());
        }
        let Some(slot) = plan.slots.last_mut() else {
            break;
        };
        slot.files.push(PlannedFile {
            name: name.clone(),
            entry,
            offset: slot.used,
            length,
        });
        slot.used += length;
        files += 1;
    }
    plan
}

/// Run each fill on the Home source pool and collect results in slot order.
fn map_source_slots<T: Send>(
    buffers: Vec<&mut [u8]>,
    fill: impl Fn(usize, &mut [u8]) -> T + Sync,
) -> Vec<Option<T>> {
    let results = Mutex::new((0..buffers.len()).map(|_| None).collect::<Vec<_>>());
    let run = |index: usize, out: &mut [u8]| {
        let result = fill(index, out);
        match results.lock() {
            Ok(mut results) => results[index] = Some(result),
            Err(poisoned) => poisoned.into_inner()[index] = Some(result),
        }
    };
    match owner_source_pool() {
        Some(pool) if buffers.len() > 1 => pool.install(|| {
            rayon_core::scope(|scope| {
                for (index, out) in buffers.into_iter().enumerate() {
                    let run = &run;
                    scope.spawn(move |_| run(index, out));
                }
            });
        }),
        _ => {
            for (index, out) in buffers.into_iter().enumerate() {
                run(index, out);
            }
        }
    }
    results
        .into_inner()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Opens one planned file and reads exactly its planned length. The open must
/// still be the planned version, so the published identity, size and
/// timestamps describe the bytes in the slot. `None` when the file was not
/// read whole.
fn read_batch_file(
    directory: &dyn OwnerBatchDirectory,
    file: &PlannedFile,
    out: &mut [u8],
) -> Option<()> {
    let source = directory.open(&file.name).ok()?;
    if *source.entry() != file.entry {
        return None;
    }
    let mut filled = 0;
    while filled < out.len() {
        let position = u64::try_from(filled).ok()?;
        let read = source.read_at(position, &mut out[filled..]).ok()?;
        if read == 0 || read > out.len() - filled {
            return None;
        }
        filled += read;
    }
    Some(())
}

/// Reads the slots of a window concurrently, separate from the shared reader
/// validation pool.
fn owner_source_pool() -> Option<&'static rayon_core::ThreadPool> {
    static POOL: std::sync::OnceLock<Option<rayon_core::ThreadPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let workers = std::thread::available_parallelism()
            .map_or(4, |parallel| parallel.get())
            .clamp(1, MAX_OWNER_SOURCE_THREADS);
        rayon_core::ThreadPoolBuilder::new()
            .num_threads(workers)
            .thread_name(|index| format!("afs-owner-source-{index}"))
            .build()
            .ok()
    })
    .as_ref()
}

fn exhausted(message: &'static str) -> Status {
    coded_status(afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED, message)
}

fn unavailable() -> Status {
    coded_status(
        afs_error::NODE_TRANSFER_UNAVAILABLE,
        "OwnerFs HIXL admission is quarantined or draining",
    )
}

pub(crate) use super::hixl::unsupported_status;

#[derive(Default)]
struct Registry {
    next_session: u64,
    sessions: HashMap<u64, Session>,
    admission_frozen: bool,
    runtime_quarantined: bool,
    // An entry fences admission immediately; true means native retention was acknowledged.
    lane_quarantines: HashMap<usize, bool>,
    draining: bool,
}

impl Registry {
    fn expire_sessions(&mut self) {
        let now = Instant::now();
        for session in self.sessions.values_mut() {
            if now.duration_since(session.last_used) >= OWNER_HIXL_SESSION_TTL {
                session.closed = true;
            }
        }
        self.sessions.retain(|_, session| {
            !(session.closed
                && !session.has_pending_operations()
                && now.duration_since(session.last_used) >= OWNER_HIXL_SESSION_TTL)
        });
    }

    fn ensure_negotiation_admitted(
        &self,
        lane_count: usize,
        selected_lane: Option<usize>,
    ) -> Result<(), Status> {
        if self.admission_frozen
            || self.draining
            || (0..lane_count).all(|lane| self.lane_quarantines.contains_key(&lane))
        {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_UNAVAILABLE,
                "HIXL engine generation is quarantined or draining",
            ));
        }
        if let Some(lane) = selected_lane {
            self.ensure_lane_unfenced(lane)?;
        }
        Ok(())
    }

    fn ensure_lane_unfenced(&self, lane: usize) -> Result<(), Status> {
        if self.lane_quarantines.contains_key(&lane) {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_UNAVAILABLE,
                "OwnerFs HIXL lane is quarantined",
            ));
        }
        Ok(())
    }

    fn next_session_id(&mut self) -> Result<u64, Status> {
        next_session_id(
            &mut self.next_session,
            "OwnerFs HIXL session id space exhausted",
        )
    }

    fn session_mut(&mut self, session_id: u64, peer: &str) -> Result<&mut Session, Status> {
        let session = self.sessions.get_mut(&session_id).ok_or_else(|| {
            coded_status(
                afs_error::NODE_TRANSFER_UNAVAILABLE,
                "unknown OwnerFs HIXL session",
            )
        })?;
        if session.peer != peer {
            return Err(Status::permission_denied(
                "OwnerFs HIXL session belongs to another peer",
            ));
        }
        Ok(session)
    }

    fn bound_session(
        &mut self,
        session_id: u64,
        peer: &str,
        home_session_id: &str,
    ) -> Result<&mut Session, Status> {
        let session = self.session_mut(session_id, peer)?;
        if session.home_session_id != home_session_id {
            return Err(Status::permission_denied(
                "OwnerFs HIXL request belongs to another Home session",
            ));
        }
        Ok(session)
    }

    /// A session that may still admit a new operation.
    fn admitting_session(&mut self, session_id: u64, peer: &str) -> Result<&mut Session, Status> {
        if self.admission_frozen || self.draining {
            return Err(unavailable());
        }
        let session = self.session_mut(session_id, peer)?;
        if session.closed {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_UNAVAILABLE,
                "OwnerFs HIXL session is closed",
            ));
        }
        Ok(session)
    }
}

struct Session {
    reverse: Option<Arc<reverse::ReversePeer>>,
    reverse_receipts: HashMap<String, reverse::ReverseReceipt>,
    batch_receipts: HashMap<String, batch_push::BatchReceipt>,
    peer: String,
    home_session_id: String,
    closed: bool,
    last_used: Instant,
    checksum: SlotChecksum,
}

impl Session {
    fn has_pending_operations(&self) -> bool {
        self.batch_receipts
            .values()
            .any(batch_push::BatchReceipt::pending)
            || self
                .reverse_receipts
                .values()
                .any(reverse::ReverseReceipt::pending)
    }
}

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;
