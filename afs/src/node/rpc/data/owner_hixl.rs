//! Home-side OwnerFs HIXL read-ahead windows and write tickets.
//!
//! A session is only a transport lease opened by an authenticated peer that
//! presented one valid RootAccess. Every prepare carries its own RootAccess
//! and open handle and runs the same Home validation as `OwnerFiles.Read`
//! before any byte is read. The prepared bytes are copied into fixed HIXL
//! export slots that stay immutable until the reader releases them. Unknown
//! native READ outcomes and unreleased slots of a closed session
//! fence the affected lane; a drain timeout quarantines the whole runtime.
//! Write tickets reuse those sessions and the same export pool.

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use afs_protocol::node_data::{
    FileIdentity, HixlReleaseOutcome, OwnerBatchFile as WireBatchFile, OwnerCloseHixlReply,
    OwnerCloseHixlRequest, OwnerHixlSlot, OwnerNegotiateHixlReply, OwnerNegotiateHixlRequest,
    OwnerPrepareBatchHixlReply, OwnerPrepareBatchHixlRequest, OwnerPrepareReadHixlReply,
    OwnerPrepareReadHixlRequest, OwnerReleaseHixlReadReply, OwnerReleaseHixlReadRequest,
};
use afs_transport::grpc::error_status::{coded_status, error_to_status};
use afs_transport::hixl::{EngineInfo, HixlRuntimeGroup, MAX_BATCH_WINDOWS};
use tonic::{Response, Status};

use super::hixl::{negotiated_lanes, next_session_id, runtime_status, validate_client_engine};
use super::{presented_access, remote_file_for_handle, time_ns};
use crate::config::MAX_OWNERFS_HIXL_READ_GROUP_BYTES;
use crate::node::data_plane::hixl::{
    ExportProvider, HixlMetrics, Operation, PendingExport, SlotChecksum, runtime_export_provider,
};
use crate::node::rpc::OwnerRpcMetrics;
use crate::node::rpc::hixl::MAX_OWNER_HIXL_BATCH_FILES;
use crate::node::vfs::ownerfs::files::RemoteFile;
use crate::node::vfs::ownerfs::root::{PresentedRootAccess, RootId};
use crate::node::vfs::ownerfs::{
    HixlReadWindow, OwnerFsPeerExecutor, PeerBatchDirectory, PeerBatchDirectoryVersion,
    PeerBatchFile,
};

pub(crate) mod probe;
mod write;

const MAX_OWNER_HIXL_SESSIONS: usize = 64;
const MAX_SESSIONS_PER_PEER: usize = crate::config::MAX_OWNERFS_HIXL_SESSIONS_PER_HOME;
const MAX_OWNER_HIXL_RELEASE_TOMBSTONES: usize = 256;
const MAX_OWNER_HIXL_PREPARING_READS_PER_SESSION: usize = 256;
const MAX_OWNER_HIXL_READ_ID_BYTES: usize = 256;
const OWNER_HIXL_SESSION_TTL: Duration = Duration::from_secs(30);
const OWNER_HIXL_EXPORT_DEADLINE: Duration = Duration::from_secs(5);
/// Bounds the Home source pool that reads the slots of a window concurrently.
const MAX_OWNER_SOURCE_THREADS: usize = 8;
/// Maximum entries in a complete HIXL directory snapshot.
pub(crate) const MAX_OWNER_HIXL_BATCH_SCAN: usize = 4096;
/// Longest parent path or anchor name a batch prepare accepts (Linux PATH_MAX).
const MAX_OWNER_HIXL_BATCH_PATH_BYTES: usize = 4096;
/// Snapshots retained by one service (shared by its clones).
const MAX_OWNER_HIXL_BATCH_SNAPSHOTS: usize = 8;
/// Sum of name vector and per-name allocations allowed during collection.
const MAX_OWNER_HIXL_BATCH_SNAPSHOT_BYTES: usize = 1024 * 1024;

/// The Home file boundary used by prepare and commit. Production delegates to the
/// OwnerFs peer executor so each transfer uses the regular file-operation authority.
pub(crate) trait OwnerWindowSource: Send + Sync {
    fn supports_direct_io(&self) -> bool;

    fn authorize_transport(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
    ) -> afs_error::Result<()>;
    /// Sources without authoritative holder fencing keep their receipts.
    fn write_session_lifetime(
        &self,
        _peer: &str,
        _session: &str,
    ) -> afs_error::Result<Option<std::sync::Weak<()>>> {
        Ok(None)
    }
    /// Returns the authorized handle's required memory alignment (1 for buffered I/O).
    fn authorize_write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> afs_error::Result<usize>;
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
    /// A local prepare can authorize and duplicate the handle once.
    /// Returning `None` leaves both authorization and reads on the ordinary path.
    fn read_window(
        &self,
        _peer: &str,
        _access: &PresentedRootAccess,
        _file: &RemoteFile,
    ) -> afs_error::Result<Option<HixlReadWindow>> {
        Ok(None)
    }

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

    /// Opens a root-relative directory for a batch prepare after validating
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

/// One Home directory of a batch prepare.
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

/// One file opened by a batch prepare.
pub(crate) trait OwnerBatchSource: Send {
    /// The version of this open, from its `fstat`.
    fn entry(&self) -> &BatchEntry;
    fn read_at(&self, offset: u64, out: &mut [u8]) -> afs_error::Result<usize>;
}

impl OwnerWindowSource for OwnerFsPeerExecutor {
    fn supports_direct_io(&self) -> bool {
        true
    }

    fn authorize_transport(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
    ) -> afs_error::Result<()> {
        OwnerFsPeerExecutor::authorize_transport(self, peer, access)
    }

    fn write_session_lifetime(
        &self,
        peer: &str,
        session: &str,
    ) -> afs_error::Result<Option<std::sync::Weak<()>>> {
        self.track_write_session(peer, session).map(Some)
    }

    fn authorize_write(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> afs_error::Result<usize> {
        self.authorize_data_write_alignment(peer, access, file)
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

    fn read_window(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
    ) -> afs_error::Result<Option<HixlReadWindow>> {
        self.hixl_read_window(peer, access, file)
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
    lane_count: usize,
    source: Arc<dyn OwnerWindowSource>,
    transfers: Arc<HomeTransfers>,
    pub(super) receipts: super::write_receipt::WriteReceipts,
    batch_snapshots: Arc<Mutex<VecDeque<BatchDirectorySnapshot>>>,
    metrics: Option<HixlMetrics>,
    owner_metrics: Option<OwnerRpcMetrics>,
    trusted_peers: Option<Arc<HashSet<String>>>,
    /// Slot algorithms from the most recent negotiation offer.
    #[cfg(test)]
    offered_checksums: Arc<Mutex<Vec<i32>>>,
}

#[derive(Default)]
struct HomeTransfers {
    registry: Mutex<Registry>,
    disconnect: tokio::sync::watch::Sender<bool>,
    preparing: AtomicUsize,
    writes_changed: Condvar,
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

/// One admitted worker, including duplicate attempts with the same read ID.
struct PreparingRead<'a> {
    transfers: &'a HomeTransfers,
    session_id: u64,
    read_id: String,
    _preparing: PreparingExport<'a>,
}

impl Drop for PreparingRead<'_> {
    fn drop(&mut self) {
        let mut registry = self
            .transfers
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(session) = registry.sessions.get_mut(&self.session_id) {
            session.finish_prepare(&self.read_id);
        }
    }
}

impl OwnerHixlService {
    /// Creates the Home window service over the process HIXL runtime group.
    pub fn new(runtime: Arc<HixlRuntimeGroup>, executor: OwnerFsPeerExecutor) -> Self {
        Self::from_parts(runtime_export_provider(runtime), Arc::new(executor))
    }

    pub(crate) fn from_parts(
        provider: Arc<dyn ExportProvider>,
        source: Arc<dyn OwnerWindowSource>,
    ) -> Self {
        Self {
            lane_count: provider.lane_infos().len(),
            provider,
            source,
            transfers: Arc::new(HomeTransfers::default()),
            receipts: Default::default(),
            batch_snapshots: Arc::new(Mutex::new(VecDeque::new())),
            metrics: None,
            owner_metrics: None,
            trusted_peers: None,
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

    #[cfg(test)]
    pub(crate) fn live_sessions_for_test(&self) -> usize {
        self.lock_registry()
            .unwrap()
            .sessions
            .values()
            .filter(|session| !session.closed)
            .count()
    }

    #[cfg(test)]
    pub(crate) fn age_session_for_test(&self, session_id: u64) {
        let mut registry = self.lock_registry().unwrap();
        let session = registry.sessions.get_mut(&session_id).unwrap();
        assert!(session.has_pending_slots());
        session.last_used -= OWNER_HIXL_SESSION_TTL;
    }

    #[cfg(test)]
    pub(crate) fn expire_drained_sessions_for_test(&self) {
        let mut registry = self.lock_registry().unwrap();
        assert!(!registry.sessions.is_empty());
        for session in registry.sessions.values_mut() {
            assert!(!session.has_pending_slots());
            session.last_used -= OWNER_HIXL_SESSION_TTL;
            for tombstone in session.tombstones.by_read.values_mut() {
                tombstone.inserted_at -= OWNER_HIXL_SESSION_TTL;
            }
        }
        registry.expire_sessions();
        assert!(registry.sessions.is_empty());
    }

    pub(crate) fn with_trusted_peers(mut self, trusted_peers: &[String]) -> Self {
        self.trusted_peers = Some(Arc::new(trusted_peers.iter().cloned().collect()));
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

    /// Closes idle sessions and quarantines slots that a closed session left
    /// unreleased. Elapsed time never recycles an export.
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

    /// Stops admission and waits for authenticated releases until `timeout`.
    /// A timeout keeps every pending slot and quarantines the runtime.
    pub async fn drain(&self, timeout: Duration) -> Result<(), Status> {
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL drain deadline overflow",
            )
        })?;
        self.drain_until(deadline).await
    }

    /// Drains Home exports and admitted Prepare workers within the Node's budget.
    pub(crate) async fn drain_until(&self, deadline: Instant) -> Result<(), Status> {
        loop {
            let service = self.clone();
            let pending = tokio::task::spawn_blocking(move || {
                let mut registry = service.lock_registry()?;
                registry.draining = true;
                let busy = registry.active_slot_count() != 0
                    || service.transfers.preparing.load(Ordering::Acquire) != 0;
                if !busy && !*service.transfers.disconnect.borrow() {
                    service.transfers.disconnect.send_replace(true);
                }
                let pending = busy || !registry.inbound.is_empty();
                if pending && Instant::now() >= deadline {
                    let message = match service.quarantine_pending(&mut registry, true) {
                        Ok(()) => format!("OwnerFs HIXL drain deadline exceeded; pending slots retained; {} unconfirmed native links", registry.inbound.len()),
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

    pub(super) async fn control_link(
        &self,
        peer: String,
        request: afs_protocol::node_data::OwnerHixlLinkRequest,
    ) -> Result<Response<afs_protocol::node_data::OwnerHixlLinkReply>, Status> {
        use afs_protocol::node_data::{OwnerHixlLinkReply, owner_hixl_link_request::Action};
        let mut drain = self.transfers.disconnect.subscribe();
        let action = request.action();
        let id = request.session_id;
        let identity = (
            peer,
            request.home_session_id,
            request.lane_id,
            request.engine_generation,
        );
        {
            let mut registry = self.lock_registry()?;
            match action {
                Action::Pin => {
                    let session = registry.admitting_session(id, &identity.0)?;
                    let index = usize::try_from(request.lane_id).map_err(|_| unavailable())?;
                    let lane = session.lanes.get(index).ok_or_else(unavailable)?;
                    if lane.transport != afs_transport::hixl::ReadTransport::UbCtp
                        || lane.generation != request.engine_generation
                        || session.home_session_id != identity.1
                        || session.link_issued
                    {
                        return Err(Status::failed_precondition("invalid UB CTP link grant"));
                    }
                    session.link_issued = true;
                    if registry.inbound.len() >= MAX_OWNER_HIXL_SESSIONS * 16 {
                        return Err(Status::resource_exhausted("UB CTP link limit reached"));
                    }
                    registry.inbound.insert(id, identity);
                }
                Action::Watch | Action::Disconnected => {
                    if registry.inbound.get(&id) != Some(&identity) {
                        return Err(Status::permission_denied("UB CTP link identity mismatch"));
                    }
                    if action == Action::Disconnected {
                        registry.inbound.remove(&id);
                        afs_logging::info!("ownerfs.hixl_inbound_released"; "lane" => request.lane_id, "peer" => identity.0.as_str());
                    }
                }
                Action::Unspecified => return Err(Status::invalid_argument("missing link action")),
            }
        }
        if action == Action::Watch && !*drain.borrow() {
            let _ = tokio::time::timeout(Duration::from_secs(2), drain.changed()).await;
        }
        let disconnect = *drain.borrow();
        Ok(Response::new(OwnerHixlLinkReply { disconnect }))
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

    pub async fn prepare(
        &self,
        peer: String,
        request: OwnerPrepareReadHixlRequest,
    ) -> Result<Response<OwnerPrepareReadHixlReply>, Status> {
        let service = self.clone();
        let started = Instant::now();
        let result = self
            .spawn_phase(Operation::Prepare, move || {
                service.prepare_blocking(&peer, request)
            })
            .await;
        if let Some(metrics) = &self.owner_metrics {
            metrics.observe("server", "OwnerFiles.PrepareReadHixl", started.elapsed());
            if let Ok(reply) = &result {
                metrics.record_payload("server", "read", "hixl", reply.read);
            }
        }
        result.map(Response::new)
    }

    pub async fn prepare_batch(
        &self,
        peer: String,
        request: OwnerPrepareBatchHixlRequest,
    ) -> Result<Response<OwnerPrepareBatchHixlReply>, Status> {
        let service = self.clone();
        let started = Instant::now();
        let result = self
            .spawn_phase(Operation::Prepare, move || {
                service.prepare_batch_blocking(&peer, request)
            })
            .await;
        if let Some(metrics) = &self.owner_metrics {
            metrics.observe("server", "OwnerFiles.PrepareBatchHixl", started.elapsed());
            if let Ok(reply) = &result {
                metrics.record_payload("server", "read", "hixl", reply.bytes);
            }
        }
        result.map(Response::new)
    }

    pub async fn release(
        &self,
        peer: String,
        request: OwnerReleaseHixlReadRequest,
    ) -> Result<Response<OwnerReleaseHixlReadReply>, Status> {
        let service = self.clone();
        self.spawn_phase(Operation::Release, move || {
            service.release_blocking(&peer, request)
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

    /// Register a new Prepare while holding the same lock that freezes admission.
    fn track_prepare(
        &self,
        _admission: &std::sync::MutexGuard<'_, Registry>,
    ) -> PreparingExport<'_> {
        self.transfers.preparing.fetch_add(1, Ordering::Relaxed);
        PreparingExport(&self.transfers.preparing)
    }

    fn track_read_prepare(
        &self,
        registry: &mut std::sync::MutexGuard<'_, Registry>,
        peer: &str,
        session_id: u64,
        read_id: &str,
    ) -> Result<PreparingRead<'_>, Status> {
        registry
            .admitting_session(session_id, peer)?
            .start_prepare(read_id)?;
        Ok(PreparingRead {
            transfers: &self.transfers,
            session_id,
            read_id: read_id.to_owned(),
            _preparing: self.track_prepare(registry),
        })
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
        let checksum = SlotChecksum::negotiate(&request.slot_checksum_algorithms);
        #[cfg(test)]
        if let Ok(mut offer) = self.offered_checksums.lock() {
            offer.clone_from(&request.slot_checksum_algorithms);
        }

        let mut registry = self.lock_registry()?;
        registry.expire_sessions();
        self.quarantine_pending(&mut registry, false)?;
        // Only a confirmed, complete fence is a capability refusal. A drain
        // or incomplete quarantine must still fail closed, even on a retry.
        if registry.draining {
            return Err(unavailable());
        }
        if registry.runtime_quarantined
            || (0..lanes.len()).all(|lane| registry.lane_quarantines.get(&lane) == Some(&true))
        {
            return Err(unsupported_status("all Home HIXL lanes are quarantined"));
        }
        if registry.admission_frozen
            || (0..lanes.len()).all(|lane| registry.lane_quarantines.contains_key(&lane))
        {
            return Err(unavailable());
        }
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
        // Keep recent Close/Release replies replayable without charging drained
        // sessions to the live quota. IDs never repeat, so an evicted request
        // fails closed; never evict a session that still owns native slots.
        if registry.sessions.len() >= 2 * MAX_OWNER_HIXL_SESSIONS {
            let oldest = registry
                .sessions
                .iter()
                .filter(|(_, s)| s.closed && !s.has_pending_slots() && s.preparing_reads.is_empty())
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
                lanes: self.provider.lane_infos(),
                link_issued: false,
                closed: false,
                last_used: Instant::now(),
                reads: HashMap::new(),
                preparing_reads: HashMap::new(),
                preparing_count: 0,
                writes: HashMap::new(),
                cancelled_successors: HashMap::new(),
                tombstones: Tombstones::default(),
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
            buffered_write_supported: true,
            direct_io_supported: self.source.supports_direct_io(),
        })
    }

    fn prepare_registry(
        &self,
        peer: &str,
        session_id: u64,
        read_context: Option<(&str, Option<&OwnerReleaseHixlReadRequest>)>,
    ) -> Result<std::sync::MutexGuard<'_, Registry>, Status> {
        let mut registry = self.lock_registry()?;
        registry.expire_sessions();
        self.quarantine_pending(&mut registry, false)?;
        if let Some((home_session_id, prior_release)) = read_context {
            registry.bound_session(session_id, peer, home_session_id)?;
            self.apply_prior_release(&mut registry, peer, session_id, prior_release)?;
        }
        Ok(registry)
    }

    fn check_prepare_capacity(
        &self,
        registry: &Registry,
        lane_id: usize,
        slots: usize,
        invalid: &'static str,
    ) -> Result<(), Status> {
        let export_slots = self.provider.export_slots(lane_id);
        if slots == 0 || slots > export_slots.min(MAX_BATCH_WINDOWS) {
            return Err(coded_status(afs_error::NODE_TRANSFER_INVALID, invalid));
        }
        if registry.lane_slot_count(lane_id).saturating_add(slots) > export_slots {
            return Err(exhausted("OwnerFs HIXL export slots are in use"));
        }
        Ok(())
    }

    fn prepare_blocking(
        &self,
        peer: &str,
        request: OwnerPrepareReadHixlRequest,
    ) -> Result<OwnerPrepareReadHixlReply, Status> {
        if request.session_id == 0
            || request.read_id.is_empty()
            || request.read_id.len() > MAX_OWNER_HIXL_READ_ID_BYTES
            || request.length == 0
            || request.length > MAX_OWNERFS_HIXL_READ_GROUP_BYTES as u64
            || request.offset.checked_add(request.length).is_none()
        {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL prepare identity or range is invalid",
            ));
        }
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        let handle = request.handle.clone().ok_or_else(|| {
            coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL prepare is missing its open handle",
            )
        })?;
        let file = remote_file_for_handle(&access, handle.opaque);
        let length = usize::try_from(request.length).map_err(|_| {
            coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL prepare length overflows",
            )
        })?;
        let lane_id = usize::try_from(request.lane_id).map_err(|_| {
            coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL lane overflows",
            )
        })?;

        let (window_bytes, checksum, _preparing) = {
            let mut registry = self.prepare_registry(
                peer,
                request.session_id,
                Some((&access.home_session_id, request.prior_release.as_ref())),
            )?;
            // Drain still allows replay, but a lane with uncertain ownership does not.
            registry.ensure_lane_unfenced(lane_id)?;
            let session = registry.session_mut(request.session_id, peer)?;
            let checksum = session.checksum;
            let replay = session.replay_window(&request)?;
            if let Some(reply) = replay {
                drop(registry);
                self.authorize_read(peer, &access, &file, false)?;
                return Ok(reply);
            }
            let session = registry.admitting_session(request.session_id, peer)?;
            let window_bytes = session.prepare_slot_bytes(lane_id, request.slot_bytes)?;

            self.check_prepare_capacity(
                &registry,
                lane_id,
                length.div_ceil(window_bytes),
                "OwnerFs HIXL prepare exceeds the lane export pool",
            )?;
            (
                window_bytes,
                checksum,
                self.track_read_prepare(&mut registry, peer, request.session_id, &request.read_id)?,
            )
        };

        let rollback_failed = Cell::new(false);
        let reply = self.fill_and_export(
            peer,
            request,
            &access,
            &file,
            lane_id,
            length,
            window_bytes,
            checksum,
            &rollback_failed,
        );
        if rollback_failed.get() {
            let mut registry = self.lock_registry()?;
            self.quarantine_lane(&mut registry, lane_id)?;
        }
        reply
    }

    /// Pins the requested slots against one deadline and rolls them back on failure.
    fn reserve_exports<'a>(
        &'a self,
        lane_id: usize,
        capacities: impl ExactSizeIterator<Item = usize>,
        rollback_failed: &'a Cell<bool>,
    ) -> Result<Vec<PendingExport<'a>>, Status> {
        let deadline = Instant::now() + OWNER_HIXL_EXPORT_DEADLINE;
        let capacities: Vec<_> = capacities.collect();
        let reservations = self
            .provider
            .reserve_exports(lane_id, &capacities, deadline)
            .map_err(|error| {
                if error.kind == afs_transport::hixl::HixlErrorKind::EnginePoisoned {
                    rollback_failed.set(true);
                }
                runtime_status(error)
            })?;
        // Arm every guard before validating: even an inconsistent result must roll back the full group.
        let pending: Vec<_> = reservations
            .into_iter()
            .map(|slot| PendingExport::new(self.provider.as_ref(), lane_id, slot, rollback_failed))
            .collect();
        if pending.len() != capacities.len()
            || pending.iter().zip(capacities).any(|(slot, capacity)| {
                let window = slot.window();
                window.length != capacity || window.address == 0 || window.generation == 0
            })
        {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INTERNAL,
                "HIXL export returned an inconsistent window",
            ));
        }
        Ok(pending)
    }

    /// Pins the export slots of a window, reads the file straight into them
    /// and publishes the filled prefix. Every slot that is not published is
    /// released when `pending` drops; a failed release sets `rollback_failed`.
    #[allow(clippy::too_many_arguments)]
    fn fill_and_export(
        &self,
        peer: &str,
        request: OwnerPrepareReadHixlRequest,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        lane_id: usize,
        length: usize,
        window_bytes: usize,
        checksum: SlotChecksum,
        rollback_failed: &Cell<bool>,
    ) -> Result<OwnerPrepareReadHixlReply, Status> {
        // A rejected caller never pins slots another read could use.
        let window = self.authorize_read(peer, access, file, true)?;
        let capacities = (0..length.div_ceil(window_bytes))
            .map(|index| (length - index * window_bytes).min(window_bytes));
        let mut pending = self.reserve_exports(lane_id, capacities, rollback_failed)?;

        let started = Instant::now();
        let filled = self.read_source(
            window,
            peer,
            access,
            file,
            request.offset,
            pending
                .iter_mut()
                .map(PendingExport::as_mut_slice)
                .collect(),
            window_bytes,
            checksum,
        );
        self.observe(Operation::SourceRead, started, filled.is_ok());
        let (read, checksums) = filled?;
        let eof = read < length;
        if read == 0 {
            let mut registry = self.prepare_registry(peer, request.session_id, None)?;
            registry.ensure_lane_unfenced(lane_id)?;
            registry
                .admitting_session(request.session_id, peer)?
                .check_preparing_read(&request.read_id)?;
            return Ok(OwnerPrepareReadHixlReply {
                session_id: request.session_id,
                read_id: request.read_id,
                lane_id: request.lane_id,
                engine_id: String::new(),
                engine_generation: 0,
                read: 0,
                eof,
                slots: Vec::new(),
            });
        }
        // Slots past the end of the file are never published.
        pending.truncate(checksums.len());

        // An identical retry may have published its slots while this attempt filled its own.
        let mut registry = self.prepare_registry(peer, request.session_id, None)?;
        registry.ensure_lane_unfenced(lane_id)?;
        let session = registry.session_mut(request.session_id, peer)?;
        session.check_preparing_read(&request.read_id)?;
        if let Some(reply) = session.replay_window(&request)? {
            return Ok(reply);
        }
        let lane = registry
            .admitting_session(request.session_id, peer)?
            .lanes
            .get(lane_id)
            .cloned()
            .ok_or_else(|| Status::internal("OwnerFs HIXL lane disappeared"))?;
        let slots = pending
            .iter()
            .zip(checksums)
            .enumerate()
            .map(|(index, (reservation, checksum))| {
                export_descriptor(
                    reservation,
                    (read - index * window_bytes).min(window_bytes),
                    checksum,
                )
            })
            .collect();
        let reply = OwnerPrepareReadHixlReply {
            session_id: request.session_id,
            read_id: request.read_id.clone(),
            lane_id: request.lane_id,
            engine_id: lane.engine_id.clone(),
            engine_generation: lane.generation,
            read: read as u64,
            eof,
            slots,
        };
        for export in pending {
            export.disarm();
        }
        let session = registry.admitting_session(request.session_id, peer)?;
        session.last_used = Instant::now();
        session.reads.insert(
            request.read_id.clone(),
            ReadRecord {
                admitted: Admitted::Window {
                    request,
                    reply: reply.clone(),
                },
                lane_id,
                native_outcome_unknown: false,
            },
        );
        Ok(reply)
    }

    fn authorize_read(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        pin_window: bool,
    ) -> Result<Option<HixlReadWindow>, Status> {
        let started = Instant::now();
        let result = if pin_window {
            self.source.read_window(peer, access, file)
        } else {
            Ok(None)
        };
        let result = match result {
            Ok(None) => self
                .source
                .read(peer, access, file, 0, &mut [])
                .map(|_| None),
            admitted => admitted,
        };
        self.observe(Operation::Authorize, started, result.is_ok());
        result.map_err(error_to_status)
    }

    /// Packs whole small files of one directory into export slots. The grant
    /// is validated once for reading the root, the same right a peer OPEN for
    /// reading needs; every packed file is opened, checked against the version
    /// it was planned with and read whole. A file that fails is zeroed and
    /// left out of the reply instead of failing the batch.
    fn prepare_batch_blocking(
        &self,
        peer: &str,
        request: OwnerPrepareBatchHixlRequest,
    ) -> Result<OwnerPrepareBatchHixlReply, Status> {
        let invalid =
            |message: &'static str| coded_status(afs_error::NODE_TRANSFER_INVALID, message);
        if request.session_id == 0
            || request.read_id.is_empty()
            || request.read_id.len() > MAX_OWNER_HIXL_READ_ID_BYTES
            || !(1..=MAX_OWNER_HIXL_BATCH_FILES).contains(&request.max_files)
            || request.max_bytes == 0
            || request.max_bytes > MAX_OWNERFS_HIXL_READ_GROUP_BYTES as u64
            || request.min_file_bytes >= request.max_file_bytes
            || request.parent_path.len() > MAX_OWNER_HIXL_BATCH_PATH_BYTES
            || request.anchor_name.len() > MAX_OWNER_HIXL_BATCH_PATH_BYTES
        {
            return Err(invalid(
                "OwnerFs HIXL batch prepare identity or bounds are invalid",
            ));
        }
        let access = presented_access(request.access.clone()).map_err(error_to_status)?;
        let lane_id =
            usize::try_from(request.lane_id).map_err(|_| invalid("OwnerFs HIXL lane overflows"))?;
        let max_bytes = usize::try_from(request.max_bytes)
            .map_err(|_| invalid("OwnerFs HIXL batch length overflows"))?;
        let parent = OsStr::from_bytes(&request.parent_path).to_owned();

        let (slot_bytes, max_slots, checksum, _preparing) = {
            let mut registry = self.prepare_registry(
                peer,
                request.session_id,
                Some((&access.home_session_id, request.prior_release.as_ref())),
            )?;
            registry.ensure_lane_unfenced(lane_id)?;
            let session = registry.session_mut(request.session_id, peer)?;
            let checksum = session.checksum;
            let replay = session.replay_batch(&request)?;
            if let Some(reply) = replay {
                drop(registry);
                // Replay still proves the grant is current.
                self.batch_directory(peer, &access, &parent)
                    .map_err(error_to_status)?;
                return Ok(reply);
            }
            let session = registry.admitting_session(request.session_id, peer)?;
            let slot_bytes = session.prepare_slot_bytes(lane_id, request.slot_bytes)?;
            if usize::try_from(request.max_file_bytes).map_or(true, |bytes| bytes > slot_bytes) {
                return Err(invalid("OwnerFs HIXL batch file limit exceeds one slot"));
            }

            let max_slots = max_bytes / slot_bytes;
            self.check_prepare_capacity(
                &registry,
                lane_id,
                max_slots,
                "OwnerFs HIXL batch prepare exceeds the lane export pool",
            )?;
            (
                slot_bytes,
                max_slots,
                checksum,
                self.track_read_prepare(&mut registry, peer, request.session_id, &request.read_id)?,
            )
        };

        let (directory, plan) = match self.batch_directory(peer, &access, &parent) {
            Ok(directory) => {
                let names = self
                    .batch_directory_names(directory.as_ref(), &access, &parent)
                    .map_err(error_to_status)?;
                // Without a complete sorted listing there is no safe continuation.
                let plan = names.map_or_else(BatchPlan::default, |names| {
                    plan_batch(directory.as_ref(), &names, &request, slot_bytes, max_slots)
                });
                (Some(directory), plan)
            }
            Err(error)
                if matches!(
                    error.code(),
                    afs_error::IO_NOT_FOUND
                        | afs_error::IO_NOT_DIRECTORY
                        | afs_error::NODE_VFS_NOT_FOUND
                ) =>
            {
                // A rename can leave the batch path stale while the file's
                // open handle is still valid. No slots have been exported.
                (None, BatchPlan::default())
            }
            Err(error) => return Err(error_to_status(error)),
        };
        let Some(directory) = directory.filter(|_| !plan.slots.is_empty()) else {
            let mut registry = self.prepare_registry(peer, request.session_id, None)?;
            registry.ensure_lane_unfenced(lane_id)?;
            registry
                .admitting_session(request.session_id, peer)?
                .check_preparing_read(&request.read_id)?;
            return Ok(OwnerPrepareBatchHixlReply {
                session_id: request.session_id,
                read_id: request.read_id,
                lane_id: request.lane_id,
                next_name: plan.next,
                ..Default::default()
            });
        };
        let rollback_failed = Cell::new(false);
        let reply = self.fill_batch_and_export(
            peer,
            request,
            directory.as_ref(),
            plan,
            lane_id,
            checksum,
            &rollback_failed,
        );
        if rollback_failed.get() {
            let mut registry = self.lock_registry()?;
            self.quarantine_lane(&mut registry, lane_id)?;
        }
        reply
    }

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

    /// Pins one export slot per planned slot, fills them concurrently on the
    /// Home source pool and publishes the files that were read whole. Every
    /// slot that is not published is released when `pending` drops.
    #[allow(clippy::too_many_arguments)]
    fn fill_batch_and_export(
        &self,
        peer: &str,
        request: OwnerPrepareBatchHixlRequest,
        directory: &dyn OwnerBatchDirectory,
        plan: BatchPlan,
        lane_id: usize,
        checksum: SlotChecksum,
        rollback_failed: &Cell<bool>,
    ) -> Result<OwnerPrepareBatchHixlReply, Status> {
        let mut pending = self.reserve_exports(
            lane_id,
            plan.slots.iter().map(|slot| slot.used),
            rollback_failed,
        )?;

        let started = Instant::now();
        let filled = fill_batch_slots(
            directory,
            &plan,
            pending
                .iter_mut()
                .map(PendingExport::as_mut_slice)
                .collect(),
            checksum,
        );
        self.observe(Operation::SourceRead, started, true);

        // An identical retry may have published its slots while this attempt filled its own.
        let mut registry = self.prepare_registry(peer, request.session_id, None)?;
        registry.ensure_lane_unfenced(lane_id)?;
        let session = registry.session_mut(request.session_id, peer)?;
        session.check_preparing_read(&request.read_id)?;
        if let Some(reply) = session.replay_batch(&request)? {
            return Ok(reply);
        }
        let lane = registry
            .admitting_session(request.session_id, peer)?
            .lanes
            .get(lane_id)
            .cloned()
            .ok_or_else(|| Status::internal("OwnerFs HIXL lane disappeared"))?;
        let mut slots = Vec::with_capacity(plan.slots.len());
        let mut files = Vec::new();
        let mut bytes = 0_u64;
        for (index, ((reservation, planned), (digest, whole))) in
            pending.iter().zip(&plan.slots).zip(filled).enumerate()
        {
            let slot_index = u32::try_from(index)
                .map_err(|_| Status::internal("OwnerFs HIXL batch slot index overflows"))?;
            slots.push(export_descriptor(reservation, planned.used, digest));
            bytes = bytes.saturating_add(planned.used as u64);
            for (file, whole) in planned.files.iter().zip(whole) {
                if whole {
                    files.push(WireBatchFile {
                        name: file.name.as_bytes().to_vec(),
                        identity: Some(FileIdentity {
                            opaque: file.entry.identity.clone(),
                        }),
                        size: file.entry.size,
                        mtime_ns: file.entry.mtime_ns,
                        ctime_ns: file.entry.ctime_ns,
                        slot_index,
                        offset_in_slot: file.offset as u64,
                    });
                }
            }
        }
        let reply = OwnerPrepareBatchHixlReply {
            session_id: request.session_id,
            read_id: request.read_id.clone(),
            lane_id: request.lane_id,
            engine_id: lane.engine_id.clone(),
            engine_generation: lane.generation,
            bytes,
            slots,
            files,
            next_name: plan.next,
        };
        for export in pending {
            export.disarm();
        }
        let session = registry.admitting_session(request.session_id, peer)?;
        session.last_used = Instant::now();
        session.reads.insert(
            request.read_id.clone(),
            ReadRecord {
                admitted: Admitted::Batch {
                    request,
                    reply: reply.clone(),
                },
                lane_id,
                native_outcome_unknown: false,
            },
        );
        Ok(reply)
    }

    /// Reads the file from `offset` straight into the pinned export slots, one
    /// task per slot on the Home source pool, and digests each slot once it is
    /// filled. A single thread copying from the page cache slows to about half
    /// speed when the file's pages sit on another socket, so the slots of a
    /// window are read concurrently. Local multi-slot reads share one admitted
    /// descriptor until the scoped workers join; fallback reads revalidate. The
    /// window ends at the first short slot (EOF) and later slots are never
    /// exported; the first failing slot in file order decides the error.
    #[allow(clippy::too_many_arguments)]
    fn read_source(
        &self,
        window: Option<HixlReadWindow>,
        peer: &str,
        access: &PresentedRootAccess,
        file: &RemoteFile,
        offset: u64,
        slots: Vec<&mut [u8]>,
        slot_bytes: usize,
        checksum: SlotChecksum,
    ) -> Result<(usize, Vec<Vec<u8>>), Status> {
        let fill = |index: usize, out: &mut [u8]| -> Result<(usize, Vec<u8>), Status> {
            let start = index
                .checked_mul(slot_bytes)
                .and_then(|relative| u64::try_from(relative).ok())
                .and_then(|relative| offset.checked_add(relative))
                .ok_or_else(|| Status::internal("OwnerFs HIXL source offset overflow"))?;
            let mut filled = 0;
            while filled < out.len() {
                let position = start
                    .checked_add(filled as u64)
                    .ok_or_else(|| Status::internal("OwnerFs HIXL source offset overflow"))?;
                let read = match &window {
                    Some(window) => window.read_at(position, &mut out[filled..]),
                    None => self.source.read_positional(
                        peer,
                        access,
                        file,
                        position,
                        &mut out[filled..],
                    ),
                }
                .map_err(error_to_status)?;
                if read == 0 {
                    break;
                }
                if read > out.len() - filled {
                    return Err(Status::internal("OwnerFs source read exceeded its buffer"));
                }
                filled += read;
                // A short direct read can end on an unaligned file tail. Do
                // not turn it into EINVAL by retrying the remaining suffix.
                if window.as_ref().is_some_and(HixlReadWindow::is_direct) {
                    break;
                }
            }
            Ok((filled, checksum.digest(&out[..filled])))
        };
        let capacities = slots.iter().map(|slot| slot.len()).collect::<Vec<_>>();
        let results = map_source_slots(slots, fill);
        let mut filled = 0;
        let mut checksums = Vec::with_capacity(results.len());
        for (index, result) in results.into_iter().enumerate() {
            let (read, digest) =
                result.ok_or_else(|| Status::internal("OwnerFs HIXL slot read did not run"))??;
            if read > 0 {
                checksums.push(digest);
            }
            filled += read;
            if read < capacities[index] {
                break;
            }
        }
        Ok((filled, checksums))
    }

    fn release_blocking(
        &self,
        peer: &str,
        request: OwnerReleaseHixlReadRequest,
    ) -> Result<OwnerReleaseHixlReadReply, Status> {
        let outcome = release_outcome(&request)?;
        let mut registry = self.lock_registry()?;
        registry.expire_sessions();
        self.quarantine_pending(&mut registry, false)?;
        if outcome != HixlReleaseOutcome::Unknown
            && request.session_id < registry.next_session
            && !registry.sessions.contains_key(&request.session_id)
            && self
                .provider
                .lane_infos()
                .iter()
                .any(|lane| lane.generation == request.engine_generation)
        {
            // Within an engine generation, IDs are never reused and issued
            // sessions leave the registry only after all published slots drain.
            // This is a terminal acknowledgement, not a release of live memory.
            return Ok(OwnerReleaseHixlReadReply {
                consumed: true,
                already_released: true,
                session_retired: true,
            });
        }
        self.release_locked(&mut registry, peer, &request, outcome)
    }

    /// Applies the release a prepare carries for the previous read of its
    /// session. It runs before admission, so a refused prepare still frees
    /// those slots; a replayed prepare finds the release tombstone.
    fn apply_prior_release(
        &self,
        registry: &mut Registry,
        peer: &str,
        session_id: u64,
        release: Option<&OwnerReleaseHixlReadRequest>,
    ) -> Result<(), Status> {
        let Some(release) = release else {
            return Ok(());
        };
        if release.session_id != session_id {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL prior release names another session",
            ));
        }
        let started = Instant::now();
        let released = release_outcome(release)
            .and_then(|outcome| self.release_locked(registry, peer, release, outcome));
        self.observe(Operation::Release, started, released.is_ok());
        released.map(|_| ())
    }

    fn release_locked(
        &self,
        registry: &mut Registry,
        peer: &str,
        request: &OwnerReleaseHixlReadRequest,
        outcome: HixlReleaseOutcome,
    ) -> Result<OwnerReleaseHixlReadReply, Status> {
        let mut release_error = None;
        let mut pinned_lane = None;
        let reply = {
            let session = registry.session_mut(request.session_id, peer)?;
            if session.tombstones.matches(request) {
                session.last_used = Instant::now();
                OwnerReleaseHixlReadReply {
                    consumed: true,
                    already_released: true,
                    session_retired: false,
                }
            } else {
                let Some(record) = session.reads.get_mut(&request.read_id) else {
                    return session.retire_unpublished_read(request, outcome);
                };
                if record.admitted.engine_generation() != request.engine_generation {
                    return Err(Status::permission_denied(
                        "OwnerFs HIXL release engine identity does not match",
                    ));
                }
                if outcome != HixlReleaseOutcome::Unknown && record.native_outcome_unknown {
                    return Err(coded_status(
                        afs_error::NODE_TRANSFER_INVALID,
                        "OwnerFs HIXL read has an unknown native transfer outcome",
                    ));
                }
                session.last_used = Instant::now();
                if outcome == HixlReleaseOutcome::Unknown {
                    record.native_outcome_unknown = true;
                    pinned_lane = Some(record.lane_id);
                    OwnerReleaseHixlReadReply::default()
                } else {
                    let lane_id = record.lane_id;
                    let slots = record
                        .admitted
                        .slots()
                        .iter()
                        .map(|slot| (slot.slot_id, slot.slot_generation))
                        .collect();
                    // SAFETY: publication consumed all writable guards; the authenticated reader
                    // identified this read generation and confirmed a terminal outcome for the group.
                    if let Err(error) = unsafe { self.provider.release_exports(lane_id, slots) } {
                        release_error = Some(runtime_status(error));
                        pinned_lane = Some(lane_id);
                    }
                    if release_error.is_none() {
                        session.reads.remove(&request.read_id);
                        session.record_read_release(request);
                        OwnerReleaseHixlReadReply {
                            consumed: true,
                            already_released: false,
                            session_retired: false,
                        }
                    } else {
                        OwnerReleaseHixlReadReply::default()
                    }
                }
            }
        };
        if let Some(lane) = pinned_lane {
            self.quarantine_lane(registry, lane)?;
        }
        if let Some(status) = release_error {
            return Err(status);
        }
        Ok(reply)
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
            // Only issued grants that no longer own slots can leave the registry.
            // There is no live state to mutate or release.
            true
        } else {
            let session =
                registry.bound_session(request.session_id, peer, &request.home_session_id)?;
            session.closed = true;
            session.last_used = Instant::now();
            !session.has_pending_slots()
        };
        self.quarantine_pending(&mut registry, false)?;
        Ok(OwnerCloseHixlReply { drained })
    }

    fn quarantine_pending(&self, registry: &mut Registry, force: bool) -> Result<(), Status> {
        // In a multi-lane group a closed session only implicates the lanes
        // with unresolved records. Failed retention leaves those lanes fenced.
        let has_closed_pending = registry.has_closed_pending_slots();
        if !force && !registry.admission_frozen && self.lane_count > 1 {
            if !has_closed_pending {
                return Ok(());
            }
            for lane in registry.closed_uncertain_lanes() {
                if !registry.lane_quarantines.contains_key(&lane) {
                    let _ = self.quarantine_lane(registry, lane);
                }
            }
            return Ok(());
        }
        // A frozen registry whose runtime quarantine failed keeps retrying it,
        // even when the trigger was a forced one with no closed session.
        let retry = registry.admission_frozen && !registry.runtime_quarantined;
        if !force && !retry && !has_closed_pending {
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
    request: &OwnerPrepareBatchHixlRequest,
    slot_bytes: usize,
    max_slots: usize,
) -> BatchPlan {
    let start = names.partition_point(|name| name.as_bytes() < request.anchor_name.as_slice());
    let mut plan = BatchPlan::default();
    let mut files = 0_u32;
    for name in &names[start..] {
        if files == request.max_files {
            plan.next = name.as_bytes().to_vec();
            break;
        }
        // An entry that vanished or cannot be examined is skipped like any
        // other ineligible entry; the reader reads it on its own path.
        let Ok(Some(entry)) = directory.stat(name) else {
            continue;
        };
        if entry.size <= request.min_file_bytes || entry.size > request.max_file_bytes {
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

/// Fills every planned slot on the Home source pool and digests its used
/// prefix. Returns, per slot, the digest and which files were read whole.
fn fill_batch_slots(
    directory: &dyn OwnerBatchDirectory,
    plan: &BatchPlan,
    buffers: Vec<&mut [u8]>,
    checksum: SlotChecksum,
) -> Vec<(Vec<u8>, Vec<bool>)> {
    let fill = |index: usize, out: &mut [u8]| {
        let slot = &plan.slots[index];
        let whole = slot
            .files
            .iter()
            .map(|file| {
                let Some(region) = file
                    .offset
                    .checked_add(file.length)
                    .and_then(|end| out.get_mut(file.offset..end))
                else {
                    return false;
                };
                let read_whole = read_batch_file(directory, file, region).is_some();
                if !read_whole {
                    region.fill(0);
                }
                read_whole
            })
            .collect::<Vec<_>>();
        let used = slot.used.min(out.len());
        (checksum.digest(&out[..used]), whole)
    };
    map_source_slots(buffers, fill)
        .into_iter()
        .zip(&plan.slots)
        .map(|(result, slot)| result.unwrap_or_else(|| (Vec::new(), vec![false; slot.files.len()])))
        .collect()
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

/// The outcome of a release, rejected when its identity is incomplete.
fn release_outcome(request: &OwnerReleaseHixlReadRequest) -> Result<HixlReleaseOutcome, Status> {
    let outcome = HixlReleaseOutcome::try_from(request.outcome).map_err(|_| {
        coded_status(
            afs_error::NODE_TRANSFER_INVALID,
            "HIXL release outcome is unknown",
        )
    })?;
    if request.session_id == 0
        || request.read_id.is_empty()
        || request.read_id.len() > MAX_OWNER_HIXL_READ_ID_BYTES
        || request.engine_generation == 0
        || outcome == HixlReleaseOutcome::Unspecified
        || (outcome == HixlReleaseOutcome::NotSubmitted && request.content_validated)
    {
        return Err(coded_status(
            afs_error::NODE_TRANSFER_INVALID,
            "OwnerFs HIXL release identity is incomplete",
        ));
    }
    Ok(outcome)
}

pub(crate) use super::hixl::unsupported_status;

#[derive(Default)]
struct Registry {
    // Native mappings survive Close, session rotation, and idle expiry. Only the
    // authenticated reader that owns this link can acknowledge its Disconnect.
    inbound: HashMap<u64, (String, String, u32, u64)>,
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
            session.tombstones.expire(now);
        }
        self.sessions.retain(|_, session| {
            !(session.closed
                && !session.has_pending_slots()
                && session.preparing_reads.is_empty()
                && session.tombstones.is_empty()
                && now.duration_since(session.last_used) >= OWNER_HIXL_SESSION_TTL)
        });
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

    fn closed_uncertain_lanes(&self) -> HashSet<usize> {
        self.sessions
            .values()
            .filter(|session| session.closed)
            .flat_map(|session| {
                session.reads.values().map(|read| read.lane_id).chain(
                    session
                        .writes
                        .values()
                        .filter(|write| write.needs_quarantine())
                        .filter_map(write::WriteRecord::lane_id),
                )
            })
            .collect()
    }

    fn has_closed_pending_slots(&self) -> bool {
        self.sessions
            .values()
            .any(|session| session.closed && session.has_uncertain_slots())
    }

    fn next_session_id(&mut self) -> Result<u64, Status> {
        next_session_id(
            &mut self.next_session,
            "OwnerFs HIXL session id space exhausted",
        )
    }

    fn active_slot_count(&self) -> usize {
        self.sessions
            .values()
            .map(|session| session.slot_count(None))
            .sum()
    }

    fn lane_slot_count(&self, lane: usize) -> usize {
        self.sessions
            .values()
            .map(|session| session.slot_count(Some(lane)))
            .sum()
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

    /// A session that may still admit a new prepare.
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

struct PreparingReadId {
    attempts: usize,
    released: bool,
}

struct Session {
    link_issued: bool,
    peer: String,
    home_session_id: String,
    lanes: Vec<EngineInfo>,
    closed: bool,
    last_used: Instant,
    reads: HashMap<String, ReadRecord>,
    preparing_reads: HashMap<String, PreparingReadId>,
    preparing_count: usize,
    writes: HashMap<String, write::WriteRecord>,
    cancelled_successors: HashMap<String, u64>,
    tombstones: Tombstones,
    checksum: SlotChecksum,
}

impl Session {
    fn has_pending_slots(&self) -> bool {
        !self.reads.is_empty() || self.writes.values().any(|write| write.slot_count() != 0)
    }

    fn has_uncertain_slots(&self) -> bool {
        !self.reads.is_empty()
            || self
                .writes
                .values()
                .any(write::WriteRecord::needs_quarantine)
    }

    fn slot_count(&self, lane: Option<usize>) -> usize {
        let reads: usize = self
            .reads
            .values()
            .filter(|read| lane.is_none_or(|lane| read.lane_id == lane))
            .map(|read| read.admitted.slots().len())
            .sum();
        let writes: usize = self
            .writes
            .values()
            .filter(|write| lane.is_none_or(|lane| write.lane_id() == Some(lane)))
            .map(write::WriteRecord::slot_count)
            .sum();
        reads + writes
    }

    fn prepare_slot_bytes(&self, lane_id: usize, slot_bytes: u64) -> Result<usize, Status> {
        let lane_bytes = self
            .lanes
            .get(lane_id)
            .map(|lane| lane.window_bytes)
            .filter(|bytes| *bytes != 0)
            .ok_or_else(|| {
                coded_status(
                    afs_error::NODE_TRANSFER_INVALID,
                    "OwnerFs HIXL lane is not negotiated",
                )
            })?;
        usize::try_from(slot_bytes)
            .ok()
            .filter(|bytes| (1..=lane_bytes).contains(bytes))
            .ok_or_else(|| {
                coded_status(
                    afs_error::NODE_TRANSFER_INVALID,
                    "OwnerFs HIXL slot size is outside the lane window",
                )
            })
    }

    fn replay_window(
        &self,
        request: &OwnerPrepareReadHixlRequest,
    ) -> Result<Option<OwnerPrepareReadHixlReply>, Status> {
        match self
            .reads
            .get(&request.read_id)
            .map(|record| &record.admitted)
        {
            Some(Admitted::Window {
                request: admitted,
                reply,
            }) if admitted == request => Ok(Some(reply.clone())),
            Some(_) => Err(prepare_replay_mismatch()),
            None => Ok(None),
        }
    }

    fn replay_batch(
        &self,
        request: &OwnerPrepareBatchHixlRequest,
    ) -> Result<Option<OwnerPrepareBatchHixlReply>, Status> {
        match self
            .reads
            .get(&request.read_id)
            .map(|record| &record.admitted)
        {
            Some(Admitted::Batch {
                request: admitted,
                reply,
            }) if admitted == request => Ok(Some(reply.clone())),
            Some(_) => Err(prepare_replay_mismatch()),
            None => Ok(None),
        }
    }

    /// NotSubmitted can arrive before its Prepare or while it is filling slots.
    /// The authenticated session and negotiated Home generation fence that ID
    /// under the same registry lock that publishes prepared slots.
    fn retire_unpublished_read(
        &mut self,
        request: &OwnerReleaseHixlReadRequest,
        outcome: HixlReleaseOutcome,
    ) -> Result<OwnerReleaseHixlReadReply, Status> {
        if outcome != HixlReleaseOutcome::NotSubmitted || self.tombstones.contains(&request.read_id)
        {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_INVALID,
                "OwnerFs HIXL release does not identify an admitted read or matching release",
            ));
        }
        if !self
            .lanes
            .iter()
            .any(|lane| lane.generation == request.engine_generation)
        {
            return Err(Status::permission_denied(
                "OwnerFs HIXL release engine identity does not match",
            ));
        }
        self.last_used = Instant::now();
        self.record_read_release(request);
        Ok(OwnerReleaseHixlReadReply {
            consumed: true,
            already_released: false,
            session_retired: false,
        })
    }

    fn record_read_release(&mut self, request: &OwnerReleaseHixlReadRequest) {
        if let Some(preparing) = self.preparing_reads.get_mut(&request.read_id) {
            preparing.released = true;
        }
        self.tombstones.insert(request);
    }

    fn start_prepare(&mut self, read_id: &str) -> Result<(), Status> {
        if self.tombstones.contains(read_id)
            || self
                .preparing_reads
                .get(read_id)
                .is_some_and(|read| read.released)
        {
            return Err(read_already_released());
        }
        // Opaque legacy IDs cannot be distinguished from an evicted cancellation.
        // Only workers already registered before eviction may finish.
        if self.tombstones.evicted_not_submitted {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_UNAVAILABLE,
                "OwnerFs HIXL session no longer covers abandoned read IDs",
            ));
        }
        if self.preparing_count >= MAX_OWNER_HIXL_PREPARING_READS_PER_SESSION {
            return Err(coded_status(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "OwnerFs HIXL session has too many active read prepares",
            ));
        }
        let preparing = self
            .preparing_reads
            .entry(read_id.to_owned())
            .or_insert(PreparingReadId {
                attempts: 0,
                released: false,
            });
        preparing.attempts += 1;
        self.preparing_count += 1;
        self.last_used = Instant::now();
        Ok(())
    }

    fn finish_prepare(&mut self, read_id: &str) {
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.preparing_reads.entry(read_id.to_owned())
        {
            self.preparing_count -= 1;
            if entry.get().attempts == 1 {
                entry.remove();
            } else {
                entry.get_mut().attempts -= 1;
            }
        }
    }

    fn check_preparing_read(&self, read_id: &str) -> Result<(), Status> {
        match self.preparing_reads.get(read_id) {
            Some(preparing) if !preparing.released => Ok(()),
            Some(_) => Err(read_already_released()),
            None => Err(Status::internal(
                "OwnerFs HIXL active read registration is missing",
            )),
        }
    }
}

fn read_already_released() -> Status {
    coded_status(
        afs_error::NODE_TRANSFER_INVALID,
        "OwnerFs HIXL read was already released",
    )
}

fn prepare_replay_mismatch() -> Status {
    coded_status(
        afs_error::NODE_TRANSFER_INVALID,
        "OwnerFs HIXL replay differs from the admitted prepare",
    )
}

/// Describes the initialized prefix of a reserved slot for the peer.
fn export_descriptor(
    reservation: &PendingExport<'_>,
    length: usize,
    checksum: Vec<u8>,
) -> OwnerHixlSlot {
    let window = reservation.window();
    OwnerHixlSlot {
        slot_id: window.slot_id,
        slot_generation: window.generation,
        address: window.address,
        length: length as u64,
        checksum,
    }
}

struct ReadRecord {
    admitted: Admitted,
    lane_id: usize,
    native_outcome_unknown: bool,
}

/// The admitted prepare a read id answers on replay.
enum Admitted {
    Probe {
        request: afs_protocol::node_data::OwnerProbeHixlRequest,
        reply: OwnerPrepareReadHixlReply,
        local_address: usize,
    },
    Window {
        request: OwnerPrepareReadHixlRequest,
        reply: OwnerPrepareReadHixlReply,
    },
    Batch {
        request: OwnerPrepareBatchHixlRequest,
        reply: OwnerPrepareBatchHixlReply,
    },
}

impl Admitted {
    fn slots(&self) -> &[OwnerHixlSlot] {
        match self {
            Self::Window { reply, .. } | Self::Probe { reply, .. } => &reply.slots,
            Self::Batch { reply, .. } => &reply.slots,
        }
    }

    fn engine_generation(&self) -> u64 {
        match self {
            Self::Window { reply, .. } | Self::Probe { reply, .. } => reply.engine_generation,
            Self::Batch { reply, .. } => reply.engine_generation,
        }
    }
}

struct ReleaseTombstone {
    engine_generation: u64,
    outcome: i32,
    content_validated: bool,
    inserted_at: Instant,
}

#[derive(Default)]
struct Tombstones {
    by_read: HashMap<String, ReleaseTombstone>,
    order: VecDeque<String>,
    evicted_not_submitted: bool,
}

impl Tombstones {
    fn is_empty(&self) -> bool {
        self.by_read.is_empty()
    }

    fn contains(&self, read_id: &str) -> bool {
        self.by_read.contains_key(read_id)
    }

    fn expire(&mut self, now: Instant) {
        while let Some(read_id) = self.order.front() {
            let expired = self.by_read.get(read_id).is_none_or(|entry| {
                now.duration_since(entry.inserted_at) >= OWNER_HIXL_SESSION_TTL
            });
            if !expired {
                break;
            }
            self.evict_oldest();
        }
    }

    fn matches(&self, request: &OwnerReleaseHixlReadRequest) -> bool {
        self.by_read.get(&request.read_id).is_some_and(|entry| {
            entry.engine_generation == request.engine_generation
                && entry.outcome == request.outcome
                && entry.content_validated == request.content_validated
        })
    }

    fn insert(&mut self, request: &OwnerReleaseHixlReadRequest) {
        if self.by_read.contains_key(&request.read_id) {
            return;
        }
        self.by_read.insert(
            request.read_id.clone(),
            ReleaseTombstone {
                engine_generation: request.engine_generation,
                outcome: request.outcome,
                content_validated: request.content_validated,
                inserted_at: Instant::now(),
            },
        );
        self.order.push_back(request.read_id.clone());
        while self.order.len() > MAX_OWNER_HIXL_RELEASE_TOMBSTONES {
            self.evict_oldest();
        }
    }

    fn evict_oldest(&mut self) {
        if let Some(read_id) = self.order.pop_front()
            && let Some(entry) = self.by_read.remove(&read_id)
        {
            self.evicted_not_submitted |= entry.outcome == HixlReleaseOutcome::NotSubmitted as i32;
        }
    }
}

#[cfg(test)]
mod receipt_tests;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;
