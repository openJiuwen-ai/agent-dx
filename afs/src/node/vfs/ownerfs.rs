//! OwnerFs：可修改、以根归属和计算亲和为核心的文件后端。
//!
//! 一级目录是 OwnerFs 的授权单位；根内文件仍是本机普通文件。本地 Home
//! 热路径只检查已缓存的 RootGrant，然后直接调用 LocalFs，不把每次写转换为
//! Chunk，也不逐写访问 Meta。远端/P2P 后续复用相同文件身份与句柄语义。

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    ffi::{CString, OsStr, OsString},
    fs, io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            ffi::{OsStrExt, OsStringExt},
            fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};

#[cfg(test)]
use std::collections::BTreeMap;

use afs_error::{Error, Result};
use fuser::Notifier;

use self::root::{PresentedRootAccess, RootGrant, RootId, RootManager, RootRight};
use super::{
    Backend, WriteAdmissionMode,
    locks::{LockError, LockRequest, LockTable, LockTableLimits, LockWaiterId, LockWaiterOutcome},
    types::{
        AttributeChange, BackendInode, CreatedFile, DirectoryEntry, DirectoryHandle, Entry,
        FileAttributes, FileHandle, FileKind, FileLockConflict, FileLockKind, FileLockOwner,
        FileLockType, FilesystemCapacity, OpenOptions, ReadRequest, ReleaseKind, RenameFlags,
        RequestContext, SetAttrOptions, SpecialFileKind, SyncMode, WriteOptions,
    },
};
use crate::node::storage::{
    DirectoryHandle as StorageDirectoryHandle, FileHandle as StorageFileHandle, FileStore, LocalFs,
    OpenSpec, RenameMode, StoragePath,
};

pub(in crate::node) mod bind_mount;
pub mod catalog;
mod copy;
pub mod files;

/// Largest read-only file that can return its contents with OPEN.
pub(crate) const OPEN_PREFETCH_LIMIT: u64 = 4096;
pub(crate) mod fuse_policy;
mod hixl_read;
mod mount_manager;
mod native_home;
/// ext4 project-quota 内核封装；`pub(crate)` 供 Node 装配注入配额设置。
pub(crate) mod quota;
pub mod remote;
pub mod root;

pub(crate) use hixl_read::HixlReadWindow;
pub(crate) use native_home::HomeExportAuthority;
#[cfg(test)]
pub(crate) use native_home::{
    DirectoryIdentity as NativeHomeDirectoryIdentity,
    NamespaceIdentity as NativeHomeNamespaceIdentity,
};

#[cfg(test)]
mod identity_index_perf;
#[cfg(test)]
mod structural_index_invariants;
#[cfg(test)]
mod structural_index_perf;

#[cfg(test)]
pub(crate) mod native_home_tests;
#[cfg(test)]
mod subtree_index_invariants;
#[cfg(test)]
mod subtree_index_perf;

const OWNERFS_ROOT_INODE: u64 = 1;

/// OwnerFs backend entry. `new()` remains an unsupported skeleton for the
/// current VFS bootstrap; `new_local()` is the real local implementation used
/// by tests and later Node startup wiring.
pub struct OwnerFs {
    workspace_defaults: Option<crate::config::WorkspaceDefaults>,
    local: Option<Arc<LocalOwnerFs>>,
    private_cache: Arc<Mutex<PrivateFuseCache>>,
    mount_manager: Option<Arc<mount_manager::MountManager>>,
}

// Kernel page/attribute cache is profitable only while this node is the sole
// reader/writer of a Home root. First authenticated peer access invalidates all
// known FUSE inodes before granting that access. The state stays shared for the
// rest of this daemon session; there is no speculative switch back to private.
struct PrivateFuseCache {
    shared_roots: HashSet<RootId>,
    notifier: Option<Notifier>,
    next_fuse_ino: u64,
    native_home_eligible: bool,
    native_home_roots: HashMap<RootId, native_home::NativeRootRef>,
}

impl PrivateFuseCache {
    /// True only when this node is the sole observer of the root: it holds the
    /// active local grant and no peer has ever been admitted to it.
    ///
    /// A local grant only says this node may write. A peer read grant is
    /// admitted through `validate_peer`, which records the root here and never
    /// reverts for the rest of the daemon session, so this is the conservative
    /// answer to "could somebody else observe this file". Both the attribute TTL
    /// and the close-time sync decision must use this one predicate: they used to
    /// disagree, and that disagreement let a shared root skip the close sync.
    fn root_is_exclusive(&self, roots: &RootManager, root_id: &RootId) -> bool {
        roots.has_active_local_root(root_id) && !self.shared_roots.contains(root_id)
    }

    fn new() -> Self {
        Self::with_native_home_eligibility(false)
    }

    fn with_native_home_eligibility(native_home_eligible: bool) -> Self {
        Self {
            shared_roots: HashSet::new(),
            notifier: None,
            next_fuse_ino: 4,
            native_home_eligible,
            native_home_roots: HashMap::new(),
        }
    }

    /// D4: root 删除后移除共享缓存策略与 native home 索引。幂等：root 不在
    /// 任一集合中时无操作。
    fn remove_root(&mut self, root_id: &RootId) {
        self.shared_roots.remove(root_id);
        self.native_home_roots.remove(root_id);
    }
}

impl Default for OwnerFs {
    fn default() -> Self {
        Self::new()
    }
}

fn resolve_workspace_defaults(
    defaults: Option<&crate::config::WorkspaceDefaults>,
) -> Result<(u32, u32)> {
    defaults
        .ok_or_else(|| {
            Error::coded(
                afs_error::CONFIG_INVALID,
                "workspace defaults not configured",
            )
        })?
        .resolve()
}

impl OwnerFs {
    pub(crate) fn with_workspace_defaults(
        mut self,
        defaults: crate::config::WorkspaceDefaults,
    ) -> Self {
        self.workspace_defaults = Some(defaults);
        self
    }

    pub(crate) fn workspace_defaults(&self) -> Result<(u32, u32)> {
        resolve_workspace_defaults(self.workspace_defaults.as_ref())
    }

    pub(crate) fn reserve_workspace(&self, name: &OsStr) -> Result<root::RootReservation> {
        self.require_local()?.roots.reserve_workspace(name)
    }

    /// Attributes of a workspace root on this Home.
    pub(crate) fn workspace_attributes(
        &self,
        id: &RootId,
        epoch: u64,
    ) -> Result<(FileAttributes, bool)> {
        self.require_local()?.workspace_attributes(id, epoch)
    }

    /// Disk hard-quota accounting of a workspace on this Home, for callers that
    /// already hold Meta's authoritative location (the local workspace API).
    /// `None` means the workspace has no quota; the limit is authoritative in
    /// Meta, the used bytes come from the kernel project-quota accounting.
    ///
    /// 调用方已拿到 Meta 快照，因此这里不再重复 `lookup_root`：两次查询之间
    /// 若发生删除重建，第二份快照会指向另一代次并把一次普通查询变成错误。
    /// 远端 API 节点只有 root id 与 epoch，走 `OwnerFsPeerExecutor` 的同名
    /// 方法（必须自己取一次 Meta）。
    pub(crate) fn workspace_quota_at(
        &self,
        location: &root::RootLocation,
    ) -> Result<Option<root::QuotaState>> {
        self.require_local()?.workspace_quota_at(location)
    }

    /// 5.5 动态调额（Home 侧执行，调用方已持有 Meta 权威位置）：内核先生效
    /// 并读回校验，再持久化 Meta；`None` 表示该 workspace 未启用配额。
    pub(crate) fn update_workspace_quota_at(
        &self,
        location: &root::RootLocation,
        limit: u64,
    ) -> Result<Option<root::QuotaState>> {
        self.require_local()?
            .update_workspace_quota_at(location, limit)
    }

    pub(crate) fn maintain_workspace_deletions(&self) -> Result<()> {
        let local = self.require_local()?;
        // Same cleanup as a foreground delete, run under the same workspace lock.
        local
            .roots
            .finish_isolated_roots(|id, epoch| local.retire_root_state(id, Some(epoch), None))?;
        // Isolate tombstoned data that startup could not move, then reclaim
        // trash and clear the tombstones of generations confirmed gone.
        local.roots.retry_pending_tombstones()?;
        local.roots.collect_trash()?;
        Ok(())
    }

    pub(crate) fn delete_workspace(&self, location: &root::RootLocation) -> Result<()> {
        self.require_local()?.delete_workspace(location)
    }

    #[must_use]
    pub fn new() -> Self {
        Self {
            workspace_defaults: None,
            local: None,
            private_cache: Arc::new(Mutex::new(PrivateFuseCache::new())),
            mount_manager: None,
        }
    }

    /// Construct the local Home implementation.
    ///
    /// Node startup should pass the same `LocalFs` root used by `RootManager`.
    /// OwnerFs never stores Meta directly; all coarse authority is behind
    /// RootManager, and file operations receive only short-lived `RootUse`s.
    #[must_use]
    pub fn new_local(roots: Arc<RootManager>, disk: Arc<LocalFs>) -> Self {
        Self::new_local_with_native_home_eligibility(roots, disk, None, false, false)
    }

    /// Construct OwnerFs with B-side remote dispatch enabled.
    ///
    /// `peer_forward_o_direct` preserves read-only peer opens' `O_DIRECT` on Home.
    #[must_use]
    pub fn new_local_with_remote(
        roots: Arc<RootManager>,
        disk: Arc<LocalFs>,
        remote_factory: Arc<dyn RemoteFilesFactory>,
        peer_forward_o_direct: bool,
    ) -> Self {
        Self::new_local_with_native_home_eligibility(
            roots,
            disk,
            Some(remote_factory),
            false,
            peer_forward_o_direct,
        )
    }

    /// Construct an explicitly native-Home-eligible OwnerFs with remote dispatch.
    ///
    /// This is a bounded experimental admission path for the managed container
    /// workspace caller. Ordinary constructors remain native-ineligible.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn new_local_native_eligible_with_remote(
        roots: Arc<RootManager>,
        disk: Arc<LocalFs>,
        remote_factory: Arc<dyn RemoteFilesFactory>,
    ) -> Self {
        Self::new_local_with_native_home_eligibility(roots, disk, Some(remote_factory), true, false)
    }

    /// Construct an OwnerFs with a MountManager for multi-workspace bind mount.
    ///
    /// `egress_root` is the administrator-configured native path whose children
    /// receive workspace bind targets (D1). After wrapping the result in `Arc`,
    /// call `mount_manager().attach_owner(&arc)` to complete wiring.
    #[must_use]
    pub(crate) fn new_local_with_mount_manager(
        roots: Arc<RootManager>,
        disk: Arc<LocalFs>,
        remote_factory: Arc<dyn RemoteFilesFactory>,
        egress_root: PathBuf,
        peer_forward_o_direct: bool,
    ) -> Self {
        let private_cache = Arc::new(Mutex::new(PrivateFuseCache::with_native_home_eligibility(
            true,
        )));
        let mount_manager = Arc::new(mount_manager::MountManager::new(Some(egress_root)));
        Self {
            workspace_defaults: None,
            local: Some(Arc::new(LocalOwnerFs::new(
                roots,
                disk,
                Some(remote_factory),
                private_cache.clone(),
                peer_forward_o_direct,
                Some(mount_manager.clone()),
            ))),
            private_cache,
            mount_manager: Some(mount_manager),
        }
    }

    fn new_local_with_native_home_eligibility(
        roots: Arc<RootManager>,
        disk: Arc<LocalFs>,
        remote_factory: Option<Arc<dyn RemoteFilesFactory>>,
        native_home_eligible: bool,
        peer_forward_o_direct: bool,
    ) -> Self {
        let private_cache = Arc::new(Mutex::new(PrivateFuseCache::with_native_home_eligibility(
            native_home_eligible,
        )));
        Self {
            workspace_defaults: None,
            local: Some(Arc::new(LocalOwnerFs::new(
                roots,
                disk,
                remote_factory,
                private_cache.clone(),
                peer_forward_o_direct,
                None,
            ))),
            private_cache,
            mount_manager: None,
        }
    }

    /// Returns the MountManager if multi-workspace bind mount is enabled.
    pub(in crate::node) fn mount_manager(&self) -> Option<&Arc<mount_manager::MountManager>> {
        self.mount_manager.as_ref()
    }

    /// Shut down all active bind mounts. Called from Node shutdown.
    pub(crate) fn mount_manager_shutdown(&self) {
        if let Some(mm) = &self.mount_manager {
            mm.shutdown();
        }
    }

    #[cfg(test)]
    fn new_local_native_home_for_tests(roots: Arc<RootManager>, disk: Arc<LocalFs>) -> Self {
        Self::new_local_with_native_home_eligibility(roots, disk, None, true, false)
    }

    /// The mount owns the notifier. Register it before the peer service starts
    /// accepting requests so first share can invalidate private kernel cache.
    pub fn register_fuse_notifier(&self, notifier: Notifier) {
        self.private_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .notifier = Some(notifier);
    }

    pub(crate) fn remember_fuse_inode(&self, ino: u64) {
        let mut cache = self
            .private_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.next_fuse_ino = cache.next_fuse_ino.max(ino.saturating_add(1));
    }

    /// An existing inode whose Home is this node uses a local file handle.
    /// This differs from the private-cache decision: another node may be
    /// sharing the root while this node still reads its own ordinary file.
    pub(crate) fn is_local_inode(&self, inode: BackendInode) -> bool {
        self.local
            .as_ref()
            .and_then(|local| local.private_root_for_inode(inode.value))
            .is_some()
    }

    /// Periodic Home-side cleanup for peer process sessions that Meta has
    /// authoritatively expired or replaced. Meta errors retain every handle.
    /// This runs off the FUSE/data hot path.
    pub fn reap_expired_peer_sessions(&self) -> Result<usize> {
        let local = self.require_local()?;
        let mut first_error = local.retry_pending_remote_lock_cleanup().err();
        if let Err(error) = local.reap_lock_authorities() {
            first_error.get_or_insert(error);
        }
        let mut reclaimed = 0;
        for (node_id, session_id) in local.peer_handle_sessions()? {
            match local.roots.current_node_session(&node_id) {
                Ok(current) if current.as_deref() != Some(&session_id) => {
                    match local.reap_peer_session(&node_id, &session_id) {
                        Ok(count) => reclaimed += count,
                        Err(error) => {
                            first_error.get_or_insert(error);
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(reclaimed), Err)
    }

    /// Hold the cache lock through the FUSE reply. Otherwise a peer could
    /// invalidate, then a delayed local reply could reintroduce a private TTL.
    pub(crate) fn with_fuse_cache_policy<T>(
        &self,
        inode: BackendInode,
        reply: impl FnOnce(Duration, bool) -> T,
    ) -> T {
        let cache = self
            .private_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.native_home_eligible {
            return reply(Duration::ZERO, false);
        }
        // The synthetic mount root is not a materialised inode record, so the
        // per-inode root lookup cannot classify it and every path walk would
        // fall back to a zero attribute TTL. It is this node's own namespace
        // directory, so give it the same one second freshness bound the
        // workspace root directories already get.
        let private = if inode.value == OWNERFS_ROOT_INODE {
            true
        } else {
            self.local.as_ref().is_some_and(|local| {
                local
                    .private_root_for_inode(inode.value)
                    .is_some_and(|id| cache.root_is_exclusive(&local.roots, &id))
            })
        };
        let ttl = if private {
            ownerfs_cache_ttl()
        } else {
            Duration::ZERO
        };
        reply(ttl, private)
    }

    fn require_local(&self) -> Result<&LocalOwnerFs> {
        self.local.as_deref().ok_or_else(|| {
            Error::coded(
                afs_error::NODE_VFS_UNIMPLEMENTED,
                "OwnerFs local file operations are not wired in this VFS instance",
            )
        })
    }

    /// Build a Home-side file executor for the P2P OwnerFiles service.
    ///
    /// The RPC adapter remains responsible for Proto conversion and channel
    /// authentication. This executor accepts only business types and reuses the
    /// same local file table as FUSE, so opened remote handles keep old-file FD
    /// semantics across unlink/recreate.
    pub fn peer_executor(&self) -> Result<OwnerFsPeerExecutor> {
        let local = self.local.as_ref().cloned().ok_or_else(|| {
            Error::coded(
                afs_error::NODE_VFS_UNIMPLEMENTED,
                "OwnerFs local file operations are not wired in this VFS instance",
            )
        })?;
        Ok(OwnerFsPeerExecutor {
            local,
            workspace_defaults: self.workspace_defaults.clone(),
        })
    }

    #[cfg(test)]
    fn root_manager(&self) -> Result<Arc<RootManager>> {
        Ok(self.require_local()?.roots.clone())
    }
}

/// Home-side OwnerFs executor used by node-to-node RPC handlers.
///
/// Each path operation validates the presented root grant once through
/// `RootManager`; the hot file action then runs against ordinary local files.
/// Open handles are encoded as opaque little-endian `u64` values scoped to this
/// afs-node process session. They become stale after release or process restart.
#[derive(Clone)]
pub struct OwnerFsPeerExecutor {
    workspace_defaults: Option<crate::config::WorkspaceDefaults>,
    local: Arc<LocalOwnerFs>,
}

/// A Home directory opened for one OwnerFs HIXL batch prepare. It keeps the
/// root admitted until dropped, so a root drain waits for the prepare.
pub struct PeerBatchDirectory {
    directory: crate::node::storage::localfs::LocalDirectory,
    _root_use: root::RootUse,
}

/// Change stamp of the directory descriptor opened for a batch prepare.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PeerBatchDirectoryVersion {
    device: u64,
    inode: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}

impl PeerBatchDirectoryVersion {
    #[cfg(test)]
    pub(crate) fn for_test(version: usize) -> Self {
        Self {
            device: 0,
            inode: version as u64,
            mtime: (0, 0),
            ctime: (0, 0),
        }
    }

    fn from_metadata(metadata: &fs::Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            mtime: (metadata.mtime(), metadata.mtime_nsec()),
            ctime: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

/// Identity and version of a regular file a batch packs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerBatchEntry {
    pub identity: files::FileIdentity,
    pub size: u64,
    pub mtime: std::time::SystemTime,
    pub ctime: std::time::SystemTime,
}

impl PeerBatchEntry {
    fn from_metadata(metadata: &fs::Metadata) -> Result<Option<Self>> {
        if kind_from_metadata(metadata)? != FileKind::Regular {
            return Ok(None);
        }
        let attributes = attributes_from_metadata(metadata.clone())?;
        Ok(Some(Self {
            identity: identity_from_metadata(metadata)?,
            size: attributes.size,
            mtime: attributes.mtime,
            ctime: attributes.ctime,
        }))
    }
}

impl PeerBatchDirectory {
    /// Read the stamp from the same descriptor used for listing and opening children.
    pub(crate) fn version(&self) -> Result<PeerBatchDirectoryVersion> {
        let metadata = self.directory.metadata().map_err(Error::from)?;
        Ok(PeerBatchDirectoryVersion::from_metadata(&metadata))
    }

    /// Complete byte-sorted entry names, or `None` if either limit is exceeded.
    pub(crate) fn names_bounded(
        &self,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Option<Vec<OsString>>> {
        let _change = self._root_use.directory_change();
        self.directory
            .read_dir_bounded(max_entries, max_bytes)
            .map_err(Error::from)
    }

    /// The entry without following a final symlink; `None` unless it is a
    /// regular file.
    pub fn stat(&self, name: &OsStr) -> Result<Option<PeerBatchEntry>> {
        let metadata = self.directory.child_metadata(name).map_err(Error::from)?;
        PeerBatchEntry::from_metadata(&metadata)
    }

    /// Opens a regular file read-only. The leaf is never followed and a FIFO
    /// that replaced the file cannot block the open.
    pub fn open(&self, name: &OsStr) -> Result<PeerBatchFile> {
        let file = LocalFs::open_child_in(
            &self.directory,
            name,
            OpenSpec::new(libc::O_RDONLY | libc::O_NONBLOCK, 0),
        )
        .map_err(Error::from)?;
        let metadata = file.metadata().map_err(Error::from)?;
        let entry = PeerBatchEntry::from_metadata(&metadata)?.ok_or_else(|| {
            Error::coded(
                afs_error::NODE_VFS_INVALID,
                "batch entry is no longer a regular file",
            )
        })?;
        Ok(PeerBatchFile { file, entry })
    }
}

/// One regular file opened by a batch prepare, with the version of the open.
pub struct PeerBatchFile {
    file: crate::node::storage::localfs::LocalFile,
    entry: PeerBatchEntry,
}

impl PeerBatchFile {
    pub fn entry(&self) -> &PeerBatchEntry {
        &self.entry
    }

    pub fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        self.file.read_at(offset, out).map_err(Error::from)
    }
}

impl OwnerFsPeerExecutor {
    /// Only the peer reaper may end this lifetime. It fences admission under
    /// the same lock, so a delayed authorized write cannot recreate a token.
    pub(crate) fn track_write_session(
        &self,
        peer: &str,
        session: &str,
    ) -> Result<std::sync::Weak<()>> {
        let mut state = self.local.state.lock().map_err(|_| poisoned())?;
        let key = (peer.to_owned(), session.to_owned());
        if state.fenced_peer_sessions.contains(&key) {
            return Err(stale("peer write session has been reaped"));
        }
        Ok(Arc::downgrade(state.write_sessions.entry(key).or_default()))
    }

    pub(crate) fn delete_workspace(
        &self,
        peer: &str,
        session: &str,
        id: &RootId,
        expected_epoch: u64,
    ) -> Result<()> {
        if session.is_empty()
            || self.local.roots.current_node_session(peer)?.as_deref() != Some(session)
        {
            return Err(Error::coded(
                afs_error::IO_PERMISSION_DENIED,
                "requester Meta session is not current",
            ));
        }
        if id.0.is_empty() || expected_epoch == 0 {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "workspace epoch must be positive",
            ));
        }
        // Already deleted (e.g. a concurrent DELETE finished first): idempotent success.
        // A different epoch means a recreated workspace and stays a conflict.
        let Some(location) = self.local.roots.lookup_root_location(id)? else {
            return Ok(());
        };
        if location.epoch != expected_epoch {
            return Err(stale("workspace epoch changed"));
        }
        self.local.delete_workspace(&location)
    }

    pub(crate) fn workspace_defaults(&self) -> Result<(u32, u32)> {
        resolve_workspace_defaults(self.workspace_defaults.as_ref())
    }

    /// Workspace root attributes for an authenticated API node. Unlike file
    /// access, this neither admits the peer to the root nor needs a Meta grant.
    pub(crate) fn workspace_attributes(
        &self,
        id: &RootId,
        epoch: u64,
    ) -> Result<(FileAttributes, bool)> {
        self.local.workspace_attributes(id, epoch)
    }

    /// Workspace disk hard-quota accounting for an authenticated API node:
    /// reads the kernel accounting on this Home. `None` means the workspace
    /// has no quota; errors surface quota support/availability failures.
    pub(crate) fn workspace_quota(
        &self,
        id: &RootId,
        epoch: u64,
    ) -> Result<Option<root::QuotaState>> {
        self.local.workspace_quota(id, epoch)
    }

    /// 5.5 动态调额（为认证 API 节点执行）：Home 内核先生效并读回校验，
    /// 再持久化 Meta；`None` 表示该 workspace 未启用配额。
    pub(crate) fn update_workspace_quota(
        &self,
        id: &RootId,
        epoch: u64,
        limit: u64,
    ) -> Result<Option<root::QuotaState>> {
        self.local.update_workspace_quota(id, epoch, limit)
    }

    pub(crate) fn workspace_outlet_layouts(
        &self,
        request: afs_protocol::node_control::WorkspaceOutletLayoutsRequest,
    ) -> Result<afs_protocol::node_control::WorkspaceOutletLayoutsReply> {
        if !self
            .local
            .roots
            .outlet_session_matches(&request.home_session_id)
        {
            return Err(stale("outlet lookup targeted a stale Home session"));
        }
        let mut layouts = Vec::new();
        for root in request.roots {
            let id = RootId(root.root_id);
            if let Some(legacy_layout) = self.local.roots.outlet_root_layout(&id, root.epoch)? {
                layouts.push(afs_protocol::node_control::WorkspaceOutletLayout {
                    root_id: id.0,
                    epoch: root.epoch,
                    legacy_layout,
                });
            }
        }
        if !self
            .local
            .roots
            .outlet_session_matches(&request.home_session_id)
        {
            return Err(stale("outlet Home session changed during lookup"));
        }
        Ok(afs_protocol::node_control::WorkspaceOutletLayoutsReply { roots: layouts })
    }

    /// A peer read the caller may copy concurrently; see
    /// [`LocalOwnerFs::peer_read_positional`].
    pub fn peer_read_positional(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> Result<usize> {
        self.local
            .peer_read_positional(peer_node_id, access, file, offset, out)
    }

    /// Prepare and activate a reserved workspace on this Home, then request
    /// the configured bind asynchronously. Bind failure does not fail creation.
    /// The mount-root mutation is authorized by the original mkdir caller, not
    /// by the peer node identity.
    pub(crate) fn prepare_owner_root(
        &self,
        requester_node_id: &str,
        caller: &RequestContext,
        reservation: &root::RootReservation,
        params: &root::RootCreateParams,
    ) -> Result<()> {
        authorize_create_in_directory(caller, &self.local.owner_root_attributes()?)?;
        self.local
            .prepare_workspace(requester_node_id, reservation, params)
    }

    pub fn authorize_transport(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
    ) -> Result<()> {
        self.local.peer_authorize_transport(peer_node_id, access)
    }

    pub fn authorize_data_write(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
    ) -> Result<()> {
        self.authorize_data_write_alignment(peer_node_id, access, file)
            .map(|_| ())
    }

    /// Authorize the write and return the Home buffer alignment for this handle.
    pub(crate) fn authorize_data_write_alignment(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
    ) -> Result<usize> {
        self.local
            .peer_authorize_data_write(peer_node_id, access, file)
    }

    pub fn getlk(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        request: LockRequest,
    ) -> Result<Option<FileLockConflict>> {
        self.local.peer_get_file_lock(peer, access, file, request)
    }
    pub fn setlk(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        request: LockRequest,
        waiter: Option<LockWaiterId>,
    ) -> Result<()> {
        self.local
            .peer_set_file_lock(peer, access, file, request, waiter)
    }
    pub fn cancel_lock_wait(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        waiter: LockWaiterId,
    ) -> Result<LockWaiterOutcome> {
        self.local.peer_cancel_file_lock(peer, access, waiter)
    }
    pub fn acknowledge_lock_wait(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        waiter: LockWaiterId,
    ) -> Result<()> {
        self.local.peer_acknowledge_lock_wait(peer, access, waiter)
    }
    pub fn release_locks(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        owner: FileLockOwner,
        kind: ReleaseKind,
    ) -> Result<()> {
        self.local
            .peer_release_file_locks(peer, access, file, owner, kind)
    }
    pub fn release_lock_session(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        scope: &str,
    ) -> Result<()> {
        self.local
            .peer_release_file_lock_session(peer, access, scope)
    }

    /// Validate a batch of cached directory observations. The caller has
    /// frozen its batch before sending this request. No future request can
    /// use this confirmation, so revocation never waits for a remote ACK.
    pub(in crate::node) fn directory_query(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        known: u64,
        read: impl FnOnce() -> Result<files::OwnerEntry>,
    ) -> Result<(Option<files::OwnerEntry>, u64)> {
        let enabled = self.local.roots.directory_cache && !self.local.native_home_enabled();
        if enabled && known != 0 {
            // Includes the first-share invalidation barrier. The following
            // locked version sample is the entire local read: no disk access
            // or in-flight guard can outlive this observation.
            self.local.validate_peer(access, peer, RootRight::Lookup)?;
        }
        let version = if enabled {
            self.local.roots.directory_version(&access.id)
        } else {
            0
        };
        if known != 0 && known == version {
            return Ok((None, known));
        }
        let entry = read()?;
        let version = if entry.attributes.kind == FileKind::Directory {
            version
        } else {
            0
        };
        Ok((Some(entry), version))
    }

    pub fn lookup(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected_parent: Option<&files::FileIdentity>,
    ) -> Result<files::OwnerEntry> {
        self.local
            .peer_lookup(peer_node_id, access, path, expected_parent)
    }

    pub fn getattr(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        file: Option<&files::RemoteFile>,
    ) -> Result<files::OwnerEntry> {
        self.local
            .peer_getattr(peer_node_id, access, path, expected, file)
    }

    pub fn statfs(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
    ) -> Result<FilesystemCapacity> {
        self.local.peer_statfs(peer_node_id, access, path, expected)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        flags: i32,
        mode: u32,
        expected_parent: &files::FileIdentity,
    ) -> Result<remote::RemoteCreatedFile> {
        self.create_with_options(
            ctx,
            peer_node_id,
            access,
            path,
            flags,
            mode,
            expected_parent,
            OpenOptions::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_with_options(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        flags: i32,
        mode: u32,
        expected_parent: &files::FileIdentity,
        options: OpenOptions,
    ) -> Result<remote::RemoteCreatedFile> {
        self.local.peer_create_with_options(
            ctx,
            peer_node_id,
            access,
            path,
            flags,
            mode,
            expected_parent,
            options,
        )
    }

    #[allow(clippy::too_many_arguments)] // Mirrors the authenticated OwnerFs peer contract.
    pub fn mknod(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        kind: SpecialFileKind,
        mode: u32,
        expected_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.local
            .peer_mknod(ctx, peer_node_id, access, path, kind, mode, expected_parent)
    }

    pub fn mkdir(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        mode: u32,
        expected_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.local
            .peer_mkdir(ctx, peer_node_id, access, path, mode, expected_parent)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn setattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        file: Option<&files::RemoteFile>,
        change: &AttributeChange,
    ) -> Result<files::OwnerEntry> {
        self.setattr_with_options(
            ctx,
            peer_node_id,
            access,
            path,
            expected,
            file,
            change,
            SetAttrOptions::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn setattr_with_options(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        file: Option<&files::RemoteFile>,
        change: &AttributeChange,
        options: SetAttrOptions,
    ) -> Result<files::OwnerEntry> {
        self.local.peer_setattr_with_options(
            ctx,
            peer_node_id,
            access,
            path,
            expected,
            file,
            change,
            options,
        )
    }

    pub fn getxattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        name: &OsStr,
    ) -> Result<Vec<u8>> {
        self.local
            .peer_getxattr(ctx, peer_node_id, access, path, expected, name)
    }

    pub fn listxattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
    ) -> Result<Vec<u8>> {
        self.local
            .peer_listxattr(ctx, peer_node_id, access, path, expected)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn setxattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        name: &OsStr,
        value: &[u8],
        flags: i32,
    ) -> Result<()> {
        self.local.peer_setxattr(
            ctx,
            peer_node_id,
            access,
            path,
            expected,
            name,
            value,
            flags,
        )
    }

    pub fn removexattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        name: &OsStr,
    ) -> Result<()> {
        self.local
            .peer_removexattr(ctx, peer_node_id, access, path, expected, name)
    }

    pub fn unlink(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        expected_parent: &files::FileIdentity,
    ) -> Result<()> {
        self.local
            .peer_unlink(ctx, peer_node_id, access, path, expected, expected_parent)
    }

    pub fn rmdir(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        expected_parent: &files::FileIdentity,
    ) -> Result<()> {
        self.local
            .peer_rmdir(ctx, peer_node_id, access, path, expected, expected_parent)
    }

    pub fn rmdir_root(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        expected_root: &files::FileIdentity,
    ) -> Result<()> {
        self.local
            .peer_rmdir_root(ctx, peer_node_id, access, expected_root)
    }

    // Keep the agreed peer contract explicit instead of allocating a request
    // object just to satisfy the argument-count lint on this cold operation.
    #[allow(clippy::too_many_arguments)]
    pub fn rename(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        old_path: &OsStr,
        new_path: &OsStr,
        expected_old: Option<&files::FileIdentity>,
        expected_new: Option<&files::FileIdentity>,
        expected_old_parent: &files::FileIdentity,
        expected_new_parent: &files::FileIdentity,
        flags: RenameFlags,
    ) -> Result<()> {
        self.local.peer_rename(
            ctx,
            peer_node_id,
            access,
            old_path,
            new_path,
            expected_old,
            expected_new,
            expected_old_parent,
            expected_new_parent,
            flags,
        )
    }

    pub fn open(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        flags: i32,
        expected: Option<&files::FileIdentity>,
    ) -> Result<(files::RemoteFile, FileAttributes, Option<Vec<u8>>)> {
        self.open_with_options(
            peer_node_id,
            access,
            path,
            flags,
            expected,
            OpenOptions::default(),
        )
    }

    pub fn open_with_options(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        flags: i32,
        expected: Option<&files::FileIdentity>,
        options: OpenOptions,
    ) -> Result<(files::RemoteFile, FileAttributes, Option<Vec<u8>>)> {
        self.local
            .peer_open_with_options(peer_node_id, access, path, flags, expected, options)
    }

    pub fn read(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> Result<usize> {
        self.local
            .peer_read(peer_node_id, access, file, offset, out)
    }

    /// Opens a root-relative directory for an OwnerFs HIXL batch prepare,
    /// validating the presented grant for reading once.
    pub fn peer_batch_directory(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        parent: &OsStr,
    ) -> Result<PeerBatchDirectory> {
        self.local
            .peer_batch_directory(peer_node_id, access, parent)
    }

    pub fn write(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        data: &[u8],
    ) -> Result<usize> {
        self.write_with_options(
            peer_node_id,
            access,
            file,
            offset,
            data,
            WriteOptions::default(),
        )
    }

    pub fn write_with_options(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> Result<usize> {
        self.local
            .peer_write_with_options(peer_node_id, access, file, offset, data, options)
    }

    pub fn flush(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
    ) -> Result<()> {
        self.local.peer_flush(peer_node_id, access, file)
    }

    pub fn fsync(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        data_only: bool,
    ) -> Result<()> {
        self.local.peer_fsync(peer_node_id, access, file, data_only)
    }

    pub fn release(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: files::RemoteFile,
    ) -> Result<()> {
        self.local.peer_release(peer_node_id, access, file)
    }

    pub fn opendir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
    ) -> Result<files::RemoteDirectory> {
        self.local
            .peer_opendir(peer_node_id, access, path, expected)
    }

    pub fn readdir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        directory: &files::RemoteDirectory,
        cookie: u64,
        max_entries: usize,
    ) -> Result<Vec<remote::RemoteDirectoryEntry>> {
        self.local
            .peer_readdir(peer_node_id, access, directory, cookie, max_entries)
    }

    pub fn fsyncdir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        directory: &files::RemoteDirectory,
        data_only: bool,
    ) -> Result<()> {
        self.local
            .peer_fsyncdir(peer_node_id, access, directory, data_only)
    }

    pub fn releasedir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        directory: files::RemoteDirectory,
    ) -> Result<()> {
        self.local.peer_releasedir(peer_node_id, access, directory)
    }

    pub fn readlink(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
    ) -> Result<Vec<u8>> {
        self.local
            .peer_readlink(peer_node_id, access, path, expected)
    }

    pub fn symlink(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        target: &OsStr,
        expected_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.local
            .peer_symlink(ctx, peer_node_id, access, path, target, expected_parent)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn link(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        old_path: &OsStr,
        new_path: &OsStr,
        expected_old: &files::FileIdentity,
        expected_new_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.local.peer_link(
            ctx,
            peer_node_id,
            access,
            old_path,
            new_path,
            expected_old,
            expected_new_parent,
        )
    }
}

/// Resolves a Home node endpoint into a `RemoteFiles` client.
///
/// Node wiring can back this with `RootMeta::lookup_node_endpoint` plus
/// `node::rpc::peer::connect_owner_files_client`. Tests can inject an in-memory
/// implementation. OwnerFs keeps the trait here so B-side remote dispatch does
/// not depend on Proto/gRPC/RDMA types.
pub trait RemoteFilesFactory: Send + Sync {
    /// Execute a reserved creation on its selected remote Home. The Home needs
    /// the original mkdir caller to authorize the mount-root mutation and to
    /// derive the workspace owner.
    fn prepare_root(
        &self,
        caller: &RequestContext,
        reservation: &root::RootReservation,
        params: &root::RootCreateParams,
    ) -> Result<()> {
        let _ = (caller, reservation, params);
        Err(Error::coded(
            afs_error::NODE_VFS_UNIMPLEMENTED,
            "remote workspace creation is not configured",
        ))
    }

    fn supports_advisory_locks(&self) -> bool {
        false
    }
    fn connect(&self, grant: &RootGrant) -> Result<Arc<dyn remote::RemoteFiles>>;

    fn supports_killpriv_v2(&self) -> bool {
        false
    }
}

impl Backend for OwnerFs {
    fn root_inode(&self) -> BackendInode {
        backend_inode(OWNERFS_ROOT_INODE)
    }

    fn supports_killpriv_v2(&self) -> bool {
        self.local.as_ref().is_some_and(|local| {
            local
                .remote_factory
                .as_ref()
                .is_none_or(|factory| factory.supports_killpriv_v2())
        })
    }

    fn supports_advisory_locks(&self) -> bool {
        self.local.as_ref().is_some_and(|local| {
            local
                .remote_factory
                .as_ref()
                .is_none_or(|factory| factory.supports_advisory_locks())
        })
    }

    fn getlk(
        &self,
        _: &RequestContext,
        _: BackendInode,
        handle: FileHandle,
        request: LockRequest,
    ) -> Result<Option<FileLockConflict>> {
        self.require_local()?.get_file_lock(handle, request)
    }
    fn setlk(
        &self,
        _: &RequestContext,
        _: BackendInode,
        handle: FileHandle,
        request: LockRequest,
        waiter: Option<LockWaiterId>,
    ) -> Result<()> {
        self.require_local()?.set_file_lock(handle, request, waiter)
    }
    fn cancel_lock_wait(&self, waiter: LockWaiterId) -> Result<()> {
        self.require_local()?.cancel_file_lock(waiter).map(|_| ())
    }
    fn release_locks(
        &self,
        _: &RequestContext,
        _: BackendInode,
        handle: FileHandle,
        owner: FileLockOwner,
        kind: ReleaseKind,
    ) -> Result<()> {
        self.require_local()?
            .release_file_locks(handle, owner, kind)
    }
    fn release_lock_session(&self, ingress_session_id: &str) -> Result<()> {
        self.require_local()?
            .release_file_lock_session(ingress_session_id)
    }

    fn lookup(&self, _: &RequestContext, parent: BackendInode, name: &OsStr) -> Result<Entry> {
        if parent.value == OWNERFS_ROOT_INODE
            && let Some(entry) = self.native_home_root_entry(name)?
        {
            return Ok(entry);
        }
        self.require_local()?.lookup(parent, name)
    }

    fn getattr(
        &self,
        _: &RequestContext,
        inode: BackendInode,
        handle: Option<FileHandle>,
    ) -> Result<FileAttributes> {
        if handle.is_none()
            && let Some(attributes) = self.native_home_root_attributes(inode)?
        {
            return Ok(attributes);
        }
        self.require_local()?.getattr(inode, handle)
    }

    fn statfs(&self, _: &RequestContext, inode: BackendInode) -> Result<FilesystemCapacity> {
        self.require_local()?.statfs(inode)
    }

    fn setattr(
        &self,
        ctx: &RequestContext,
        inode: BackendInode,
        handle: Option<FileHandle>,
        change: &AttributeChange,
    ) -> Result<FileAttributes> {
        self.setattr_with_options(ctx, inode, handle, change, SetAttrOptions::default())
    }

    fn setattr_with_options(
        &self,
        ctx: &RequestContext,
        inode: BackendInode,
        handle: Option<FileHandle>,
        change: &AttributeChange,
        options: SetAttrOptions,
    ) -> Result<FileAttributes> {
        self.require_local()?
            .setattr_with_options(ctx, inode, handle, change, options)
    }

    fn create(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        mode: u32,
        flags: i32,
    ) -> Result<CreatedFile> {
        self.create_with_options(ctx, parent, name, mode, flags, OpenOptions::default())
    }

    fn create_with_options(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        mode: u32,
        flags: i32,
        options: OpenOptions,
    ) -> Result<CreatedFile> {
        self.require_local()?.create_with_options(
            ctx,
            parent,
            name,
            mode & !ctx.umask,
            flags,
            options,
        )
    }

    fn mknod(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        kind: SpecialFileKind,
        mode: u32,
    ) -> Result<Entry> {
        self.require_local()?
            .mknod(ctx, parent, name, kind, mode & !ctx.umask)
    }

    fn open(&self, ctx: &RequestContext, inode: BackendInode, flags: i32) -> Result<FileHandle> {
        self.open_with_options(ctx, inode, flags, OpenOptions::default())
    }

    fn open_with_options(
        &self,
        _: &RequestContext,
        inode: BackendInode,
        flags: i32,
        options: OpenOptions,
    ) -> Result<FileHandle> {
        self.require_local()?
            .open_with_options(inode, flags, options)
    }

    fn read(
        &self,
        _: &RequestContext,
        handle: FileHandle,
        offset: u64,
        out: &mut [u8],
    ) -> Result<usize> {
        self.require_local()?.read(handle, offset, out)
    }

    fn read_reply(
        &self,
        _: &RequestContext,
        handle: FileHandle,
        read: ReadRequest,
    ) -> Result<prost::bytes::Bytes> {
        self.require_local()?
            .read_reply(handle, read.offset, read.size)
    }

    fn write(
        &self,
        ctx: &RequestContext,
        handle: FileHandle,
        offset: u64,
        data: &[u8],
    ) -> Result<usize> {
        self.write_with_options(ctx, handle, offset, data, WriteOptions::default())
    }

    fn write_with_options(
        &self,
        _: &RequestContext,
        handle: FileHandle,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> Result<usize> {
        self.require_local()?
            .write_with_options(handle, offset, data, options)
    }

    fn copy_file_range(
        &self,
        _: &RequestContext,
        range: super::types::CopyFileRange,
    ) -> Result<u64> {
        self.require_local()?.copy_file_range(range)
    }

    /// Every write is dispatched to a worker.
    ///
    /// The DFS policy this used to mirror admits a write to the receive thread
    /// when it "cannot block". For OwnerFs that condition is not decidable up
    /// front: a local write takes the per-handle lock and performs a synchronous
    /// `pwrite`, and with `Borrowed` admission the receive thread first waits for
    /// that handle's FIFO turn on `run_borrowed_keyed`. `try_lock` only removes
    /// the wait on the lock probe; it cannot make the following write, or the
    /// turn wait in front of it, non-blocking. A single slow write would
    /// therefore stop the receive thread from admitting unrelated requests,
    /// including the kernel writeback that a dirty-page workload depends on.
    ///
    /// Ordering, bounded memory and backpressure are all preserved by the keyed
    /// worker queue: `submit_keyed` keeps the per-handle FIFO turn, and an owned
    /// (copied) input buffer keeps the receiver's data lifetime independent of
    /// the request.
    fn write_admission_mode(&self, _handle: FileHandle) -> WriteAdmissionMode {
        WriteAdmissionMode::Queued
    }

    fn flush(&self, _: &RequestContext, handle: FileHandle) -> Result<()> {
        self.require_local()?.flush(handle)
    }

    fn fsync(&self, _: &RequestContext, handle: FileHandle, mode: SyncMode) -> Result<()> {
        self.require_local()?.fsync(handle, mode)
    }

    fn release(&self, _: &RequestContext, handle: FileHandle) -> Result<()> {
        self.require_local()?.release(handle)
    }

    fn opendir(&self, _: &RequestContext, inode: BackendInode) -> Result<DirectoryHandle> {
        self.require_local()?.opendir(inode)
    }

    fn readdir(
        &self,
        _: &RequestContext,
        handle: DirectoryHandle,
        cookie: u64,
        max_entries: usize,
    ) -> Result<Vec<DirectoryEntry>> {
        self.require_local()?.readdir(handle, cookie, max_entries)
    }

    fn fsyncdir(&self, _: &RequestContext, handle: DirectoryHandle, mode: SyncMode) -> Result<()> {
        self.require_local()?.fsyncdir(handle, mode)
    }

    fn releasedir(&self, _: &RequestContext, handle: DirectoryHandle) -> Result<()> {
        self.require_local()?.releasedir(handle)
    }

    fn mkdir(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        mode: u32,
    ) -> Result<Entry> {
        self.require_local()?
            .mkdir(ctx, parent, name, mode & !ctx.umask)
    }

    fn unlink(&self, ctx: &RequestContext, parent: BackendInode, name: &OsStr) -> Result<()> {
        self.require_local()?.unlink(ctx, parent, name)
    }

    fn rmdir(&self, ctx: &RequestContext, parent: BackendInode, name: &OsStr) -> Result<()> {
        self.require_local()?.rmdir(ctx, parent, name)
    }

    fn rename(
        &self,
        ctx: &RequestContext,
        from_parent: BackendInode,
        from_name: &OsStr,
        to_parent: BackendInode,
        to_name: &OsStr,
        flags: RenameFlags,
    ) -> Result<()> {
        self.require_local()?
            .rename(ctx, from_parent, from_name, to_parent, to_name, flags)
    }

    fn symlink(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        target: &OsStr,
    ) -> Result<Entry> {
        self.require_local()?.symlink(ctx, parent, name, target)
    }

    fn readlink(&self, _: &RequestContext, inode: BackendInode) -> Result<OsString> {
        self.require_local()?.readlink(inode)
    }

    fn link(
        &self,
        ctx: &RequestContext,
        inode: BackendInode,
        new_parent: BackendInode,
        name: &OsStr,
    ) -> Result<Entry> {
        self.require_local()?.link(ctx, inode, new_parent, name)
    }

    fn getxattr(&self, ctx: &RequestContext, inode: BackendInode, name: &OsStr) -> Result<Vec<u8>> {
        self.require_local()?.getxattr(ctx, inode, name)
    }

    fn listxattr(&self, ctx: &RequestContext, inode: BackendInode) -> Result<Vec<u8>> {
        self.require_local()?.listxattr(ctx, inode)
    }

    fn setxattr(
        &self,
        ctx: &RequestContext,
        inode: BackendInode,
        name: &OsStr,
        value: &[u8],
        flags: i32,
    ) -> Result<()> {
        self.require_local()?
            .setxattr(ctx, inode, name, value, flags)
    }

    fn removexattr(&self, ctx: &RequestContext, inode: BackendInode, name: &OsStr) -> Result<()> {
        self.require_local()?.removexattr(ctx, inode, name)
    }
}

struct LocalOwnerFs {
    roots: Arc<RootManager>,
    disk: Arc<LocalFs>,
    remote_factory: Option<Arc<dyn RemoteFilesFactory>>,
    remote_roots: Mutex<HashMap<RootId, RemoteRoot>>,
    // Serializes Home namespace changes with identity checks made by peer RPCs.
    // File read/write handles do not take this lock.
    namespace_lock: Mutex<()>,
    // Serialize first-share invalidation without holding private_cache across
    // FUSE writes. A second peer must wait for the first invalidation to finish.
    share_lock: Mutex<()>,
    state: Mutex<OwnerState>,
    locks: Mutex<OwnerLockRegistry>,
    private_cache: Arc<Mutex<PrivateFuseCache>>,
    peer_forward_o_direct: bool,
    mount_manager: Option<Arc<mount_manager::MountManager>>,
}

#[derive(Clone)]
struct RemoteRoot {
    grant: RootGrant,
    files: Arc<dyn remote::RemoteFiles>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct OwnerLockKey {
    root_id: RootId,
    epoch: u64,
    identity: Vec<u8>,
}

#[derive(Clone)]
enum OwnerLockTarget {
    Local {
        key: OwnerLockKey,
        table: Arc<LockTable>,
    },
    Remote {
        grant: Arc<RootGrant>,
        files: Arc<dyn remote::RemoteFiles>,
        file: files::RemoteFile,
    },
}

#[derive(Clone)]
struct OwnerLockRoute {
    target: OwnerLockTarget,
    owner: FileLockOwner,
    kind: FileLockKind,
    completed: bool,
    acknowledged: bool,
}

#[derive(Default)]
struct OwnerLockRegistry {
    admission_exhausted: bool,
    tables: HashMap<OwnerLockKey, Arc<LockTable>>,
    waiters: HashMap<LockWaiterId, OwnerLockRoute>,
    cancelled: HashSet<LockWaiterId>,
    closed_sessions: HashSet<String>,
    active_scopes: HashSet<String>,
    remote_targets: HashMap<String, Vec<OwnerLockTarget>>,
    pending_remote_cleanup: HashSet<String>,
    peer_sessions: HashMap<(String, String), HashSet<String>>,
}

const MAX_OWNER_LOCK_TABLES: usize = 512;
const MAX_OWNER_LOCK_WAITERS: usize = 1024;
const MAX_OWNER_LOCK_SCOPES: usize = 4096;

impl OwnerLockRegistry {
    fn table(&mut self, key: OwnerLockKey) -> Result<Arc<LockTable>> {
        if let Some(table) = self.tables.get(&key) {
            return Ok(table.clone());
        }
        if self.tables.len() >= MAX_OWNER_LOCK_TABLES {
            self.tables.retain(|_, table| {
                Arc::strong_count(table) != 1 || !table.is_idle().unwrap_or(false)
            });
        }
        if self.tables.len() >= MAX_OWNER_LOCK_TABLES {
            return Err(owner_lock_capacity());
        }
        let table = Arc::new(LockTable::new(LockTableLimits {
            max_locks: 1024,
            max_waiters: 64,
            max_cancelled_waiters: 128,
        }));
        self.tables.insert(key, table.clone());
        Ok(table)
    }

    fn admit_scope(&mut self, scope: &str) -> Result<()> {
        if scope.is_empty() || scope.len() > 1024 {
            return Err(owner_lock_invalid());
        }
        if self.closed_sessions.contains(scope) {
            return Err(owner_lock_error(LockError::Interrupted));
        }
        if !self.active_scopes.contains(scope)
            && (self.admission_exhausted || self.active_scopes.len() >= MAX_OWNER_LOCK_SCOPES)
        {
            return Err(owner_lock_capacity());
        }
        self.active_scopes.insert(scope.to_owned());
        Ok(())
    }

    fn register_waiter(
        &mut self,
        waiter: &LockWaiterId,
        target: OwnerLockTarget,
        owner: FileLockOwner,
        kind: FileLockKind,
    ) -> Result<()> {
        self.admit_scope(&waiter.ingress_session_id)?;
        if self.cancelled.contains(waiter) {
            return Err(owner_lock_error(LockError::Interrupted));
        }
        if self.waiters.len() >= MAX_OWNER_LOCK_WAITERS {
            return Err(owner_lock_capacity());
        }
        if self.waiters.contains_key(waiter) {
            return Err(owner_lock_invalid());
        }
        self.waiters.insert(
            waiter.clone(),
            OwnerLockRoute {
                target,
                owner,
                kind,
                completed: false,
                acknowledged: false,
            },
        );
        Ok(())
    }

    fn cancel(&mut self, waiter: LockWaiterId) -> Result<Option<OwnerLockTarget>> {
        if let Some(target) = self.waiters.get(&waiter) {
            return Ok(Some(target.target.clone()));
        }
        self.admit_scope(&waiter.ingress_session_id)?;
        if self.cancelled.len() >= MAX_OWNER_LOCK_WAITERS {
            return Err(owner_lock_capacity());
        }
        self.cancelled.insert(waiter);
        Ok(None)
    }

    fn close_scope(&mut self, scope: &str) -> Result<()> {
        self.close_scope_with_limit(scope, MAX_OWNER_LOCK_SCOPES)
    }

    fn close_scope_with_limit(&mut self, scope: &str, limit: usize) -> Result<()> {
        if !self.closed_sessions.contains(scope) && self.closed_sessions.len() >= limit {
            // The missing tombstone must never admit this closed scope again,
            // but exhaustion is not evidence that other live scopes lost their
            // authority. Keep their existing locks and allow their cleanup.
            self.admission_exhausted = true;
        } else {
            self.closed_sessions.insert(scope.to_owned());
        }
        self.active_scopes.remove(scope);
        self.cancelled
            .retain(|waiter| waiter.ingress_session_id != scope);
        self.waiters
            .retain(|waiter, _| waiter.ingress_session_id != scope);
        for sessions in self.peer_sessions.values_mut() {
            sessions.remove(scope);
        }
        Ok(())
    }
}

fn owner_lock_error(error: LockError) -> Error {
    Error::from(io::Error::from_raw_os_error(error.errno()))
}
fn owner_lock_capacity() -> Error {
    owner_lock_error(LockError::Capacity)
}
fn owner_lock_invalid() -> Error {
    owner_lock_error(LockError::InvalidRange)
}

fn owner_local_lock_scope(raw: &str) -> String {
    format!("local:{}:{raw}", raw.len())
}
fn owner_peer_lock_scope(peer: &str, access: &PresentedRootAccess, raw: &str) -> String {
    format!(
        "peer:{}:{peer}:{}:{}:{}:{}:{}:{}:{raw}",
        peer.len(),
        access.session_id.len(),
        access.session_id,
        access.id.0.len(),
        access.id.0,
        access.epoch,
        raw.len()
    )
}

impl LocalOwnerFs {
    fn workspace_attributes(&self, id: &RootId, epoch: u64) -> Result<(FileAttributes, bool)> {
        if id.0.is_empty() || epoch == 0 {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "workspace epoch must be positive",
            ));
        }
        self.roots.recover_local_root(id, epoch)?;
        let _access = self.roots.enter_root(id, RootRight::Lookup)?;
        match self.roots.local_root_data_dir(id)? {
            Some((path, current)) if current == epoch => {
                let layout = self
                    .roots
                    .outlet_root_layout(id, epoch)?
                    .ok_or_else(|| stale("workspace is offline on Home"))?;
                Ok((
                    attributes_from_metadata(self.disk.metadata(&path)?)?,
                    layout,
                ))
            }
            Some(_) => Err(stale("workspace epoch changed")),
            None => Err(stale("workspace is offline on Home")),
        }
    }

    /// 查询 workspace 的磁盘硬配额账面（本 Home 执行）。limit 以 Meta 记录
    /// 为准，used 来自内核 project quota 账目；`None` 表示未启用配额。
    fn workspace_quota(&self, id: &RootId, epoch: u64) -> Result<Option<root::QuotaState>> {
        if id.0.is_empty() || epoch == 0 {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "workspace epoch must be positive",
            ));
        }
        let Some(location) = self.roots.lookup_root_location(id)? else {
            return Err(stale("workspace is offline on Home"));
        };
        if location.epoch != epoch {
            return Err(stale("workspace epoch changed"));
        }
        self.roots.workspace_quota(&location)
    }

    /// 5.5 动态调额（本 Home 执行）：先查 Meta 权威位置，再走
    /// [`RootManager::update_workspace_quota`] 的门禁顺序。
    fn update_workspace_quota(
        &self,
        id: &RootId,
        epoch: u64,
        limit: u64,
    ) -> Result<Option<root::QuotaState>> {
        if id.0.is_empty() || epoch == 0 {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "workspace epoch must be positive",
            ));
        }
        let Some(location) = self.roots.lookup_root_location(id)? else {
            return Err(stale("workspace is offline on Home"));
        };
        if location.epoch != epoch {
            return Err(stale("workspace epoch changed"));
        }
        self.roots.update_workspace_quota(&location, limit)
    }

    /// 账面查询（调用方已持有 Meta 权威位置）：只校验本机是否仍是该代次的
    /// Home，不再重复问 Meta。
    fn workspace_quota_at(
        &self,
        location: &root::RootLocation,
    ) -> Result<Option<root::QuotaState>> {
        self.require_local_epoch(location)?;
        self.roots.workspace_quota(location)
    }

    /// 调额（调用方已持有 Meta 权威位置）：理由同 [`Self::workspace_quota_at`]。
    fn update_workspace_quota_at(
        &self,
        location: &root::RootLocation,
        limit: u64,
    ) -> Result<Option<root::QuotaState>> {
        self.require_local_epoch(location)?;
        self.roots.update_workspace_quota(location, limit)
    }

    /// 调用方带来的 Meta 位置必须属于本机。`RootManager` 会在 workspace 锁内
    /// 再次核对缓存代次，这里只拒绝明显的外来/空身份。
    fn require_local_epoch(&self, location: &root::RootLocation) -> Result<()> {
        if location.id.0.is_empty() || location.epoch == 0 {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "workspace epoch must be positive",
            ));
        }
        if location.home_node_id != self.roots.node_id() {
            return Err(stale("workspace belongs to another Home"));
        }
        Ok(())
    }

    fn delete_workspace(&self, location: &root::RootLocation) -> Result<()> {
        if location.home_node_id != self.roots.node_id() {
            return Err(stale("workspace belongs to another Home"));
        }
        // 不经缓存补齐：已隔离的代次不能为删除重试重新开放。
        self.delete_local_root(&location.id, Some(location.epoch), None, true)
    }

    fn lock_target(
        &self,
        handle: FileHandle,
        request: Option<&LockRequest>,
    ) -> Result<OwnerLockTarget> {
        let slot = self.open_file_handle(handle)?;
        let slot = slot.lock().map_err(|_| poisoned())?;
        slot.ensure_open()?;
        match &slot.file {
            OpenFileHandle::Local(file) => {
                if let Some(request) = request
                    && request.kind == FileLockKind::Posix
                    && ((request.lock_type == FileLockType::Write && !file.writable)
                        || (request.lock_type == FileLockType::Read && !file.readable))
                {
                    return Err(Error::from(io::Error::from_raw_os_error(libc::EBADF)));
                }
                let root_id = file.handle.root_id.clone();
                let identity = file.handle.identity.0.clone();
                drop(slot);
                let root_use = self.roots.enter_root(&root_id, RootRight::Lookup)?;
                let key = OwnerLockKey {
                    root_id,
                    epoch: root_use.grant().epoch,
                    identity,
                };
                drop(root_use);
                let table = self
                    .locks
                    .lock()
                    .map_err(|_| poisoned())?
                    .table(key.clone())?;
                Ok(OwnerLockTarget::Local { key, table })
            }
            OpenFileHandle::Remote(file) => Ok(OwnerLockTarget::Remote {
                grant: Arc::new(file.grant.clone()),
                files: file.files.clone(),
                file: file.handle.clone(),
            }),
        }
    }

    fn validate_lock_target(&self, target: &OwnerLockTarget) -> Result<()> {
        if let OwnerLockTarget::Local { key, table } = target {
            let valid = self
                .roots
                .enter_root(&key.root_id, RootRight::Lookup)
                .and_then(|root_use| {
                    if root_use.grant().epoch == key.epoch {
                        Ok(())
                    } else {
                        Err(stale("Owner lock root epoch changed"))
                    }
                });
            if valid.is_err() {
                table.invalidate().map_err(owner_lock_error)?;
            }
            valid?;
        }
        Ok(())
    }

    fn get_file_lock(
        &self,
        handle: FileHandle,
        mut request: LockRequest,
    ) -> Result<Option<FileLockConflict>> {
        let target = self.lock_target(handle, None)?;
        match target {
            OwnerLockTarget::Local { table, .. } => {
                request.owner.ingress_session_id =
                    owner_local_lock_scope(&request.owner.ingress_session_id);
                self.locks
                    .lock()
                    .map_err(|_| poisoned())?
                    .admit_scope(&request.owner.ingress_session_id)?;
                table.getlk(&request).map_err(owner_lock_error)
            }
            OwnerLockTarget::Remote { grant, files, file } => files.getlk(&grant, &file, request),
        }
    }

    fn set_file_lock(
        &self,
        handle: FileHandle,
        mut request: LockRequest,
        mut waiter: Option<LockWaiterId>,
    ) -> Result<()> {
        let target = self.lock_target(handle, Some(&request))?;
        let raw_scope = request.owner.ingress_session_id.clone();
        // Local wrappers retain raw ingress identities for interrupt routing;
        // Home prefixes peer requests separately after authentication.
        if matches!(target, OwnerLockTarget::Local { .. }) {
            request.owner.ingress_session_id = owner_local_lock_scope(&raw_scope);
        }
        {
            let mut locks = self.locks.lock().map_err(|_| poisoned())?;
            locks.admit_scope(&owner_local_lock_scope(&raw_scope))?;
            if matches!(target, OwnerLockTarget::Remote { .. }) {
                let tracked = locks.remote_targets.get(&raw_scope).is_some_and(|targets| {
                    targets.iter().any(|old| match (old, &target) {
                        (
                            OwnerLockTarget::Remote { grant: a, .. },
                            OwnerLockTarget::Remote { grant: b, .. },
                        ) => a == b,
                        _ => false,
                    })
                });
                if !tracked {
                    let count: usize = locks.remote_targets.values().map(Vec::len).sum();
                    if count >= MAX_OWNER_LOCK_SCOPES {
                        return Err(owner_lock_capacity());
                    }
                    locks
                        .remote_targets
                        .entry(raw_scope.clone())
                        .or_default()
                        .push(target.clone());
                }
            }
            if let Some(id) = &waiter {
                if id.ingress_session_id != raw_scope {
                    return Err(owner_lock_invalid());
                }
                locks.register_waiter(id, target.clone(), request.owner.clone(), request.kind)?;
            }
        }
        let raw_waiter = waiter.clone();
        let result = match &target {
            OwnerLockTarget::Local { table, .. } => {
                if let Some(id) = &mut waiter {
                    id.ingress_session_id = owner_local_lock_scope(&id.ingress_session_id);
                }
                match waiter {
                    Some(id) => table.setlk_blocking(request, id),
                    None => table.setlk_nonblocking(request),
                }
                .map_err(owner_lock_error)
            }
            OwnerLockTarget::Remote { grant, files, file } => {
                files.setlk(grant, file, request, waiter)
            }
        };
        if let Err(error) = result {
            // A local table failure definitively completed without acquiring a
            // lock. Retire only that waiter; unrelated owner locks remain.
            if let (Some(id), OwnerLockTarget::Local { table, .. }) = (&raw_waiter, &target) {
                let scoped = LockWaiterId {
                    ingress_session_id: owner_local_lock_scope(&id.ingress_session_id),
                    request_id: id.request_id,
                };
                let _ = table.acknowledge_waiter(&scoped);
                self.locks
                    .lock()
                    .map_err(|_| poisoned())?
                    .waiters
                    .remove(id);
            } else if let Some(id) = &raw_waiter {
                // Remote ambiguity is retained. A received definitive server
                // rejection is acknowledged inside the remote client.
                if error.code() != afs_error::IO_UNAVAILABLE {
                    self.locks
                        .lock()
                        .map_err(|_| poisoned())?
                        .waiters
                        .remove(id);
                }
            }
            return Err(error);
        }
        if let Err(error) = self.validate_lock_target(&target) {
            if let Some(id) = &raw_waiter {
                self.locks
                    .lock()
                    .map_err(|_| poisoned())?
                    .waiters
                    .remove(id);
            }
            return Err(error);
        }
        if let Some(id) = raw_waiter {
            if let OwnerLockTarget::Local { table, .. } = &target {
                let scoped = LockWaiterId {
                    ingress_session_id: owner_local_lock_scope(&id.ingress_session_id),
                    request_id: id.request_id,
                };
                table
                    .acknowledge_waiter(&scoped)
                    .map_err(owner_lock_error)?;
            }
            self.locks
                .lock()
                .map_err(|_| poisoned())?
                .waiters
                .remove(&id);
        }
        Ok(())
    }

    fn cancel_file_lock(&self, waiter: LockWaiterId) -> Result<LockWaiterOutcome> {
        let target = self
            .locks
            .lock()
            .map_err(|_| poisoned())?
            .cancel(waiter.clone())?;
        match target {
            Some(OwnerLockTarget::Local { table, .. }) => table
                .cancel_waiter_with_outcome(LockWaiterId {
                    ingress_session_id: owner_local_lock_scope(&waiter.ingress_session_id),
                    ..waiter
                })
                .map_err(owner_lock_error),
            Some(OwnerLockTarget::Remote { grant, files, .. }) => {
                files.cancel_lock_wait(&grant, waiter)
            }
            None => Ok(LockWaiterOutcome::Unknown),
        }
    }

    fn forget_lock_routes(
        &self,
        target: &OwnerLockTarget,
        owner: &FileLockOwner,
        kind: ReleaseKind,
    ) -> Result<()> {
        let kind = match kind {
            ReleaseKind::PosixOwner => FileLockKind::Posix,
            ReleaseKind::FlockOwner => FileLockKind::Flock,
        };
        self.locks
            .lock()
            .map_err(|_| poisoned())?
            .waiters
            .retain(|_, route| {
                route.owner != *owner
                    || route.kind != kind
                    || !same_owner_lock_target(&route.target, target)
            });
        Ok(())
    }

    fn existing_file_lock_targets(&self, handle: FileHandle) -> Result<Vec<OwnerLockTarget>> {
        let slot = self.open_file_handle(handle)?;
        let slot = slot.lock().map_err(|_| poisoned())?;
        slot.ensure_open()?;
        match &slot.file {
            OpenFileHandle::Local(file) => {
                let root = file.handle.root_id.clone();
                let identity = file.handle.identity.0.clone();
                drop(slot);
                Ok(self
                    .locks
                    .lock()
                    .map_err(|_| poisoned())?
                    .tables
                    .iter()
                    .filter(|(key, _)| key.root_id == root && key.identity == identity)
                    .map(|(key, table)| OwnerLockTarget::Local {
                        key: key.clone(),
                        table: table.clone(),
                    })
                    .collect())
            }
            OpenFileHandle::Remote(file) => Ok(vec![OwnerLockTarget::Remote {
                grant: Arc::new(file.grant.clone()),
                files: file.files.clone(),
                file: file.handle.clone(),
            }]),
        }
    }

    fn release_file_locks(
        &self,
        handle: FileHandle,
        owner: FileLockOwner,
        kind: ReleaseKind,
    ) -> Result<()> {
        let mut first = None;
        for target in self.existing_file_lock_targets(handle)? {
            let mut owner = owner.clone();
            let result = match &target {
                OwnerLockTarget::Local { table, .. } => {
                    owner.ingress_session_id = owner_local_lock_scope(&owner.ingress_session_id);
                    release_owner_locks(table, &owner, kind)
                }
                OwnerLockTarget::Remote { grant, files, file } => {
                    files.release_locks(grant, file, owner.clone(), kind)
                }
            };
            match result {
                Ok(()) => {
                    if let Err(error) = self.forget_lock_routes(&target, &owner, kind) {
                        first.get_or_insert(error);
                    }
                }
                Err(error) => {
                    first.get_or_insert(error);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    fn release_file_lock_session(&self, raw: &str) -> Result<()> {
        let (tables, targets) = {
            let mut locks = self.locks.lock().map_err(|_| poisoned())?;
            locks.close_scope(&owner_local_lock_scope(raw))?;
            // Late queued local requests use the raw identity at registration.
            locks.close_scope(raw)?;
            (locks.tables.values().cloned().collect::<Vec<_>>(), {
                let targets = locks.remote_targets.get(raw).cloned().unwrap_or_default();
                if !targets.is_empty() {
                    locks.pending_remote_cleanup.insert(raw.to_owned());
                }
                targets
            })
        };
        let mut first = None;
        for table in tables {
            if let Err(error) = table
                .release_session(&owner_local_lock_scope(raw))
                .map_err(owner_lock_error)
            {
                first.get_or_insert(error);
            }
        }
        if let Err(error) = self.flush_remote_lock_cleanup(raw, targets) {
            first.get_or_insert(error);
        }
        first.map_or(Ok(()), Err)
    }

    fn flush_remote_lock_cleanup(&self, raw: &str, targets: Vec<OwnerLockTarget>) -> Result<()> {
        let mut first = None;
        for target in targets {
            if let OwnerLockTarget::Remote { grant, files, .. } = &target {
                match files.release_lock_session(grant, raw) {
                    Ok(()) => {
                        let mut locks = self.locks.lock().map_err(|_| poisoned())?;
                        if let Some(remaining) = locks.remote_targets.get_mut(raw) {
                            remaining.retain(|old| !same_owner_lock_target(old, &target));
                            if remaining.is_empty() {
                                locks.remote_targets.remove(raw);
                                locks.pending_remote_cleanup.remove(raw);
                            }
                        }
                    }
                    Err(error) => {
                        first.get_or_insert(error);
                    }
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    fn retry_pending_remote_lock_cleanup(&self) -> Result<()> {
        let pending = {
            let locks = self.locks.lock().map_err(|_| poisoned())?;
            locks
                .pending_remote_cleanup
                .iter()
                .map(|raw| {
                    (
                        raw.clone(),
                        locks.remote_targets.get(raw).cloned().unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut first = None;
        for (raw, targets) in pending {
            if let Err(error) = self.flush_remote_lock_cleanup(&raw, targets) {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }

    fn peer_lock_target(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        request: Option<&LockRequest>,
    ) -> Result<OwnerLockTarget> {
        if file.identity.0.is_empty() {
            return Err(stale("Owner lock requires opened file identity"));
        }
        self.validate_peer(access, peer, RootRight::Lookup)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer, access, &file.identity)?;
        let target = self.lock_target(handle, request)?;
        if !matches!(target, OwnerLockTarget::Local { .. }) {
            return Err(stale("Owner lock authority is not Home"));
        }
        Ok(target)
    }

    fn peer_lock_scope(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        raw: &str,
    ) -> Result<String> {
        if raw.is_empty() || raw.len() > 256 {
            return Err(owner_lock_invalid());
        }
        let scope = owner_peer_lock_scope(peer, access, raw);
        let mut locks = self.locks.lock().map_err(|_| poisoned())?;
        locks.admit_scope(&scope)?;
        let count: usize = locks.peer_sessions.values().map(HashSet::len).sum();
        let tracked = locks
            .peer_sessions
            .get(&(peer.into(), access.session_id.clone()))
            .is_some_and(|sessions| sessions.contains(&scope));
        if count >= MAX_OWNER_LOCK_SCOPES && !tracked {
            return Err(owner_lock_capacity());
        }
        locks
            .peer_sessions
            .entry((peer.into(), access.session_id.clone()))
            .or_default()
            .insert(scope.clone());
        Ok(scope)
    }

    fn peer_get_file_lock(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        mut request: LockRequest,
    ) -> Result<Option<FileLockConflict>> {
        let target = self.peer_lock_target(peer, access, file, None)?;
        request.owner.ingress_session_id =
            self.peer_lock_scope(peer, access, &request.owner.ingress_session_id)?;
        let OwnerLockTarget::Local { table, .. } = target else {
            unreachable!()
        };
        table.getlk(&request).map_err(owner_lock_error)
    }

    fn peer_set_file_lock(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        mut request: LockRequest,
        mut waiter: Option<LockWaiterId>,
    ) -> Result<()> {
        let target = self.peer_lock_target(peer, access, file, Some(&request))?;
        let scope = self.peer_lock_scope(peer, access, &request.owner.ingress_session_id)?;
        if let Some(id) = &mut waiter {
            if id.ingress_session_id != request.owner.ingress_session_id {
                return Err(owner_lock_invalid());
            }
            id.ingress_session_id = scope.clone();
        }
        request.owner.ingress_session_id = scope.clone();
        let OwnerLockTarget::Local { table, .. } = &target else {
            unreachable!()
        };
        if let Some(id) = &waiter {
            self.locks.lock().map_err(|_| poisoned())?.register_waiter(
                id,
                target.clone(),
                request.owner.clone(),
                request.kind,
            )?;
        }
        let waiter_id = waiter.clone();
        let result = match waiter {
            Some(id) => table.setlk_blocking(request, id),
            None => table.setlk_nonblocking(request),
        };
        if let Some(id) = &waiter_id {
            let acknowledged = {
                let mut locks = self.locks.lock().map_err(|_| poisoned())?;
                if matches!(&result, Err(error) if *error != LockError::Interrupted) {
                    locks.waiters.remove(id);
                    false
                } else if let Some(route) = locks.waiters.get_mut(id) {
                    route.completed = true;
                    route.acknowledged
                } else {
                    false
                }
            };
            if acknowledged {
                table.acknowledge_waiter(id).map_err(owner_lock_error)?;
                self.locks
                    .lock()
                    .map_err(|_| poisoned())?
                    .waiters
                    .remove(id);
            }
        }
        result.map_err(owner_lock_error)?;
        // Always inspect the Home epoch as well as the peer admission after
        // waiting. Failed peer authority fences that exact peer/root ingress;
        // it cannot leave a granted lock live until the periodic reaper.
        let peer_validation = self.validate_peer(access, peer, RootRight::Lookup);
        let target_validation = self.validate_lock_target(&target);
        if let Err(error) = peer_validation {
            let _ = self.release_home_lock_scopes(vec![scope]);
            return Err(error);
        }
        target_validation
    }

    fn peer_cancel_file_lock(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        mut waiter: LockWaiterId,
    ) -> Result<LockWaiterOutcome> {
        self.validate_peer(access, peer, RootRight::Lookup)?;
        waiter.ingress_session_id =
            self.peer_lock_scope(peer, access, &waiter.ingress_session_id)?;
        let target = self
            .locks
            .lock()
            .map_err(|_| poisoned())?
            .cancel(waiter.clone())?;
        if let Some(OwnerLockTarget::Local { key, table }) = target {
            if key.root_id != access.id || key.epoch != access.epoch {
                return Err(stale(
                    "Owner waiter cancellation belongs to another root epoch",
                ));
            }
            return table
                .cancel_waiter_with_outcome(waiter)
                .map_err(owner_lock_error);
        }
        Ok(LockWaiterOutcome::Unknown)
    }

    fn peer_acknowledge_lock_wait(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        mut waiter: LockWaiterId,
    ) -> Result<()> {
        self.validate_peer(access, peer, RootRight::Lookup)?;
        waiter.ingress_session_id = owner_peer_lock_scope(peer, access, &waiter.ingress_session_id);
        let target = {
            let mut locks = self.locks.lock().map_err(|_| poisoned())?;
            match locks.waiters.get_mut(&waiter) {
                Some(route) => {
                    let OwnerLockTarget::Local { key, .. } = &route.target else {
                        return Err(stale("Owner lock ACK is not at Home"));
                    };
                    if key.root_id != access.id || key.epoch != access.epoch {
                        return Err(stale("Owner lock ACK belongs to another root epoch"));
                    }
                    // Publish acknowledgement and inspect completion under one
                    // lock, so either this handler or the completing worker
                    // retires the outcome even when both race.
                    route.acknowledged = true;
                    Some(route.clone())
                }
                None => None,
            }
        };
        if let Some(OwnerLockRoute {
            target: OwnerLockTarget::Local { table, .. },
            completed: true,
            ..
        }) = target
        {
            table
                .acknowledge_waiter(&waiter)
                .map_err(owner_lock_error)?;
            self.locks
                .lock()
                .map_err(|_| poisoned())?
                .waiters
                .remove(&waiter);
        }
        Ok(())
    }

    fn peer_release_file_locks(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        mut owner: FileLockOwner,
        kind: ReleaseKind,
    ) -> Result<()> {
        if file.identity.0.is_empty() {
            return Err(stale("Owner lock release requires file identity"));
        }
        self.validate_peer(access, peer, RootRight::Lookup)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer, access, &file.identity)?;
        owner.ingress_session_id = owner_peer_lock_scope(peer, access, &owner.ingress_session_id);
        for target in self.existing_file_lock_targets(handle)? {
            if let OwnerLockTarget::Local { key, table } = &target {
                if key.epoch != access.epoch {
                    continue;
                }
                release_owner_locks(table, &owner, kind)?;
                self.forget_lock_routes(&target, &owner, kind)?;
            }
        }
        Ok(())
    }

    fn peer_release_file_lock_session(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        raw: &str,
    ) -> Result<()> {
        self.validate_peer(access, peer, RootRight::Lookup)?;
        let scope = owner_peer_lock_scope(peer, access, raw);
        self.release_home_lock_scopes(vec![scope])
    }

    fn release_home_lock_scopes(&self, scopes: Vec<String>) -> Result<()> {
        let tables = {
            let mut locks = self.locks.lock().map_err(|_| poisoned())?;
            for scope in &scopes {
                locks.close_scope(scope)?;
            }
            locks.tables.values().cloned().collect::<Vec<_>>()
        };
        let mut first = None;
        for table in tables {
            for scope in &scopes {
                if let Err(error) = table.release_session(scope).map_err(owner_lock_error) {
                    first.get_or_insert(error);
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    fn reap_lock_authorities(&self) -> Result<()> {
        let targets = self
            .locks
            .lock()
            .map_err(|_| poisoned())?
            .tables
            .iter()
            .map(|(key, table)| OwnerLockTarget::Local {
                key: key.clone(),
                table: table.clone(),
            })
            .collect::<Vec<_>>();
        for target in targets {
            let _ = self.validate_lock_target(&target);
        }
        Ok(())
    }

    fn new(
        roots: Arc<RootManager>,
        disk: Arc<LocalFs>,
        remote_factory: Option<Arc<dyn RemoteFilesFactory>>,
        private_cache: Arc<Mutex<PrivateFuseCache>>,
        peer_forward_o_direct: bool,
        mount_manager: Option<Arc<mount_manager::MountManager>>,
    ) -> Self {
        let mut state = OwnerState::new();
        for root in roots.cached_local_roots().unwrap_or_default() {
            if let Ok(attributes) = disk
                .metadata(&root.data_dir)
                .map_err(Error::from)
                .and_then(attributes_from_metadata)
            {
                let identity = disk
                    .metadata(&root.data_dir)
                    .map_err(Error::from)
                    .and_then(|metadata| identity_from_metadata(&metadata))
                    .unwrap_or_else(|_| identity_from_attributes(&attributes));
                state.insert_root(root.name, root.id, identity, attributes, None);
            }
        }
        Self {
            roots,
            disk,
            remote_factory,
            remote_roots: Mutex::new(HashMap::new()),
            namespace_lock: Mutex::new(()),
            share_lock: Mutex::new(()),
            state: Mutex::new(state),
            locks: Mutex::new(OwnerLockRegistry::default()),
            private_cache,
            peer_forward_o_direct,
            mount_manager,
        }
    }

    fn private_root_for_inode(&self, inode: u64) -> Option<RootId> {
        let id = self.state.lock().ok()?.inodes.get(&inode)?.root_id.clone();
        self.roots.has_active_local_root(&id).then_some(id)
    }

    /// True only when this node is the sole party that can observe the root:
    /// it holds the active local grant *and* no peer has ever validated access
    /// to it.
    ///
    /// `has_active_local_root` alone only says this node may write; it says
    /// nothing about concurrent readers. A peer read grant is admitted through
    /// `validate_peer`, which records the root in `shared_roots` for the rest of
    /// the daemon session, so that set is the conservative answer to "could
    /// somebody else read this file through another path". Skipping the
    /// close-time sync is only safe when the answer is no.
    fn root_is_exclusive_local(&self, root_id: &RootId) -> bool {
        match self.private_cache.lock() {
            Ok(cache) => cache.root_is_exclusive(&self.roots, root_id),
            // Poisoned cache: keep the durability guarantee rather than the
            // optimisation.
            Err(_) => false,
        }
    }

    fn remote_for_record(&self, record: &NodeRecord, right: RootRight) -> Result<RemoteRoot> {
        self.bind_remote_epoch(&record.root_id, record.epoch, right)
    }

    /// Acquires a grant matching `expected_epoch`. A newer grant means the
    /// record's incarnation is gone; a lagging grant is a superseded one
    /// published late, which proves nothing about the record, so it is
    /// refreshed from Meta instead of dropping the current workspace's records.
    fn bind_remote_epoch(
        &self,
        id: &RootId,
        expected_epoch: Option<u64>,
        right: RootRight,
    ) -> Result<RemoteRoot> {
        let remote = self.acquire_remote_root(id, right)?;
        let Some(expected_epoch) = expected_epoch else {
            return Ok(remote);
        };
        if remote.grant.epoch == expected_epoch {
            return Ok(remote);
        }
        if remote.grant.epoch > expected_epoch {
            self.drop_root_epoch(id, Some(expected_epoch))?;
            return Err(stale_incarnation());
        }
        self.invalidate_remote_root(id)?;
        let refreshed = self.acquire_remote_root_uncached(id, right)?;
        if refreshed.grant.epoch == expected_epoch {
            return Ok(refreshed);
        }
        if refreshed.grant.epoch > expected_epoch {
            self.drop_root_epoch(id, Some(expected_epoch))?;
        }
        Err(stale_incarnation())
    }

    /// Removes every record observed under one incarnation of a root.
    fn drop_root_epoch(&self, id: &RootId, epoch: Option<u64>) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.remove_root_epoch(id, epoch);
        Ok(())
    }

    fn observe_remote_epoch(&self, id: &RootId, epoch: u64) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.observe_root_epoch(id, epoch);
        Ok(())
    }

    fn remote_expected_identity(
        &self,
        root_id: &RootId,
        relative: &StoragePath,
        expected_epoch: Option<u64>,
    ) -> Result<Option<files::FileIdentity>> {
        let state = self.state.lock().map_err(|_| poisoned())?;
        let Some(record) = state
            .paths
            .get(&(root_id.clone(), relative.clone()))
            .and_then(|inode| state.inodes.get(inode))
        else {
            return Ok(None);
        };
        if expected_epoch.is_some_and(|epoch| record.epoch != Some(epoch)) {
            // A path bound to another incarnation would delete or rename the
            // wrong object in the current workspace.
            return Err(stale_incarnation());
        }
        Ok(Some(record.identity.clone()))
    }

    fn open_file_handle(&self, handle: FileHandle) -> Result<Arc<Mutex<OpenFileHandleSlot>>> {
        let state = self.state.lock().map_err(|_| poisoned())?;
        state
            .file_handles
            .get(&handle)
            .cloned()
            .ok_or_else(|| stale("unknown file handle"))
    }

    fn native_home_enabled(&self) -> bool {
        self.private_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .native_home_eligible
    }

    fn native_home_file_handle_guard(
        &self,
        file: &Arc<Mutex<OpenFileHandleSlot>>,
        right: RootRight,
    ) -> Result<Option<root::RootUse>> {
        if !self.native_home_enabled() {
            return Ok(None);
        }
        let root_id = {
            let file = file.lock().map_err(|_| poisoned())?;
            file.ensure_open()?;
            match &file.file {
                OpenFileHandle::Local(local) => Some(local.handle.root_id.clone()),
                OpenFileHandle::Remote(_) => None,
            }
        };
        root_id
            .map(|root_id| self.roots.enter_root(&root_id, right))
            .transpose()
    }

    fn native_home_directory_handle_guard(
        &self,
        handle: DirectoryHandle,
        right: RootRight,
    ) -> Result<Option<root::RootUse>> {
        if !self.native_home_enabled() {
            return Ok(None);
        }
        let root_id = {
            let state = self.state.lock().map_err(|_| poisoned())?;
            let directory = state
                .dir_handles
                .get(&handle)
                .ok_or_else(|| stale("unknown directory handle"))?;
            match &directory.handle {
                OpenLocalDirectory::Local(local) => Some(local.root_id.clone()),
                OpenLocalDirectory::OwnerRoot | OpenLocalDirectory::Remote(_) => None,
            }
        };
        root_id
            .map(|root_id| self.roots.enter_root(&root_id, right))
            .transpose()
    }

    fn check_peer_file_handle(
        &self,
        handle: FileHandle,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        identity: &files::FileIdentity,
    ) -> Result<()> {
        self.open_file_handle(handle)?
            .lock()
            .map_err(|_| poisoned())?
            .check_peer(peer_node_id, access, identity)
    }

    fn peer_write_alignment(&self, handle: FileHandle) -> Result<usize> {
        self.open_file_handle(handle)?
            .lock()
            .map_err(|_| poisoned())?
            .write_alignment()
    }

    fn check_peer_directory_handle(
        &self,
        handle: DirectoryHandle,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        identity: &files::FileIdentity,
    ) -> Result<()> {
        let state = self.state.lock().map_err(|_| poisoned())?;
        let directory = state
            .dir_handles
            .get(&handle)
            .ok_or_else(|| stale("unknown directory handle"))?;
        let OpenLocalDirectory::Local(local) = &directory.handle else {
            return Err(stale("peer directory handle is not local to Home"));
        };
        if local.root_id != access.id
            || (!identity.0.is_empty() && local.identity != *identity)
            || local
                .peer
                .as_ref()
                .is_none_or(|scope| scope.node_id != peer_node_id || scope.access != *access)
        {
            return Err(stale(
                "peer directory handle belongs to another open or grant",
            ));
        }
        Ok(())
    }

    fn peer_handle_sessions(&self) -> Result<HashSet<(String, String)>> {
        let mut sessions = self.roots.cached_peer_sessions()?;
        let (files, directories) = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            // Failed admissions have no receipt and need no extra Meta lookup.
            state
                .write_sessions
                .retain(|_, token| Arc::weak_count(token) != 0);
            sessions.extend(state.write_sessions.keys().cloned());
            (
                state.file_handles.values().cloned().collect::<Vec<_>>(),
                state
                    .dir_handles
                    .values()
                    .filter_map(|open| match &open.handle {
                        OpenLocalDirectory::Local(local) => local.peer.clone(),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )
        };
        for scope in directories {
            sessions.insert((scope.node_id, scope.access.session_id));
        }
        for slot in files {
            let slot = slot.lock().map_err(|_| poisoned())?;
            if let OpenFileHandle::Local(local) = &slot.file
                && let Some(scope) = &local.handle.peer
            {
                sessions.insert((scope.node_id.clone(), scope.access.session_id.clone()));
            }
        }
        Ok(sessions)
    }

    fn reap_peer_session(&self, node_id: &str, session_id: &str) -> Result<usize> {
        self.roots.fence_peer_session(node_id, session_id)?;
        let scopes = self
            .locks
            .lock()
            .map_err(|_| poisoned())?
            .peer_sessions
            .remove(&(node_id.into(), session_id.into()))
            .unwrap_or_default();
        let lock_cleanup_error = self
            .release_home_lock_scopes(scopes.into_iter().collect())
            .err();
        let files = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            let key = (node_id.to_owned(), session_id.to_owned());
            state.write_sessions.remove(&key);
            state.fenced_peer_sessions.insert(key);
            state.dir_handles.retain(|_, open| match &open.handle {
                OpenLocalDirectory::Local(local) => local.peer.as_ref().is_none_or(|scope| {
                    scope.node_id != node_id || scope.access.session_id != session_id
                }),
                _ => true,
            });
            state
                .file_handles
                .iter()
                .map(|(id, slot)| (*id, slot.clone()))
                .collect::<Vec<_>>()
        };
        let mut reclaimed = 0;
        for (id, slot) in files {
            let belongs = {
                let slot = slot.lock().map_err(|_| poisoned())?;
                matches!(&slot.file, OpenFileHandle::Local(local)
                    if local.handle.peer.as_ref().is_some_and(|scope|
                        scope.node_id == node_id && scope.access.session_id == session_id))
            };
            if !belongs {
                continue;
            }
            if self
                .state
                .lock()
                .map_err(|_| poisoned())?
                .file_handles
                .remove(&id)
                .is_some()
            {
                // A prior operation that already cloned this slot must finish
                // before we mark it closed; any later one sees STALE.
                slot.lock().map_err(|_| poisoned())?.closed = true;
                reclaimed += 1;
            }
        }
        if let Some(error) = lock_cleanup_error {
            return Err(error);
        }
        Ok(reclaimed)
    }

    /// A peer names a parent by path, but its FUSE inode denotes a particular
    /// directory object. Check the actual opened parent under namespace_lock
    /// before applying a child mutation, so rename + same-name recreation
    /// cannot redirect that mutation into a different directory.
    fn check_peer_parent(
        &self,
        data_dir: &StoragePath,
        parent: &StoragePath,
        expected: &files::FileIdentity,
    ) -> Result<()> {
        // The workspace root cannot be renamed inside OwnerFs. Its grant and
        // epoch fence recreation, so the common root-level hot path needs no
        // additional disk lookup for each file operation.
        if parent.is_root() {
            return Ok(());
        }
        let physical = data_dir.join_path(parent).map_err(Error::from)?;
        let dir = self.disk.open_dir(&physical).map_err(Error::from)?;
        let actual = identity_from_metadata(&dir.metadata().map_err(Error::from)?)?;
        check_expected_identity(Some(expected), &actual)
    }

    fn namespace_parent_attributes(
        &self,
        data_dir: &StoragePath,
        parent: &StoragePath,
        expected: &files::FileIdentity,
    ) -> Result<FileAttributes> {
        self.namespace_parent_attributes_with_dir(data_dir, parent, expected)
            .map(|(attributes, _dir)| attributes)
    }

    /// Same as [`Self::namespace_parent_attributes`] but keeps the open parent
    /// directory so callers can resolve a child without re-walking the path.
    fn namespace_parent_attributes_with_dir(
        &self,
        data_dir: &StoragePath,
        parent: &StoragePath,
        expected: &files::FileIdentity,
    ) -> Result<(
        FileAttributes,
        <LocalFs as crate::node::storage::FileStore>::Directory,
    )> {
        let physical = data_dir.join_path(parent).map_err(Error::from)?;
        let dir = self.disk.open_dir(&physical).map_err(Error::from)?;
        let metadata = dir.metadata().map_err(Error::from)?;
        if !parent.is_root() {
            let actual = identity_from_metadata(&metadata)?;
            check_expected_identity(Some(expected), &actual)?;
        }
        Ok((attributes_from_metadata(metadata)?, dir))
    }

    fn peer_lookup(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected_parent: Option<&files::FileIdentity>,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Lookup)?;
        let relative = storage_path_from_os(path)?;
        if !relative.is_root() {
            let (parent, name) = split_parent_name(path)?;
            if !parent.is_root() {
                let expected = expected_parent.ok_or_else(|| {
                    Error::coded(
                        afs_error::NODE_VFS_INVALID,
                        "lookup under a nested directory requires its identity",
                    )
                })?;
                let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
                let root_use = self.roots.enter_root(&access.id, RootRight::Lookup)?;
                // Native writers may rename ancestors outside namespace_lock.
                // Keep resolving the child by path on native Home: reusing the
                // fd would follow the original directory even after a rename.
                // On walk errors use the original path to preserve error order
                // (e.g. a stale parent takes precedence over a missing child).
                let physical = root_use
                    .data_dir()
                    .join_path(&parent)
                    .map_err(Error::from)?;
                if !self.native_home_enabled()
                    && let Ok(dir) = self.disk.open_metadata_parent(&physical)
                {
                    let actual = identity_from_metadata(&dir.metadata().map_err(Error::from)?)?;
                    check_expected_identity(Some(expected), &actual)?;
                    // Preserve the second grant check after parent validation.
                    let _lookup = self.roots.enter_root(&access.id, RootRight::Lookup)?;
                    let metadata = dir.child_metadata(&name).map_err(Error::from)?;
                    return self.owner_entry_from_metadata(&access.id, relative, None, metadata);
                }
                self.check_peer_parent(root_use.data_dir(), &parent, expected)?;
                return self.owner_entry_for_path(&access.id, relative, None);
            }
        }
        self.owner_entry_for_path(&access.id, relative, None)
    }

    fn peer_getattr(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        file: Option<&files::RemoteFile>,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Lookup)?;
        if let Some(file) = file {
            check_remote_file_scope(access, file)?;
            let handle = decode_file_handle(file)?;
            let open = self.open_file_handle(handle)?;
            let open = open.lock().map_err(|_| poisoned())?;
            open.check_peer(peer_node_id, access, &file.identity)?;
            let OpenFileHandle::Local(local) = &open.file else {
                return Err(stale("Home peer handle is not local to this OwnerFs"));
            };
            check_expected_identity(expected, &local.handle.identity)?;
            let attributes = local.attributes()?;
            return Ok(files::OwnerEntry {
                root_id: access.id.clone(),
                identity: local.handle.identity.clone(),
                attributes,
            });
        }
        self.owner_entry_for_path(&access.id, storage_path_from_os(path)?, expected)
    }

    fn peer_statfs(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
    ) -> Result<FilesystemCapacity> {
        self.validate_peer(access, peer_node_id, RootRight::Read)?;
        let relative = storage_path_from_os(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Read)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        check_expected_identity(expected, &identity)?;
        self.disk.statvfs().map_err(Error::from)
    }

    #[allow(clippy::too_many_arguments)]
    fn peer_create_with_options(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        flags: i32,
        mode: u32,
        expected_parent: &files::FileIdentity,
        options: OpenOptions,
    ) -> Result<remote::RemoteCreatedFile> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let (parent, name) = split_parent_name(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        let parent_attributes =
            self.namespace_parent_attributes(root_use.data_dir(), &parent, expected_parent)?;
        let child = parent.join_component(&name).map_err(Error::from)?;
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        let (create_flags, reopen_flags) = peer_create_flags(flags, self.peer_forward_o_direct);
        let created_new = path_missing_before_create(&self.disk, &physical)?;
        if created_new {
            authorize_create_in_directory(ctx, &parent_attributes)?;
        }
        let create_file = self
            .disk
            .open_file(&physical, OpenSpec::new(create_flags, mode))
            .map_err(Error::from)?;
        if created_new {
            apply_created_file_owner_and_mode(
                &create_file,
                ctx,
                created_gid(ctx, &parent_attributes),
                mode,
            )?;
        }
        let created_metadata = create_file.metadata().map_err(Error::from)?;
        let created_identity = identity_from_metadata(&created_metadata)?;
        drop(create_file);
        let file = self
            .disk
            .open_file(&physical, OpenSpec::new(reopen_flags, 0))
            .map_err(Error::from)?
            .for_peer(reopen_flags);
        let reopened_identity = identity_from_metadata(&file.metadata().map_err(Error::from)?)?;
        if reopened_identity != created_identity {
            return Err(stale("created file was replaced before readonly reopen"));
        }
        let write_sync = write_sync_mode_from_flags(flags);
        let needs_flush = flags & libc::O_TRUNC != 0 && write_sync == WriteSyncMode::None;
        if flags & libc::O_TRUNC != 0 {
            write_sync.sync(&file)?;
        }
        if options.kill_suidgid {
            clear_suidgid_on_file(&file)?;
        }
        let metadata = file.metadata().map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.ensure_peer_session(peer_node_id, access)?;
        state.inode_for_path(
            access.id.clone(),
            child,
            identity.clone(),
            attributes.clone(),
            attributes.kind,
        );
        let local_handle = state.insert_file_handle(
            files::LocalOpenFile {
                #[cfg(test)]
                private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                    root_use.grant(),
                ))),
                root_id: access.id.clone(),
                identity: identity.clone(),
                file,
                peer: Some(files::PeerOpenScope {
                    node_id: peer_node_id.to_owned(),
                    access: access.clone(),
                }),
            },
            needs_flush,
            write_sync,
            flags,
        );
        Ok(remote::RemoteCreatedFile {
            entry: files::OwnerEntry {
                root_id: access.id.clone(),
                identity: identity.clone(),
                attributes: attributes.clone(),
            },
            file: remote_file(access, identity, local_handle),
        })
    }

    fn peer_mkdir(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        mode: u32,
        expected_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let (parent, _) = split_parent_name(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        let parent_attributes =
            self.namespace_parent_attributes(root_use.data_dir(), &parent, expected_parent)?;
        let relative = storage_path_from_os(path)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        authorize_create_in_directory(ctx, &parent_attributes)?;
        let mode = mode | (parent_attributes.mode & libc::S_ISGID);
        self.disk.mkdir(&physical, mode).map_err(Error::from)?;
        apply_created_path_owner_with_gid_and_mode(
            &self.disk,
            &physical,
            ctx.uid,
            created_gid(ctx, &parent_attributes),
            mode,
        )?;
        let dir = self.disk.open_dir(&physical).map_err(Error::from)?;
        dir.sync_all().map_err(Error::from)?;
        self.owner_entry_in_root(&access.id, root_use.data_dir(), relative, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn peer_mknod(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        kind: SpecialFileKind,
        mode: u32,
        expected_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        reject_unprivileged_device_node(ctx, kind)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let (parent, _) = split_parent_name(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        self.check_peer_parent(root_use.data_dir(), &parent, expected_parent)?;
        let parent_metadata = self
            .disk
            .metadata(
                &root_use
                    .data_dir()
                    .join_path(&parent)
                    .map_err(Error::from)?,
            )
            .map_err(Error::from)?;
        let parent_attributes = attributes_from_metadata(parent_metadata)?;
        authorize_create_in_directory(ctx, &parent_attributes)?;
        let relative = storage_path_from_os(path)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        mknod_at_storage_path(&self.disk, &physical, kind, mode).map_err(Error::from)?;
        apply_created_path_owner_with_gid_and_mode(
            &self.disk,
            &physical,
            ctx.uid,
            created_gid(ctx, &parent_attributes),
            mode,
        )?;
        self.owner_entry_in_root(&access.id, root_use.data_dir(), relative, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn peer_setattr_with_options(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        file: Option<&files::RemoteFile>,
        change: &AttributeChange,
        options: SetAttrOptions,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        if let Some(file) = file {
            check_remote_file_scope(access, file)?;
            let handle = decode_file_handle(file)?;
            self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
            let identity = {
                let slot = self.open_file_handle(handle)?;
                let slot = slot.lock().map_err(|_| poisoned())?;
                let OpenFileHandle::Local(local) = &slot.file else {
                    return Err(stale("Home peer handle is not local to this OwnerFs"));
                };
                local.handle.identity.clone()
            };
            let attributes = self.setattr_with_options(
                ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                Some(handle),
                change,
                options,
            )?;
            return Ok(files::OwnerEntry {
                root_id: access.id.clone(),
                identity,
                attributes,
            });
        }
        let relative = storage_path_from_os(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        let entry =
            self.owner_entry_in_root(&access.id, root_use.data_dir(), relative.clone(), expected)?;
        let inode = self
            .state
            .lock()
            .map_err(|_| poisoned())?
            .paths
            .get(&(entry.root_id.clone(), relative.clone()))
            .copied()
            .ok_or_else(|| stale("peer setattr inode missing"))?;
        let attributes =
            self.setattr_with_options(ctx, backend_inode(inode), None, change, options)?;
        self.owner_entry_in_root(
            &access.id,
            root_use.data_dir(),
            relative,
            Some(&entry.identity),
        )
        .map(|mut refreshed| {
            refreshed.attributes = attributes;
            refreshed
        })
    }

    fn peer_xattr_target(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        right: RootRight,
    ) -> Result<(StoragePath, FileAttributes, root::RootUse)> {
        self.validate_peer(access, peer_node_id, right)?;
        let relative = storage_path_from_os(path)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let root_use = self.roots.enter_root(&access.id, right)?;
        let entry = self.owner_entry_for_path(&access.id, relative.clone(), Some(expected))?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        Ok((physical, entry.attributes, root_use))
    }

    fn peer_getxattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        name: &OsStr,
    ) -> Result<Vec<u8>> {
        validate_user_xattr_name(name)?;
        let (physical, attributes, _root) =
            self.peer_xattr_target(peer_node_id, access, path, expected, RootRight::Read)?;
        authorize_read(ctx, &attributes)?;
        self.disk.get_xattr(&physical, name).map_err(Error::from)
    }

    fn peer_listxattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
    ) -> Result<Vec<u8>> {
        let (physical, attributes, _root) =
            self.peer_xattr_target(peer_node_id, access, path, expected, RootRight::Read)?;
        authorize_read(ctx, &attributes)?;
        let list = self.disk.list_xattr(&physical).map_err(Error::from)?;
        Ok(filter_user_xattr_list(list))
    }

    #[allow(clippy::too_many_arguments)]
    fn peer_setxattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        name: &OsStr,
        value: &[u8],
        flags: i32,
    ) -> Result<()> {
        validate_user_xattr_name(name)?;
        let (physical, attributes, _root) =
            self.peer_xattr_target(peer_node_id, access, path, expected, RootRight::Write)?;
        authorize_write(ctx, &attributes)?;
        self.disk
            .set_xattr(&physical, name, value, flags)
            .map_err(Error::from)
    }

    fn peer_removexattr(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: &files::FileIdentity,
        name: &OsStr,
    ) -> Result<()> {
        validate_user_xattr_name(name)?;
        let (physical, attributes, _root) =
            self.peer_xattr_target(peer_node_id, access, path, expected, RootRight::Write)?;
        authorize_write(ctx, &attributes)?;
        self.disk.remove_xattr(&physical, name).map_err(Error::from)
    }

    fn peer_readlink(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
    ) -> Result<Vec<u8>> {
        self.validate_peer(access, peer_node_id, RootRight::Lookup)?;
        let relative = storage_path_from_os(path)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Lookup)?;
        self.owner_entry_for_path(&access.id, relative.clone(), expected)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        self.disk
            .read_link(&physical)
            .map(|target| target.into_vec())
            .map_err(Error::from)
    }

    fn peer_symlink(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        target: &OsStr,
        expected_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let (parent, _) = split_parent_name(path)?;
        let relative = storage_path_from_os(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        self.check_peer_parent(root_use.data_dir(), &parent, expected_parent)?;
        let parent_entry = self.owner_entry_in_root(
            &access.id,
            root_use.data_dir(),
            parent,
            Some(expected_parent),
        )?;
        authorize_create_in_directory(ctx, &parent_entry.attributes)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        self.disk.symlink(&physical, target).map_err(Error::from)?;
        apply_created_path_owner_with_gid(
            &self.disk,
            &physical,
            ctx.uid,
            created_gid(ctx, &parent_entry.attributes),
        )?;
        self.owner_entry_in_root(&access.id, root_use.data_dir(), relative, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn peer_link(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        old_path: &OsStr,
        new_path: &OsStr,
        expected_old: &files::FileIdentity,
        expected_new_parent: &files::FileIdentity,
    ) -> Result<files::OwnerEntry> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let old_relative = storage_path_from_os(old_path)?;
        let new_relative = storage_path_from_os(new_path)?;
        let (new_parent, _) = split_parent_name(new_path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        self.check_peer_parent(root_use.data_dir(), &new_parent, expected_new_parent)?;
        let source_entry =
            self.owner_entry_for_path(&access.id, old_relative.clone(), Some(expected_old))?;
        let parent_entry =
            self.owner_entry_for_path(&access.id, new_parent.clone(), Some(expected_new_parent))?;
        authorize_read(ctx, &source_entry.attributes)?;
        authorize_create_in_directory(ctx, &parent_entry.attributes)?;
        let source = root_use
            .data_dir()
            .join_path(&old_relative)
            .map_err(Error::from)?;
        let target = root_use
            .data_dir()
            .join_path(&new_relative)
            .map_err(Error::from)?;
        self.disk.hard_link(&source, &target).map_err(Error::from)?;

        let target_metadata = self.disk.metadata(&target).map_err(Error::from)?;
        let target_kind = kind_from_metadata(&target_metadata)?;
        let target_identity = identity_from_metadata(&target_metadata)?;
        let target_attributes = attributes_from_metadata(target_metadata)?;
        let refreshed_source = self.disk.metadata(&source).map_err(Error::from)?;
        let refreshed_source_identity = identity_from_metadata(&refreshed_source)?;
        let refreshed_source_kind = kind_from_metadata(&refreshed_source)?;
        let refreshed_source_attributes = attributes_from_metadata(refreshed_source)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if let Some(source_inode) = state.paths.get(&(access.id.clone(), old_relative)).copied() {
            state.update_record(
                source_inode,
                refreshed_source_identity,
                refreshed_source_attributes,
                refreshed_source_kind,
            )?;
        }
        state.inode_for_path(
            access.id.clone(),
            new_relative,
            target_identity.clone(),
            target_attributes.clone(),
            target_kind,
        );
        Ok(files::OwnerEntry {
            root_id: access.id.clone(),
            identity: target_identity,
            attributes: target_attributes,
        })
    }

    fn peer_unlink(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        expected_parent: &files::FileIdentity,
    ) -> Result<()> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let relative = storage_path_from_os(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        let (parent, _) = split_parent_name(path)?;
        let parent_attributes =
            self.namespace_parent_attributes(root_use.data_dir(), &parent, expected_parent)?;
        let victim = self.owner_entry_for_path(&access.id, relative.clone(), expected)?;
        authorize_namespace_remove(ctx, &parent_attributes, &victim.attributes)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        self.disk.remove_file(&physical).map_err(Error::from)?;
        let removed = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            state.remove_path(&access.id, relative)
        };
        if let Some((inode, Some(replacement))) = removed {
            self.refresh_cached_inode_at(&access.id, inode, root_use.data_dir(), &replacement)?;
        }
        Ok(())
    }

    fn peer_rmdir(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
        expected_parent: &files::FileIdentity,
    ) -> Result<()> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let relative = storage_path_from_os(path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        let (parent, _) = split_parent_name(path)?;
        let parent_attributes =
            self.namespace_parent_attributes(root_use.data_dir(), &parent, expected_parent)?;
        let victim = self.owner_entry_for_path(&access.id, relative.clone(), expected)?;
        authorize_namespace_remove(ctx, &parent_attributes, &victim.attributes)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        self.disk.remove_dir(&physical).map_err(Error::from)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.remove_path(&access.id, relative);
        Ok(())
    }

    fn peer_rmdir_root(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        expected_root: &files::FileIdentity,
    ) -> Result<()> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        // 与本机路径不同，数据目录缺失时不放行：此时无法校验 expected_root。入口节点上
        // 远端 root 的 entry TTL 为 0，rmdir 前的 LOOKUP 已返回 ENOENT；残留由 Home
        // 启动时的 zombie 检测清理。
        let victim =
            self.owner_entry_for_path(&access.id, StoragePath::root(), Some(expected_root))?;
        // 节点授权只说明对端可以写这个 workspace，不说明调用者可以删除挂载根下的目录。
        // 与其他 peer 删除一样，按 caller 重做本机 FUSE 入口由内核完成的检查：挂载根
        // 属 root、0755，非 root 调用者被拒绝。
        authorize_namespace_remove(ctx, &self.owner_root_attributes()?, &victim.attributes)?;
        let (data_dir, _) = self
            .roots
            .local_root_data_dir(&access.id)?
            .ok_or_else(|| Error::coded(afs_error::NODE_VFS_NOT_FOUND, "root not found on Home"))?;
        self.ensure_root_empty(&access.id, &data_dir)?;
        afs_logging::info!(
            "ownerfs.peer_rmdir_root.accepted";
            "root_id" => ?access.id, "peer_node_id" => peer_node_id, "uid" => ctx.uid
        );
        self.delete_local_root(&access.id, Some(access.epoch), Some(expected_root), false)
    }

    #[allow(clippy::too_many_arguments)]
    fn peer_rename(
        &self,
        ctx: &RequestContext,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        old_path: &OsStr,
        new_path: &OsStr,
        expected_old: Option<&files::FileIdentity>,
        expected_new: Option<&files::FileIdentity>,
        expected_old_parent: &files::FileIdentity,
        expected_new_parent: &files::FileIdentity,
        flags: RenameFlags,
    ) -> Result<()> {
        let rename_mode = rename_mode_from_flags(flags)?;
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let old_relative = storage_path_from_os(old_path)?;
        let new_relative = storage_path_from_os(new_path)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Write)?;
        let (old_parent, _) = split_parent_name(old_path)?;
        let (new_parent, _) = split_parent_name(new_path)?;
        let old_parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &old_parent,
            expected_old_parent,
        )?;
        let new_parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &new_parent,
            expected_new_parent,
        )?;
        let old_entry =
            self.owner_entry_for_path(&access.id, old_relative.clone(), expected_old)?;
        let physical_old = root_use
            .data_dir()
            .join_path(&old_relative)
            .map_err(Error::from)?;
        let physical_new = root_use
            .data_dir()
            .join_path(&new_relative)
            .map_err(Error::from)?;
        let new_entry = if expected_new.is_some() {
            Some(self.owner_entry_for_path(&access.id, new_relative.clone(), expected_new)?)
        } else {
            match self.disk.metadata(&physical_new) {
                Ok(metadata) => {
                    let identity = identity_from_metadata(&metadata)?;
                    let attributes = attributes_from_metadata(metadata)?;
                    Some(files::OwnerEntry {
                        root_id: access.id.clone(),
                        identity,
                        attributes,
                    })
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(Error::from(error)),
            }
        };
        authorize_namespace_remove(ctx, &old_parent_attributes, &old_entry.attributes)?;
        authorize_create_in_directory(ctx, &new_parent_attributes)?;
        if let Some(victim) = &new_entry {
            authorize_namespace_remove(ctx, &new_parent_attributes, &victim.attributes)?;
        }
        let same_hardlink = flags.0 == 0
            && new_entry
                .as_ref()
                .is_some_and(|entry| entry.identity == old_entry.identity);
        self.disk
            .rename(&physical_old, &physical_new, rename_mode)
            .map_err(Error::from)?;
        if same_hardlink {
            let entry = new_entry.ok_or_else(|| stale("rename hardlink target disappeared"))?;
            self.remember_alias_path(
                &access.id,
                new_relative,
                entry.identity,
                entry.attributes.clone(),
                entry.attributes.kind,
            )?;
        } else {
            self.state.lock().map_err(|_| poisoned())?.rename_path(
                access.id.clone(),
                old_relative,
                new_relative,
            );
        }
        Ok(())
    }

    fn peer_opendir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        expected: Option<&files::FileIdentity>,
    ) -> Result<files::RemoteDirectory> {
        self.validate_peer(access, peer_node_id, RootRight::Lookup)?;
        let relative = storage_path_from_os(path)?;
        let entry = self.owner_entry_for_path(&access.id, relative.clone(), expected)?;
        if entry.attributes.kind != FileKind::Directory {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::NotADirectory,
            )));
        }
        let root_use = self.roots.enter_root(&access.id, RootRight::Lookup)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        let directory = self.disk.open_dir(&physical).map_err(Error::from)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.ensure_peer_session(peer_node_id, access)?;
        let inode = state.inode_for_path(
            access.id.clone(),
            relative,
            entry.identity.clone(),
            entry.attributes.clone(),
            FileKind::Directory,
        );
        let handle = state.insert_dir_handle(
            inode,
            OpenLocalDirectory::Local(files::LocalOpenDirectory {
                #[cfg(test)]
                private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                    root_use.grant(),
                ))),
                root_id: access.id.clone(),
                identity: entry.identity.clone(),
                directory,
                peer: Some(files::PeerOpenScope {
                    node_id: peer_node_id.to_owned(),
                    access: access.clone(),
                }),
            }),
        );
        Ok(remote_directory(access, entry.identity, handle))
    }

    fn peer_readdir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        directory: &files::RemoteDirectory,
        cookie: u64,
        max_entries: usize,
    ) -> Result<Vec<remote::RemoteDirectoryEntry>> {
        self.validate_peer(access, peer_node_id, RootRight::Lookup)?;
        check_remote_directory_scope(access, directory)?;
        let handle = decode_directory_handle(directory)?;
        self.check_peer_directory_handle(handle, peer_node_id, access, &directory.identity)?;
        if !self.native_home_enabled()
            && let Some(rows) =
                self.peer_readdir_checked(peer_node_id, access, handle, cookie, max_entries)?
        {
            return Ok(rows);
        }
        // Native Home and directories changed during the batch use the original path.
        let entries = self.readdir(handle, cookie, max_entries)?;
        entries
            .into_iter()
            .map(|entry| {
                let relative = self
                    .state
                    .lock()
                    .map_err(|_| poisoned())?
                    .inodes
                    .get(&entry.inode.value)
                    .ok_or_else(|| stale("peer readdir entry inode missing"))?
                    .relative
                    .clone();
                Ok(remote::RemoteDirectoryEntry {
                    name: entry.name,
                    entry: self.owner_entry_for_path(&access.id, relative, None)?,
                    next_cookie: entry.next_cookie,
                })
            })
            .collect()
    }

    fn peer_readdir_checked(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        handle: DirectoryHandle,
        cookie: u64,
        max_entries: usize,
    ) -> Result<Option<Vec<remote::RemoteDirectoryEntry>>> {
        let (parent, names) = {
            let state = self.state.lock().map_err(|_| poisoned())?;
            let directory = state
                .dir_handles
                .get(&handle)
                .ok_or_else(|| stale("unknown directory handle"))?;
            let OpenLocalDirectory::Local(open) = &directory.handle else {
                return Err(stale("peer directory handle is not local to Home"));
            };
            let _change = self.roots.directory_change(&open.root_id);
            state.local_directory_page(directory.inode, open, cookie, max_entries)?
        };
        self.peer_readdir_entries(peer_node_id, access, &parent, names)
    }

    fn peer_readdir_entries(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        parent: &NodeRecord,
        mut names: impl Iterator<Item = (u64, OsString)>,
    ) -> Result<Option<Vec<remote::RemoteDirectoryEntry>>> {
        let mut rows = Vec::with_capacity(names.size_hint().0);
        while let Some(first) = names.next() {
            let root = self.roots.enter_root(&parent.root_id, RootRight::Lookup)?;
            let physical = root
                .data_dir()
                .join_path(&parent.relative)
                .map_err(Error::from)?;
            let dir = match self.disk.open_metadata_parent(&physical) {
                Ok(dir) => dir,
                Err(error) => {
                    // A stale parent takes precedence over a failed metadata walk.
                    self.check_peer_parent(root.data_dir(), &parent.relative, &parent.identity)?;
                    return Err(Error::from(error));
                }
            };
            let before = dir.metadata().map_err(Error::from)?;
            check_expected_identity(Some(&parent.identity), &identity_from_metadata(&before)?)?;
            // A slow child lookup must not hold up writes in other workspaces.
            let start = rows.len();
            for (next_cookie, name) in std::iter::once(first).chain(&mut names).take(128) {
                let _lookup = self.roots.enter_root(&parent.root_id, RootRight::Lookup)?;
                let metadata = dir.child_metadata(&name).map_err(Error::from)?;
                let entry = files::OwnerEntry {
                    root_id: parent.root_id.clone(),
                    identity: identity_from_metadata(&metadata)?,
                    attributes: attributes_from_metadata(metadata)?,
                };
                rows.push(remote::RemoteDirectoryEntry {
                    name,
                    entry,
                    next_cookie,
                });
            }
            // An open fd survives both an outlet rename and workspace deletion.
            // Check the original peer grant (including epoch) before publishing.
            self.roots
                .validate_peer_root_access(access, peer_node_id, RootRight::Lookup)?;
            let _namespace = if parent.relative.is_root() {
                None
            } else {
                Some(self.namespace_lock.lock().map_err(|_| poisoned())?)
            };
            let current = self.disk.open_dir(&physical)?.metadata()?;
            check_expected_identity(Some(&parent.identity), &identity_from_metadata(&current)?)?;
            // Don't reattach a child removed or renamed while we read the batch.
            if PeerBatchDirectoryVersion::from_metadata(&before)
                != PeerBatchDirectoryVersion::from_metadata(&current)
            {
                return Ok(None);
            }
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            if !parent.version.0.is_empty() && state.root_version(&access.id) != parent.version {
                return Err(stale("workspace changed during peer readdir"));
            }
            for row in &rows[start..] {
                let child = parent
                    .relative
                    .join_component(&row.name)
                    .map_err(Error::from)?;
                state.inode_for_observed_path(
                    parent.root_id.clone(),
                    child,
                    row.entry.identity.clone(),
                    row.entry.attributes.clone(),
                    row.entry.attributes.kind,
                );
            }
        }
        Ok(Some(rows))
    }

    fn peer_fsyncdir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        directory: &files::RemoteDirectory,
        data_only: bool,
    ) -> Result<()> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        check_remote_directory_scope(access, directory)?;
        self.check_peer_directory_handle(
            decode_directory_handle(directory)?,
            peer_node_id,
            access,
            &directory.identity,
        )?;
        self.fsyncdir(
            decode_directory_handle(directory)?,
            if data_only {
                SyncMode::DataOnly
            } else {
                SyncMode::Full
            },
        )
    }

    fn peer_releasedir(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        directory: files::RemoteDirectory,
    ) -> Result<()> {
        check_remote_directory_scope(access, &directory)?;
        self.check_peer_directory_handle(
            decode_directory_handle(&directory)?,
            peer_node_id,
            access,
            &directory.identity,
        )?;
        self.releasedir(decode_directory_handle(&directory)?)
    }

    fn peer_open_with_options(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        path: &OsStr,
        flags: i32,
        expected: Option<&files::FileIdentity>,
        options: OpenOptions,
    ) -> Result<(files::RemoteFile, FileAttributes, Option<Vec<u8>>)> {
        let right = if !options.kill_suidgid
            && flags & libc::O_ACCMODE == libc::O_RDONLY
            && flags & libc::O_TRUNC == 0
        {
            RootRight::Read
        } else {
            RootRight::Write
        };
        self.validate_peer(access, peer_node_id, right)?;
        let relative = storage_path_from_os(path)?;
        let root_use = self
            .roots
            .enter_open(&access.id, right, flags, options.kill_suidgid)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        let open_flags = peer_open_flags(flags, self.peer_forward_o_direct);
        let file = self
            .disk
            .open_file(&physical, OpenSpec::new(open_flags, 0))
            .map_err(Error::from)?
            .for_peer(open_flags);
        let metadata = file.metadata().map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        check_expected_identity(expected, &identity)?;
        let write_sync = write_sync_mode_from_flags(flags);
        let mut needs_flush = flags & libc::O_TRUNC != 0;
        if flags & libc::O_TRUNC != 0 {
            file.set_len(0).map_err(Error::from)?;
            write_sync.sync(&file)?;
            if write_sync != WriteSyncMode::None {
                needs_flush = false;
            }
        }
        if options.kill_suidgid {
            clear_suidgid_on_file(&file)?;
        }
        let metadata = if flags & libc::O_TRUNC != 0 || options.kill_suidgid {
            file.metadata().map_err(Error::from)?
        } else {
            metadata
        };
        let attributes = attributes_from_metadata(metadata)?;
        // A small read-only OPEN carries the contents in its reply. Read from
        // the just-opened OS file before inserting the handle: a separate
        // peer_read would repeat grant validation and a handle-table lookup.
        // A failed or short speculative read only disables prefetch; OPEN
        // itself still succeeds and the caller can issue a normal READ.
        let prefetched_data = if flags & libc::O_ACCMODE == libc::O_RDONLY
            && flags & (libc::O_PATH | libc::O_DIRECT) == 0
            && attributes.size <= OPEN_PREFETCH_LIMIT
        {
            let mut bytes = vec![0; attributes.size as usize];
            match file.read_at(0, &mut bytes) {
                Ok(read) if read == bytes.len() => Some(bytes),
                _ => None,
            }
        } else {
            None
        };
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.ensure_peer_session(peer_node_id, access)?;
        state.inode_for_path(
            access.id.clone(),
            relative,
            identity.clone(),
            attributes.clone(),
            attributes.kind,
        );
        let handle = state.insert_file_handle(
            files::LocalOpenFile {
                #[cfg(test)]
                private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                    root_use.grant(),
                ))),
                root_id: access.id.clone(),
                identity: identity.clone(),
                file,
                peer: Some(files::PeerOpenScope {
                    node_id: peer_node_id.to_owned(),
                    access: access.clone(),
                }),
            },
            needs_flush,
            write_sync,
            flags,
        );
        Ok((
            remote_file(access, identity, handle),
            attributes,
            prefetched_data,
        ))
    }

    fn peer_read(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> Result<usize> {
        self.validate_peer(access, peer_node_id, RootRight::Read)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        self.read(handle, offset, out)
    }

    /// A peer read for callers that copy the bytes themselves: the same
    /// validation as `peer_read`, but a local open is duplicated under its
    /// lock and read through the duplicate afterwards, so one window's slots
    /// can be copied concurrently. Remote opens keep the locked path.
    pub fn peer_read_positional(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        out: &mut [u8],
    ) -> Result<usize> {
        self.validate_peer(access, peer_node_id, RootRight::Read)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        let slot = self.open_file_handle(handle)?;
        let _root_use = self.native_home_file_handle_guard(&slot, RootRight::Read)?;
        let duplicate = {
            let slot = slot.lock().map_err(|_| poisoned())?;
            slot.ensure_open()?;
            match &slot.file {
                OpenFileHandle::Local(open) => {
                    Some(open.handle.file.try_clone().map_err(Error::from)?)
                }
                OpenFileHandle::Remote(_) => None,
            }
        };
        match duplicate {
            Some(file) => file.read_at(offset, out).map_err(Error::from),
            None => self.read(handle, offset, out),
        }
    }

    /// Opens `parent` below the presented root for a batch prepare. Reading
    /// any file of the root needs exactly the grant a peer OPEN for reading
    /// needs, so one validation covers every file the batch packs.
    fn peer_batch_directory(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        parent: &OsStr,
    ) -> Result<PeerBatchDirectory> {
        self.validate_peer(access, peer_node_id, RootRight::Read)?;
        let relative = storage_path_from_os(parent)?;
        let root_use = self.roots.enter_root(&access.id, RootRight::Read)?;
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        let directory = self.disk.open_dir(&physical).map_err(Error::from)?;
        Ok(PeerBatchDirectory {
            directory,
            _root_use: root_use,
        })
    }

    fn peer_write_with_options(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> Result<usize> {
        self.validate_peer(access, peer_node_id, RootRight::Write)
            .map_err(write_authorization_failure)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        self.write_with_options(handle, offset, data, options)
    }

    fn peer_authorize_data_write(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
    ) -> Result<usize> {
        self.validate_peer(access, peer_node_id, RootRight::Write)
            .map_err(write_authorization_failure)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        self.peer_write_alignment(handle)
    }

    fn peer_flush(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
    ) -> Result<()> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        self.flush(handle)
    }

    fn peer_fsync(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
        data_only: bool,
    ) -> Result<()> {
        self.validate_peer(access, peer_node_id, RootRight::Write)?;
        check_remote_file_scope(access, file)?;
        let handle = decode_file_handle(file)?;
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        let mode = if data_only {
            SyncMode::DataOnly
        } else {
            SyncMode::Full
        };
        self.fsync(handle, mode)
    }

    fn peer_release(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        file: files::RemoteFile,
    ) -> Result<()> {
        // Same rule as peer_releasedir: the recorded open authorizes the close.
        check_remote_file_scope(access, &file)?;
        let handle = decode_file_handle(&file)?;
        // A retry after Home applied RELEASE but lost its ACK is successful.
        // Monotonic handle IDs are never reused; an existing handle still
        // requires the full peer/root/session check below.
        if !self
            .state
            .lock()
            .map_err(|_| poisoned())?
            .file_handles
            .contains_key(&handle)
        {
            return Ok(());
        }
        self.check_peer_file_handle(handle, peer_node_id, access, &file.identity)?;
        match self.release(handle) {
            Err(error) if error.code() == afs_error::NODE_OWNER_STALE_HANDLE => Ok(()),
            other => other,
        }
    }

    fn validate_peer(
        &self,
        access: &PresentedRootAccess,
        peer_node_id: &str,
        right: RootRight,
    ) -> Result<RootGrant> {
        let grant = self
            .roots
            .validate_peer_root_access(access, peer_node_id, right)?;
        let _share = self.share_lock.lock().map_err(|_| poisoned())?;
        let (notifier, next_fuse_ino) = {
            let mut cache = self.private_cache.lock().map_err(|_| poisoned())?;
            if cache.shared_roots.contains(&access.id) {
                return Ok(grant);
            }
            cache.shared_roots.insert(access.id.clone());
            (cache.notifier.clone(), cache.next_fuse_ino)
        };
        // The shared bit is visible to new replies. The separate share lock
        // keeps further peer admissions behind this invalidation barrier.
        if let Some(notifier) = notifier {
            for ino in 2..next_fuse_ino {
                if let Err(error) = notifier.inval_inode(fuser::INodeNo(ino), 0, 0) {
                    self.private_cache
                        .lock()
                        .map_err(|_| poisoned())?
                        .shared_roots
                        .remove(&access.id);
                    return Err(Error::from(error));
                }
            }
        }
        Ok(grant)
    }

    fn peer_authorize_transport(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
    ) -> Result<()> {
        self.roots
            .validate_peer_root_transport(access, peer_node_id)?;
        Ok(())
    }

    fn refresh_cached_inode_at(
        &self,
        root_id: &RootId,
        inode: u64,
        data_dir: &StoragePath,
        relative: &StoragePath,
    ) -> Result<()> {
        let physical = data_dir.join_path(relative).map_err(Error::from)?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let kind = kind_from_metadata(&metadata)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if let Some(record) = state.inodes.get(&inode)
            && &record.root_id != root_id
        {
            return Err(stale("cached inode root changed while refreshing hardlink"));
        }
        state.update_record(inode, identity, attributes, kind)
    }

    fn remember_alias_path(
        &self,
        root_id: &RootId,
        relative: StoragePath,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
    ) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.inode_for_path(root_id.clone(), relative, identity, attributes, kind);
        Ok(())
    }

    fn owner_entry_for_path(
        &self,
        root_id: &RootId,
        relative: StoragePath,
        expected: Option<&files::FileIdentity>,
    ) -> Result<files::OwnerEntry> {
        let root_use = self.roots.enter_root(root_id, RootRight::Lookup)?;
        self.owner_entry_in_root(root_id, root_use.data_dir(), relative, expected)
    }

    /// Reads a directory entry through a root the caller already admitted.
    ///
    /// A peer write handler must use the [`RootUse`] it acquired before its
    /// side effect for the reply entry: re-entering the root after a mutation
    /// could reject a grant the entry node then replays as a duplicate create.
    fn owner_entry_in_root(
        &self,
        root_id: &RootId,
        data_dir: &StoragePath,
        relative: StoragePath,
        expected: Option<&files::FileIdentity>,
    ) -> Result<files::OwnerEntry> {
        let physical = data_dir.join_path(&relative).map_err(Error::from)?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        self.owner_entry_from_metadata(root_id, relative, expected, metadata)
    }

    fn owner_entry_from_metadata(
        &self,
        root_id: &RootId,
        relative: StoragePath,
        expected: Option<&files::FileIdentity>,
        metadata: fs::Metadata,
    ) -> Result<files::OwnerEntry> {
        let kind = kind_from_metadata(&metadata)?;
        let identity = identity_from_metadata(&metadata)?;
        check_expected_identity(expected, &identity)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.inode_for_path(
            root_id.clone(),
            relative,
            identity.clone(),
            attributes.clone(),
            kind,
        );
        Ok(files::OwnerEntry {
            root_id: root_id.clone(),
            identity,
            attributes,
        })
    }

    fn lookup(&self, parent: BackendInode, name: &OsStr) -> Result<Entry> {
        self.check_inode_namespace(parent)?;
        if parent.value == OWNERFS_ROOT_INODE {
            return self.lookup_root_entry(name);
        }
        let parent_record = self.record(parent.value)?.clone();
        if parent_record.kind != FileKind::Directory {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::NotADirectory,
            )));
        }
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        self.lookup_storage_entry(&parent_record, child)
    }

    fn open_inode_attributes(&self, record: &NodeRecord) -> Result<Option<FileAttributes>> {
        // Clone slots before locking a file: release/write may take file -> state locks.
        let slots: Vec<_> = self
            .state
            .lock()
            .map_err(|_| poisoned())?
            .file_handles
            .values()
            .cloned()
            .collect();
        for slot in slots {
            let local_root_id = {
                let slot = slot.lock().map_err(|_| poisoned())?;
                if slot.closed {
                    continue;
                }
                match &slot.file {
                    OpenFileHandle::Local(file)
                        if file.handle.root_id == record.root_id
                            && file.handle.identity == record.identity =>
                    {
                        Some(file.handle.root_id.clone())
                    }
                    OpenFileHandle::Remote(file)
                        if file.handle.root_id == record.root_id
                            && file.handle.identity == record.identity =>
                    {
                        return slot.attributes().map(Some);
                    }
                    _ => None,
                }
            };
            let Some(root_id) = local_root_id else {
                continue;
            };
            let _root_use = if self.native_home_enabled() {
                Some(self.roots.enter_root(&root_id, RootRight::Lookup)?)
            } else {
                None
            };
            let slot = slot.lock().map_err(|_| poisoned())?;
            if slot.closed {
                continue;
            }
            if let OpenFileHandle::Local(file) = &slot.file
                && file.handle.root_id == record.root_id
                && file.handle.identity == record.identity
            {
                return slot.attributes().map(Some);
            }
        }
        Ok(None)
    }

    fn getattr(&self, inode: BackendInode, handle: Option<FileHandle>) -> Result<FileAttributes> {
        self.check_inode_namespace(inode)?;
        if let Some(handle) = handle {
            let file = self.open_file_handle(handle)?;
            let _root_use = self.native_home_file_handle_guard(&file, RootRight::Lookup)?;
            let file = file.lock().map_err(|_| poisoned())?;
            return file.attributes();
        }
        if inode.value == OWNERFS_ROOT_INODE {
            return self.owner_root_attributes();
        }
        let record = self.record(inode.value)?.clone();
        let has_path = self
            .state
            .lock()
            .map_err(|_| poisoned())?
            .paths
            .get(&(record.root_id.clone(), record.relative.clone()))
            .is_some_and(|mapped| *mapped == inode.value);
        if !has_path && let Some(attributes) = self.open_inode_attributes(&record)? {
            return Ok(attributes);
        }
        let root_use = match self.roots.enter_root(&record.root_id, RootRight::Lookup) {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let (_, entry) = self.with_remote_root_retry(
                    &record.root_id,
                    record.epoch,
                    RootRight::Lookup,
                    |remote| {
                        remote.files.getattr(
                            &remote.grant,
                            record.relative.as_path().as_os_str(),
                            Some(&record.identity),
                            None,
                        )
                    },
                )?;
                let mut state = self.state.lock().map_err(|_| poisoned())?;
                state.update_record(
                    inode.value,
                    entry.identity,
                    entry.attributes.clone(),
                    entry.attributes.kind,
                )?;
                return Ok(entry.attributes);
            }
            Err(error) => return Err(error),
        };
        let physical = root_use
            .data_dir()
            .join_path(&record.relative)
            .map_err(Error::from)?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        if identity != record.identity {
            return Err(stale("inode no longer names the same local file"));
        }
        attributes_from_metadata(metadata)
    }

    fn statfs(&self, inode: BackendInode) -> Result<FilesystemCapacity> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_UNIMPLEMENTED,
                "OwnerFs mount root statfs requires a single Home capacity authority",
            ));
        }
        let record = self.record(inode.value)?.clone();
        match self.roots.enter_root(&record.root_id, RootRight::Read) {
            Ok(_root_use) => self.disk.statvfs().map_err(Error::from),
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let remote_home = self
                    .remote_roots
                    .lock()
                    .map_err(|_| poisoned())?
                    .get(&record.root_id)
                    .is_some_and(|remote| remote.grant.home_node_id != remote.grant.holder_node_id);
                if !remote_home {
                    // Revoked local authority is not evidence of a remote Home.
                    return Err(error);
                }
                self.with_remote_root_retry(
                    &record.root_id,
                    record.epoch,
                    RootRight::Read,
                    |remote| {
                        remote.files.statfs(
                            &remote.grant,
                            record.relative.as_path().as_os_str(),
                            Some(&record.identity),
                        )
                    },
                )
                .map(|(_, capacity)| capacity)
            }
            Err(error) => Err(error),
        }
    }

    fn setattr_with_options(
        &self,
        ctx: &RequestContext,
        inode: BackendInode,
        handle: Option<FileHandle>,
        change: &AttributeChange,
        options: SetAttrOptions,
    ) -> Result<FileAttributes> {
        if let Some(handle) = handle {
            let file = self.open_file_handle(handle)?;
            let _root_use = self.native_home_file_handle_guard(&file, RootRight::Write)?;
            let mut file = file.lock().map_err(|_| poisoned())?;
            file.ensure_open()?;
            match &mut file.file {
                OpenFileHandle::Local(file) => {
                    let current = attributes_from_metadata(
                        file.handle.file.metadata().map_err(Error::from)?,
                    )?;
                    if change.size.is_some() && !file.writable {
                        return Err(bad_file_descriptor(
                            "ftruncate requires a writable open handle",
                        ));
                    }
                    let (change, kernel_mode_clear) =
                        normalize_kernel_mode_clear(&current, change, options)?;
                    // An open writable FD retains its write authority even after
                    // chmod(0). Other requested attribute changes still use caller permissions.
                    let mut non_size_change = change.clone();
                    non_size_change.size = None;
                    authorize_setattr_with_options(ctx, &current, &non_size_change, options)?;
                    if change.size.is_some() {
                        file.check_no_fatal_sync_error()?;
                    }
                    let _change = (current.kind == FileKind::Directory)
                        .then(|| self.roots.directory_change(&file.handle.root_id));
                    apply_local_file_attr_change(&file.handle.file, &change)?;
                    if options.kill_suidgid
                        && (kernel_mode_clear || apply_killpriv_to_change(&change))
                    {
                        clear_suidgid_on_file(&file.handle.file)?;
                    }
                    if change.size.is_some() {
                        file.needs_flush = true;
                        let sync_result = file.write_sync.sync(&file.handle.file);
                        if let Err(error) = &sync_result {
                            file.remember_fatal_sync_error(error);
                        }
                        sync_result?;
                        if file.write_sync != WriteSyncMode::None {
                            file.needs_flush = false;
                        }
                    }
                    return file.attributes();
                }
                OpenFileHandle::Remote(file) => {
                    file.check_no_fatal_sync_error()?;
                    let setattr_result = file.files.setattr_with_options(
                        ctx,
                        &file.grant,
                        OsStr::new(""),
                        Some(&file.handle.identity),
                        Some(&file.handle),
                        change,
                        options,
                    );
                    if let Err(error) = &setattr_result {
                        file.remember_fatal_sync_error(error);
                    }
                    let attributes = setattr_result?.attributes;
                    if change.size.is_some() {
                        file.needs_flush = true;
                    }
                    return Ok(attributes);
                }
            }
        }

        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            let current = self.owner_root_attributes()?;
            authorize_setattr_with_options(ctx, &current, change, options)?;
            return Err(Error::coded(
                afs_error::NODE_VFS_UNIMPLEMENTED,
                "OwnerFs root attributes are not mutable through setattr",
            ));
        }

        let record = self.record(inode.value)?.clone();
        let root_use = match self.roots.enter_root(&record.root_id, RootRight::Write) {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let (remote, entry) =
                    self.with_remote_write_retry(&record, RootRight::Write, |remote| {
                        remote.files.setattr_with_options(
                            ctx,
                            &remote.grant,
                            record.relative.as_path().as_os_str(),
                            Some(&record.identity),
                            None,
                            change,
                            options,
                        )
                    })?;
                let mut state = self.state.lock().map_err(|_| poisoned())?;
                state.begin_epoch_apply(&record.root_id, remote.grant.epoch)?;
                state.update_record(
                    inode.value,
                    entry.identity,
                    entry.attributes.clone(),
                    entry.attributes.kind,
                )?;
                return Ok(entry.attributes);
            }
            Err(error) => return Err(error),
        };
        let physical = root_use
            .data_dir()
            .join_path(&record.relative)
            .map_err(Error::from)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        check_expected_identity(Some(&record.identity), &identity)?;
        let current = attributes_from_metadata(metadata)?;
        let (change, kernel_mode_clear) = normalize_kernel_mode_clear(&current, change, options)?;
        // Kernel clear requests can lack fh even for a previously opened
        // writable FD. Kernel default_permissions has already checked ordinary
        // chmod; this exact clear grants no permissions and must preserve FD rights.
        authorize_setattr_with_options(ctx, &current, &change, options)?;
        apply_local_path_attr_change(&self.disk, &physical, &change)?;
        if options.kill_suidgid && (kernel_mode_clear || apply_killpriv_to_change(&change)) {
            clear_suidgid_on_path(&self.disk, &physical)?;
        }
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.update_record(inode.value, identity, attributes.clone(), attributes.kind)?;
        Ok(attributes)
    }

    fn local_entry_for_xattr(
        &self,
        inode: BackendInode,
        right: RootRight,
    ) -> Result<(StoragePath, FileAttributes, root::RootUse)> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_INVALID,
                "OwnerFs mount root has no user xattrs",
            ));
        }
        let record = self.record(inode.value)?.clone();
        let root_use = match self.roots.enter_root(&record.root_id, right) {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                return Err(Error::coded(
                    afs_error::NODE_VFS_UNIMPLEMENTED,
                    "OwnerFs remote xattr RPC is not wired yet",
                ));
            }
            Err(error) => return Err(error),
        };
        let physical = root_use
            .data_dir()
            .join_path(&record.relative)
            .map_err(Error::from)?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        check_expected_identity(Some(&record.identity), &identity)?;
        let attributes = attributes_from_metadata(metadata)?;
        Ok((physical, attributes, root_use))
    }

    fn remote_entry_for_xattr(
        &self,
        inode: BackendInode,
        right: RootRight,
    ) -> Result<Option<(NodeRecord, RemoteRoot)>> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_INVALID,
                "OwnerFs mount root has no user xattrs",
            ));
        }
        let record = self.record(inode.value)?.clone();
        match self.roots.enter_root(&record.root_id, right) {
            Ok(_) => Ok(None),
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let remote = self.remote_for_record(&record, right)?;
                Ok(Some((record, remote)))
            }
            Err(error) => Err(error),
        }
    }

    fn getxattr(&self, ctx: &RequestContext, inode: BackendInode, name: &OsStr) -> Result<Vec<u8>> {
        // CORRECTNESS/PERF: OwnerFs only stores `user.*` xattrs. A probe for any
        // other namespace (notably `security.capability`, which the kernel issues
        // on nearly every create/open) means "this attribute is absent", so answer
        // ENODATA via IO_NO_DATA. Returning ENOTSUP/FAILED_PRECONDITION here makes
        // the kernel treat every file creation as a failed xattr lookup.
        if !name.as_bytes().starts_with(b"user.") {
            return Err(Error::coded(
                afs_error::IO_NO_DATA,
                "xattr namespace is not stored by OwnerFs",
            ));
        }
        validate_user_xattr_name(name)?;
        if let Some((record, remote)) = self.remote_entry_for_xattr(inode, RootRight::Read)? {
            return remote.files.getxattr(
                ctx,
                &remote.grant,
                record.relative.as_path().as_os_str(),
                &record.identity,
                name,
            );
        }
        let (physical, attributes, _root) = self.local_entry_for_xattr(inode, RootRight::Read)?;
        authorize_read(ctx, &attributes)?;
        self.disk.get_xattr(&physical, name).map_err(Error::from)
    }

    fn listxattr(&self, ctx: &RequestContext, inode: BackendInode) -> Result<Vec<u8>> {
        if let Some((record, remote)) = self.remote_entry_for_xattr(inode, RootRight::Read)? {
            return remote.files.listxattr(
                ctx,
                &remote.grant,
                record.relative.as_path().as_os_str(),
                &record.identity,
            );
        }
        let (physical, attributes, _root) = self.local_entry_for_xattr(inode, RootRight::Read)?;
        authorize_read(ctx, &attributes)?;
        let list = self.disk.list_xattr(&physical).map_err(Error::from)?;
        Ok(filter_user_xattr_list(list))
    }

    fn setxattr(
        &self,
        ctx: &RequestContext,
        inode: BackendInode,
        name: &OsStr,
        value: &[u8],
        flags: i32,
    ) -> Result<()> {
        validate_user_xattr_name(name)?;
        if let Some((record, remote)) = self.remote_entry_for_xattr(inode, RootRight::Write)? {
            return remote.files.setxattr(
                ctx,
                &remote.grant,
                record.relative.as_path().as_os_str(),
                &record.identity,
                name,
                value,
                flags,
            );
        }
        let (physical, attributes, _root) = self.local_entry_for_xattr(inode, RootRight::Write)?;
        authorize_write(ctx, &attributes)?;
        self.disk
            .set_xattr(&physical, name, value, flags)
            .map_err(Error::from)
    }

    fn removexattr(&self, ctx: &RequestContext, inode: BackendInode, name: &OsStr) -> Result<()> {
        validate_user_xattr_name(name)?;
        if let Some((record, remote)) = self.remote_entry_for_xattr(inode, RootRight::Write)? {
            return remote.files.removexattr(
                ctx,
                &remote.grant,
                record.relative.as_path().as_os_str(),
                &record.identity,
                name,
            );
        }
        let (physical, attributes, _root) = self.local_entry_for_xattr(inode, RootRight::Write)?;
        authorize_write(ctx, &attributes)?;
        self.disk.remove_xattr(&physical, name).map_err(Error::from)
    }

    fn create_with_options(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        mode: u32,
        flags: i32,
        options: OpenOptions,
    ) -> Result<CreatedFile> {
        self.check_inode_namespace(parent)?;
        if parent.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_INVALID,
                "OwnerFs root accepts mkdir for workspace roots, not create",
            ));
        }
        let parent_record = self.record(parent.value)?.clone();
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        if let Err(error) = self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE {
                let (remote, created) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.create_with_options(
                            ctx,
                            &remote.grant,
                            child.as_path().as_os_str(),
                            flags,
                            mode,
                            &parent_record.identity,
                            options,
                        )
                    })?;
                let mut state = self.state.lock().map_err(|_| poisoned())?;
                let inode = match state.inode_for_remote_path(
                    &parent_record.version,
                    LookupIndexMode::Ordinary,
                    created.entry.root_id.clone(),
                    child,
                    created.entry.identity.clone(),
                    created.entry.attributes.clone(),
                    created.entry.attributes.kind,
                    Some(remote.grant.epoch),
                ) {
                    Ok(inode) => inode,
                    Err(error) => {
                        drop(state);
                        let _ = remote.files.release(&remote.grant, created.file);
                        return Err(error);
                    }
                };
                let handle = state.insert_remote_file_handle(
                    remote.grant,
                    remote.files,
                    created.file,
                    true,
                    flags_allow_write(flags),
                );
                return Ok(CreatedFile {
                    entry: Entry {
                        inode: backend_inode(inode),
                        attributes: created.entry.attributes,
                    },
                    handle,
                });
            }
            return Err(error);
        }
        let root_use = self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)?;
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let create_trace = std::time::Instant::now();
        let (parent_attributes, parent_dir) = self.namespace_parent_attributes_with_dir(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let mark_parent_attrs = create_trace.elapsed();
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        let create_flags = create_open_flags_for_backend(flags) | libc::O_CREAT;
        // Resolve the child through the already-open parent directory: a
        // path-based stat walks every component again.
        let created_new = match parent_dir.child_present(name) {
            Ok(present) => !present,
            Err(_) => path_missing_before_create(&self.disk, &physical)?,
        };
        let mark_path_missing = create_trace.elapsed();
        if created_new {
            authorize_create_in_directory(ctx, &parent_attributes)?;
        }
        let create_file =
            LocalFs::open_child_in(&parent_dir, name, OpenSpec::new(create_flags, mode))
                .map_err(Error::from)?;
        let mark_create_open = create_trace.elapsed();
        if created_new {
            apply_created_file_owner_and_mode(
                &create_file,
                ctx,
                created_gid(ctx, &parent_attributes),
                mode,
            )?;
        }
        let created_metadata = create_file.metadata().map_err(Error::from)?;
        let created_identity = identity_from_metadata(&created_metadata)?;
        let mark_owner_mode = create_trace.elapsed();
        drop(create_file);
        // The reopened descriptor is what the client actually gets: it carries
        // the access mode the caller asked for (and without O_CREAT). The create
        // descriptor cannot be handed out directly, e.g. a read-only create
        // (O_RDONLY|O_EXCL) must still yield a readable handle.
        let file =
            LocalFs::open_child_in(&parent_dir, name, OpenSpec::new(flags & !libc::O_CREAT, 0))
                .map_err(Error::from)?;
        drop(parent_dir);
        let reopened_identity = identity_from_metadata(&file.metadata().map_err(Error::from)?)?;
        if reopened_identity != created_identity {
            return Err(stale("created file was replaced before readonly reopen"));
        }
        let mark_reopen = create_trace.elapsed();
        let write_sync = write_sync_mode_from_flags(flags);
        let needs_flush = flags & libc::O_TRUNC != 0 && write_sync == WriteSyncMode::None;
        if flags & libc::O_TRUNC != 0 {
            write_sync.sync(&file)?;
        }
        if options.kill_suidgid {
            clear_suidgid_on_file(&file)?;
        }
        let metadata = file.metadata().map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let mark_state_lock = create_trace.elapsed();
        let inode = state.inode_for_path(
            parent_record.root_id,
            child,
            identity.clone(),
            attributes.clone(),
            attributes.kind,
        );
        let mark_inode = create_trace.elapsed();
        let handle = state.insert_file_handle(
            files::LocalOpenFile {
                #[cfg(test)]
                private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                    root_use.grant(),
                ))),
                root_id: root_use.root_id().clone(),
                identity,
                file,
                peer: None,
            },
            needs_flush,
            write_sync,
            flags,
        );
        let mark_handle = create_trace.elapsed();
        if ownerfs_create_trace_enabled() {
            let total = create_trace.elapsed();
            afs_logging::warn!(
                "ownerfs.create.stage";
                "parent_attrs" => mark_parent_attrs.as_micros() as u64,
                "path_missing" => (mark_path_missing - mark_parent_attrs).as_micros() as u64,
                "create_open" => (mark_create_open - mark_path_missing).as_micros() as u64,
                "owner_mode" => (mark_owner_mode - mark_create_open).as_micros() as u64,
                "reopen" => (mark_reopen - mark_owner_mode).as_micros() as u64,
                "state_lock" => (mark_state_lock - mark_reopen).as_micros() as u64,
                "inode_for_path" => (mark_inode - mark_state_lock).as_micros() as u64,
                "insert_handle" => (mark_handle - mark_inode).as_micros() as u64,
                "tail" => (total - mark_reopen).as_micros() as u64,
                "total" => total.as_micros() as u64
            );
        }
        Ok(CreatedFile {
            entry: Entry {
                inode: backend_inode(inode),
                attributes,
            },
            handle,
        })
    }

    fn open_with_options(
        &self,
        inode: BackendInode,
        flags: i32,
        options: OpenOptions,
    ) -> Result<FileHandle> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_INVALID,
                "OwnerFs root is a directory",
            ));
        }
        let record = self.record(inode.value)?.clone();
        let right = if !options.kill_suidgid
            && flags & libc::O_ACCMODE == libc::O_RDONLY
            && flags & libc::O_TRUNC == 0
        {
            RootRight::Read
        } else {
            RootRight::Write
        };
        let root_use =
            match self
                .roots
                .enter_open(&record.root_id, right, flags, options.kill_suidgid)
            {
                Ok(root_use) => root_use,
                Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                    let mut opened = None;
                    let (remote, ()) = self.with_remote_root_retry(
                        &record.root_id,
                        record.epoch,
                        right,
                        |remote| {
                            let (file, _attributes) = remote.files.open_with_options(
                                &remote.grant,
                                record.relative.as_path().as_os_str(),
                                flags,
                                Some(&record.identity),
                                options,
                            )?;
                            opened = Some(file);
                            Ok(())
                        },
                    )?;
                    let mut state = self.state.lock().map_err(|_| poisoned())?;
                    return Ok(state.insert_remote_file_handle(
                        remote.grant,
                        remote.files,
                        opened.ok_or_else(|| stale("remote open did not return a file handle"))?,
                        flags & libc::O_ACCMODE != libc::O_RDONLY || flags & libc::O_TRUNC != 0,
                        flags_allow_write(flags),
                    ));
                }
                Err(error) => return Err(error),
            };
        let physical = root_use
            .data_dir()
            .join_path(&record.relative)
            .map_err(Error::from)?;
        let open_flags = flags & !libc::O_TRUNC;
        let file = self
            .disk
            .open_file(&physical, OpenSpec::new(open_flags, 0))
            .map_err(Error::from)?;
        let metadata = file.metadata().map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        if identity != record.identity {
            return Err(stale("open saw a replacement at the same path"));
        }
        if flags & libc::O_TRUNC != 0 {
            file.set_len(0).map_err(Error::from)?;
            let write_sync = write_sync_mode_from_flags(flags);
            write_sync.sync(&file)?;
        }
        if options.kill_suidgid {
            clear_suidgid_on_file(&file)?;
        }
        if flags & libc::O_TRUNC != 0 || options.kill_suidgid {
            let metadata = file.metadata().map_err(Error::from)?;
            let attributes = attributes_from_metadata(metadata)?;
            self.state.lock().map_err(|_| poisoned())?.update_record(
                inode.value,
                identity.clone(),
                attributes.clone(),
                attributes.kind,
            )?;
        }
        let write_sync = write_sync_mode_from_flags(flags);
        let needs_flush = flags & libc::O_TRUNC != 0 && write_sync == WriteSyncMode::None;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        Ok(state.insert_file_handle(
            files::LocalOpenFile {
                #[cfg(test)]
                private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                    root_use.grant(),
                ))),
                root_id: root_use.root_id().clone(),
                identity,
                file,
                peer: None,
            },
            needs_flush,
            write_sync,
            flags,
        ))
    }

    fn read(&self, handle: FileHandle, offset: u64, out: &mut [u8]) -> Result<usize> {
        let file = self.open_file_handle(handle)?;
        let _root_use = self.native_home_file_handle_guard(&file, RootRight::Read)?;
        let file = file.lock().map_err(|_| poisoned())?;
        file.ensure_open()?;
        match &file.file {
            OpenFileHandle::Local(file) => {
                file.handle.file.read_at(offset, out).map_err(Error::from)
            }
            OpenFileHandle::Remote(file) => file.files.read(&file.grant, &file.handle, offset, out),
        }
    }

    /// FUSE reply for one READ. A remote open may answer from a cached window
    /// without copying; a local open fills a fresh buffer as before.
    fn read_reply(
        &self,
        handle: FileHandle,
        offset: u64,
        size: usize,
    ) -> Result<prost::bytes::Bytes> {
        let file = self.open_file_handle(handle)?;
        let _root_use = self.native_home_file_handle_guard(&file, RootRight::Read)?;
        let file = file.lock().map_err(|_| poisoned())?;
        file.ensure_open()?;
        match &file.file {
            OpenFileHandle::Local(file) => {
                let mut out = vec![0; size];
                let read = file
                    .handle
                    .file
                    .read_at(offset, &mut out)
                    .map_err(Error::from)?;
                out.truncate(read);
                Ok(out.into())
            }
            OpenFileHandle::Remote(file) => {
                file.files
                    .read_reply(&file.grant, &file.handle, offset, size)
            }
        }
    }

    fn write_with_options(
        &self,
        handle: FileHandle,
        offset: u64,
        data: &[u8],
        options: WriteOptions,
    ) -> Result<usize> {
        let file = self.open_file_handle(handle)?;
        let _root_use = self.native_home_file_handle_guard(&file, RootRight::Write)?;
        let mut file = file.lock().map_err(|_| poisoned())?;
        file.ensure_open()?;
        match &mut file.file {
            OpenFileHandle::Local(file) => {
                if !file.writable {
                    return Err(bad_file_descriptor("file handle is not open for writing"));
                }
                file.check_no_fatal_sync_error()?;
                if file.handle.peer.is_some() && i64::try_from(offset).is_err() {
                    return Err(Error::coded(
                        afs_error::IO_INVALID,
                        "write offset exceeds off_t",
                    ));
                }
                let written = file
                    .write_at(offset, data)
                    .map_err(|error| file.write_syscall_failure(error, !data.is_empty()))?;
                if written > 0 {
                    if options.kill_suidgid {
                        clear_suidgid_on_file(&file.handle.file).map_err(|error| {
                            if file.handle.peer.is_some() {
                                file.write_failure(error, true)
                            } else {
                                error
                            }
                        })?;
                    }
                    file.finish_write(file.write_sync)?;
                }
                Ok(written)
            }
            OpenFileHandle::Remote(file) => {
                if !file.writable {
                    return Err(bad_file_descriptor("file handle is not open for writing"));
                }
                file.check_no_fatal_sync_error()?;
                let write_result =
                    file.files
                        .write_with_options(&file.grant, &file.handle, offset, data, options);
                if let Err(error) = &write_result {
                    file.remember_fatal_sync_error(error);
                }
                let written = write_result?;
                if written > 0 {
                    file.needs_flush = true;
                }
                Ok(written)
            }
        }
    }

    fn flush(&self, handle: FileHandle) -> Result<()> {
        let file = self.open_file_handle(handle)?;
        let _root_use = self.native_home_file_handle_guard(&file, RootRight::Write)?;
        let mut file = file.lock().map_err(|_| poisoned())?;
        file.ensure_open()?;
        match &mut file.file {
            OpenFileHandle::Local(file) if file.needs_flush => {
                file.check_no_fatal_sync_error()?;
                // Closing a handle needs no data sync only when this node is
                // the sole observer of the root: the write already sits in the
                // page cache and the kernel writeback thread persists it, just
                // like a local filesystem that was never fsync'ed.
                //
                // The exclusivity test must cover readers, not just writers.
                // Holding the local write grant does not stop a peer from
                // taking a read grant on the same root and reading the file
                // through a path that bypasses this node's page cache; in that
                // case skipping the sync lets the peer observe a stale or short
                // file after our close has returned. `root_is_exclusive_local`
                // therefore also requires that no peer has ever been admitted
                // to the root.
                //
                // AFS_OWNERFS_CLOSE_SYNC=1 restores the old behaviour.
                if file.write_sync == WriteSyncMode::None
                    && self.root_is_exclusive_local(&file.handle.root_id)
                    && !ownerfs_close_sync_forced()
                {
                    file.needs_flush = false;
                    return Ok(());
                }
                let sync_result = file.handle.file.sync_data().map_err(Error::from);
                if let Err(error) = &sync_result {
                    file.remember_fatal_sync_error(error);
                }
                sync_result?;
                file.mark_synced();
                Ok(())
            }
            OpenFileHandle::Local(file) => file.check_no_fatal_sync_error(),
            OpenFileHandle::Remote(file) if file.needs_flush => {
                file.check_no_fatal_sync_error()?;
                let sync_result = file.files.flush(&file.grant, &file.handle);
                if let Err(error) = &sync_result {
                    file.remember_fatal_sync_error(error);
                }
                sync_result?;
                file.needs_flush = false;
                Ok(())
            }
            OpenFileHandle::Remote(file) => file.check_no_fatal_sync_error(),
        }
    }

    fn fsync(&self, handle: FileHandle, mode: SyncMode) -> Result<()> {
        let file = self.open_file_handle(handle)?;
        let _root_use = self.native_home_file_handle_guard(&file, RootRight::Write)?;
        let mut file = file.lock().map_err(|_| poisoned())?;
        file.ensure_open()?;
        match &mut file.file {
            OpenFileHandle::Local(file) => {
                file.check_no_fatal_sync_error()?;
                match mode {
                    SyncMode::DataOnly => file.handle.file.sync_data(),
                    SyncMode::Full => file.handle.file.sync_all(),
                }
                .map_err(Error::from)
                .inspect_err(|error| file.remember_fatal_sync_error(error))
                .map(|()| file.mark_synced())
            }
            OpenFileHandle::Remote(file) => {
                file.check_no_fatal_sync_error()?;
                let sync_result = file.files.fsync(
                    &file.grant,
                    &file.handle,
                    matches!(mode, SyncMode::DataOnly),
                );
                if let Err(error) = &sync_result {
                    file.remember_fatal_sync_error(error);
                }
                sync_result?;
                file.needs_flush = false;
                Ok(())
            }
        }
    }

    fn release(&self, handle: FileHandle) -> Result<()> {
        let file = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            state
                .file_handles
                .remove(&handle)
                .ok_or_else(|| stale("unknown file handle"))?
        };
        let mut file = file.lock().map_err(|_| poisoned())?;
        file.ensure_open()?;
        file.closed = true;
        match &file.file {
            OpenFileHandle::Local(_) => Ok(()),
            OpenFileHandle::Remote(remote) => {
                remote.files.release(&remote.grant, remote.handle.clone())
            }
        }
    }

    fn opendir(&self, inode: BackendInode) -> Result<DirectoryHandle> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            return Ok(state.insert_dir_handle(OWNERFS_ROOT_INODE, OpenLocalDirectory::OwnerRoot));
        }
        let record = self.record(inode.value)?.clone();
        if record.kind != FileKind::Directory {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::NotADirectory,
            )));
        }
        if let Err(error) = self.roots.enter_root(&record.root_id, RootRight::Lookup) {
            if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE {
                let mut opened = None;
                let (remote, ()) = self.with_remote_root_retry(
                    &record.root_id,
                    record.epoch,
                    RootRight::Lookup,
                    |remote| {
                        let directory = remote.files.opendir(
                            &remote.grant,
                            record.relative.as_path().as_os_str(),
                            Some(&record.identity),
                        )?;
                        opened = Some(directory);
                        Ok(())
                    },
                )?;
                let mut state = self.state.lock().map_err(|_| poisoned())?;
                return Ok(state.insert_dir_handle(
                    inode.value,
                    OpenLocalDirectory::Remote(OpenRemoteDirectory {
                        grant: remote.grant,
                        files: remote.files,
                        handle: opened
                            .ok_or_else(|| stale("remote opendir did not return a handle"))?,
                    }),
                ));
            }
            return Err(error);
        }
        let root_use = self.roots.enter_root(&record.root_id, RootRight::Lookup)?;
        let physical = root_use
            .data_dir()
            .join_path(&record.relative)
            .map_err(Error::from)?;
        let directory = self.disk.open_dir(&physical).map_err(Error::from)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        Ok(state.insert_dir_handle(
            inode.value,
            OpenLocalDirectory::Local(files::LocalOpenDirectory {
                #[cfg(test)]
                private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                    root_use.grant(),
                ))),
                root_id: root_use.root_id().clone(),
                identity: record.identity,
                directory,
                peer: None,
            }),
        ))
    }

    fn readdir(
        &self,
        handle: DirectoryHandle,
        cookie: u64,
        max_entries: usize,
    ) -> Result<Vec<DirectoryEntry>> {
        let _root_use = self.native_home_directory_handle_guard(handle, RootRight::Read)?;
        let rows = {
            let state = self.state.lock().map_err(|_| poisoned())?;
            let directory = state
                .dir_handles
                .get(&handle)
                .ok_or_else(|| stale("unknown directory handle"))?;
            match &directory.handle {
                OpenLocalDirectory::OwnerRoot => drop(state),
                OpenLocalDirectory::Local(open) => {
                    let (parent, names) = {
                        let _change = self.roots.directory_change(&open.root_id);
                        state.local_directory_page(directory.inode, open, cookie, max_entries)?
                    };
                    drop(state);
                    let mut selected = Vec::with_capacity(names.len());
                    for (next_cookie, name) in names {
                        let child = parent.relative.join_component(&name).map_err(Error::from)?;
                        let entry = self.lookup_selected_readdir_entry(&parent, child)?;
                        selected.push(DirectoryEntry {
                            name,
                            inode: entry.inode,
                            kind: entry.attributes.kind,
                            next_cookie,
                        });
                    }
                    return Ok(selected);
                }
                OpenLocalDirectory::Remote(open) => {
                    let files = open.files.clone();
                    let grant = open.grant.clone();
                    let remote_dir = open.handle.clone();
                    let directory_inode = directory.inode;
                    let record = state
                        .inodes
                        .get(&directory_inode)
                        .ok_or_else(|| stale("directory inode missing"))?
                        .clone();
                    let parent_relative = record.relative.clone();
                    drop(state);
                    let (entries, served_epoch) =
                        match files.readdir(&grant, &remote_dir, cookie, max_entries) {
                            Ok(entries) => (entries, grant.epoch),
                            Err(error) if should_refresh_remote_root(&error) => {
                                self.invalidate_remote_root(&record.root_id)?;
                                let mut refreshed_dir = None;
                                let (remote, entries) = self.with_remote_root_retry(
                                    &record.root_id,
                                    record.epoch,
                                    RootRight::Lookup,
                                    |remote| {
                                        let directory = remote.files.opendir(
                                            &remote.grant,
                                            record.relative.as_path().as_os_str(),
                                            Some(&record.identity),
                                        )?;
                                        let entries = match remote.files.readdir(
                                            &remote.grant,
                                            &directory,
                                            cookie,
                                            max_entries,
                                        ) {
                                            Ok(entries) => entries,
                                            Err(error) => {
                                                // Best effort: the original error must still
                                                // drive the refresh retry.
                                                let _ = remote
                                                    .files
                                                    .releasedir(&remote.grant, directory);
                                                return Err(error);
                                            }
                                        };
                                        refreshed_dir = Some(directory);
                                        Ok(entries)
                                    },
                                )?;
                                // Tag children with the grant that served this
                                // listing, not the superseded cursor's.
                                let served_epoch = remote.grant.epoch;
                                let refreshed = OpenRemoteDirectory {
                                    grant: remote.grant,
                                    files: remote.files,
                                    handle: refreshed_dir.ok_or_else(|| {
                                        stale("remote readdir did not reopen directory")
                                    })?,
                                };
                                let previous = {
                                    let mut state = self.state.lock().map_err(|_| poisoned())?;
                                    state.dir_handles.get_mut(&handle).map(|slot| {
                                        std::mem::replace(
                                            &mut slot.handle,
                                            OpenLocalDirectory::Remote(OpenRemoteDirectory {
                                                grant: refreshed.grant.clone(),
                                                files: refreshed.files.clone(),
                                                handle: refreshed.handle.clone(),
                                            }),
                                        )
                                    })
                                };
                                match previous {
                                    Some(OpenLocalDirectory::Remote(previous)) => {
                                        // The old grant just failed; the Home reclaims
                                        // this cursor with the peer session.
                                        let _ = previous
                                            .files
                                            .releasedir(&previous.grant, previous.handle);
                                    }
                                    Some(_) => {}
                                    None => {
                                        let _ = refreshed
                                            .files
                                            .releasedir(&refreshed.grant, refreshed.handle);
                                    }
                                }
                                (entries, served_epoch)
                            }
                            Err(error) => return Err(error),
                        };
                    let mut rows = Vec::new();
                    for entry in entries {
                        let child = parent_relative
                            .join_component(&entry.name)
                            .map_err(Error::from)?;
                        let inode = self.insert_remote_entry(
                            &record.version,
                            child,
                            entry.entry.clone(),
                            served_epoch,
                        )?;
                        rows.push(DirectoryEntry {
                            name: entry.name,
                            inode: backend_inode(inode),
                            kind: entry.entry.attributes.kind,
                            next_cookie: entry.next_cookie,
                        });
                    }
                    return Ok(rows);
                }
            }
            self.root_directory_entries()?
        };
        slice_directory_entries(rows, cookie, max_entries)
    }

    fn fsyncdir(&self, handle: DirectoryHandle, mode: SyncMode) -> Result<()> {
        let _root_use = self.native_home_directory_handle_guard(handle, RootRight::Write)?;
        let state = self.state.lock().map_err(|_| poisoned())?;
        let directory = state
            .dir_handles
            .get(&handle)
            .ok_or_else(|| stale("unknown directory handle"))?;
        match &directory.handle {
            OpenLocalDirectory::OwnerRoot => self.disk.sync_root().map_err(Error::from),
            OpenLocalDirectory::Local(open) => match mode {
                SyncMode::DataOnly | SyncMode::Full => {
                    open.directory.sync_all().map_err(Error::from)
                }
            },
            OpenLocalDirectory::Remote(open) => open.files.fsyncdir(
                &open.grant,
                &open.handle,
                matches!(mode, SyncMode::DataOnly),
            ),
        }
    }

    fn releasedir(&self, handle: DirectoryHandle) -> Result<()> {
        let directory = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            state
                .dir_handles
                .remove(&handle)
                .ok_or_else(|| stale("unknown directory handle"))?
        };
        // Release outside the state lock: a remote close is a network round trip.
        match directory.handle {
            OpenLocalDirectory::OwnerRoot | OpenLocalDirectory::Local(_) => Ok(()),
            OpenLocalDirectory::Remote(open) => open.files.releasedir(&open.grant, open.handle),
        }
    }

    // Local mkdir and remote preparation share the existing best-effort
    // trigger. An entry node whose Home is remote must not bind that workspace.
    fn prepare_workspace(
        &self,
        requester_node_id: &str,
        reservation: &root::RootReservation,
        params: &root::RootCreateParams,
    ) -> Result<()> {
        self.roots
            .prepare_owner_root(requester_node_id, reservation, params)?;
        if let Some(manager) = &self.mount_manager {
            let _ = manager.request_mount(
                reservation.id.clone(),
                OsStr::from_bytes(&params.name).to_os_string(),
            );
        }
        Ok(())
    }

    fn mkdir(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        mode: u32,
    ) -> Result<Entry> {
        self.check_inode_namespace(parent)?;
        if parent.value == OWNERFS_ROOT_INODE {
            let params = root::RootCreateParams {
                name: name.as_bytes().to_vec(),
                uid: ctx.uid,
                gid: ctx.gid,
                mode,
                // FUSE 根目录 mkdir 不带显式配额请求：启用配额时由 Home
                // 门禁回落到默认 limit。
                quota_limit_bytes: None,
            };
            let reservation = self.roots.reserve_workspace(name)?;
            if reservation.home_node_id == self.roots.node_id() {
                self.prepare_workspace(self.roots.node_id(), &reservation, &params)?;
            } else {
                let peers = self.remote_factory.as_ref().ok_or_else(|| {
                    Error::coded(
                        afs_error::NODE_VFS_UNIMPLEMENTED,
                        "OwnerFs remote dispatch is not configured",
                    )
                })?;
                peers.prepare_root(ctx, &reservation, &params)?;
            }
            return self.lookup_root_entry(name);
        }
        let parent_record = self.record(parent.value)?.clone();
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let (remote, entry) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.mkdir(
                            ctx,
                            &remote.grant,
                            child.as_path().as_os_str(),
                            mode,
                            &parent_record.identity,
                        )
                    })?;
                let inode = self.insert_remote_entry(
                    &parent_record.version,
                    child,
                    entry.clone(),
                    remote.grant.epoch,
                )?;
                return Ok(Entry {
                    inode: backend_inode(inode),
                    attributes: entry.attributes,
                });
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        authorize_create_in_directory(ctx, &parent_attributes)?;
        let mode = mode | (parent_attributes.mode & libc::S_ISGID);
        self.disk.mkdir(&physical, mode).map_err(Error::from)?;
        apply_created_path_owner_with_gid_and_mode(
            &self.disk,
            &physical,
            ctx.uid,
            created_gid(ctx, &parent_attributes),
            mode,
        )?;
        let dir = self.disk.open_dir(&physical).map_err(Error::from)?;
        dir.sync_all().map_err(Error::from)?;
        let metadata = dir.metadata().map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let inode = state.inode_for_path(
            parent_record.root_id,
            child,
            identity,
            attributes.clone(),
            FileKind::Directory,
        );
        Ok(Entry {
            inode: backend_inode(inode),
            attributes,
        })
    }

    fn mknod(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        kind: SpecialFileKind,
        mode: u32,
    ) -> Result<Entry> {
        self.check_inode_namespace(parent)?;
        if parent.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_INVALID,
                "OwnerFs root accepts mkdir for workspace roots, not mknod",
            ));
        }
        reject_unprivileged_device_node(ctx, kind)?;
        let parent_record = self.directory_record(parent)?;
        authorize_create_in_directory(ctx, &parent_record.attributes)?;
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let (remote, entry) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.mknod(
                            ctx,
                            &remote.grant,
                            child.as_path().as_os_str(),
                            kind,
                            mode,
                            &parent_record.identity,
                        )
                    })?;
                let inode = self.insert_remote_entry(
                    &parent_record.version,
                    child,
                    entry.clone(),
                    remote.grant.epoch,
                )?;
                return Ok(Entry {
                    inode: backend_inode(inode),
                    attributes: entry.attributes,
                });
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        self.check_peer_parent(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        mknod_at_storage_path(&self.disk, &physical, kind, mode).map_err(Error::from)?;
        apply_created_path_owner_with_gid_and_mode(
            &self.disk,
            &physical,
            ctx.uid,
            created_gid(ctx, &parent_record.attributes),
            mode,
        )?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let inode = state.inode_for_path(
            parent_record.root_id,
            child,
            identity,
            attributes.clone(),
            attributes.kind,
        );
        Ok(Entry {
            inode: backend_inode(inode),
            attributes,
        })
    }

    fn unlink(&self, ctx: &RequestContext, parent: BackendInode, name: &OsStr) -> Result<()> {
        let parent_record = self.directory_record(parent)?;
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let expected = self.remote_expected_identity(
                    &parent_record.root_id,
                    &child,
                    parent_record.epoch,
                )?;
                let (remote, ()) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.unlink(
                            ctx,
                            &remote.grant,
                            child.as_path().as_os_str(),
                            expected.as_ref(),
                            &parent_record.identity,
                        )
                    })?;
                let removed = {
                    let mut state = self.state.lock().map_err(|_| poisoned())?;
                    state.begin_epoch_apply(&parent_record.root_id, remote.grant.epoch)?;
                    state.remove_path(&parent_record.root_id, child)
                };
                if let Some((inode, Some(replacement))) = removed {
                    let expected = self.record(inode)?.identity;
                    let entry = remote.files.getattr(
                        &remote.grant,
                        replacement.as_path().as_os_str(),
                        Some(&expected),
                        None,
                    )?;
                    let mut state = self.state.lock().map_err(|_| poisoned())?;
                    state.update_record(
                        inode,
                        entry.identity,
                        entry.attributes.clone(),
                        entry.attributes.kind,
                    )?;
                }
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        let victim = attributes_from_metadata(self.disk.metadata(&physical).map_err(Error::from)?)?;
        authorize_namespace_remove(ctx, &parent_attributes, &victim)?;
        self.disk.remove_file(&physical).map_err(Error::from)?;
        let removed = {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            state.remove_path(&parent_record.root_id, child)
        };
        if let Some((inode, Some(replacement))) = removed {
            self.refresh_cached_inode_at(
                &parent_record.root_id,
                inode,
                root_use.data_dir(),
                &replacement,
            )?;
        }
        Ok(())
    }

    fn rmdir(&self, ctx: &RequestContext, parent: BackendInode, name: &OsStr) -> Result<()> {
        // D4: root 级别 rmdir 触发完整 root 删除流程。
        if parent.value == OWNERFS_ROOT_INODE {
            return self.rmdir_root(ctx, name);
        }
        let parent_record = self.directory_record(parent)?;
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let expected = self.remote_expected_identity(
                    &parent_record.root_id,
                    &child,
                    parent_record.epoch,
                )?;
                let (remote, ()) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.rmdir(
                            ctx,
                            &remote.grant,
                            child.as_path().as_os_str(),
                            expected.as_ref(),
                            &parent_record.identity,
                        )
                    })?;
                let mut state = self.state.lock().map_err(|_| poisoned())?;
                state.begin_epoch_apply(&parent_record.root_id, remote.grant.epoch)?;
                state.remove_path(&parent_record.root_id, child);
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        let victim = attributes_from_metadata(self.disk.metadata(&physical).map_err(Error::from)?)?;
        authorize_namespace_remove(ctx, &parent_attributes, &victim)?;
        self.disk.remove_dir(&physical).map_err(Error::from)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.remove_path(&parent_record.root_id, child);
        Ok(())
    }

    /// D4: 删除整个 root 目录（spec §5.4）。本机是 Home 时直接删除，否则转发给 Home。
    fn rmdir_root(&self, ctx: &RequestContext, name: &OsStr) -> Result<()> {
        // 1. 解析 root_id。并发 rmdir 的第二个调用在这里已找不到 name
        //    条目（第一个调用完成 state.remove_root 后），返回 ENOENT；本机删除
        //    的线性化点是 delete_root 在 workspace 锁内的缓存成员检查。
        let (root_id, root_identity) = {
            let state = self.state.lock().map_err(|_| poisoned())?;
            let inode = state.root_names.get(name).ok_or_else(|| {
                Error::coded(afs_error::NODE_VFS_NOT_FOUND, "root name not found")
            })?;
            let record = state
                .inodes
                .get(inode)
                .ok_or_else(|| stale("root inode not found"))?;
            (record.root_id.clone(), record.identity.clone())
        };
        afs_logging::info!("ownerfs.rmdir_root.resolved"; "name" => ?name, "root_id" => ?root_id);

        match self.roots.local_root_data_dir(&root_id)? {
            Some((data_dir, epoch)) => {
                // 解析出的 root_id 在同名重建后不变：先确认缓存中的版本就是内核解析到的
                // 目录，再把该版本的 epoch 交给 delete_root 在 workspace 锁内复核。
                match self.disk.metadata(&data_dir) {
                    Ok(metadata) => check_expected_identity(
                        Some(&root_identity),
                        &identity_from_metadata(&metadata)?,
                    )?,
                    // 目录已不存在时交给 delete_root 收敛残留记录。
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(Error::from(error)),
                }
                self.ensure_root_empty(&root_id, &data_dir)?;
                self.delete_local_root(&root_id, Some(epoch), Some(&root_identity), false)
            }
            None => self.rmdir_remote_root(ctx, &root_id, &root_identity),
        }
    }

    /// 快速失败：明显非空的 workspace 不必卸载 bind 就拒绝。判空与删除不是原子的，
    /// 正确性由 `delete_root` 在物理目录一步的原子判空和失败回滚保证；目录已不存在
    /// 时交给 `delete_root` 收敛残留记录。
    fn ensure_root_empty(&self, id: &RootId, data_dir: &StoragePath) -> Result<()> {
        let _change = self.roots.directory_change(id);
        match self.disk.read_dir(data_dir) {
            Ok(entries) if !entries.is_empty() => Err(Error::coded(
                afs_error::IO_DIRECTORY_NOT_EMPTY,
                "workspace is not empty",
            )),
            Ok(_) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(Error::from(error)),
        }
    }

    /// 非 Home 入口把删除转发给 Home。结果未知的请求不重放；只有确认删除成功或
    /// root 已不存在时才清理本地状态，其他失败保留状态，由后续 lookup 向 Meta 确认。
    fn rmdir_remote_root(
        &self,
        ctx: &RequestContext,
        root_id: &RootId,
        expected_root: &files::FileIdentity,
    ) -> Result<()> {
        // 缓存里没有、Meta 却指向本机：递归删除先移出缓存再下线 Meta，下线失败会停在
        // 这里。不能把删除转发给 Home 自己。
        if self
            .roots
            .lookup_root_location(root_id)?
            .is_some_and(|location| location.home_node_id == self.roots.node_id())
        {
            return Err(Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "root is no longer active on this Home",
            ));
        }
        let result = self
            .acquire_remote_root(root_id, RootRight::Write)
            .and_then(|remote| remote.files.rmdir_root(ctx, &remote.grant, expected_root));
        // Home 先校验授权：root 已被删除时它返回授权错误而不是 NOT_FOUND。失败时只向
        // Meta 确认 root 是否还在，不重发请求；Meta 不可达时按原错误返回。
        let root_is_gone = match &result {
            Ok(()) => true,
            Err(error) => {
                error.code() == afs_error::NODE_VFS_NOT_FOUND
                    || matches!(self.roots.lookup_root_location(root_id), Ok(None))
            }
        };
        if root_is_gone {
            // 同名重建后 root_id 不变，此时本机可能已有新版本的记录（例如本机成为新 Home
            // 后处理的 peer 请求），所以只回收被删版本的记录，并与新记录的发布共用 state
            // 锁。本机不是被删版本的 Home，PrivateFuseCache 中没有它的条目。
            self.state
                .lock()
                .map_err(|_| poisoned())?
                .remove_root(root_id, expected_root, false);
            self.invalidate_remote_root(root_id)?;
        }
        match result {
            Err(error) if root_is_gone && error.code() != afs_error::NODE_VFS_NOT_FOUND => {
                Err(Error::coded(
                    afs_error::NODE_VFS_NOT_FOUND,
                    "root is no longer registered in Meta",
                ))
            }
            result => result,
        }
    }

    /// 清除已删除代次的 FUSE 索引、共享缓存与 native home 索引。调用方须持有
    /// 该 workspace 的锁，同名新代次因此不可能同时存在，按 RootId 清理是安全的。
    fn retire_root_state(
        &self,
        root_id: &RootId,
        epoch: Option<u64>,
        root_identity: Option<&files::FileIdentity>,
    ) -> Result<()> {
        {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            if let Some(identity) = root_identity {
                state.remove_root(root_id, identity, true);
            } else {
                // Home-local entries carry no epoch; remove them as well.
                state.remove_root_epoch(root_id, epoch);
                state.remove_root_epoch(root_id, None);
                state.root_epochs.remove(root_id);
            }
        }
        afs_logging::info!("ownerfs.rmdir_root.state_cleaned"; "root_id" => ?root_id);
        self.private_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove_root(root_id);
        afs_logging::info!("ownerfs.rmdir_root.cache_cleaned"; "root_id" => ?root_id);
        Ok(())
    }

    /// 在 workspace 锁内卸载 bind、删除该 epoch，再清理对应的 inode/cache 状态。
    /// 失败时恢复已卸载的 egress 通道。
    fn delete_local_root(
        &self,
        root_id: &RootId,
        expected_epoch: Option<u64>,
        root_identity: Option<&files::FileIdentity>,
        recursive: bool,
    ) -> Result<()> {
        // 卸载活跃 bind mount。detach 失败（如活跃 fd 导致 EBUSY）时
        // request_unmount 记录日志并保留条目，不阻塞删除流程。
        let unmounted = std::cell::Cell::new(false);
        let unmount = || {
            if let Some(mm) = &self.mount_manager {
                mm.request_unmount(root_id)?;
            }
            unmounted.set(true);
            afs_logging::info!("ownerfs.rmdir_root.unmounted"; "root_id" => ?root_id);
            Ok(())
        };

        let clean = || self.retire_root_state(root_id, expected_epoch, root_identity);

        let result =
            self.roots
                .delete_root_with(root_id, expected_epoch, recursive, unmount, clean);
        match result {
            Ok(()) => {
                afs_logging::info!("ownerfs.rmdir_root.root_deleted"; "root_id" => ?root_id);
                Ok(())
            }
            Err(error) => {
                // 只有实际卸载过的 bind 才需要恢复；更早失败的请求没有副作用。
                if unmounted.get() {
                    self.restore_egress_bind(root_id);
                }
                Err(error)
            }
        }
    }

    /// 恢复已卸载的 egress 通道。`request_mount` 异步且幂等；数据目录已不存在
    /// （删除已提交或已隔离）或 root 已不在缓存时不重挂。
    fn restore_egress_bind(&self, root_id: &RootId) {
        let Some(mounts) = &self.mount_manager else {
            return;
        };
        let Ok(roots) = self.roots.cached_local_roots() else {
            return;
        };
        let Some(root) = roots.into_iter().find(|root| &root.id == root_id) else {
            return;
        };
        if !self
            .disk
            .metadata(&root.data_dir)
            .is_ok_and(|metadata| metadata.is_dir())
        {
            return;
        }
        if let Err(error) = mounts.request_mount(root_id.clone(), root.name) {
            afs_logging::warn!(
                "ownerfs.rmdir_root.egress_remount_failed";
                "root_id" => ?root_id, "error" => error.to_string()
            );
        }
    }

    fn rename(
        &self,
        ctx: &RequestContext,
        from_parent: BackendInode,
        from_name: &OsStr,
        to_parent: BackendInode,
        to_name: &OsStr,
        flags: RenameFlags,
    ) -> Result<()> {
        let rename_mode = rename_mode_from_flags(flags)?;
        let from_parent = self.directory_record(from_parent)?;
        let to_parent = self.directory_record(to_parent)?;
        if from_parent.root_id != to_parent.root_id {
            return Err(Error::from(std::io::Error::from_raw_os_error(libc::EXDEV)));
        }
        let from = from_parent
            .relative
            .join_component(from_name)
            .map_err(Error::from)?;
        let to = to_parent
            .relative
            .join_component(to_name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&from_parent.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                require_same_incarnation([&from_parent, &to_parent])?;
                let expected_old =
                    self.remote_expected_identity(&from_parent.root_id, &from, from_parent.epoch)?;
                let expected_new =
                    self.remote_expected_identity(&from_parent.root_id, &to, from_parent.epoch)?;
                let (remote, ()) =
                    self.with_remote_write_retry(&from_parent, RootRight::Write, |remote| {
                        remote.files.rename(
                            ctx,
                            &remote.grant,
                            from.as_path().as_os_str(),
                            to.as_path().as_os_str(),
                            expected_old.as_ref(),
                            expected_new.as_ref(),
                            &from_parent.identity,
                            &to_parent.identity,
                            flags,
                        )
                    })?;
                let same_hardlink = flags.0 == 0
                    && if let Some(expected_old) = expected_old.as_ref() {
                        remote
                            .files
                            .lookup(
                                &remote.grant,
                                from.as_path().as_os_str(),
                                Some(expected_old),
                            )
                            .is_ok()
                    } else {
                        false
                    };
                if same_hardlink {
                    if let Some(expected_old) = expected_old {
                        let entry = remote.files.lookup(
                            &remote.grant,
                            to.as_path().as_os_str(),
                            Some(&expected_old),
                        )?;
                        let mut state = self.state.lock().map_err(|_| poisoned())?;
                        state.inode_for_remote_path(
                            &to_parent.version,
                            LookupIndexMode::Ordinary,
                            entry.root_id,
                            to,
                            entry.identity,
                            entry.attributes.clone(),
                            entry.attributes.kind,
                            Some(remote.grant.epoch),
                        )?;
                    }
                } else {
                    let mut state = self.state.lock().map_err(|_| poisoned())?;
                    state.begin_epoch_apply(&from_parent.root_id, remote.grant.epoch)?;
                    state.rename_path(from_parent.root_id, from, to);
                }
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        let old_parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &from_parent.relative,
            &from_parent.identity,
        )?;
        let new_parent_attributes = self.namespace_parent_attributes(
            root_use.data_dir(),
            &to_parent.relative,
            &to_parent.identity,
        )?;
        let physical_from = root_use.data_dir().join_path(&from).map_err(Error::from)?;
        let physical_to = root_use.data_dir().join_path(&to).map_err(Error::from)?;
        let from_metadata = self.disk.metadata(&physical_from).map_err(Error::from)?;
        let from_identity = identity_from_metadata(&from_metadata)?;
        let source_attributes = attributes_from_metadata(from_metadata)?;
        authorize_namespace_remove(ctx, &old_parent_attributes, &source_attributes)?;
        authorize_create_in_directory(ctx, &new_parent_attributes)?;
        let destination_metadata = match self.disk.metadata(&physical_to) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(Error::from(error)),
        };
        let same_hardlink = flags.0 == 0
            && destination_metadata.as_ref().is_some_and(|metadata| {
                identity_from_metadata(metadata).ok().as_ref() == Some(&from_identity)
            });
        if let Some(metadata) = destination_metadata {
            let victim = attributes_from_metadata(metadata)?;
            authorize_namespace_remove(ctx, &new_parent_attributes, &victim)?;
        }
        self.disk
            .rename(&physical_from, &physical_to, rename_mode)
            .map_err(Error::from)?;
        if same_hardlink {
            let metadata = self.disk.metadata(&physical_to).map_err(Error::from)?;
            let kind = kind_from_metadata(&metadata)?;
            let identity = identity_from_metadata(&metadata)?;
            let attributes = attributes_from_metadata(metadata)?;
            self.remember_alias_path(&from_parent.root_id, to, identity, attributes, kind)?;
        } else {
            let mut state = self.state.lock().map_err(|_| poisoned())?;
            state.rename_path(from_parent.root_id, from, to);
        }
        Ok(())
    }

    fn symlink(
        &self,
        ctx: &RequestContext,
        parent: BackendInode,
        name: &OsStr,
        target: &OsStr,
    ) -> Result<Entry> {
        let parent_record = self.directory_record(parent)?;
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let (remote, entry) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.symlink(
                            ctx,
                            &remote.grant,
                            child.as_path().as_os_str(),
                            target,
                            &parent_record.identity,
                        )
                    })?;
                let inode = self.insert_remote_entry(
                    &parent_record.version,
                    child,
                    entry.clone(),
                    remote.grant.epoch,
                )?;
                return Ok(Entry {
                    inode: backend_inode(inode),
                    attributes: entry.attributes,
                });
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        self.check_peer_parent(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let parent_metadata = self
            .disk
            .metadata(
                &root_use
                    .data_dir()
                    .join_path(&parent_record.relative)
                    .map_err(Error::from)?,
            )
            .map_err(Error::from)?;
        let parent_attributes = attributes_from_metadata(parent_metadata)?;
        authorize_create_in_directory(ctx, &parent_attributes)?;
        let physical = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        self.disk.symlink(&physical, target).map_err(Error::from)?;
        apply_created_path_owner_with_gid(
            &self.disk,
            &physical,
            ctx.uid,
            created_gid(ctx, &parent_attributes),
        )?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let kind = kind_from_metadata(&metadata)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let inode = state.inode_for_path(
            parent_record.root_id,
            child,
            identity,
            attributes.clone(),
            kind,
        );
        Ok(Entry {
            inode: backend_inode(inode),
            attributes,
        })
    }

    fn readlink(&self, inode: BackendInode) -> Result<OsString> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::InvalidInput,
            )));
        }
        let record = self.record(inode.value)?.clone();
        match self.roots.enter_root(&record.root_id, RootRight::Lookup) {
            Ok(root_use) => {
                let physical = root_use
                    .data_dir()
                    .join_path(&record.relative)
                    .map_err(Error::from)?;
                let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
                let identity = identity_from_metadata(&metadata)?;
                check_expected_identity(Some(&record.identity), &identity)?;
                self.disk.read_link(&physical).map_err(Error::from)
            }
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let remote = self.remote_for_record(&record, RootRight::Lookup)?;
                remote
                    .files
                    .readlink(
                        &remote.grant,
                        record.relative.as_path().as_os_str(),
                        Some(&record.identity),
                    )
                    .map(OsString::from_vec)
            }
            Err(error) => Err(error),
        }
    }

    fn link(
        &self,
        _ctx: &RequestContext,
        inode: BackendInode,
        new_parent: BackendInode,
        name: &OsStr,
    ) -> Result<Entry> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::InvalidInput,
            )));
        }
        let source_record = self.record(inode.value)?.clone();
        let parent_record = self.directory_record(new_parent)?;
        if source_record.root_id != parent_record.root_id {
            return Err(Error::from(std::io::Error::from_raw_os_error(libc::EXDEV)));
        }
        let child = parent_record
            .relative
            .join_component(name)
            .map_err(Error::from)?;
        let root_use = match self
            .roots
            .enter_root(&parent_record.root_id, RootRight::Write)
        {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                require_same_incarnation([&source_record, &parent_record])?;
                let (remote, entry) =
                    self.with_remote_write_retry(&parent_record, RootRight::Write, |remote| {
                        remote.files.link(
                            _ctx,
                            &remote.grant,
                            source_record.relative.as_path().as_os_str(),
                            child.as_path().as_os_str(),
                            &source_record.identity,
                            &parent_record.identity,
                        )
                    })?;
                let inode = self.insert_remote_entry(
                    &parent_record.version,
                    child,
                    entry.clone(),
                    remote.grant.epoch,
                )?;
                return Ok(Entry {
                    inode: backend_inode(inode),
                    attributes: entry.attributes,
                });
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
        self.check_peer_parent(
            root_use.data_dir(),
            &parent_record.relative,
            &parent_record.identity,
        )?;
        let parent_metadata = self
            .disk
            .metadata(
                &root_use
                    .data_dir()
                    .join_path(&parent_record.relative)
                    .map_err(Error::from)?,
            )
            .map_err(Error::from)?;
        authorize_create_in_directory(_ctx, &attributes_from_metadata(parent_metadata)?)?;
        let source = root_use
            .data_dir()
            .join_path(&source_record.relative)
            .map_err(Error::from)?;
        let source_metadata = self.disk.metadata(&source).map_err(Error::from)?;
        let source_identity = identity_from_metadata(&source_metadata)?;
        check_expected_identity(Some(&source_record.identity), &source_identity)?;
        authorize_read(_ctx, &attributes_from_metadata(source_metadata)?)?;
        let target = root_use.data_dir().join_path(&child).map_err(Error::from)?;
        self.disk.hard_link(&source, &target).map_err(Error::from)?;

        let target_metadata = self.disk.metadata(&target).map_err(Error::from)?;
        let target_kind = kind_from_metadata(&target_metadata)?;
        let target_identity = identity_from_metadata(&target_metadata)?;
        let target_attributes = attributes_from_metadata(target_metadata)?;
        let refreshed_source = self.disk.metadata(&source).map_err(Error::from)?;
        let refreshed_source_identity = identity_from_metadata(&refreshed_source)?;
        let refreshed_source_kind = kind_from_metadata(&refreshed_source)?;
        let refreshed_source_attributes = attributes_from_metadata(refreshed_source)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.update_record(
            inode.value,
            refreshed_source_identity,
            refreshed_source_attributes,
            refreshed_source_kind,
        )?;
        let new_inode = state.inode_for_path(
            parent_record.root_id,
            child,
            target_identity,
            target_attributes.clone(),
            target_kind,
        );
        Ok(Entry {
            inode: backend_inode(new_inode),
            attributes: target_attributes,
        })
    }

    fn lookup_root_entry(&self, name: &OsStr) -> Result<Entry> {
        if let Some(entry) = self.cached_root_entry(name)? {
            return Ok(entry);
        }
        let id = root::root_id_from_name(name)?;
        // A fresh lookup has no incarnation yet; the grant it gets establishes one.
        let (remote, entry) =
            self.with_remote_root_retry(&id, None, RootRight::Lookup, |remote| {
                remote.files.lookup(&remote.grant, OsStr::new(""), None)
            })?;
        let epoch = remote.grant.epoch;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.begin_epoch_apply(&entry.root_id, epoch)?;
        let inode = state.insert_root(
            name.to_os_string(),
            entry.root_id,
            entry.identity,
            entry.attributes.clone(),
            Some(epoch),
        );
        Ok(Entry {
            inode: backend_inode(inode),
            attributes: entry.attributes,
        })
    }

    fn cached_root_entry(&self, name: &OsStr) -> Result<Option<Entry>> {
        let id = root::root_id_from_name(name)?;
        let root_use = match self.roots.enter_root(&id, RootRight::Lookup) {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let metadata = self
            .disk
            .metadata(root_use.data_dir())
            .map_err(Error::from)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        self.publish_local_root_entry(
            name,
            id,
            root_use.data_dir(),
            root_use.grant().epoch,
            identity,
            attributes,
        )
        .map(Some)
    }

    /// 发布本机 Home 上读取到的根目录。读取与发布之间，root 可能已被删除（包括其他节点
    /// 经 `RmdirRoot` 发起的删除，本机 FUSE 的目录锁挡不住），也可能已同名重建。删除先把
    /// root 移出 RootManager 缓存，再在 state 锁内清理索引；这里在 state 锁内确认缓存中
    /// 仍是同一版本（数据目录与 epoch 都相同）后才发布，否则返回 NOT_FOUND，不会恢复已删除
    /// 的索引。原生命名下数据目录不再随代次变化，epoch 是唯一能区分「同名重建」的证据。
    fn publish_local_root_entry(
        &self,
        name: &OsStr,
        id: RootId,
        data_dir: &StoragePath,
        epoch: u64,
        identity: files::FileIdentity,
        attributes: FileAttributes,
    ) -> Result<Entry> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let current = self.roots.local_root_data_dir(&id)?;
        if current.as_ref() != Some(&(data_dir.clone(), epoch)) {
            return Err(Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "workspace was deleted while its root was being looked up",
            ));
        }
        let inode = state.insert_root(name.to_os_string(), id, identity, attributes.clone(), None);
        Ok(Entry {
            inode: backend_inode(inode),
            attributes,
        })
    }

    fn acquire_remote_root(&self, id: &RootId, right: RootRight) -> Result<RemoteRoot> {
        if let Some(remote) = self
            .remote_roots
            .lock()
            .map_err(|_| poisoned())?
            .get(id)
            .cloned()
            && remote.grant.rights.contains(&right)
        {
            return Ok(remote);
        }
        self.acquire_remote_root_uncached(id, right)
    }

    fn acquire_remote_root_uncached(&self, id: &RootId, right: RootRight) -> Result<RemoteRoot> {
        let Some(location) = self.roots.lookup_root_location(id)? else {
            return Err(Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "OwnerFs root is not registered in Meta",
            ));
        };
        let factory = self.remote_factory.as_ref().ok_or_else(|| {
            Error::coded(
                afs_error::NODE_VFS_UNIMPLEMENTED,
                "OwnerFs remote dispatch is not wired in this Node",
            )
        })?;
        let grant = self.roots.acquire_remote_root(id, right)?;
        if grant.id != *id
            || grant.home_node_id != location.home_node_id
            || grant.home_session_id != location.home_session_id
        {
            return Err(Error::coded(
                afs_error::NODE_OWNER_INVALID_GRANT,
                "remote root grant does not match Meta location",
            ));
        }
        let remote = RemoteRoot {
            files: factory.connect(&grant)?,
            grant,
        };
        // Retire the replaced incarnation's records before this grant becomes
        // visible: once a request can take it from the cache, the index must
        // already reject replies and identities from the old incarnation.
        self.observe_remote_epoch(id, remote.grant.epoch)?;
        let mut cache = self.remote_roots.lock().map_err(|_| poisoned())?;
        // A request that started before the recreation may arrive with the
        // superseded grant after a refresh published the new one; never
        // roll the cache back.
        let published = cache
            .get(id)
            .is_none_or(|current| current.grant.epoch <= remote.grant.epoch);
        if published {
            cache.insert(id.clone(), remote.clone());
        }
        drop(cache);
        if published {
            remote.files.warm(&remote.grant);
        }
        Ok(remote)
    }

    fn invalidate_remote_root(&self, id: &RootId) -> Result<()> {
        self.remote_roots.lock().map_err(|_| poisoned())?.remove(id);
        Ok(())
    }

    /// Replaces the root's grant; if `epoch` advanced, drops only the records
    /// observed under `previous_epoch` and returns STALE. Replaying into the
    /// recreated workspace could even discard files through an `O_TRUNC` create.
    fn refresh_remote_root(
        &self,
        id: &RootId,
        right: RootRight,
        previous_epoch: Option<u64>,
    ) -> Result<RemoteRoot> {
        self.invalidate_remote_root(id)?;
        let refreshed = self.acquire_remote_root_uncached(id, right)?;
        let Some(previous_epoch) = previous_epoch else {
            return Ok(refreshed);
        };
        if refreshed.grant.epoch == previous_epoch {
            return Ok(refreshed);
        }
        self.drop_root_epoch(id, Some(previous_epoch))?;
        // The private cache holds Home-side state keyed by RootId, which
        // survives recreation; an entry node has none for a forwarded root, so
        // this path only drops records, like `bind_remote_epoch`.
        Err(stale_incarnation())
    }

    fn with_remote_root_retry<T>(
        &self,
        id: &RootId,
        expected_epoch: Option<u64>,
        right: RootRight,
        mut op: impl FnMut(&RemoteRoot) -> Result<T>,
    ) -> Result<(RemoteRoot, T)> {
        let remote = self.bind_remote_epoch(id, expected_epoch, right)?;
        match op(&remote) {
            Err(error) if should_refresh_remote_root(&error) => {
                let refreshed = self.refresh_remote_root(id, right, expected_epoch)?;
                let value = op(&refreshed)?;
                Ok((refreshed, value))
            }
            Ok(value) => Ok((remote, value)),
            Err(error) => Err(error),
        }
    }

    /// Runs one remote write and replays it at most once after Home rejects the
    /// presented grant.
    ///
    /// Only `should_refresh_remote_write` codes are retried: Home returns them
    /// before the operation changes anything, so a replay cannot duplicate it.
    /// Connection and transfer failures may already have reached Home and are
    /// not replayed. The returned remote served the call and must be reused.
    fn with_remote_write_retry<T>(
        &self,
        record: &NodeRecord,
        right: RootRight,
        mut op: impl FnMut(&RemoteRoot) -> Result<T>,
    ) -> Result<(RemoteRoot, T)> {
        let remote = self.remote_for_record(record, right)?;
        match op(&remote) {
            Err(error) if should_refresh_remote_write(&error) => {
                let refreshed = self.refresh_remote_root(&record.root_id, right, record.epoch)?;
                let value = op(&refreshed)?;
                Ok((refreshed, value))
            }
            Ok(value) => Ok((remote, value)),
            Err(error) => Err(error),
        }
    }

    /// `version` 是发起请求时父记录所属的 workspace 版本，见 [`OwnerState::inode_for_remote_path`]。
    fn insert_remote_entry(
        &self,
        version: &files::FileIdentity,
        relative: StoragePath,
        entry: files::OwnerEntry,
        epoch: u64,
    ) -> Result<u64> {
        self.insert_remote_entry_with_mode(
            version,
            relative,
            entry,
            LookupIndexMode::Ordinary,
            epoch,
        )
    }

    fn insert_remote_entry_with_mode(
        &self,
        version: &files::FileIdentity,
        relative: StoragePath,
        entry: files::OwnerEntry,
        mode: LookupIndexMode,
        epoch: u64,
    ) -> Result<u64> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        state.inode_for_remote_path(
            version,
            mode,
            entry.root_id,
            relative,
            entry.identity,
            entry.attributes.clone(),
            entry.attributes.kind,
            Some(epoch),
        )
    }

    fn lookup_selected_readdir_entry(
        &self,
        parent: &NodeRecord,
        relative: StoragePath,
    ) -> Result<Entry> {
        self.lookup_storage_entry_with_mode(parent, relative, LookupIndexMode::ObservedPath)
    }

    fn lookup_storage_entry(&self, parent: &NodeRecord, relative: StoragePath) -> Result<Entry> {
        // Successful lookup, like a selected readdir row, confirms an alias is
        // usable after native rename/unlink bypassed our namespace indexes.
        self.lookup_storage_entry_with_mode(parent, relative, LookupIndexMode::ObservedPath)
    }

    fn lookup_storage_entry_with_mode(
        &self,
        parent: &NodeRecord,
        relative: StoragePath,
        mode: LookupIndexMode,
    ) -> Result<Entry> {
        let root_id = &parent.root_id;
        let root_use = match self.roots.enter_root(root_id, RootRight::Lookup) {
            Ok(root_use) => root_use,
            Err(error) if error.code() == afs_error::NODE_OWNER_GRANT_UNAVAILABLE => {
                let (remote, entry) = self.with_remote_root_retry(
                    root_id,
                    parent.epoch,
                    RootRight::Lookup,
                    |remote| {
                        remote.files.lookup(
                            &remote.grant,
                            relative.as_path().as_os_str(),
                            Some(&parent.identity),
                        )
                    },
                )?;
                let inode = self.insert_remote_entry_with_mode(
                    &parent.version,
                    relative,
                    entry.clone(),
                    mode,
                    remote.grant.epoch,
                )?;
                return Ok(Entry {
                    inode: backend_inode(inode),
                    attributes: entry.attributes,
                });
            }
            Err(error) => return Err(error),
        };
        let _namespace_guard = if parent.relative.is_root() {
            None
        } else {
            let guard = self.namespace_lock.lock().map_err(|_| poisoned())?;
            self.check_peer_parent(root_use.data_dir(), &parent.relative, &parent.identity)?;
            Some(guard)
        };
        let physical = root_use
            .data_dir()
            .join_path(&relative)
            .map_err(Error::from)?;
        let metadata = self.disk.metadata(&physical).map_err(Error::from)?;
        let kind = kind_from_metadata(&metadata)?;
        let identity = identity_from_metadata(&metadata)?;
        let attributes = attributes_from_metadata(metadata)?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let inode = match mode {
            LookupIndexMode::Ordinary => state.inode_for_path(
                root_id.clone(),
                relative,
                identity,
                attributes.clone(),
                kind,
            ),
            LookupIndexMode::ObservedPath => state.inode_for_observed_path(
                root_id.clone(),
                relative,
                identity,
                attributes.clone(),
                kind,
            ),
        };
        Ok(Entry {
            inode: backend_inode(inode),
            attributes,
        })
    }

    fn root_directory_entries(&self) -> Result<Vec<DirectoryEntry>> {
        let state = self.state.lock().map_err(|_| poisoned())?;
        let mut rows = Vec::new();
        for (name, inode) in &state.root_names {
            let Some(record) = state.inodes.get(inode) else {
                continue;
            };
            rows.push(DirectoryEntry {
                name: name.clone(),
                inode: backend_inode(*inode),
                kind: record.kind,
                next_cookie: 0,
            });
        }
        rows.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(rows)
    }

    fn owner_root_attributes(&self) -> Result<FileAttributes> {
        Ok(FileAttributes {
            kind: FileKind::Directory,
            size: 0,
            blocks: 0,
            mode: 0o755,
            uid: 0,
            gid: 0,
            nlink: 2,
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
        })
    }

    fn check_inode_namespace(&self, _inode: BackendInode) -> Result<()> {
        Ok(())
    }

    fn directory_record(&self, inode: BackendInode) -> Result<NodeRecord> {
        self.check_inode_namespace(inode)?;
        if inode.value == OWNERFS_ROOT_INODE {
            return Err(Error::coded(
                afs_error::NODE_VFS_INVALID,
                "operation requires a workspace root directory",
            ));
        }
        let record = self.record(inode.value)?.clone();
        if record.kind != FileKind::Directory {
            return Err(Error::from(std::io::Error::from(
                std::io::ErrorKind::NotADirectory,
            )));
        }
        Ok(record)
    }

    fn record(&self, inode: u64) -> Result<NodeRecord> {
        let state = self.state.lock().map_err(|_| poisoned())?;
        state
            .inodes
            .get(&inode)
            .cloned()
            .ok_or_else(|| stale("unknown inode"))
    }
}

#[derive(Clone, Debug)]
struct NodeRecord {
    root_id: RootId,
    relative: StoragePath,
    identity: files::FileIdentity,
    attributes: FileAttributes,
    kind: FileKind,
    /// 所属 workspace 版本的根目录 identity。同名重建后 `root_id` 不变，删除时按它只回收
    /// 被删版本的记录；为空表示创建记录时本机还没有该 root 的根目录记录。
    version: files::FileIdentity,
    /// Incarnation the record was observed in. Remote records are bound to the
    /// `RootGrant::epoch` that served them; locally owned roots stay `None`.
    epoch: Option<u64>,
}

struct OwnerState {
    next_inode: u64,
    next_handle: u64,
    next_dir_handle: u64,
    root_names: HashMap<OsString, u64>,
    paths: HashMap<(RootId, StoragePath), u64>,
    subtrees: HashMap<RootId, BTreeSet<StoragePath>>,
    aliases: HashMap<u64, HashSet<StoragePath>>,
    identity_members: HashMap<(RootId, Vec<u8>), HashSet<u64>>,
    identities: HashMap<(RootId, Vec<u8>), u64>,
    /// Highest incarnation observed for each root; records of older
    /// incarnations are dropped when a newer one appears.
    root_epochs: HashMap<RootId, u64>,
    inodes: HashMap<u64, NodeRecord>,
    file_handles: HashMap<FileHandle, Arc<Mutex<OpenFileHandleSlot>>>,
    dir_handles: HashMap<DirectoryHandle, OpenDirectoryHandle>,
    fenced_peer_sessions: HashSet<(String, String)>,
    // A holder may have closed all files and lost its cached grants but still
    // own receipts. Include it in the same authoritative Meta session sweep.
    write_sessions: HashMap<(String, String), Arc<()>>,
}

impl OwnerState {
    fn new() -> Self {
        Self {
            next_inode: OWNERFS_ROOT_INODE + 1,
            next_handle: 1,
            next_dir_handle: 1,
            root_names: HashMap::new(),
            paths: HashMap::new(),
            subtrees: HashMap::new(),
            aliases: HashMap::new(),
            identity_members: HashMap::new(),
            identities: HashMap::new(),
            root_epochs: HashMap::new(),
            inodes: HashMap::new(),
            file_handles: HashMap::new(),
            dir_handles: HashMap::new(),
            fenced_peer_sessions: HashSet::new(),
            write_sessions: HashMap::new(),
        }
    }

    fn ensure_peer_session(&self, peer_node_id: &str, access: &PresentedRootAccess) -> Result<()> {
        if self
            .fenced_peer_sessions
            .contains(&(peer_node_id.to_owned(), access.session_id.clone()))
        {
            return Err(stale("peer process session has been reaped"));
        }
        Ok(())
    }

    fn insert_root(
        &mut self,
        name: OsString,
        root_id: RootId,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        epoch: Option<u64>,
    ) -> u64 {
        if let Some(epoch) = epoch {
            self.observe_root_epoch(&root_id, epoch);
        }
        let relative = StoragePath::root();
        if let Some(inode) = self.root_names.get(&name).copied()
            && self.inodes.get(&inode).is_some_and(|record| {
                record.root_id == root_id && record.identity == identity && record.epoch == epoch
            })
        {
            self.attach_path(&root_id, relative.clone(), inode);
            self.inodes.insert(
                inode,
                NodeRecord {
                    root_id,
                    relative,
                    version: identity.clone(),
                    identity,
                    attributes,
                    kind: FileKind::Directory,
                    epoch,
                },
            );
            return inode;
        }
        let inode = self.allocate_inode();
        self.root_names.insert(name, inode);
        if self
            .paths
            .contains_key(&(root_id.clone(), relative.clone()))
        {
            self.detach_path(&root_id, &relative);
        }
        self.inodes.insert(
            inode,
            NodeRecord {
                root_id: root_id.clone(),
                relative: relative.clone(),
                identity: identity.clone(),
                attributes,
                kind: FileKind::Directory,
                version: identity.clone(),
                epoch,
            },
        );
        self.attach_path(&root_id, relative, inode);
        inode
    }

    /// D4: 清除 root 被删版本的全部 FUSE 索引，包括已解绑路径的子项记录。
    ///
    /// 同名重建后 `root_id` 不变，本机可能已有新版本的记录，所以只回收 `version`
    /// 等于被删版本根目录 identity 的记录；`include_unversioned` 为真时一并回收版本
    /// 未知的记录，只能由被删版本的 Home 在 workspace 锁内使用。
    /// 已打开的 file/dir handle 不强制关闭；FUSE release/releasedir 在 fd
    /// 关闭时正常走完。没有匹配记录时是无操作。
    fn remove_root(
        &mut self,
        root_id: &RootId,
        version: &files::FileIdentity,
        include_unversioned: bool,
    ) {
        self.root_epochs.remove(root_id);
        let stale: HashSet<u64> = self
            .inodes
            .iter()
            .filter(|(_, record)| {
                &record.root_id == root_id
                    && (&record.version == version
                        || (include_unversioned && record.version.0.is_empty()))
            })
            .map(|(&inode, _)| inode)
            .collect();
        if stale.is_empty() {
            return;
        }
        for inode in &stale {
            self.inodes.remove(inode);
            self.aliases.remove(inode);
        }
        self.root_names.retain(|_, inode| !stale.contains(inode));
        self.paths.retain(|_, inode| !stale.contains(inode));
        let paths = &self.paths;
        if let Some(subtree) = self.subtrees.get_mut(root_id) {
            subtree.retain(|relative| paths.contains_key(&(root_id.clone(), relative.clone())));
            if subtree.is_empty() {
                self.subtrees.remove(root_id);
            }
        }
        self.identity_members.retain(|_, members| {
            members.retain(|inode| !stale.contains(inode));
            !members.is_empty()
        });
        self.identities.retain(|_, inode| !stale.contains(inode));
    }

    /// Drops exactly the records observed under `epoch`: a same-name recreation
    /// keeps the root id, so `remove_root` would also drop the new incarnation.
    fn remove_root_epoch(&mut self, root_id: &RootId, epoch: Option<u64>) {
        let victims: HashSet<u64> = self
            .inodes
            .iter()
            .filter(|(_, record)| &record.root_id == root_id && record.epoch == epoch)
            .map(|(&inode, _)| inode)
            .collect();
        self.remove_inodes(&victims);
    }

    /// Advances the root's incarnation; a newer epoch proves every older record
    /// belongs to a replaced workspace.
    fn observe_root_epoch(&mut self, root_id: &RootId, epoch: u64) {
        if self
            .root_epochs
            .get(root_id)
            .is_some_and(|current| *current >= epoch)
        {
            return;
        }
        self.root_epochs.insert(root_id.clone(), epoch);
        let victims: HashSet<u64> = self
            .inodes
            .iter()
            .filter(|(_, record)| {
                &record.root_id == root_id && record.epoch.is_some_and(|observed| observed < epoch)
            })
            .map(|(&inode, _)| inode)
            .collect();
        self.remove_inodes(&victims);
    }

    /// Rejects a reply served by an incarnation the index already left.
    fn begin_epoch_apply(&mut self, root_id: &RootId, epoch: u64) -> Result<()> {
        if self
            .root_epochs
            .get(root_id)
            .is_some_and(|current| *current > epoch)
        {
            return Err(stale_incarnation());
        }
        self.observe_root_epoch(root_id, epoch);
        Ok(())
    }

    fn remove_inodes(&mut self, victims: &HashSet<u64>) {
        if victims.is_empty() {
            return;
        }
        // O(1) membership: the retain passes run under the shared state lock
        // over a path table that can be large.
        for inode in victims {
            self.inodes.remove(inode);
        }
        self.root_names.retain(|_, inode| !victims.contains(inode));
        self.paths.retain(|_, inode| !victims.contains(inode));
        // Rebuild the derived indexes from the survivors.
        self.rebuild_active_indexes();
    }

    /// 发布远端结果。`version` 是发起请求时父记录所属的 workspace 版本：该版本的根目录
    /// 记录已不在路径上（已被删除，或已被同名新版本替换）时拒绝，迟到的结果不会留下
    /// 无法按版本回收的记录。`version` 为空（父记录版本未知）时按当前根目录记录标记。
    /// `epoch` 是服务该请求的 grant incarnation；索引已推进到更高版本时同样拒绝。
    #[allow(clippy::too_many_arguments)]
    fn inode_for_remote_path(
        &mut self,
        version: &files::FileIdentity,
        mode: LookupIndexMode,
        root_id: RootId,
        relative: StoragePath,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
        epoch: Option<u64>,
    ) -> Result<u64> {
        if !version.0.is_empty() && self.root_version(&root_id) != *version {
            return Err(stale(
                "workspace version was deleted before the remote result arrived",
            ));
        }
        if let Some(epoch) = epoch {
            self.begin_epoch_apply(&root_id, epoch)?;
        }
        Ok(match mode {
            LookupIndexMode::Ordinary => {
                self.inode_for_path_in_epoch(root_id, relative, identity, attributes, kind, epoch)
            }
            LookupIndexMode::ObservedPath => self.inode_for_observed_path_in_epoch(
                root_id, relative, identity, attributes, kind, epoch,
            ),
        })
    }

    /// 本机当前根目录记录的 identity，子项记录以它标记所属版本。
    fn root_version(&self, root_id: &RootId) -> files::FileIdentity {
        self.paths
            .get(&(root_id.clone(), StoragePath::root()))
            .and_then(|inode| self.inodes.get(inode))
            .map_or_else(
                || files::FileIdentity(Vec::new()),
                |record| record.identity.clone(),
            )
    }

    fn inode_for_path(
        &mut self,
        root_id: RootId,
        relative: StoragePath,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
    ) -> u64 {
        self.inode_for_path_in_epoch(root_id, relative, identity, attributes, kind, None)
    }

    /// `epoch` binds the record to the incarnation that served it; a recreated
    /// workspace never reuses the previous inode or hardlink identity.
    fn inode_for_path_in_epoch(
        &mut self,
        root_id: RootId,
        relative: StoragePath,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
        epoch: Option<u64>,
    ) -> u64 {
        if let Some(epoch) = epoch {
            self.observe_root_epoch(&root_id, epoch);
        }
        let key = (root_id.clone(), relative.clone());
        if let Some(inode) = self.paths.get(&key).copied()
            && self.record_matches_incarnation(inode, &root_id, &identity, epoch)
        {
            if let Some(record) = self.inodes.get_mut(&inode) {
                record.attributes = attributes;
                record.kind = kind;
            }
            // Attribute refresh does not change any path or identity key.
            return inode;
        }
        if self.paths.contains_key(&key) {
            // Retire the replaced identity and rebind surviving hardlink aliases
            // before deciding whether the observed object already has an inode.
            self.detach_path(&root_id, &relative);
        }
        let identity_key = (root_id.clone(), identity.0.clone());
        // The sharing group spans incarnations: only reuse an identity from
        // the same one.
        let shared = self
            .identities
            .get(&identity_key)
            .copied()
            .filter(|inode| self.record_matches_incarnation(*inode, &root_id, &identity, epoch))
            .or_else(|| {
                self.identity_members
                    .get(&identity_key)
                    .and_then(|members| {
                        members.iter().copied().find(|inode| {
                            self.record_matches_incarnation(*inode, &root_id, &identity, epoch)
                        })
                    })
            });
        if let Some(inode) = shared {
            let had_active_path = self.active_path_for_inode(&root_id, inode).is_some();
            self.attach_path(&root_id, relative.clone(), inode);
            if let Some(record) = self.inodes.get_mut(&inode) {
                record.attributes = attributes;
                record.kind = kind;
                if !had_active_path {
                    record.relative = relative;
                }
            }
            return inode;
        }
        let version = if relative == StoragePath::root() {
            identity.clone()
        } else {
            self.root_version(&root_id)
        };
        let inode = self.allocate_inode();
        self.inodes.insert(
            inode,
            NodeRecord {
                root_id: root_id.clone(),
                relative: relative.clone(),
                identity: identity.clone(),
                attributes,
                kind,
                version,
                epoch,
            },
        );
        self.attach_path(&root_id, relative, inode);
        inode
    }

    fn inode_for_observed_path(
        &mut self,
        root_id: RootId,
        relative: StoragePath,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
    ) -> u64 {
        self.inode_for_observed_path_in_epoch(root_id, relative, identity, attributes, kind, None)
    }

    fn inode_for_observed_path_in_epoch(
        &mut self,
        root_id: RootId,
        relative: StoragePath,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
        epoch: Option<u64>,
    ) -> u64 {
        let selected_root_id = root_id.clone();
        let selected_relative = relative.clone();
        let selected_identity = identity.clone();
        let inode =
            self.inode_for_path_in_epoch(root_id, relative, identity, attributes, kind, epoch);
        let selected_path_is_attached = self
            .paths
            .get(&(selected_root_id.clone(), selected_relative.clone()))
            .is_some_and(|mapped| *mapped == inode);
        if selected_path_is_attached
            && let Some(record) = self.inodes.get_mut(&inode)
            && record.root_id == selected_root_id
            && record.identity == selected_identity
        {
            record.relative = selected_relative;
        }
        inode
    }

    fn remove_path(
        &mut self,
        root_id: &RootId,
        relative: StoragePath,
    ) -> Option<(u64, Option<StoragePath>)> {
        let (inode, replacement) = self.detach_path(root_id, &relative)?;
        Some((inode, replacement))
    }

    fn active_path_for_inode(&self, root_id: &RootId, inode: u64) -> Option<StoragePath> {
        self.inodes.get(&inode).and_then(|record| {
            if &record.root_id != root_id {
                return None;
            }
            self.aliases
                .get(&inode)
                .and_then(|aliases| aliases.iter().next().cloned())
        })
    }

    fn attach_path(&mut self, root_id: &RootId, relative: StoragePath, inode: u64) {
        if let Some(existing) = self
            .paths
            .get(&(root_id.clone(), relative.clone()))
            .copied()
        {
            if existing == inode {
                self.subtrees
                    .entry(root_id.clone())
                    .or_default()
                    .insert(relative.clone());
                self.aliases
                    .entry(inode)
                    .or_default()
                    .insert(relative.clone());
                self.add_identity_member_for_active_inode(inode);
                return;
            }
            self.detach_path(root_id, &relative);
        }
        let had_active_path = self
            .aliases
            .get(&inode)
            .is_some_and(|aliases| !aliases.is_empty());
        self.paths
            .insert((root_id.clone(), relative.clone()), inode);
        self.subtrees
            .entry(root_id.clone())
            .or_default()
            .insert(relative.clone());
        self.aliases
            .entry(inode)
            .or_default()
            .insert(relative.clone());
        if let Some(record) = self.inodes.get_mut(&inode)
            && !had_active_path
        {
            record.relative = relative;
        }
        self.add_identity_member_for_active_inode(inode);
    }

    fn detach_path(
        &mut self,
        root_id: &RootId,
        relative: &StoragePath,
    ) -> Option<(u64, Option<StoragePath>)> {
        let inode = self.paths.remove(&(root_id.clone(), relative.clone()))?;
        let remove_root_index = if let Some(paths) = self.subtrees.get_mut(root_id) {
            paths.remove(relative);
            paths.is_empty()
        } else {
            false
        };
        if remove_root_index {
            self.subtrees.remove(root_id);
        }
        let mut replacement = None;
        if let Some(aliases) = self.aliases.get_mut(&inode) {
            aliases.remove(relative);
            replacement = aliases.iter().next().cloned();
            if aliases.is_empty() {
                self.aliases.remove(&inode);
            }
        }
        if let Some(replacement) = replacement.clone() {
            if let Some(record) = self.inodes.get_mut(&inode) {
                record.relative = replacement;
            }
        } else {
            self.remove_identity_member_for_inode(inode);
        }
        Some((inode, replacement))
    }

    fn identity_key_for_inode(&self, inode: u64) -> Option<(RootId, Vec<u8>)> {
        self.inodes
            .get(&inode)
            .map(|record| (record.root_id.clone(), record.identity.0.clone()))
    }

    fn record_matches_incarnation(
        &self,
        inode: u64,
        root_id: &RootId,
        identity: &files::FileIdentity,
        epoch: Option<u64>,
    ) -> bool {
        self.inodes.get(&inode).is_some_and(|record| {
            &record.root_id == root_id && &record.identity == identity && record.epoch == epoch
        })
    }

    fn add_identity_member_for_active_inode(&mut self, inode: u64) {
        if self
            .aliases
            .get(&inode)
            .is_none_or(|aliases| aliases.is_empty())
        {
            return;
        }
        let Some(key) = self.identity_key_for_inode(inode) else {
            return;
        };
        self.identity_members
            .entry(key.clone())
            .or_default()
            .insert(inode);
        if self
            .identity_members
            .get(&key)
            .is_some_and(|members| members.len() > 1)
        {
            self.rebuild_identity_index();
            return;
        }
        self.refresh_identity_winner(&key);
    }

    fn remove_identity_member_for_inode(&mut self, inode: u64) {
        let Some(key) = self.identity_key_for_inode(inode) else {
            return;
        };
        self.remove_identity_member(&key, inode);
    }

    fn remove_identity_member(&mut self, key: &(RootId, Vec<u8>), inode: u64) {
        let mut remove_key = false;
        if let Some(members) = self.identity_members.get_mut(key) {
            members.remove(&inode);
            remove_key = members.is_empty();
        }
        if remove_key {
            self.identity_members.remove(key);
        }
        if self
            .identity_members
            .get(key)
            .is_some_and(|members| members.len() > 1)
        {
            self.rebuild_identity_index();
            return;
        }
        self.refresh_identity_winner(key);
    }

    fn refresh_identity_winner(&mut self, key: &(RootId, Vec<u8>)) {
        let Some(members) = self.identity_members.get(key) else {
            self.identities.remove(key);
            return;
        };
        if members.is_empty() {
            self.identities.remove(key);
            return;
        }
        if self
            .identities
            .get(key)
            .is_some_and(|mapped| members.contains(mapped))
        {
            return;
        }
        if let Some(winner) = members.iter().next().copied() {
            self.identities.insert(key.clone(), winner);
        }
    }

    fn rebuild_active_indexes(&mut self) {
        self.subtrees.clear();
        self.aliases.clear();
        for ((root_id, path), inode) in &self.paths {
            self.subtrees
                .entry(root_id.clone())
                .or_default()
                .insert(path.clone());
            self.aliases.entry(*inode).or_default().insert(path.clone());
        }
        self.identity_members.clear();
        self.identities.clear();
        for inode in self.aliases.keys() {
            if let Some(record) = self.inodes.get(inode) {
                self.identity_members
                    .entry((record.root_id.clone(), record.identity.0.clone()))
                    .or_default()
                    .insert(*inode);
            }
        }
        for ((root_id, _path), inode) in &self.paths {
            if let Some(record) = self.inodes.get(inode) {
                self.identities
                    .insert((root_id.clone(), record.identity.0.clone()), *inode);
            }
        }
    }

    fn rebuild_identity_index(&mut self) {
        self.rebuild_active_indexes();
    }

    fn update_record(
        &mut self,
        inode: u64,
        identity: files::FileIdentity,
        attributes: FileAttributes,
        kind: FileKind,
    ) -> Result<()> {
        let (root_id, old_identity) = {
            let record = self
                .inodes
                .get(&inode)
                .ok_or_else(|| stale("unknown inode"))?;
            (record.root_id.clone(), record.identity.clone())
        };
        let identity_changed = old_identity != identity;
        let has_active_alias = self
            .aliases
            .get(&inode)
            .is_some_and(|aliases| !aliases.is_empty());
        let new_identity_bytes = identity.0.clone();
        {
            let record = self
                .inodes
                .get_mut(&inode)
                .ok_or_else(|| stale("unknown inode"))?;
            record.identity = identity;
            record.attributes = attributes;
            record.kind = kind;
        }
        if identity_changed {
            let old_key = (root_id.clone(), old_identity.0);
            self.remove_identity_member(&old_key, inode);
            if has_active_alias {
                let new_key = (root_id, new_identity_bytes);
                self.identity_members
                    .entry(new_key.clone())
                    .or_default()
                    .insert(inode);
                if self
                    .identity_members
                    .get(&new_key)
                    .is_some_and(|members| members.len() > 1)
                {
                    self.rebuild_identity_index();
                } else {
                    self.refresh_identity_winner(&new_key);
                }
            }
        }
        Ok(())
    }

    fn subtree_range_end(prefix: &StoragePath) -> Option<StoragePath> {
        if prefix.is_root() {
            return None;
        }
        let mut bytes = prefix.as_path().as_os_str().as_bytes().to_vec();
        bytes.push(0xff);
        StoragePath::new(PathBuf::from(OsString::from_vec(bytes))).ok()
    }

    fn subtree_paths(&self, root_id: &RootId, prefix: &StoragePath) -> Vec<StoragePath> {
        let Some(paths) = self.subtrees.get(root_id) else {
            return Vec::new();
        };
        match Self::subtree_range_end(prefix) {
            Some(end) => paths
                .range(prefix.clone()..end)
                .filter(|path| path.as_path().strip_prefix(prefix.as_path()).is_ok())
                .cloned()
                .collect(),
            None => paths
                .range(prefix.clone()..)
                .filter(|path| path.as_path().strip_prefix(prefix.as_path()).is_ok())
                .cloned()
                .collect(),
        }
    }

    fn rename_path(&mut self, root_id: RootId, from: StoragePath, to: StoragePath) {
        let from_key = (root_id.clone(), from.clone());
        let to_key = (root_id.clone(), to.clone());
        if self.paths.contains_key(&from_key)
            && self.paths.get(&from_key) == self.paths.get(&to_key)
        {
            return;
        }
        // A directory rename changes every cached descendant's path. FUSE
        // still addresses those descendants by inode, so retaining their old
        // relative names would direct later operations at the wrong object.
        let moved: Vec<_> = self
            .subtree_paths(&root_id, &from)
            .into_iter()
            .filter_map(|path| {
                let inode = *self.paths.get(&(root_id.clone(), path.clone()))?;
                let suffix = path.as_path().strip_prefix(from.as_path()).ok()?;
                let new_path = if suffix.as_os_str().is_empty() {
                    to.clone()
                } else {
                    StoragePath::new(to.as_path().join(suffix)).ok()?
                };
                Some((path, new_path, inode))
            })
            .collect();
        for (old_path, _, _) in &moved {
            self.detach_path(&root_id, old_path);
        }
        // An overwritten destination's exact path may be one of several hardlink
        // aliases for the same inode. Drop only the overwritten path from path
        // lookup, then rebind that inode's canonical path to a surviving alias
        // so getattr by an already-known inode does not stat the replacement.
        let overwritten_paths = self.subtree_paths(&root_id, &to);
        for path in overwritten_paths {
            self.detach_path(&root_id, &path);
        }
        for (_, new_path, inode) in moved {
            self.attach_path(&root_id, new_path.clone(), inode);
            if let Some(record) = self.inodes.get_mut(&inode) {
                record.relative = new_path;
            }
        }
    }

    fn insert_file_handle(
        &mut self,
        handle: files::LocalOpenFile,
        needs_flush: bool,
        write_sync: WriteSyncMode,
        flags: i32,
    ) -> FileHandle {
        self.insert_open_file(OpenFileHandle::Local(OpenLocalFile {
            handle,
            needs_flush,
            copied_since_sync: 0,
            write_sync,
            writable: flags_allow_write(flags),
            readable: flags & libc::O_ACCMODE != libc::O_WRONLY,
            fatal_sync_error: None,
            #[cfg(test)]
            test_write_fault: None,
            #[cfg(test)]
            test_write_attempts: 0,
        }))
    }

    fn insert_remote_file_handle(
        &mut self,
        grant: RootGrant,
        files: Arc<dyn remote::RemoteFiles>,
        handle: files::RemoteFile,
        needs_flush: bool,
        writable: bool,
    ) -> FileHandle {
        self.insert_open_file(OpenFileHandle::Remote(OpenRemoteFile {
            grant,
            files,
            handle,
            needs_flush,
            writable,
            fatal_sync_error: None,
        }))
    }

    fn insert_open_file(&mut self, handle: OpenFileHandle) -> FileHandle {
        let id = FileHandle(self.next_handle);
        self.next_handle += 1;
        self.file_handles
            .insert(id, Arc::new(Mutex::new(OpenFileHandleSlot::new(handle))));
        id
    }

    fn local_directory_page(
        &self,
        inode: u64,
        open: &files::LocalOpenDirectory,
        cookie: u64,
        max_entries: usize,
    ) -> Result<(
        NodeRecord,
        impl ExactSizeIterator<Item = (u64, OsString)> + use<>,
    )> {
        let mut names = open.directory.read_dir().map_err(Error::from)?;
        names.sort();
        let mut parent = self
            .inodes
            .get(&inode)
            .ok_or_else(|| stale("directory inode missing"))?
            .clone();
        parent.identity = open.identity.clone();
        let start = directory_cookie_start(cookie)?;
        let page = names
            .into_iter()
            .enumerate()
            .skip(start)
            .take(max_entries)
            .map(|(index, name)| (u64::try_from(index + 1).unwrap_or(u64::MAX), name));
        Ok((parent, page))
    }

    fn insert_dir_handle(&mut self, inode: u64, handle: OpenLocalDirectory) -> DirectoryHandle {
        let id = DirectoryHandle(self.next_dir_handle);
        self.next_dir_handle += 1;
        self.dir_handles
            .insert(id, OpenDirectoryHandle { inode, handle });
        id
    }

    fn allocate_inode(&mut self) -> u64 {
        let inode = self.next_inode;
        self.next_inode += 1;
        inode
    }
}

// Boxing the remote arm would add a heap allocation to every remote open.
#[allow(clippy::large_enum_variant)]
enum OpenFileHandle {
    Local(OpenLocalFile),
    Remote(OpenRemoteFile),
}

struct OpenFileHandleSlot {
    file: OpenFileHandle,
    closed: bool,
}

impl OpenFileHandleSlot {
    fn new(file: OpenFileHandle) -> Self {
        Self {
            file,
            closed: false,
        }
    }

    fn ensure_open(&self) -> Result<()> {
        if self.closed {
            Err(stale("file handle is closed"))
        } else {
            Ok(())
        }
    }

    fn check_peer(
        &self,
        peer_node_id: &str,
        access: &PresentedRootAccess,
        identity: &files::FileIdentity,
    ) -> Result<()> {
        self.ensure_open()?;
        let OpenFileHandle::Local(local) = &self.file else {
            return Err(stale("peer file handle is not local to Home"));
        };
        if local.handle.root_id != access.id
            || (!identity.0.is_empty() && local.handle.identity != *identity)
            || local
                .handle
                .peer
                .as_ref()
                .is_none_or(|scope| scope.node_id != peer_node_id || scope.access != *access)
        {
            return Err(stale("peer file handle belongs to another open or grant"));
        }
        Ok(())
    }

    fn write_alignment(&self) -> Result<usize> {
        self.ensure_open()?;
        let OpenFileHandle::Local(local) = &self.file else {
            return Err(stale("peer file handle is not local to Home"));
        };
        if !local.writable {
            return Err(stale("peer file handle is not writable"));
        }
        Ok(local.handle.file.peer_alignment())
    }

    fn attributes(&self) -> Result<FileAttributes> {
        self.ensure_open()?;
        self.file.attributes()
    }
}

#[derive(Debug)]
struct OpenLocalFile {
    readable: bool,
    handle: files::LocalOpenFile,
    needs_flush: bool,
    copied_since_sync: usize,
    write_sync: WriteSyncMode,
    writable: bool,
    fatal_sync_error: Option<Error>,
    #[cfg(test)]
    test_write_fault: Option<TestHomeWriteFault>,
    #[cfg(test)]
    test_write_attempts: usize,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug)]
enum TestHomeWriteFault {
    Partial,
    Sync,
    NoSpace,
    Rejected(i32),
}

#[cfg(test)]
impl TestHomeWriteFault {
    fn rejected_errno(self) -> Option<i32> {
        match self {
            Self::NoSpace => Some(libc::ENOSPC),
            Self::Rejected(errno) => Some(errno),
            Self::Partial | Self::Sync => None,
        }
    }
}

struct OpenRemoteFile {
    grant: RootGrant,
    files: Arc<dyn remote::RemoteFiles>,
    handle: files::RemoteFile,
    needs_flush: bool,
    writable: bool,
    fatal_sync_error: Option<Error>,
}

impl OpenFileHandle {
    fn attributes(&self) -> Result<FileAttributes> {
        match self {
            Self::Local(file) => file.attributes(),
            Self::Remote(file) => Ok(file
                .files
                .getattr(
                    &file.grant,
                    OsStr::new(""),
                    Some(&file.handle.identity),
                    Some(&file.handle),
                )?
                .attributes),
        }
    }
}

impl OpenLocalFile {
    fn write_at(&mut self, offset: u64, data: &[u8]) -> std::io::Result<usize> {
        #[cfg(test)]
        {
            self.test_write_attempts += 1;
            if let Some(errno) = self
                .test_write_fault
                .and_then(TestHomeWriteFault::rejected_errno)
            {
                self.test_write_fault = None;
                return Err(std::io::Error::from_raw_os_error(errno));
            }
            if matches!(self.test_write_fault, Some(TestHomeWriteFault::Partial)) {
                self.handle.file.write_at(offset, &data[..data.len() / 2])?;
                return Err(std::io::Error::from_raw_os_error(libc::EIO));
            }
        }
        self.handle.file.write_at(offset, data)
    }

    fn mark_synced(&mut self) {
        self.needs_flush = false;
        self.copied_since_sync = 0;
    }

    fn finish_write(&mut self, mode: WriteSyncMode) -> Result<()> {
        self.needs_flush = true;
        if mode != WriteSyncMode::None {
            self.sync_after_write(mode)
                .map_err(|error| self.write_failure(error, true))?;
            self.mark_synced();
        }
        Ok(())
    }

    fn sync_after_write(&self, mode: WriteSyncMode) -> Result<()> {
        #[cfg(test)]
        if matches!(self.test_write_fault, Some(TestHomeWriteFault::Sync)) {
            return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
        }
        mode.sync(&self.handle.file)
    }

    fn write_syscall_failure(&mut self, error: std::io::Error, nonempty: bool) -> Error {
        if self.handle.peer.is_some() {
            let code = match error.raw_os_error() {
                Some(libc::EDQUOT) => Some(afs_error::IO_QUOTA_EXCEEDED),
                Some(libc::EFAULT) => Some(afs_error::IO_BAD_ADDRESS),
                Some(libc::EINTR) => Some(afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_INTERRUPTED),
                Some(libc::EAGAIN) => Some(afs_error::NODE_OWNER_WRITE_NOT_EXECUTED),
                Some(libc::ENOSPC | libc::EFBIG | libc::EINVAL | libc::EBADF | libc::EPERM) => {
                    return error.into();
                }
                _ => None,
            };
            if let Some(code) = code {
                return Error::coded(code, error.to_string());
            }
        }
        self.write_failure(error.into(), nonempty)
    }

    fn write_failure(&mut self, error: Error, may_have_written: bool) -> Error {
        // A failed write syscall can have changed bytes even without a count
        // (e.g. direct I/O). Post-write metadata and sync failures are also
        // ambiguous. Preserve local POSIX error behavior outside peer opens.
        let error = if may_have_written && self.handle.peer.is_some() {
            Error::coded(
                afs_error::NODE_OWNER_WRITE_UNKNOWN,
                format!("OwnerFiles write outcome is unknown: {error}"),
            )
        } else {
            error
        };
        self.remember_fatal_sync_error(&error);
        error
    }

    fn attributes(&self) -> Result<FileAttributes> {
        self.handle
            .file
            .metadata()
            .map_err(Error::from)
            .and_then(attributes_from_metadata)
    }

    fn check_no_fatal_sync_error(&self) -> Result<()> {
        if let Some(error) = &self.fatal_sync_error {
            Err(error.clone())
        } else {
            Ok(())
        }
    }

    fn remember_fatal_sync_error(&mut self, error: &Error) {
        if self.fatal_sync_error.is_none() && is_fatal_sync_error(error) {
            self.fatal_sync_error = Some(error.clone());
        }
    }
}

impl OpenRemoteFile {
    fn check_no_fatal_sync_error(&self) -> Result<()> {
        if let Some(error) = &self.fatal_sync_error {
            Err(error.clone())
        } else {
            Ok(())
        }
    }

    fn remember_fatal_sync_error(&mut self, error: &Error) {
        if self.fatal_sync_error.is_none()
            && !remote::write_was_not_executed(error)
            && is_fatal_sync_error(error)
        {
            self.fatal_sync_error = Some(error.clone());
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum OpenLocalDirectory {
    OwnerRoot,
    Local(files::LocalOpenDirectory),
    Remote(OpenRemoteDirectory),
}

struct OpenRemoteDirectory {
    grant: RootGrant,
    files: Arc<dyn remote::RemoteFiles>,
    handle: files::RemoteDirectory,
}

struct OpenDirectoryHandle {
    inode: u64,
    handle: OpenLocalDirectory,
}

#[derive(Clone, Copy)]
enum LookupIndexMode {
    Ordinary,
    ObservedPath,
}

fn create_open_flags_for_backend(flags: i32) -> i32 {
    if flags & libc::O_ACCMODE == libc::O_RDONLY {
        (flags & !libc::O_ACCMODE) | libc::O_WRONLY
    } else {
        flags
    }
}

fn flags_allow_write(flags: i32) -> bool {
    flags & libc::O_ACCMODE != libc::O_RDONLY || flags & libc::O_TRUNC != 0
}

fn bad_file_descriptor(message: &str) -> Error {
    Error::coded(afs_error::IO_BAD_FILE_DESCRIPTOR, message)
}

fn storage_path_from_os(path: &OsStr) -> Result<StoragePath> {
    if path.as_bytes().is_empty() {
        return Ok(StoragePath::root());
    }
    StoragePath::new(PathBuf::from(OsString::from_vec(path.as_bytes().to_vec())))
        .map_err(Error::from)
}

fn split_parent_name(path: &OsStr) -> Result<(StoragePath, OsString)> {
    let bytes = path.as_bytes();
    if bytes.is_empty() || bytes.ends_with(b"/") {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "OwnerFs peer path must name a file below the root",
        ));
    }
    let Some(index) = bytes.iter().rposition(|byte| *byte == b'/') else {
        return Ok((StoragePath::root(), path.to_os_string()));
    };
    let parent = StoragePath::new(PathBuf::from(OsString::from_vec(bytes[..index].to_vec())))
        .map_err(Error::from)?;
    let name = OsString::from_vec(bytes[index + 1..].to_vec());
    if name.as_bytes().is_empty() {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "OwnerFs peer path has an empty leaf",
        ));
    }
    Ok((parent, name))
}

fn remote_file(
    access: &PresentedRootAccess,
    identity: files::FileIdentity,
    handle: FileHandle,
) -> files::RemoteFile {
    files::RemoteFile {
        root_id: access.id.clone(),
        owner_node_id: access.home_node_id.clone(),
        owner_session_id: access.home_session_id.clone(),
        identity,
        handle: handle.0.to_le_bytes().to_vec(),
    }
}

fn remote_directory(
    access: &PresentedRootAccess,
    identity: files::FileIdentity,
    handle: DirectoryHandle,
) -> files::RemoteDirectory {
    files::RemoteDirectory {
        root_id: access.id.clone(),
        owner_node_id: access.home_node_id.clone(),
        owner_session_id: access.home_session_id.clone(),
        identity,
        handle: handle.0.to_le_bytes().to_vec(),
    }
}

fn decode_directory_handle(directory: &files::RemoteDirectory) -> Result<DirectoryHandle> {
    let bytes: [u8; 8] = directory.handle.as_slice().try_into().map_err(|_| {
        Error::coded(
            afs_error::NODE_OWNER_STALE_HANDLE,
            "remote directory handle has invalid size",
        )
    })?;
    Ok(DirectoryHandle(u64::from_le_bytes(bytes)))
}

fn decode_file_handle(file: &files::RemoteFile) -> Result<FileHandle> {
    let bytes: [u8; 8] = file.handle.as_slice().try_into().map_err(|_| {
        Error::coded(
            afs_error::NODE_OWNER_STALE_HANDLE,
            "remote file handle has invalid size",
        )
    })?;
    Ok(FileHandle(u64::from_le_bytes(bytes)))
}

fn check_remote_directory_scope(
    access: &PresentedRootAccess,
    directory: &files::RemoteDirectory,
) -> Result<()> {
    if directory.root_id != access.id
        || directory.owner_node_id != access.home_node_id
        || directory.owner_session_id != access.home_session_id
    {
        return Err(stale(
            "remote directory handle belongs to another root or Home session",
        ));
    }
    Ok(())
}

fn check_remote_file_scope(access: &PresentedRootAccess, file: &files::RemoteFile) -> Result<()> {
    if file.root_id != access.id
        || file.owner_node_id != access.home_node_id
        || file.owner_session_id != access.home_session_id
    {
        return Err(stale(
            "remote file handle belongs to another root or Home session",
        ));
    }
    Ok(())
}

fn is_root(ctx: &RequestContext) -> bool {
    ctx.uid == 0
}

fn is_owner(ctx: &RequestContext, attributes: &FileAttributes) -> bool {
    ctx.uid == attributes.uid
}

fn is_group_member(ctx: &RequestContext, gid: u32) -> bool {
    ctx.gid == gid || ctx.supplementary_gids.contains(&gid)
}

fn permission_class_bits(ctx: &RequestContext, attributes: &FileAttributes) -> u32 {
    let mode = attributes.mode;
    if ctx.uid == attributes.uid {
        (mode >> 6) & 0o7
    } else if is_group_member(ctx, attributes.gid) {
        (mode >> 3) & 0o7
    } else {
        mode & 0o7
    }
}

fn kill_suidgid_mode(mode: u32) -> u32 {
    let mut mode = mode & !libc::S_ISUID;
    if mode & libc::S_IXGRP != 0 {
        mode &= !libc::S_ISGID;
    }
    mode
}

fn clear_suidgid_on_file(file: &impl crate::node::storage::FileHandle) -> Result<()> {
    let metadata = file.metadata().map_err(Error::from)?;
    let current = metadata.mode();
    let updated = kill_suidgid_mode(current);
    if updated != current {
        file.chmod(updated & 0o7777).map_err(Error::from)?;
    }
    Ok(())
}

fn clear_suidgid_on_path(disk: &LocalFs, path: &StoragePath) -> Result<()> {
    let metadata = disk.metadata(path).map_err(Error::from)?;
    let current = metadata.mode();
    let updated = kill_suidgid_mode(current);
    if updated != current {
        disk.chmod(path, updated & 0o7777).map_err(Error::from)?;
    }
    Ok(())
}

// Only the trusted FUSE adapter marks a legacy kernel clear request. Recheck
// the current mode at Home, then remove the stale mode assignment: clearing
// privilege bits must never restore old rwx bits after a concurrent chmod.
fn normalize_kernel_mode_clear(
    current: &FileAttributes,
    change: &AttributeChange,
    options: SetAttrOptions,
) -> Result<(AttributeChange, bool)> {
    let mut normalized = change.clone();
    let kernel_clear = options.kill_suidgid && change.mode.is_some();
    if kernel_clear {
        if !super::types::is_legacy_privilege_clear(current, change) {
            return Err(permission_denied(
                "kernel privilege clear does not match current attributes",
            ));
        }
        normalized.mode = None;
    }
    Ok((normalized, kernel_clear))
}

fn apply_killpriv_to_change(change: &AttributeChange) -> bool {
    change.size.is_some()
}

fn authorize_read(ctx: &RequestContext, attributes: &FileAttributes) -> Result<()> {
    if is_root(ctx) || permission_class_bits(ctx, attributes) & 0o4 != 0 {
        Ok(())
    } else {
        Err(permission_denied("OwnerFs read permission denied"))
    }
}

fn authorize_write(ctx: &RequestContext, attributes: &FileAttributes) -> Result<()> {
    if is_root(ctx) || permission_class_bits(ctx, attributes) & 0o2 != 0 {
        Ok(())
    } else {
        Err(permission_denied("OwnerFs write permission denied"))
    }
}

fn authorize_create_in_directory(ctx: &RequestContext, attributes: &FileAttributes) -> Result<()> {
    if attributes.kind != FileKind::Directory {
        return Err(Error::from(std::io::Error::from(
            std::io::ErrorKind::NotADirectory,
        )));
    }
    if is_root(ctx) || permission_class_bits(ctx, attributes) & 0o3 == 0o3 {
        Ok(())
    } else {
        Err(permission_denied(
            "OwnerFs namespace mutation requires directory write and search permission",
        ))
    }
}

fn authorize_namespace_remove(
    ctx: &RequestContext,
    parent: &FileAttributes,
    victim: &FileAttributes,
) -> Result<()> {
    authorize_create_in_directory(ctx, parent)?;
    if parent.mode & libc::S_ISVTX != 0
        && !is_root(ctx)
        && ctx.uid != parent.uid
        && ctx.uid != victim.uid
    {
        return Err(Error::from(std::io::Error::from_raw_os_error(libc::EPERM)));
    }
    Ok(())
}

fn reject_unprivileged_device_node(ctx: &RequestContext, kind: SpecialFileKind) -> Result<()> {
    if matches!(
        kind,
        SpecialFileKind::BlockDevice { .. } | SpecialFileKind::CharDevice { .. }
    ) && !is_root(ctx)
    {
        Err(permission_denied(
            "OwnerFs device node creation requires root caller",
        ))
    } else {
        Ok(())
    }
}

fn created_gid(ctx: &RequestContext, parent: &FileAttributes) -> u32 {
    if parent.mode & libc::S_ISGID != 0 {
        parent.gid
    } else {
        ctx.gid
    }
}

fn authorize_owner_or_root(
    ctx: &RequestContext,
    attributes: &FileAttributes,
    message: &'static str,
) -> Result<()> {
    if is_root(ctx) || is_owner(ctx, attributes) {
        Ok(())
    } else {
        Err(permission_denied(message))
    }
}

fn authorize_setattr_with_options(
    ctx: &RequestContext,
    attributes: &FileAttributes,
    change: &AttributeChange,
    options: SetAttrOptions,
) -> Result<()> {
    if let Some(uid) = change.uid
        && !is_root(ctx)
        && !(is_owner(ctx, attributes) && uid == attributes.uid)
    {
        return Err(permission_denied(
            "OwnerFs chown requires root caller or owner uid no-op",
        ));
    }
    if let Some(gid) = change.gid
        && !is_root(ctx)
        && !(is_owner(ctx, attributes) && is_group_member(ctx, gid))
    {
        return Err(permission_denied(
            "OwnerFs chgrp requires root caller or owner group membership",
        ));
    }
    if change.mode.is_some() {
        authorize_owner_or_root(ctx, attributes, "OwnerFs chmod requires file owner")?;
    }
    if change.atime.is_some() || change.mtime.is_some() {
        if options.timestamps_now {
            if !(is_root(ctx) || is_owner(ctx, attributes)) {
                authorize_write(ctx, attributes)?;
            }
        } else {
            authorize_owner_or_root(
                ctx,
                attributes,
                "OwnerFs timestamp setattr requires file owner",
            )?;
        }
    }
    if change.size.is_some() {
        authorize_write(ctx, attributes)?;
    }
    Ok(())
}

fn apply_local_file_attr_change(
    file: &impl crate::node::storage::FileHandle,
    change: &AttributeChange,
) -> Result<()> {
    if let Some(size) = change.size {
        file.set_len(size).map_err(Error::from)?;
    }
    if let Some(mode) = change.mode {
        file.chmod(mode & 0o7777).map_err(Error::from)?;
    }
    if change.uid.is_some() || change.gid.is_some() {
        file.chown(change.uid, change.gid).map_err(Error::from)?;
    }
    if change.atime.is_some() || change.mtime.is_some() {
        file.set_times(change.atime, change.mtime)
            .map_err(Error::from)?;
    }
    Ok(())
}

fn apply_local_path_attr_change(
    disk: &LocalFs,
    path: &StoragePath,
    change: &AttributeChange,
) -> Result<()> {
    if let Some(size) = change.size {
        let file = disk
            .open_file(path, OpenSpec::new(libc::O_WRONLY, 0))
            .map_err(Error::from)?;
        file.set_len(size).map_err(Error::from)?;
    }
    if let Some(mode) = change.mode {
        disk.chmod(path, mode & 0o7777).map_err(Error::from)?;
    }
    if change.uid.is_some() || change.gid.is_some() {
        disk.chown(path, change.uid, change.gid)
            .map_err(Error::from)?;
    }
    if change.atime.is_some() || change.mtime.is_some() {
        disk.set_times(path, change.atime, change.mtime)
            .map_err(Error::from)?;
    }
    Ok(())
}

fn path_missing_before_create(disk: &LocalFs, path: &StoragePath) -> Result<bool> {
    match disk.metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(Error::from(error)),
    }
}

fn apply_created_file_owner(
    file: &impl crate::node::storage::FileHandle,
    ctx: &RequestContext,
    gid: u32,
) -> Result<()> {
    let metadata = file.metadata().map_err(Error::from)?;
    if metadata.uid() == ctx.uid && metadata.gid() == gid {
        return Ok(());
    }
    file.chown(Some(ctx.uid), Some(gid)).map_err(Error::from)
}

fn apply_created_file_owner_and_mode(
    file: &impl crate::node::storage::FileHandle,
    ctx: &RequestContext,
    gid: u32,
    mode: u32,
) -> Result<()> {
    apply_created_file_owner(file, ctx, gid)?;
    file.chmod(mode & 0o7777).map_err(Error::from)
}

fn apply_created_path_owner_with_gid(
    disk: &LocalFs,
    path: &StoragePath,
    uid: u32,
    gid: u32,
) -> Result<()> {
    let metadata = disk.metadata(path).map_err(Error::from)?;
    if metadata.uid() == uid && metadata.gid() == gid {
        return Ok(());
    }
    disk.chown(path, Some(uid), Some(gid)).map_err(Error::from)
}

fn apply_created_path_owner_with_gid_and_mode(
    disk: &LocalFs,
    path: &StoragePath,
    uid: u32,
    gid: u32,
    mode: u32,
) -> Result<()> {
    apply_created_path_owner_with_gid(disk, path, uid, gid)?;
    disk.chmod(path, mode & 0o7777).map_err(Error::from)
}

fn validate_user_xattr_name(name: &OsStr) -> Result<()> {
    let bytes = name.as_bytes();
    if bytes.starts_with(b"user.") && bytes.len() > b"user.".len() {
        Ok(())
    } else {
        Err(Error::coded(
            afs_error::IO_NOT_SUPPORTED,
            "OwnerFs currently supports only user.* xattrs",
        ))
    }
}

fn filter_user_xattr_list(list: Vec<u8>) -> Vec<u8> {
    let mut filtered = Vec::new();
    for name in list.split(|byte| *byte == 0) {
        if name.starts_with(b"user.") && !name.is_empty() {
            filtered.extend_from_slice(name);
            filtered.push(0);
        }
    }
    filtered
}

fn permission_denied(message: &'static str) -> Error {
    Error::coded(afs_error::IO_PERMISSION_DENIED, message)
}

fn check_expected_identity(
    expected: Option<&files::FileIdentity>,
    actual: &files::FileIdentity,
) -> Result<()> {
    if expected.is_some_and(|expected| expected != actual) {
        return Err(stale("file identity no longer matches expected identity"));
    }
    Ok(())
}

fn backend_inode(value: u64) -> BackendInode {
    BackendInode { value }
}

fn directory_cookie_start(cookie: u64) -> Result<usize> {
    usize::try_from(cookie).map_err(|_| {
        Error::coded(
            afs_error::NODE_VFS_INVALID,
            "directory cookie does not fit usize",
        )
    })
}

fn slice_directory_entries(
    mut rows: Vec<DirectoryEntry>,
    cookie: u64,
    max_entries: usize,
) -> Result<Vec<DirectoryEntry>> {
    let start = directory_cookie_start(cookie)?;
    rows.sort_by(|left, right| left.name.cmp(&right.name));
    let mut selected = Vec::new();
    for (index, mut entry) in rows.into_iter().enumerate().skip(start).take(max_entries) {
        entry.next_cookie = u64::try_from(index + 1).unwrap_or(u64::MAX);
        selected.push(entry);
    }
    Ok(selected)
}

fn attributes_from_metadata(metadata: fs::Metadata) -> Result<FileAttributes> {
    Ok(FileAttributes {
        kind: kind_from_metadata(&metadata)?,
        size: metadata.len(),
        blocks: metadata.blocks(),
        mode: metadata.mode(),
        uid: metadata.uid(),
        gid: metadata.gid(),
        nlink: metadata.nlink() as u32,
        atime: UNIX_EPOCH + Duration::new(metadata.atime() as u64, metadata.atime_nsec() as u32),
        mtime: UNIX_EPOCH + Duration::new(metadata.mtime() as u64, metadata.mtime_nsec() as u32),
        ctime: UNIX_EPOCH + Duration::new(metadata.ctime() as u64, metadata.ctime_nsec() as u32),
    })
}

fn identity_from_attributes(attributes: &FileAttributes) -> files::FileIdentity {
    DecodedIdentity {
        dev: 0,
        ino: 0,
        kind: attributes.kind,
        birth_sec: 0,
        birth_nsec: 0,
    }
    .into_identity()
}

fn identity_from_metadata(metadata: &fs::Metadata) -> Result<files::FileIdentity> {
    // dev+ino alone is insufficient: Linux may reuse the same inode immediately
    // after unlink, while B still has a positive dentry cached. Birth time is
    // stable across writes and renames, unlike ctime, and distinguishes the
    // replacement without making ordinary writes invalidate open handles.
    let birth = metadata.created().map_err(Error::from)?;
    let since_epoch = birth.duration_since(UNIX_EPOCH).map_err(|_| {
        Error::coded(
            afs_error::NODE_VFS_INVALID,
            "file birth time predates Unix epoch",
        )
    })?;
    Ok(DecodedIdentity {
        dev: metadata.dev(),
        ino: metadata.ino(),
        kind: kind_from_metadata(metadata)?,
        birth_sec: since_epoch.as_secs(),
        birth_nsec: since_epoch.subsec_nanos(),
    }
    .into_identity())
}

struct DecodedIdentity {
    dev: u64,
    ino: u64,
    kind: FileKind,
    birth_sec: u64,
    birth_nsec: u32,
}

impl DecodedIdentity {
    fn into_identity(self) -> files::FileIdentity {
        let mut bytes = Vec::with_capacity(29);
        bytes.extend_from_slice(&self.dev.to_le_bytes());
        bytes.extend_from_slice(&self.ino.to_le_bytes());
        bytes.extend_from_slice(&self.birth_sec.to_le_bytes());
        bytes.extend_from_slice(&self.birth_nsec.to_le_bytes());
        bytes.push(match self.kind {
            FileKind::Regular => 1,
            FileKind::Directory => 2,
            FileKind::Symlink => 3,
            FileKind::Special(kind) => special_kind_code(kind),
        });
        files::FileIdentity(bytes)
    }
}

fn kind_from_metadata(metadata: &fs::Metadata) -> Result<FileKind> {
    let ty = metadata.file_type();
    if ty.is_file() {
        Ok(FileKind::Regular)
    } else if ty.is_dir() {
        Ok(FileKind::Directory)
    } else if ty.is_symlink() {
        Ok(FileKind::Symlink)
    } else if ty.is_fifo() {
        Ok(FileKind::Special(SpecialFileKind::Fifo))
    } else if ty.is_socket() {
        Ok(FileKind::Special(SpecialFileKind::Socket))
    } else if ty.is_block_device() {
        Ok(FileKind::Special(SpecialFileKind::BlockDevice {
            rdev: metadata.rdev(),
        }))
    } else if ty.is_char_device() {
        Ok(FileKind::Special(SpecialFileKind::CharDevice {
            rdev: metadata.rdev(),
        }))
    } else {
        Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "unknown local file kind",
        ))
    }
}

fn special_kind_code(kind: SpecialFileKind) -> u8 {
    match kind {
        SpecialFileKind::Fifo => 4,
        SpecialFileKind::Socket => 5,
        SpecialFileKind::BlockDevice { .. } => 6,
        SpecialFileKind::CharDevice { .. } => 7,
    }
}

fn special_mode_and_rdev(kind: SpecialFileKind, mode: u32) -> (libc::mode_t, libc::dev_t) {
    let file_type = match kind {
        SpecialFileKind::Fifo => libc::S_IFIFO,
        SpecialFileKind::Socket => libc::S_IFSOCK,
        SpecialFileKind::BlockDevice { .. } => libc::S_IFBLK,
        SpecialFileKind::CharDevice { .. } => libc::S_IFCHR,
    };
    let rdev = match kind {
        SpecialFileKind::BlockDevice { rdev } | SpecialFileKind::CharDevice { rdev } => {
            rdev as libc::dev_t
        }
        SpecialFileKind::Fifo | SpecialFileKind::Socket => 0,
    };
    ((file_type | (mode & 0o7777)) as libc::mode_t, rdev)
}

#[allow(unsafe_code)]
fn mknod_at_storage_path(
    disk: &LocalFs,
    path: &StoragePath,
    kind: SpecialFileKind,
    mode: u32,
) -> io::Result<()> {
    let leaf = path.as_path().file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "mknod requires a non-root path",
        )
    })?;
    let parent = path.as_path().parent().unwrap_or_else(|| Path::new(""));
    let parent = open_storage_dir_no_follow(disk, parent)?;
    let leaf = CString::new(leaf.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path component contains NUL"))?;
    let (mode, rdev) = special_mode_and_rdev(kind, mode);
    // SAFETY: parent fd is live, leaf is a validated NUL-terminated single
    // component, and mknodat does not retain either pointer or fd.
    let result = unsafe { libc::mknodat(parent.as_raw_fd(), leaf.as_ptr(), mode, rdev) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[allow(unsafe_code)]
fn open_storage_dir_no_follow(disk: &LocalFs, path: &Path) -> io::Result<fs::File> {
    let mut dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(disk.root_path())?;
    if path.as_os_str().is_empty() {
        return Ok(dir);
    }
    for component in path.as_os_str().as_bytes().split(|byte| *byte == b'/') {
        if component.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid storage path component",
            ));
        }
        let component = CString::new(component).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "path component contains NUL")
        })?;
        // SAFETY: dir fd is live, component is a validated NUL-terminated
        // single component, and openat returns a new owned fd on success.
        let fd = unsafe {
            libc::openat(
                dir.as_raw_fd(),
                component.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fd was just returned by openat and ownership transfers to File.
        dir = unsafe { fs::File::from_raw_fd(fd) };
    }
    Ok(dir)
}

const RENAME_NOREPLACE_FLAG: u32 = 1;
const RENAME_EXCHANGE_FLAG: u32 = 2;

fn rename_mode_from_flags(flags: RenameFlags) -> Result<RenameMode> {
    match flags.0 {
        0 => Ok(RenameMode::Replace),
        RENAME_NOREPLACE_FLAG => Ok(RenameMode::NoReplace),
        RENAME_EXCHANGE_FLAG => Err(Error::coded(
            afs_error::NODE_VFS_UNIMPLEMENTED,
            "OwnerFs RENAME_EXCHANGE is not wired yet",
        )),
        _ => Err(Error::coded(
            afs_error::NODE_VFS_UNIMPLEMENTED,
            "OwnerFs rename flags are not wired yet",
        )),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriteSyncMode {
    None,
    DataOnly,
    Full,
}

impl WriteSyncMode {
    fn sync(self, file: &impl crate::node::storage::FileHandle) -> Result<()> {
        match self {
            Self::None => Ok(()),
            Self::DataOnly => file.sync_data().map_err(Error::from),
            Self::Full => file.sync_all().map_err(Error::from),
        }
    }
}

/// Peer OPEN and CREATE reopen flags. Apply `O_TRUNC` after the identity check.
fn peer_open_flags(flags: i32, forward_o_direct: bool) -> i32 {
    let flags = flags & !libc::O_TRUNC;
    if !forward_o_direct && flags & libc::O_ACCMODE == libc::O_RDONLY {
        flags & !libc::O_DIRECT
    } else {
        flags
    }
}

fn peer_create_flags(flags: i32, forward_o_direct: bool) -> (i32, i32) {
    // Decide O_DIRECT before the backend upgrades a read-only create to O_WRONLY.
    let reopen = peer_open_flags(flags & !libc::O_CREAT, forward_o_direct);
    let create = create_open_flags_for_backend(reopen) | libc::O_CREAT | (flags & libc::O_TRUNC);
    (create, reopen)
}

fn write_sync_mode_from_flags(flags: i32) -> WriteSyncMode {
    if flags & libc::O_SYNC == libc::O_SYNC {
        WriteSyncMode::Full
    } else if flags & libc::O_DSYNC != 0 {
        WriteSyncMode::DataOnly
    } else {
        WriteSyncMode::None
    }
}

fn is_fatal_sync_error(error: &Error) -> bool {
    error.code() == afs_error::IO_OTHER
        || matches!(
            error.kind(),
            afs_error::ErrorKind::Internal | afs_error::ErrorKind::DataLoss
        )
}

fn write_authorization_failure(error: Error) -> Error {
    if remote::write_status_requires_execution_evidence(&error) {
        use afs_error::ErrorKind;
        let code = match error.kind() {
            ErrorKind::DeadlineExceeded => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_TIMEOUT,
            ErrorKind::Unavailable => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_UNAVAILABLE,
            ErrorKind::Cancelled => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_INTERRUPTED,
            _ => afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO,
        };
        Error::coded(
            code,
            format!("OwnerFiles write rejected before file mutation: {error}"),
        )
    } else {
        error
    }
}

fn stale(message: &'static str) -> Error {
    Error::coded(afs_error::NODE_OWNER_STALE_HANDLE, message)
}

/// A same-name recreation keeps the root id; a request bound to the previous
/// incarnation must not run against the new workspace.
fn stale_incarnation() -> Error {
    stale("OwnerFs root was recreated under the same name")
}

/// Rejects a request that mixes records from different incarnations;
/// unversioned records are not evidence of a mismatch.
fn require_same_incarnation<'a>(records: impl IntoIterator<Item = &'a NodeRecord>) -> Result<()> {
    let mut epochs = records.into_iter().filter_map(|record| record.epoch);
    if let Some(first) = epochs.next()
        && epochs.any(|epoch| epoch != first)
    {
        return Err(stale_incarnation());
    }
    Ok(())
}

fn should_refresh_remote_root(error: &Error) -> bool {
    matches!(
        error.code(),
        afs_error::NODE_OWNER_INVALID_GRANT
            | afs_error::NODE_OWNER_STALE_ACCESS
            | afs_error::NODE_OWNER_GRANT_UNAVAILABLE
            | afs_error::CLIENT_CONNECTION_UNAVAILABLE
            | afs_error::NODE_TRANSFER_UNAVAILABLE
    )
}

/// Whether Home rejected the grant before applying the operation: peer write
/// handlers validate before touching the namespace, so these codes prove the
/// write did not happen. Unknown outcomes are never replayed by writes.
fn should_refresh_remote_write(error: &Error) -> bool {
    matches!(
        error.code(),
        afs_error::NODE_OWNER_INVALID_GRANT | afs_error::NODE_OWNER_GRANT_UNAVAILABLE
    )
}

fn poisoned() -> Error {
    Error::coded(afs_error::RUNTIME_INTERNAL, "OwnerFs state lock poisoned")
}

/// Whether per-create stage timing is logged.
///
/// Set `AFS_FUSE_TRACE=1` to emit the `create` stage breakdown; the same switch
/// gates the per-request trace in the FUSE frontend.
fn ownerfs_create_trace_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("AFS_FUSE_TRACE")
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    })
}

/// Attribute/entry TTL for an exclusively owned local root.
///
/// A private root is only ever mutated through this FUSE mount: the native Home
/// path and bind mounts are not used at the same time, and a root with a peer
/// writer is never classified private. The kernel therefore already invalidates
/// its own dcache/attr cache on every create, unlink and rename this mount
/// performs, and a longer TTL only saves the revalidation traffic of repeated
/// lookups. Measured on a 4 KiB read workload the per-read FUSE LOOKUP count
/// goes from 1.98 at 20k files (1 s TTL) to 0 (30 s TTL), which is the whole
/// 31% scale degradation.
///
/// `AFS_OWNERFS_CACHE_TTL_MS` overrides the value; setting it to 0 restores the
/// old "always revalidate" behaviour.
fn ownerfs_cache_ttl() -> Duration {
    static TTL: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TTL.get_or_init(|| {
        let millis = std::env::var("AFS_OWNERFS_CACHE_TTL_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(1_000);
        Duration::from_millis(millis)
    })
}

/// Escape hatch for A/B measurement and for callers that need the old
/// guarantee: `AFS_OWNERFS_CLOSE_SYNC=1` restores the per-close `fdatasync`
/// that an exclusively owned local root skips by default.
fn ownerfs_close_sync_forced() -> bool {
    static FORCED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FORCED.get_or_init(|| {
        std::env::var("AFS_OWNERFS_CLOSE_SYNC")
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    })
}

fn release_owner_locks(table: &LockTable, owner: &FileLockOwner, kind: ReleaseKind) -> Result<()> {
    match kind {
        ReleaseKind::PosixOwner => table.release_posix_owner(owner),
        ReleaseKind::FlockOwner => table.release_flock_owner(owner),
    }
    .map_err(owner_lock_error)
}

fn same_owner_lock_target(a: &OwnerLockTarget, b: &OwnerLockTarget) -> bool {
    match (a, b) {
        (OwnerLockTarget::Local { key: a, .. }, OwnerLockTarget::Local { key: b, .. }) => a == b,
        (
            OwnerLockTarget::Remote {
                grant: a, file: x, ..
            },
            OwnerLockTarget::Remote {
                grant: b, file: y, ..
            },
        ) => a == b && x.identity == y.identity,
        _ => false,
    }
}

// PF1 observes only tables owned by this OwnerFs. It is deliberately unavailable
// to production callers and cannot authorize native READY or physical drain.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrivatePf1Class {
    ObservedPresent,
    ObservedDrained,
    UnknownBindingMissing,
}

#[cfg(test)]
impl PrivatePf1Class {
    fn count(&mut self) {
        if *self != Self::UnknownBindingMissing {
            *self = Self::ObservedPresent;
        }
    }
    fn missing(&mut self) {
        *self = Self::UnknownBindingMissing;
    }
}

#[cfg(test)]
#[derive(Debug, Eq, PartialEq)]
struct PrivatePf1Receipt {
    schema: &'static str,
    status: &'static str,
    binding: root::PrivateRootBinding,
    command_id: String,
    observed_local_sequence: (u64, u64),
    owned_refs: BTreeMap<&'static str, PrivatePf1Class>,
    unknown_unobservable: [&'static str; 8],
    opened_fd_native_physical_namespace_drained: bool,
    production_success_ack_allowed: bool,
    native_ready_allowed: bool,
}

#[cfg(test)]
impl OwnerFs {
    fn private_pf1_observe(&self, fence: &root::PrivatePf1Fence) -> Result<PrivatePf1Receipt> {
        self.private_pf1_observe_between(fence, || Ok(()))
    }

    fn private_pf1_observe_between(
        &self,
        fence: &root::PrivatePf1Fence,
        between: impl FnOnce() -> Result<()>,
    ) -> Result<PrivatePf1Receipt> {
        let first = self.private_pf1_scan(fence)?;
        // Test-only scheduling point, outside all Owner/root locks. The test
        // inserts an actual admitted local OS handle into the real handle table.
        between()?;
        let second = self.private_pf1_scan(fence)?;
        if first != second {
            return Err(stale("PF1 observation changed during re-scan"));
        }
        Ok(second)
    }

    fn private_pf1_scan(&self, fence: &root::PrivatePf1Fence) -> Result<PrivatePf1Receipt> {
        let local = self.require_local()?;
        let binding = &fence.binding;
        let before_root = local.roots.private_pf1_root_counts(fence)?;
        let mut classes = BTreeMap::from([
            ("ordinary_root_use", PrivatePf1Class::ObservedDrained),
            ("local_file_handles", PrivatePf1Class::ObservedDrained),
            ("local_dir_handles", PrivatePf1Class::ObservedDrained),
            ("writable_append_handles", PrivatePf1Class::ObservedDrained),
            ("remote_handles_held", PrivatePf1Class::ObservedDrained),
            ("remote_root_cache", PrivatePf1Class::ObservedDrained),
            ("peer_home_handles", PrivatePf1Class::ObservedDrained),
            ("cached_peer_grants", PrivatePf1Class::ObservedDrained),
            ("managed_locks", PrivatePf1Class::UnknownBindingMissing),
            (
                "native_test_authority",
                PrivatePf1Class::UnknownBindingMissing,
            ),
        ]);
        if before_root.0 != 0 {
            classes.get_mut("ordinary_root_use").unwrap().count();
        }
        if before_root.1 != 0 {
            return Err(stale("PF1 peer cache repopulated after refusal"));
        }
        // Never nest OwnerState -> file slot: operations may already hold a slot.
        // Copy real refs and directory bindings, release state, then inspect slots.
        let (sequence, handles) = {
            let state = local.state.lock().map_err(|_| poisoned())?;
            for directory in state.dir_handles.values() {
                match &directory.handle {
                    OpenLocalDirectory::Local(handle) if handle.root_id == binding.root_id => {
                        if handle.private_binding.as_deref() == Some(binding) {
                            classes.get_mut("local_dir_handles").unwrap().count();
                            if handle.peer.is_some() {
                                classes.get_mut("peer_home_handles").unwrap().count();
                            }
                        } else if handle.private_binding.is_none() {
                            classes.get_mut("local_dir_handles").unwrap().missing();
                            if handle.peer.is_some() {
                                classes.get_mut("peer_home_handles").unwrap().missing();
                            }
                        }
                    }
                    OpenLocalDirectory::Remote(handle)
                        if handle.handle.root_id == binding.root_id =>
                    {
                        if root::PrivateRootBinding::from_grant(&handle.grant) == *binding
                            && handle.handle.owner_node_id == binding.home_node_id
                            && handle.handle.owner_session_id == binding.home_session_id
                        {
                            classes.get_mut("remote_handles_held").unwrap().count();
                        } else if root::PrivateRootBinding::from_grant(&handle.grant) == *binding {
                            classes.get_mut("remote_handles_held").unwrap().missing();
                        }
                    }
                    _ => {}
                }
            }
            (
                (state.next_handle, state.next_dir_handle),
                state.file_handles.values().cloned().collect::<Vec<_>>(),
            )
        };
        for slot in handles {
            let slot = slot.lock().map_err(|_| poisoned())?;
            // A slot copied before RELEASE may already be closed. No physical fd
            // claim follows: external/detached clones remain an explicit unknown.
            if slot.closed {
                continue;
            }
            match &slot.file {
                OpenFileHandle::Local(file) if file.handle.root_id == binding.root_id => {
                    if file.handle.private_binding.as_deref() == Some(binding) {
                        classes.get_mut("local_file_handles").unwrap().count();
                        if file.writable {
                            classes.get_mut("writable_append_handles").unwrap().count();
                        }
                        if file.handle.peer.is_some() {
                            classes.get_mut("peer_home_handles").unwrap().count();
                        }
                    } else if file.handle.private_binding.is_none() {
                        classes.get_mut("local_file_handles").unwrap().missing();
                        if file.writable {
                            classes
                                .get_mut("writable_append_handles")
                                .unwrap()
                                .missing();
                        }
                        if file.handle.peer.is_some() {
                            classes.get_mut("peer_home_handles").unwrap().missing();
                        }
                    }
                }
                OpenFileHandle::Remote(file)
                    if file.handle.root_id == binding.root_id
                        && root::PrivateRootBinding::from_grant(&file.grant) == *binding =>
                {
                    if file.handle.owner_node_id == binding.home_node_id
                        && file.handle.owner_session_id == binding.home_session_id
                    {
                        classes.get_mut("remote_handles_held").unwrap().count();
                    } else {
                        classes.get_mut("remote_handles_held").unwrap().missing();
                    }
                }
                _ => {}
            }
        }
        {
            let locks = local.locks.lock().map_err(|_| poisoned())?;
            // Local lock keys have epoch but no access generation/Home session.
            // Scopes/cleanup ids are also insufficient to attribute a zero.
            if locks
                .tables
                .keys()
                .any(|key| key.root_id == binding.root_id && key.epoch == binding.root_epoch)
                || !locks.active_scopes.is_empty()
                || !locks.pending_remote_cleanup.is_empty()
                || !locks.waiters.is_empty()
                || !locks.remote_targets.is_empty()
            {
                classes.get_mut("managed_locks").unwrap().missing();
            }
        }
        {
            let remote_roots = local.remote_roots.lock().map_err(|_| poisoned())?;
            for cached in remote_roots.values() {
                if root::PrivateRootBinding::from_grant(&cached.grant) == *binding {
                    classes.get_mut("remote_root_cache").unwrap().count();
                }
            }
        }
        classes.insert(
            "native_test_authority",
            self.private_pf1_native_authority(binding)?,
        );
        // Local lock admission drops RootUse before table operations complete.
        // Even an empty table scan cannot exclude an already-admitted lock route;
        // without exact generation/lifetime metadata managed_locks stays unknown.
        // All potentially blocking OS metadata above ran without Owner/root locks.
        if local.roots.private_pf1_root_counts(fence)? != before_root {
            return Err(stale("PF1 RootUse count changed during observation"));
        }
        let state = local.state.lock().map_err(|_| poisoned())?;
        if (state.next_handle, state.next_dir_handle) != sequence {
            return Err(stale("PF1 handle insertion raced observation"));
        }
        drop(state);
        Ok(PrivatePf1Receipt {
            schema: "n2c-pf1-ownerfs-lifetime-observation-v1",
            status: "PRIVATE_NON_AUTHORIZING",
            binding: binding.clone(),
            command_id: fence.command_id.clone(),
            observed_local_sequence: sequence,
            owned_refs: classes,
            unknown_unobservable: [
                "classic_posix_kernel_locks",
                "mmap_writeback_watch",
                "scm_rights",
                "external_process_fd_table",
                "runtime_process_pidfd_cgroup",
                "source_mount_refs_outside_private_authority",
                "final_namespace_clone",
                "remote_peer_physical_release_without_receipt",
            ],
            opened_fd_native_physical_namespace_drained: false,
            production_success_ack_allowed: false,
            native_ready_allowed: false,
        })
    }
}

#[cfg(test)]
mod tests {
    mod copy_file_range {
        include!("ownerfs/copy_tests.rs");
    }

    mod official_fuser {
        include!("ownerfs/official_fuser_tests.rs");
    }

    mod remote_handle_lifecycle {
        include!("ownerfs/remote_handle_lifecycle_tests.rs");
    }

    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::{env, process::Command};

    use crate::node::vfs::ownerfs::root::{
        PreparedRoot, RootGrant, RootLookupState, RootMeta, RootReservation,
    };

    struct NoopLockedLocalRootCatalog;

    impl catalog::LockedLocalRootCatalog for NoopLockedLocalRootCatalog {
        fn persist_prepared_root(&self, _: &catalog::LocalRootRecord) -> Result<()> {
            Ok(())
        }

        fn remove_prepared_root(&self, _: &catalog::LocalRootRecord) -> Result<()> {
            Ok(())
        }

        fn scan_roots(&self) -> Result<Vec<catalog::LocalRootRecord>> {
            Ok(Vec::new())
        }

        fn lookup_root(&self, _: &RootId) -> Result<Option<catalog::LocalRootRecord>> {
            Ok(None)
        }
    }

    struct LocalMeta {
        node_id: String,
        session_id: String,
        next_epoch: Mutex<u64>,
        recover_calls: Mutex<u64>,
        active: Mutex<HashMap<RootId, root::RootLocation>>,
        pending: Mutex<HashMap<RootId, RootReservation>>,
        rights: Vec<RootRight>,
        /// Durable prepare identity Meta would return per active root. Empty by
        /// default so mocks keep the pre-existing "no evidence, refuse" behaviour.
        prepare_ids: Mutex<HashMap<RootId, String>>,
    }

    impl RootMeta for LocalMeta {
        fn reserve_root(
            &self,
            id: &RootId,
            create_intent_id: &str,
            _pin_home: bool,
        ) -> Result<RootReservation> {
            let mut next = self.next_epoch.lock().unwrap();
            let epoch = *next;
            *next += 1;
            let reservation = RootReservation {
                id: id.clone(),
                epoch,
                home_node_id: self.node_id.clone(),
                session_id: self.session_id.clone(),
                create_intent_id: create_intent_id.to_owned(),
                prepare_token: format!("prepare-{epoch}"),
                requester_node_id: self.node_id.clone(),
                requester_session_id: self.session_id.clone(),
            };
            self.pending
                .lock()
                .unwrap()
                .insert(id.clone(), reservation.clone());
            Ok(reservation)
        }

        fn activate_root(
            &self,
            prepared: &PreparedRoot,
            _capacity_available_bytes: u64,
        ) -> Result<RootGrant> {
            let reservation = prepared.reservation();
            let pending = self.pending.lock().unwrap().remove(&reservation.id);
            if pending.as_ref() != Some(reservation) {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                    "test activation does not match pending reservation",
                ));
            }
            self.active.lock().unwrap().insert(
                reservation.id.clone(),
                root::RootLocation {
                    quota_limit_bytes: None,
                    id: reservation.id.clone(),
                    epoch: reservation.epoch,
                    home_node_id: self.node_id.clone(),
                    home_session_id: self.session_id.clone(),
                },
            );
            Ok(RootGrant {
                id: reservation.id.clone(),
                epoch: reservation.epoch,
                home_node_id: self.node_id.clone(),
                home_session_id: self.session_id.clone(),
                holder_node_id: self.node_id.clone(),
                session_id: self.session_id.clone(),
                access_generation: reservation.epoch,
                rights: self.rights.clone(),
                fencing_token: format!("fence-{}", reservation.epoch),
            })
        }

        fn abort_root(&self, reservation: &RootReservation) -> Result<()> {
            let mut pending = self.pending.lock().unwrap();
            if pending.get(&reservation.id) == Some(reservation) {
                pending.remove(&reservation.id);
            }
            Ok(())
        }

        fn deactivate_root(
            &self,
            root_id: &RootId,
            _: u64,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<()> {
            self.active.lock().unwrap().remove(root_id);
            Ok(())
        }

        fn lookup_root(&self, id: &RootId) -> Result<Option<root::RootLocation>> {
            Ok(self.active.lock().unwrap().get(id).cloned())
        }

        fn lookup_root_state(&self, id: &RootId) -> Result<RootLookupState> {
            Ok(RootLookupState {
                location: self.active.lock().unwrap().get(id).cloned(),
                reservation: self.pending.lock().unwrap().get(id).cloned(),
            })
        }

        fn list_owner_roots(&self, home_node_id: &str) -> Result<root::OwnerRootInventory> {
            Ok(root::OwnerRootInventory {
                active: self
                    .active
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|root| root.home_node_id == home_node_id)
                    .cloned()
                    .collect(),
                pending: self
                    .pending
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|reservation| reservation.home_node_id == home_node_id)
                    .cloned()
                    .collect(),
                tombstones: Vec::new(),
                prepare_ids: self.prepare_ids.lock().unwrap().clone(),
            })
        }

        fn acquire_root(&self, _: &RootId, _: RootRight) -> Result<RootGrant> {
            Err(Error::coded(
                afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                "test",
            ))
        }

        fn validate_root_access(
            &self,
            presented: &root::PresentedRootAccess,
            authenticated_peer_node_id: &str,
        ) -> Result<RootGrant> {
            let active = self.active.lock().unwrap();
            let location = active.get(&presented.id).ok_or_else(|| {
                Error::coded(afs_error::NODE_OWNER_GRANT_UNAVAILABLE, "test root")
            })?;
            if location.epoch != presented.epoch
                || location.home_node_id != presented.home_node_id
                || location.home_session_id != presented.home_session_id
            {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_INVALID_GRANT,
                    "test root grant mismatch",
                ));
            }
            Ok(RootGrant {
                id: presented.id.clone(),
                epoch: presented.epoch,
                home_node_id: presented.home_node_id.clone(),
                home_session_id: presented.home_session_id.clone(),
                holder_node_id: authenticated_peer_node_id.to_owned(),
                session_id: presented.session_id.clone(),
                access_generation: presented.access_generation,
                rights: self.rights.clone(),
                fencing_token: presented.fencing_token.clone(),
            })
        }

        fn recover_root(
            &self,
            record: &catalog::LocalRootRecord,
            new_session_id: &str,
        ) -> Result<RootGrant> {
            *self.recover_calls.lock().unwrap() += 1;
            self.active.lock().unwrap().insert(
                record.id.clone(),
                root::RootLocation {
                    quota_limit_bytes: None,
                    id: record.id.clone(),
                    epoch: record.epoch,
                    home_node_id: self.node_id.clone(),
                    home_session_id: new_session_id.to_owned(),
                },
            );
            Ok(RootGrant {
                id: record.id.clone(),
                epoch: record.epoch,
                home_node_id: self.node_id.clone(),
                home_session_id: new_session_id.to_owned(),
                holder_node_id: self.node_id.clone(),
                session_id: new_session_id.to_owned(),
                access_generation: record.epoch,
                rights: self.rights.clone(),
                fencing_token: format!("recover-fence-{}", record.epoch),
            })
        }
    }

    struct RestartingRemoteMeta {
        root_id: RootId,
        restarted: Arc<AtomicBool>,
        epoch: Arc<AtomicU64>,
        acquire_calls: AtomicUsize,
        root_removed: AtomicBool,
    }

    impl RestartingRemoteMeta {
        fn home_session(&self) -> String {
            if self.restarted.load(Ordering::SeqCst) {
                "home-new".to_owned()
            } else {
                "home-old".to_owned()
            }
        }

        /// Models Meta deleting and recreating a workspace under the same name:
        /// the root id is stable while the incarnation epoch advances.
        fn recreate(&self) {
            self.epoch.store(2, Ordering::SeqCst);
            self.restarted.store(true, Ordering::SeqCst);
        }
    }

    impl RootMeta for RestartingRemoteMeta {
        fn reserve_root(&self, _: &RootId, _: &str, _: bool) -> Result<RootReservation> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn activate_root(
            &self,
            _: &PreparedRoot,
            _capacity_available_bytes: u64,
        ) -> Result<RootGrant> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn abort_root(&self, _: &RootReservation) -> Result<()> {
            Ok(())
        }

        fn deactivate_root(&self, _: &RootId, _: u64, _: &str, _: &str, _: bool) -> Result<()> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn lookup_root(&self, id: &RootId) -> Result<Option<root::RootLocation>> {
            if id != &self.root_id || self.root_removed.load(Ordering::SeqCst) {
                return Ok(None);
            }
            Ok(Some(root::RootLocation {
                quota_limit_bytes: None,
                id: id.clone(),
                epoch: self.epoch.load(Ordering::SeqCst),
                home_node_id: "node-a".to_owned(),
                home_session_id: self.home_session(),
            }))
        }

        fn list_owner_roots(&self, _: &str) -> Result<root::OwnerRootInventory> {
            Ok(root::OwnerRootInventory::default())
        }

        fn acquire_root(&self, id: &RootId, right: RootRight) -> Result<RootGrant> {
            self.acquire_calls.fetch_add(1, Ordering::SeqCst);
            if self.root_removed.load(Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::NODE_VFS_NOT_FOUND,
                    "test root is deleted",
                ));
            }
            Ok(RootGrant {
                id: id.clone(),
                epoch: self.epoch.load(Ordering::SeqCst),
                home_node_id: "node-a".to_owned(),
                home_session_id: self.home_session(),
                holder_node_id: "node-b".to_owned(),
                session_id: "session-b".to_owned(),
                access_generation: 1,
                rights: vec![RootRight::Lookup, RootRight::Read, RootRight::Write, right],
                fencing_token: "fence-1".to_owned(),
            })
        }

        fn validate_root_access(
            &self,
            _: &root::PresentedRootAccess,
            _: &str,
        ) -> Result<RootGrant> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn recover_root(&self, _: &catalog::LocalRootRecord, _: &str) -> Result<RootGrant> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }
    }

    struct StaticRemoteFactory {
        files: Arc<dyn remote::RemoteFiles>,
    }

    impl RemoteFilesFactory for StaticRemoteFactory {
        fn connect(&self, _: &RootGrant) -> Result<Arc<dyn remote::RemoteFiles>> {
            Ok(self.files.clone())
        }

        fn supports_killpriv_v2(&self) -> bool {
            true
        }
    }

    struct RestartingRemoteFiles {
        root_id: RootId,
        restarted: Arc<AtomicBool>,
        epoch: Arc<AtomicU64>,
        lookup_calls: AtomicUsize,
        statfs_calls: AtomicUsize,
        fail_statfs_permission: AtomicBool,
        open_calls: AtomicUsize,
        last_open_killpriv: AtomicBool,
        opendir_calls: AtomicUsize,
        readdir_calls: AtomicUsize,
        readdir_returns_child: AtomicBool,
        releasedir_calls: AtomicUsize,
        releasedir_handles: Mutex<Vec<Vec<u8>>>,
        fail_readdir_once: AtomicBool,
        fail_releasedir_once: AtomicBool,
        rmdir_root_calls: AtomicUsize,
        rmdir_root_expected: Mutex<Option<files::FileIdentity>>,
        rmdir_root_error: Mutex<Option<afs_error::ErrorCode>>,
        /// 在 Home 生成回复之后、入口处理回复之前执行，用于构造交错。
        rmdir_root_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        write_attempts: AtomicUsize,
        write_executions: AtomicUsize,
        fail_write_connection_once: AtomicBool,
        fail_write_unavailable_once: AtomicBool,
        write_gate: Mutex<Option<WriteGate>>,
    }

    /// Holds an accepted write between its Home-side effect and the reply, so a
    /// test can interleave a refresh that replaces the incarnation.
    struct WriteGate {
        started: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl RestartingRemoteFiles {
        fn entry(&self, kind: FileKind) -> files::OwnerEntry {
            files::OwnerEntry {
                root_id: self.root_id.clone(),
                identity: files::FileIdentity(vec![match kind {
                    FileKind::Regular => 1,
                    FileKind::Directory => 2,
                    FileKind::Symlink => 3,
                    FileKind::Special(kind) => special_kind_code(kind),
                }]),
                attributes: test_attrs(kind),
            }
        }

        fn reject_old_child_access(&self, grant: &RootGrant, path: &OsStr) -> Result<()> {
            if grant.epoch != self.epoch.load(Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_INVALID_GRANT,
                    "stale root epoch",
                ));
            }
            if grant.home_session_id == "home-old" && !path.as_bytes().is_empty() {
                self.restarted.store(true, Ordering::SeqCst);
                return Err(Error::coded(
                    afs_error::NODE_OWNER_INVALID_GRANT,
                    "old home session",
                ));
            }
            Ok(())
        }

        /// Models Home rejecting a write before it changes anything; only an
        /// accepted attempt counts as an execution.
        fn accept_write(&self, grant: &RootGrant) -> Result<()> {
            self.write_attempts.fetch_add(1, Ordering::SeqCst);
            if self
                .fail_write_unavailable_once
                .swap(false, Ordering::SeqCst)
            {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                    "injected remote root grant unavailability",
                ));
            }
            if self
                .fail_write_connection_once
                .swap(false, Ordering::SeqCst)
            {
                return Err(Error::coded(
                    afs_error::CLIENT_CONNECTION_UNAVAILABLE,
                    "injected remote write connection loss",
                ));
            }
            peer_write_grant_check(grant, &self.restarted, &self.epoch)?;
            self.write_executions.fetch_add(1, Ordering::SeqCst);
            let gate = self
                .write_gate
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            if let Some(gate) = gate {
                let _ = gate.started.send(());
                let _ = gate.release.recv();
            }
            Ok(())
        }
    }

    /// Shared Home-side admission: rejects a write whose grant belongs to the
    /// previous Home session or a recreated incarnation, before side effects.
    fn peer_write_grant_check(
        grant: &RootGrant,
        restarted: &AtomicBool,
        epoch: &AtomicU64,
    ) -> Result<()> {
        if grant.epoch != epoch.load(Ordering::SeqCst) {
            return Err(Error::coded(
                afs_error::NODE_OWNER_INVALID_GRANT,
                "stale root epoch",
            ));
        }
        if grant.home_session_id == "home-old" {
            restarted.store(true, Ordering::SeqCst);
            return Err(Error::coded(
                afs_error::NODE_OWNER_INVALID_GRANT,
                "old home session",
            ));
        }
        Ok(())
    }

    struct SlowRemoteFiles {
        root_id: RootId,
        active_writes: AtomicUsize,
        max_active_writes: AtomicUsize,
        started_writes: AtomicUsize,
        flush_calls: AtomicUsize,
        fsync_calls: AtomicUsize,
        setattr_calls: AtomicUsize,
        release_calls: AtomicUsize,
        lock_session_release_calls: AtomicUsize,
        lose_write_reply_once: AtomicBool,
        reject_checksum_once: AtomicBool,
        fail_flush_once: AtomicBool,
        fail_fsync_once: AtomicBool,
        fail_lock_session_release: AtomicBool,
        last_write_killpriv: AtomicBool,
        write_delay: Duration,
    }

    impl SlowRemoteFiles {
        fn new(root_id: RootId, write_delay: Duration) -> Self {
            Self {
                root_id,
                active_writes: AtomicUsize::new(0),
                max_active_writes: AtomicUsize::new(0),
                started_writes: AtomicUsize::new(0),
                flush_calls: AtomicUsize::new(0),
                fsync_calls: AtomicUsize::new(0),
                setattr_calls: AtomicUsize::new(0),
                release_calls: AtomicUsize::new(0),
                lock_session_release_calls: AtomicUsize::new(0),
                lose_write_reply_once: AtomicBool::new(false),
                reject_checksum_once: AtomicBool::new(false),
                fail_flush_once: AtomicBool::new(false),
                fail_fsync_once: AtomicBool::new(false),
                fail_lock_session_release: AtomicBool::new(false),
                last_write_killpriv: AtomicBool::new(false),
                write_delay,
            }
        }

        fn unsupported<T>(&self) -> Result<T> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn observe_active_write(&self) {
            let current = self.active_writes.fetch_add(1, Ordering::SeqCst) + 1;
            self.started_writes.fetch_add(1, Ordering::SeqCst);
            let _ =
                self.max_active_writes
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |seen| {
                        (current > seen).then_some(current)
                    });
        }
    }

    impl remote::RemoteFiles for SlowRemoteFiles {
        fn release_lock_session(&self, _: &RootGrant, _: &str) -> Result<()> {
            self.lock_session_release_calls
                .fetch_add(1, Ordering::SeqCst);
            if self.fail_lock_session_release.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::IO_UNAVAILABLE,
                    "injected lock cleanup failure",
                ));
            }
            Ok(())
        }

        fn lookup(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<files::OwnerEntry> {
            self.unsupported()
        }

        fn getattr(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: Option<&files::RemoteFile>,
        ) -> Result<files::OwnerEntry> {
            self.unsupported()
        }

        fn statfs(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<FilesystemCapacity> {
            self.unsupported()
        }

        fn setattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            expected: Option<&files::FileIdentity>,
            file: Option<&files::RemoteFile>,
            change: &AttributeChange,
        ) -> Result<files::OwnerEntry> {
            self.setattr_calls.fetch_add(1, Ordering::SeqCst);
            let identity = file
                .map(|file| file.identity.clone())
                .or_else(|| expected.cloned())
                .unwrap_or_else(|| files::FileIdentity(vec![0]));
            let mut attributes = test_attrs(FileKind::Regular);
            if let Some(size) = change.size {
                attributes.size = size;
            }
            Ok(files::OwnerEntry {
                root_id: self.root_id.clone(),
                identity,
                attributes,
            })
        }

        fn getxattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &OsStr,
        ) -> Result<Vec<u8>> {
            self.unsupported()
        }

        fn listxattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
        ) -> Result<Vec<u8>> {
            self.unsupported()
        }

        fn setxattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &OsStr,
            _: &[u8],
            _: i32,
        ) -> Result<()> {
            self.unsupported()
        }

        fn removexattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &OsStr,
        ) -> Result<()> {
            self.unsupported()
        }

        fn create(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: i32,
            _: u32,
            _: &files::FileIdentity,
        ) -> Result<remote::RemoteCreatedFile> {
            self.unsupported()
        }

        fn mkdir(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: u32,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.unsupported()
        }

        fn mknod(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: SpecialFileKind,
            _: u32,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.unsupported()
        }

        fn unlink(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: &files::FileIdentity,
        ) -> Result<()> {
            self.unsupported()
        }

        fn rmdir(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: &files::FileIdentity,
        ) -> Result<()> {
            self.unsupported()
        }

        fn rmdir_root(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &files::FileIdentity,
        ) -> Result<()> {
            self.unsupported()
        }

        fn rename(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: Option<&files::FileIdentity>,
            _: &files::FileIdentity,
            _: &files::FileIdentity,
            _: RenameFlags,
        ) -> Result<()> {
            self.unsupported()
        }

        fn open(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: i32,
            _: Option<&files::FileIdentity>,
        ) -> Result<(files::RemoteFile, FileAttributes)> {
            self.unsupported()
        }

        fn readlink(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<Vec<u8>> {
            self.unsupported()
        }

        fn symlink(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &OsStr,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.unsupported()
        }

        fn link(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.unsupported()
        }

        fn read(
            &self,
            _: &RootGrant,
            _: &files::RemoteFile,
            _: u64,
            out: &mut [u8],
        ) -> Result<usize> {
            out.fill(0);
            Ok(out.len())
        }

        fn write(
            &self,
            grant: &RootGrant,
            file: &files::RemoteFile,
            offset: u64,
            data: &[u8],
        ) -> Result<usize> {
            self.write_with_options(grant, file, offset, data, WriteOptions::default())
        }

        fn write_with_options(
            &self,
            _: &RootGrant,
            _: &files::RemoteFile,
            _: u64,
            data: &[u8],
            options: WriteOptions,
        ) -> Result<usize> {
            self.last_write_killpriv
                .store(options.kill_suidgid, Ordering::SeqCst);
            self.observe_active_write();
            std::thread::sleep(self.write_delay);
            self.active_writes.fetch_sub(1, Ordering::SeqCst);
            if self.reject_checksum_once.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM,
                    "fixture: Home rejected checksum before writing",
                ));
            }
            if self.lose_write_reply_once.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_WRITE_UNKNOWN,
                    "fixture: Home applied the write but the caller lost the reply",
                ));
            }
            Ok(data.len())
        }

        fn flush(&self, _: &RootGrant, _: &files::RemoteFile) -> Result<()> {
            self.flush_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_flush_once.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::IO_OTHER,
                    "injected hard flush failure",
                ));
            }
            Ok(())
        }

        fn fsync(&self, _: &RootGrant, _: &files::RemoteFile, _: bool) -> Result<()> {
            self.fsync_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_fsync_once.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::IO_OTHER,
                    "injected hard fsync failure",
                ));
            }
            Ok(())
        }

        fn release(&self, _: &RootGrant, _: files::RemoteFile) -> Result<()> {
            self.release_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn opendir(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<files::RemoteDirectory> {
            self.unsupported()
        }

        fn readdir(
            &self,
            _: &RootGrant,
            _: &files::RemoteDirectory,
            _: u64,
            _: usize,
        ) -> Result<Vec<remote::RemoteDirectoryEntry>> {
            self.unsupported()
        }

        fn fsyncdir(&self, _: &RootGrant, _: &files::RemoteDirectory, _: bool) -> Result<()> {
            self.unsupported()
        }

        fn releasedir(&self, _: &RootGrant, _: files::RemoteDirectory) -> Result<()> {
            Ok(())
        }
    }

    impl remote::RemoteFiles for RestartingRemoteFiles {
        fn lookup(
            &self,
            grant: &RootGrant,
            path: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<files::OwnerEntry> {
            self.lookup_calls.fetch_add(1, Ordering::SeqCst);
            self.reject_old_child_access(grant, path)?;
            Ok(if path.as_bytes().is_empty() {
                self.entry(FileKind::Directory)
            } else {
                self.entry(FileKind::Regular)
            })
        }

        fn getattr(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: Option<&files::RemoteFile>,
        ) -> Result<files::OwnerEntry> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn statfs(
            &self,
            grant: &RootGrant,
            path: &OsStr,
            expected: Option<&files::FileIdentity>,
        ) -> Result<FilesystemCapacity> {
            self.statfs_calls.fetch_add(1, Ordering::SeqCst);
            if grant.home_session_id == "home-old" {
                self.restarted.store(true, Ordering::SeqCst);
                return Err(Error::coded(
                    afs_error::NODE_OWNER_INVALID_GRANT,
                    "old home session",
                ));
            }
            if self.fail_statfs_permission.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::IO_PERMISSION_DENIED,
                    "injected remote statfs permission denial",
                ));
            }
            self.reject_old_child_access(grant, path)?;
            if !path.as_bytes().is_empty()
                && expected
                    .is_some_and(|expected| expected != &self.entry(FileKind::Regular).identity)
            {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_STALE_HANDLE,
                    "statfs identity mismatch",
                ));
            }
            Ok(FilesystemCapacity {
                blocks: 98_765,
                bfree: 90_000,
                bavail: 89_000,
                files: 4_321,
                ffree: 4_000,
                bsize: 8_192,
                namelen: 255,
                frsize: 4_096,
            })
        }

        fn setattr(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: Option<&files::RemoteFile>,
            _: &AttributeChange,
        ) -> Result<files::OwnerEntry> {
            self.accept_write(grant)?;
            Ok(self.entry(FileKind::Regular))
        }

        fn getxattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &OsStr,
        ) -> Result<Vec<u8>> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn listxattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
        ) -> Result<Vec<u8>> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn setxattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &OsStr,
            _: &[u8],
            _: i32,
        ) -> Result<()> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn removexattr(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &OsStr,
        ) -> Result<()> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn create(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: i32,
            _: u32,
            _: &files::FileIdentity,
        ) -> Result<remote::RemoteCreatedFile> {
            self.accept_write(grant)?;
            let entry = self.entry(FileKind::Regular);
            Ok(remote::RemoteCreatedFile {
                file: files::RemoteFile {
                    root_id: entry.root_id.clone(),
                    owner_node_id: grant.home_node_id.clone(),
                    owner_session_id: grant.home_session_id.clone(),
                    identity: entry.identity.clone(),
                    handle: vec![9],
                },
                entry,
            })
        }

        fn mkdir(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: u32,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.accept_write(grant)?;
            Ok(self.entry(FileKind::Directory))
        }

        fn mknod(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: SpecialFileKind,
            _: u32,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.accept_write(grant)?;
            Ok(self.entry(FileKind::Regular))
        }

        fn unlink(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: &files::FileIdentity,
        ) -> Result<()> {
            self.accept_write(grant)
        }

        fn rmdir(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: &files::FileIdentity,
        ) -> Result<()> {
            self.accept_write(grant)
        }

        fn rmdir_root(
            &self,
            _: &RequestContext,
            _: &RootGrant,
            expected_root: &files::FileIdentity,
        ) -> Result<()> {
            self.rmdir_root_calls.fetch_add(1, Ordering::SeqCst);
            *self.rmdir_root_expected.lock().unwrap() = Some(expected_root.clone());
            let reply = match *self.rmdir_root_error.lock().unwrap() {
                Some(code) => Err(Error::coded(code, "injected Home rmdir_root failure")),
                None => Ok(()),
            };
            if let Some(hook) = self.rmdir_root_hook.lock().unwrap().take() {
                hook();
            }
            reply
        }

        fn rename(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
            _: Option<&files::FileIdentity>,
            _: &files::FileIdentity,
            _: &files::FileIdentity,
            _: RenameFlags,
        ) -> Result<()> {
            self.accept_write(grant)
        }

        fn open(
            &self,
            grant: &RootGrant,
            path: &OsStr,
            flags: i32,
            expected_identity: Option<&files::FileIdentity>,
        ) -> Result<(files::RemoteFile, FileAttributes)> {
            self.open_with_options(
                grant,
                path,
                flags,
                expected_identity,
                OpenOptions::default(),
            )
        }

        fn open_with_options(
            &self,
            grant: &RootGrant,
            path: &OsStr,
            _: i32,
            expected_identity: Option<&files::FileIdentity>,
            options: OpenOptions,
        ) -> Result<(files::RemoteFile, FileAttributes)> {
            self.last_open_killpriv
                .store(options.kill_suidgid, Ordering::SeqCst);
            self.open_calls.fetch_add(1, Ordering::SeqCst);
            self.reject_old_child_access(grant, path)?;
            let identity = expected_identity
                .cloned()
                .unwrap_or_else(|| self.entry(FileKind::Regular).identity);
            Ok((
                files::RemoteFile {
                    root_id: self.root_id.clone(),
                    owner_node_id: grant.home_node_id.clone(),
                    owner_session_id: grant.home_session_id.clone(),
                    identity,
                    handle: vec![9],
                },
                test_attrs(FileKind::Regular),
            ))
        }

        fn readlink(
            &self,
            _: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<Vec<u8>> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn symlink(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: &OsStr,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.accept_write(grant)?;
            Ok(self.entry(FileKind::Symlink))
        }

        fn link(
            &self,
            _: &RequestContext,
            grant: &RootGrant,
            _: &OsStr,
            _: &OsStr,
            _: &files::FileIdentity,
            _: &files::FileIdentity,
        ) -> Result<files::OwnerEntry> {
            self.accept_write(grant)?;
            Ok(self.entry(FileKind::Regular))
        }

        fn read(
            &self,
            _: &RootGrant,
            _: &files::RemoteFile,
            _: u64,
            _: &mut [u8],
        ) -> Result<usize> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn write(&self, _: &RootGrant, _: &files::RemoteFile, _: u64, _: &[u8]) -> Result<usize> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn flush(&self, _: &RootGrant, _: &files::RemoteFile) -> Result<()> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn fsync(&self, _: &RootGrant, _: &files::RemoteFile, _: bool) -> Result<()> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn release(&self, _: &RootGrant, _: files::RemoteFile) -> Result<()> {
            Ok(())
        }

        fn opendir(
            &self,
            grant: &RootGrant,
            _: &OsStr,
            _: Option<&files::FileIdentity>,
        ) -> Result<files::RemoteDirectory> {
            self.opendir_calls.fetch_add(1, Ordering::SeqCst);
            Ok(files::RemoteDirectory {
                root_id: self.root_id.clone(),
                owner_node_id: grant.home_node_id.clone(),
                owner_session_id: grant.home_session_id.clone(),
                identity: self.entry(FileKind::Directory).identity,
                handle: vec![self.opendir_calls.load(Ordering::SeqCst) as u8],
            })
        }

        fn readdir(
            &self,
            _: &RootGrant,
            _: &files::RemoteDirectory,
            _: u64,
            _: usize,
        ) -> Result<Vec<remote::RemoteDirectoryEntry>> {
            self.readdir_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_readdir_once.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::NODE_OWNER_INVALID_GRANT,
                    "injected remote readdir grant loss",
                ));
            }
            if !self.readdir_returns_child.load(Ordering::SeqCst) {
                return Ok(Vec::new());
            }
            Ok(vec![remote::RemoteDirectoryEntry {
                name: OsString::from("child"),
                entry: self.entry(FileKind::Regular),
                next_cookie: 1,
            }])
        }

        fn fsyncdir(&self, _: &RootGrant, _: &files::RemoteDirectory, _: bool) -> Result<()> {
            Err(Error::coded(afs_error::NODE_VFS_UNIMPLEMENTED, "test"))
        }

        fn releasedir(&self, _: &RootGrant, directory: files::RemoteDirectory) -> Result<()> {
            self.releasedir_calls.fetch_add(1, Ordering::SeqCst);
            self.releasedir_handles
                .lock()
                .map_err(|_| poisoned())?
                .push(directory.handle);
            if self.fail_releasedir_once.swap(false, Ordering::SeqCst) {
                return Err(Error::coded(
                    afs_error::IO_OTHER,
                    "injected remote releasedir failure",
                ));
            }
            Ok(())
        }
    }

    fn test_attrs(kind: FileKind) -> FileAttributes {
        FileAttributes {
            kind,
            size: 0,
            blocks: 0,
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            nlink: 1,
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
        }
    }

    fn remote_fixture() -> (
        tempfile::TempDir,
        OwnerFs,
        RequestContext,
        Arc<RestartingRemoteMeta>,
        Arc<RestartingRemoteFiles>,
        RootId,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let restarted = Arc::new(AtomicBool::new(false));
        let epoch = Arc::new(AtomicU64::new(1));
        let meta = Arc::new(RestartingRemoteMeta {
            root_id: root_id.clone(),
            restarted: restarted.clone(),
            epoch: epoch.clone(),
            acquire_calls: AtomicUsize::new(0),
            root_removed: AtomicBool::new(false),
        });
        let remote = Arc::new(RestartingRemoteFiles {
            root_id: root_id.clone(),
            restarted,
            epoch,
            lookup_calls: AtomicUsize::new(0),
            statfs_calls: AtomicUsize::new(0),
            fail_statfs_permission: AtomicBool::new(false),
            open_calls: AtomicUsize::new(0),
            last_open_killpriv: AtomicBool::new(false),
            opendir_calls: AtomicUsize::new(0),
            readdir_calls: AtomicUsize::new(0),
            readdir_returns_child: AtomicBool::new(false),
            releasedir_calls: AtomicUsize::new(0),
            releasedir_handles: Mutex::new(Vec::new()),
            fail_readdir_once: AtomicBool::new(false),
            fail_releasedir_once: AtomicBool::new(false),
            rmdir_root_calls: AtomicUsize::new(0),
            rmdir_root_expected: Mutex::new(None),
            rmdir_root_error: Mutex::new(None),
            rmdir_root_hook: Mutex::new(None),
            write_attempts: AtomicUsize::new(0),
            write_executions: AtomicUsize::new(0),
            fail_write_connection_once: AtomicBool::new(false),
            fail_write_unavailable_once: AtomicBool::new(false),
            write_gate: Mutex::new(None),
        });
        let roots = Arc::new(RootManager::new(
            "node-b".into(),
            "session-b".into(),
            meta.clone(),
            disk.clone(),
        ));
        let factory = Arc::new(StaticRemoteFactory {
            files: remote.clone(),
        });
        let fs = OwnerFs::new_local_with_remote(roots, disk, factory, false);
        let ctx = test_context_for_path(temp.path());
        (temp, fs, ctx, meta, remote, root_id)
    }

    fn test_context_for_path(path: &std::path::Path) -> RequestContext {
        let metadata = fs::metadata(path).unwrap();
        RequestContext {
            uid: metadata.uid(),
            gid: metadata.gid(),
            pid: 42,
            umask: 0,
            supplementary_gids: Vec::new(),
        }
    }

    fn context_for_attrs(base: RequestContext, attributes: &FileAttributes) -> RequestContext {
        RequestContext {
            uid: attributes.uid,
            gid: attributes.gid,
            ..base
        }
    }

    fn non_owner_context(owner: RequestContext) -> RequestContext {
        let uid = if owner.uid == 0 {
            1000
        } else {
            owner.uid.saturating_add(1)
        };
        let gid = if owner.gid == 0 {
            1000
        } else {
            owner.gid.saturating_add(1)
        };
        RequestContext { uid, gid, ..owner }
    }

    fn all_local_rights() -> Vec<RootRight> {
        vec![RootRight::Lookup, RootRight::Read, RootRight::Write]
    }

    fn fixture_with_rights(rights: Vec<RootRight>) -> (tempfile::TempDir, OwnerFs, RequestContext) {
        local_fixture(rights, false)
    }

    fn local_fixture(
        rights: Vec<RootRight>,
        directory_cache: bool,
    ) -> (tempfile::TempDir, OwnerFs, RequestContext) {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(LocalMeta {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            next_epoch: Mutex::new(1),
            recover_calls: Mutex::new(0),
            active: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            rights,
            prepare_ids: Mutex::new(HashMap::new()),
        });
        let mut roots = RootManager::new("node-a".into(), "session-a".into(), meta, disk.clone());
        roots.directory_cache = directory_cache;
        let ctx = test_context_for_path(temp.path());
        (temp, OwnerFs::new_local(Arc::new(roots), disk), ctx)
    }

    fn fixture() -> (tempfile::TempDir, OwnerFs, RequestContext) {
        fixture_with_rights(all_local_rights())
    }

    fn fixture_without_catalog_io() -> (tempfile::TempDir, OwnerFs, RequestContext) {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(LocalMeta {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            next_epoch: Mutex::new(1),
            recover_calls: Mutex::new(0),
            active: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            rights: all_local_rights(),
            prepare_ids: Mutex::new(HashMap::new()),
        });
        let roots = Arc::new(
            RootManager::open_with_catalog(
                "node-a".into(),
                "session-a".into(),
                meta,
                disk.clone(),
                Box::new(NoopLockedLocalRootCatalog),
            )
            .unwrap(),
        );
        let ctx = test_context_for_path(temp.path());
        (temp, OwnerFs::new_local(roots, disk), ctx)
    }

    fn test_owner_lock(scope: &str, kernel_owner: u64, lock_type: FileLockType) -> LockRequest {
        LockRequest {
            kind: FileLockKind::Posix,
            owner: FileLockOwner {
                ingress_session_id: scope.into(),
                kernel_owner,
            },
            pid: kernel_owner as u32,
            range: super::super::types::FileLockRange { start: 0, end: 99 },
            lock_type,
        }
    }

    #[test]
    fn owner_closed_scope_capacity_preserves_live_locks_and_cleanup() {
        let mut registry = OwnerLockRegistry::default();
        registry.admit_scope("live").unwrap();
        let table = registry
            .table(OwnerLockKey {
                root_id: RootId("root".into()),
                epoch: 1,
                identity: vec![1],
            })
            .unwrap();
        let held = test_owner_lock("live", 1, FileLockType::Write);
        table.setlk_nonblocking(held.clone()).unwrap();
        registry.close_scope_with_limit("closed-a", 1).unwrap();
        registry.close_scope_with_limit("closed-b", 1).unwrap();
        assert!(registry.admission_exhausted);
        assert!(registry.admit_scope("new").is_err());
        assert!(registry.admit_scope("closed-b").is_err());
        registry.admit_scope("live").unwrap();
        assert!(
            table
                .getlk(&test_owner_lock("other", 2, FileLockType::Write))
                .unwrap()
                .is_some()
        );
        release_owner_locks(&table, &held.owner, ReleaseKind::PosixOwner).unwrap();
        assert!(
            table
                .getlk(&test_owner_lock("other", 2, FileLockType::Write))
                .unwrap()
                .is_none()
        );
        registry.close_scope_with_limit("live", 1).unwrap();
        table.release_session("live").unwrap();
        assert!(registry.admit_scope("live").is_err());
    }

    #[test]
    fn owner_remote_session_cleanup_retries_only_unacknowledged_targets() {
        let (_temp, fs, _ctx) = fixture();
        let local = fs.require_local().unwrap();
        let failed = Arc::new(SlowRemoteFiles::new(
            RootId("remote-a".into()),
            Duration::ZERO,
        ));
        failed
            .fail_lock_session_release
            .store(true, Ordering::SeqCst);
        let success = Arc::new(SlowRemoteFiles::new(
            RootId("remote-b".into()),
            Duration::ZERO,
        ));
        let targets = [(failed.clone(), "remote-a"), (success.clone(), "remote-b")]
            .into_iter()
            .map(|(files, id)| {
                let grant = test_grant(RootId(id.into()));
                let file = remote_file(
                    &presented(&grant),
                    files::FileIdentity(vec![1]),
                    FileHandle(17),
                );
                OwnerLockTarget::Remote {
                    grant: Arc::new(grant),
                    files,
                    file,
                }
            })
            .collect();
        local
            .locks
            .lock()
            .unwrap()
            .remote_targets
            .insert("mount".into(), targets);
        assert!(local.release_file_lock_session("mount").is_err());
        {
            let locks = local.locks.lock().unwrap();
            assert!(locks.pending_remote_cleanup.contains("mount"));
            assert_eq!(locks.remote_targets["mount"].len(), 1);
        }
        assert_eq!(failed.lock_session_release_calls.load(Ordering::SeqCst), 1);
        assert_eq!(success.lock_session_release_calls.load(Ordering::SeqCst), 1);
        fs.reap_expired_peer_sessions().unwrap();
        let locks = local.locks.lock().unwrap();
        assert!(!locks.pending_remote_cleanup.contains("mount"));
        assert!(!locks.remote_targets.contains_key("mount"));
        assert_eq!(failed.lock_session_release_calls.load(Ordering::SeqCst), 2);
        assert_eq!(success.lock_session_release_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn owner_cancelled_waits_do_not_leak_routed_slots() {
        let (_temp, fs, ctx) = fixture();
        let fs = Arc::new(fs);
        let dir = fs
            .mkdir(
                &ctx,
                backend_inode(1),
                OsStr::new("lock-repeat-cancel"),
                0o755,
            )
            .unwrap();
        let file = fs
            .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        fs.setlk(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("holder", 1, FileLockType::Write),
            None,
        )
        .unwrap();
        for request_id in 1..=32 {
            let id = LockWaiterId {
                ingress_session_id: "waiter".into(),
                request_id,
            };
            let fs2 = fs.clone();
            let ctx2 = ctx.clone();
            let id2 = id.clone();
            let (tx, rx) = std::sync::mpsc::channel();
            let waiting = std::thread::spawn(move || {
                tx.send(fs2.setlk(
                    &ctx2,
                    file.entry.inode,
                    file.handle,
                    test_owner_lock("waiter", 2, FileLockType::Write),
                    Some(id2),
                ))
                .unwrap();
            });
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while !fs
                .require_local()
                .unwrap()
                .locks
                .lock()
                .unwrap()
                .waiters
                .contains_key(&id)
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "waiter was not routed"
                );
                std::thread::yield_now();
            }
            fs.cancel_lock_wait(id).unwrap();
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(2))
                    .unwrap()
                    .unwrap_err()
                    .code(),
                Error::from(io::Error::from_raw_os_error(libc::EINTR)).code()
            );
            waiting.join().unwrap();
            assert!(
                fs.require_local()
                    .unwrap()
                    .locks
                    .lock()
                    .unwrap()
                    .waiters
                    .is_empty()
            );
        }
        fs.release_lock_session("waiter").unwrap();
        fs.release_lock_session("holder").unwrap();
        fs.release(&ctx, file.handle).unwrap();
    }

    #[test]
    fn owner_peer_waiter_scope_binds_root_epoch_and_process() {
        let a = presented(&test_grant(RootId("root-a".into())));
        let mut b = a.clone();
        b.id = RootId("root-b".into());
        let mut later = a.clone();
        later.epoch += 1;
        let mut process = a.clone();
        process.session_id = "session-b-next".into();
        let scope = owner_peer_lock_scope("node-b", &a, "mount");
        assert_ne!(scope, owner_peer_lock_scope("node-b", &b, "mount"));
        assert_ne!(scope, owner_peer_lock_scope("node-b", &later, "mount"));
        assert_ne!(scope, owner_peer_lock_scope("node-b", &process, "mount"));
        assert_ne!(scope, owner_peer_lock_scope("node-c", &a, "mount"));
        let mut registry = OwnerLockRegistry::default();
        registry
            .cancel(LockWaiterId {
                ingress_session_id: owner_peer_lock_scope("node-b", &b, "mount"),
                request_id: 1,
            })
            .unwrap();
        assert!(!registry.cancelled.contains(&LockWaiterId {
            ingress_session_id: scope,
            request_id: 1
        }));
    }

    #[test]
    fn owner_locks_share_inode_identity_across_handles_and_unlink() {
        let (_temp, fs, ctx) = fixture();
        let dir = fs
            .mkdir(&ctx, backend_inode(1), OsStr::new("lock-identity"), 0o755)
            .unwrap();
        let file = fs
            .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        let other = fs.open(&ctx, file.entry.inode, libc::O_RDWR).unwrap();
        fs.setlk(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("mount-a", 1, FileLockType::Write),
            None,
        )
        .unwrap();
        assert_eq!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                other,
                test_owner_lock("mount-b", 2, FileLockType::Write),
                None
            )
            .unwrap_err()
            .code(),
            Error::from(io::Error::from_raw_os_error(libc::EAGAIN)).code()
        );
        let conflict = fs
            .getlk(
                &ctx,
                file.entry.inode,
                other,
                test_owner_lock("mount-b", 2, FileLockType::Write),
            )
            .unwrap()
            .unwrap();
        assert_eq!(conflict.pid, 1);
        fs.unlink(&ctx, dir.inode, OsStr::new("file")).unwrap();
        assert!(
            fs.getlk(
                &ctx,
                file.entry.inode,
                other,
                test_owner_lock("mount-b", 2, FileLockType::Write)
            )
            .unwrap()
            .is_some()
        );
        fs.release_locks(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("mount-a", 1, FileLockType::Write).owner,
            ReleaseKind::PosixOwner,
        )
        .unwrap();
        fs.setlk(
            &ctx,
            file.entry.inode,
            other,
            test_owner_lock("mount-b", 2, FileLockType::Write),
            None,
        )
        .unwrap();
        fs.release_lock_session("mount-b").unwrap();
        assert!(
            fs.getlk(
                &ctx,
                file.entry.inode,
                other,
                test_owner_lock("mount-a", 1, FileLockType::Write)
            )
            .unwrap()
            .is_none()
        );
        fs.release(&ctx, file.handle).unwrap();
        fs.release(&ctx, other).unwrap();
    }

    #[test]
    fn owner_posix_fd_access_and_flock_conflict_namespaces_are_distinct() {
        let (_temp, fs, ctx) = fixture();
        let dir = fs
            .mkdir(&ctx, backend_inode(1), OsStr::new("lock-fd-mode"), 0o755)
            .unwrap();
        let file = fs
            .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        let readonly = fs.open(&ctx, file.entry.inode, libc::O_RDONLY).unwrap();
        let writeonly = fs.open(&ctx, file.entry.inode, libc::O_WRONLY).unwrap();
        let badfd = Error::from(io::Error::from_raw_os_error(libc::EBADF)).code();
        assert_eq!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                readonly,
                test_owner_lock("m", 1, FileLockType::Write),
                None
            )
            .unwrap_err()
            .code(),
            badfd
        );
        assert_eq!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                writeonly,
                test_owner_lock("m", 1, FileLockType::Read),
                None
            )
            .unwrap_err()
            .code(),
            badfd
        );
        fs.setlk(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("m", 1, FileLockType::Write),
            None,
        )
        .unwrap();
        let mut flock = test_owner_lock("m", 2, FileLockType::Write);
        flock.kind = FileLockKind::Flock;
        fs.setlk(&ctx, file.entry.inode, readonly, flock.clone(), None)
            .unwrap();
        flock.owner.kernel_owner = 3;
        assert!(
            fs.setlk(&ctx, file.entry.inode, writeonly, flock, None)
                .is_err()
        );
        fs.release_lock_session("m").unwrap();
        for handle in [file.handle, readonly, writeonly] {
            fs.release(&ctx, handle).unwrap();
        }
    }

    #[test]
    fn owner_lock_interrupt_before_registration_and_closed_session_do_not_revive() {
        let (_temp, fs, ctx) = fixture();
        let dir = fs
            .mkdir(&ctx, backend_inode(1), OsStr::new("lock-cancel"), 0o755)
            .unwrap();
        let file = fs
            .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        let waiter = LockWaiterId {
            ingress_session_id: "m".into(),
            request_id: 77,
        };
        fs.cancel_lock_wait(waiter.clone()).unwrap();
        let interrupted = Error::from(io::Error::from_raw_os_error(libc::EINTR)).code();
        assert_eq!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                file.handle,
                test_owner_lock("m", 1, FileLockType::Write),
                Some(waiter.clone())
            )
            .unwrap_err()
            .code(),
            interrupted
        );
        // The same pre-cancelled identity remains fenced on every replay.
        assert_eq!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                file.handle,
                test_owner_lock("m", 1, FileLockType::Write),
                Some(waiter)
            )
            .unwrap_err()
            .code(),
            interrupted
        );
        fs.release_lock_session("m").unwrap();
        assert_eq!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                file.handle,
                test_owner_lock("m", 1, FileLockType::Write),
                None
            )
            .unwrap_err()
            .code(),
            interrupted
        );
        fs.release(&ctx, file.handle).unwrap();
    }

    #[test]
    fn owner_blocked_lock_wakes_on_unlock_and_authority_invalidation() {
        let (_temp, fs, ctx) = fixture();
        let fs = Arc::new(fs);
        let dir = fs
            .mkdir(&ctx, backend_inode(1), OsStr::new("lock-blocking"), 0o755)
            .unwrap();
        let file = fs
            .create(&ctx, dir.inode, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        fs.setlk(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("m", 1, FileLockType::Write),
            None,
        )
        .unwrap();
        let fs2 = fs.clone();
        let ctx2 = ctx.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            tx.send(fs2.setlk(
                &ctx2,
                file.entry.inode,
                file.handle,
                test_owner_lock("m", 2, FileLockType::Write),
                Some(LockWaiterId {
                    ingress_session_id: "m".into(),
                    request_id: 88,
                }),
            ))
            .unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(30)).is_err());
        fs.setlk(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("m", 1, FileLockType::Unlock),
            None,
        )
        .unwrap();
        rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        thread.join().unwrap();
        let local = fs.require_local().unwrap();
        let table = local
            .locks
            .lock()
            .unwrap()
            .tables
            .values()
            .next()
            .unwrap()
            .clone();
        table.invalidate().unwrap();
        assert!(
            fs.setlk(
                &ctx,
                file.entry.inode,
                file.handle,
                test_owner_lock("m", 3, FileLockType::Write),
                None
            )
            .is_err()
        );
        fs.release(&ctx, file.handle).unwrap();
    }

    #[test]
    fn peer_open_keeps_o_direct_only_for_writable_handles() {
        let read_only = libc::O_RDONLY | libc::O_DIRECT | libc::O_TRUNC;
        assert_eq!(peer_open_flags(read_only, false), libc::O_RDONLY);
        for access in [libc::O_WRONLY, libc::O_RDWR] {
            assert_eq!(
                peer_open_flags(access | libc::O_DIRECT | libc::O_TRUNC, false),
                access | libc::O_DIRECT
            );
        }
        assert_eq!(
            peer_open_flags(libc::O_RDONLY | libc::O_NOATIME, false),
            libc::O_RDONLY | libc::O_NOATIME
        );
    }

    #[test]
    fn peer_create_applies_o_direct_policy_to_both_opens() {
        for (access, forward, create_access, direct) in [
            (libc::O_RDONLY, false, libc::O_WRONLY, 0),
            (libc::O_RDONLY, true, libc::O_WRONLY, libc::O_DIRECT),
            (libc::O_WRONLY, false, libc::O_WRONLY, libc::O_DIRECT),
            (libc::O_RDWR, false, libc::O_RDWR, libc::O_DIRECT),
        ] {
            let flags = access | libc::O_DIRECT | libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC;
            let (create, reopen) = peer_create_flags(flags, forward);
            assert_eq!(
                create,
                create_access | direct | libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC
            );
            assert_eq!(reopen, access | direct | libc::O_EXCL);
        }
    }

    #[test]
    fn peer_open_forwards_read_only_o_direct_when_configured() {
        let read_only = libc::O_RDONLY | libc::O_DIRECT | libc::O_TRUNC;
        assert_eq!(
            peer_open_flags(read_only, true),
            libc::O_RDONLY | libc::O_DIRECT
        );
        assert_eq!(
            peer_open_flags(libc::O_WRONLY | libc::O_DIRECT, true),
            libc::O_WRONLY | libc::O_DIRECT
        );
    }

    fn test_grant(root_id: RootId) -> RootGrant {
        RootGrant {
            id: root_id,
            epoch: 1,
            home_node_id: "node-a".to_owned(),
            home_session_id: "session-a".to_owned(),
            holder_node_id: "node-b".to_owned(),
            session_id: "session-b".to_owned(),
            access_generation: 1,
            rights: vec![RootRight::Lookup, RootRight::Read, RootRight::Write],
            fencing_token: "fence-1".to_owned(),
        }
    }

    fn presented(grant: &RootGrant) -> PresentedRootAccess {
        PresentedRootAccess {
            id: grant.id.clone(),
            epoch: grant.epoch,
            home_node_id: grant.home_node_id.clone(),
            home_session_id: grant.home_session_id.clone(),
            holder_node_id: grant.holder_node_id.clone(),
            session_id: grant.session_id.clone(),
            access_generation: grant.access_generation,
            fencing_token: grant.fencing_token.clone(),
        }
    }

    #[test]
    fn close_sync_is_only_skipped_for_roots_no_peer_can_read() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-close-sync"), 0o755)
            .unwrap();

        let local = fs.require_local().unwrap();
        let root_id = local.record(workspace.inode.value).unwrap().root_id.clone();

        // A brand new private root: nobody else can observe it, so the close-time
        // sync may be skipped.
        assert!(local.root_is_exclusive_local(&root_id));

        // Once a peer has been admitted to the root, a read grant can coexist
        // with the local write grant and the peer may read through a path that
        // bypasses this node's page cache. The close must sync again.
        local
            .private_cache
            .lock()
            .unwrap()
            .shared_roots
            .insert(root_id.clone());
        assert!(
            !local.root_is_exclusive_local(&root_id),
            "a root a peer can read must keep the synchronous close"
        );

        // The attribute TTL predicate must agree with the close-sync predicate.
        let cache = local.private_cache.lock().unwrap();
        assert!(!cache.root_is_exclusive(&local.roots, &root_id));
    }

    #[test]
    fn local_readonly_create_does_not_require_created_file_write_access() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-readonly-create"), 0o755)
            .unwrap();

        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("created.txt"),
                0o444,
                libc::O_RDONLY | libc::O_EXCL,
            )
            .unwrap();

        assert_eq!(created.entry.attributes.size, 0);
        assert_eq!(created.entry.attributes.mode & 0o777, 0o444);
        let mut empty = [0_u8; 1];
        assert_eq!(fs.read(&ctx, created.handle, 0, &mut empty).unwrap(), 0);
        let error = fs.write(&ctx, created.handle, 0, b"x").unwrap_err();
        assert_eq!(error.code(), afs_error::IO_BAD_FILE_DESCRIPTOR);
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn local_mknod_fifo_records_special_metadata_and_permissions() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-local-mknod"), 0o755)
            .unwrap();

        let fifo = fs
            .mknod(
                &ctx,
                workspace.inode,
                OsStr::new("events.fifo"),
                SpecialFileKind::Fifo,
                0o640,
            )
            .unwrap();
        assert_eq!(
            fifo.attributes.kind,
            FileKind::Special(SpecialFileKind::Fifo)
        );
        assert_eq!(fifo.attributes.mode & 0o777, 0o640);
        let looked_up = fs
            .lookup(&ctx, workspace.inode, OsStr::new("events.fifo"))
            .unwrap();
        assert_eq!(
            looked_up.attributes.kind,
            FileKind::Special(SpecialFileKind::Fifo)
        );

        let private = fs
            .mkdir(&ctx, root, OsStr::new("job-local-mknod-private"), 0o555)
            .unwrap();
        if ctx.uid == 0 {
            let privileged = fs
                .mknod(
                    &ctx,
                    private.inode,
                    OsStr::new("root.fifo"),
                    SpecialFileKind::Fifo,
                    0o600,
                )
                .expect("root can create FIFOs even when directory mode lacks write bits");
            assert_eq!(
                privileged.attributes.kind,
                FileKind::Special(SpecialFileKind::Fifo)
            );
        }
        let denied_ctx = non_owner_context(ctx.clone());
        let denied = fs
            .mknod(
                &denied_ctx,
                private.inode,
                OsStr::new("denied.fifo"),
                SpecialFileKind::Fifo,
                0o600,
            )
            .expect_err("directory write permission is required for mknod");
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);

        let device_dir = fs
            .mkdir(&ctx, root, OsStr::new("job-local-mknod-device"), 0o777)
            .unwrap();
        let non_root = non_owner_context(ctx);
        let denied = fs
            .mknod(
                &non_root,
                device_dir.inode,
                OsStr::new("device"),
                SpecialFileKind::CharDevice { rdev: 0 },
                0o600,
            )
            .expect_err("non-root callers cannot create device nodes");
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);
    }

    #[test]
    fn local_create_mkdir_and_mknod_preserve_kernel_filtered_modes() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-mode-preserve"), 0o755)
            .unwrap();

        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("setuid-file"),
                0o4777,
                libc::O_RDWR | libc::O_EXCL,
            )
            .unwrap();
        assert_eq!(created.entry.attributes.mode & 0o7777, 0o4777);
        fs.release(&ctx, created.handle).unwrap();

        let subdir = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("setgid-dir"), 0o2777)
            .unwrap();
        assert_eq!(subdir.attributes.mode & 0o7777, 0o2777);

        let fifo = fs
            .mknod(
                &ctx,
                workspace.inode,
                OsStr::new("events.fifo"),
                SpecialFileKind::Fifo,
                0o777,
            )
            .unwrap();
        assert_eq!(fifo.attributes.mode & 0o7777, 0o777);
    }

    #[test]
    fn local_create_existing_does_not_reset_owner_or_mode() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-create-existing"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o600,
                libc::O_RDWR | libc::O_EXCL,
            )
            .unwrap();
        fs.release(&ctx, created.handle).unwrap();

        let reopened = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o4777,
                libc::O_RDWR,
            )
            .unwrap();
        assert_eq!(reopened.entry.attributes.mode & 0o7777, 0o600);
        fs.release(&ctx, reopened.handle).unwrap();
    }

    #[test]
    fn setattr_authorization_allows_owner_uid_noop_and_member_chgrp() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-chgrp-auth"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o600,
                libc::O_RDWR | libc::O_EXCL,
            )
            .unwrap();
        let attrs = created.entry.attributes.clone();
        fs.release(&ctx, created.handle).unwrap();

        let mut non_root_attrs = attrs.clone();
        non_root_attrs.uid = if attrs.uid == 1000 { 1001 } else { 1000 };
        non_root_attrs.gid = if attrs.gid == 1000 { 1001 } else { 1000 };
        let allowed_gid = non_root_attrs.gid.saturating_add(1);
        let owner_with_group = RequestContext {
            uid: non_root_attrs.uid,
            gid: non_root_attrs.gid,
            supplementary_gids: vec![allowed_gid],
            ..ctx
        };
        authorize_setattr_with_options(
            &owner_with_group,
            &non_root_attrs,
            &AttributeChange {
                uid: Some(non_root_attrs.uid),
                gid: Some(allowed_gid),
                ..AttributeChange::default()
            },
            SetAttrOptions::default(),
        )
        .unwrap();

        let denied = authorize_setattr_with_options(
            &owner_with_group,
            &non_root_attrs,
            &AttributeChange {
                uid: Some(non_root_attrs.uid.saturating_add(1)),
                gid: Some(allowed_gid),
                ..AttributeChange::default()
            },
            SetAttrOptions::default(),
        )
        .expect_err("non-root owner cannot change uid to another uid");
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);

        let root_ctx = RequestContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
            ..owner_with_group
        };
        authorize_setattr_with_options(
            &root_ctx,
            &non_root_attrs,
            &AttributeChange {
                uid: Some(non_root_attrs.uid.saturating_add(1)),
                gid: Some(allowed_gid),
                ..AttributeChange::default()
            },
            SetAttrOptions::default(),
        )
        .expect("root can change file owner and group");
    }

    #[test]
    fn peer_mknod_uses_caller_permissions_and_parent_identity() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-mknod"), 0o700)
            .unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &workspace.attributes);
        let denied_ctx = non_owner_context(owner_ctx.clone());
        let local = fs.require_local().unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);

        let denied = local
            .peer_mknod(
                &denied_ctx,
                "node-b",
                &access,
                OsStr::new("events-denied.fifo"),
                SpecialFileKind::Fifo,
                0o600,
                &parent.identity,
            )
            .expect_err("remote non-owner cannot create under a private Home dir");
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);

        let fifo = local
            .peer_mknod(
                &owner_ctx,
                "node-b",
                &access,
                OsStr::new("events-ok.fifo"),
                SpecialFileKind::Fifo,
                0o600,
                &parent.identity,
            )
            .unwrap();
        assert_eq!(
            fifo.attributes.kind,
            FileKind::Special(SpecialFileKind::Fifo)
        );
        assert_eq!(fifo.attributes.mode & 0o777, 0o600);
    }

    #[test]
    fn local_setattr_updates_mode_and_times() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-attr"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let ctx = context_for_attrs(ctx, &created.entry.attributes);
        let atime = UNIX_EPOCH + Duration::from_secs(1234);
        let mtime = UNIX_EPOCH + Duration::from_secs(5678);
        let updated = fs
            .setattr(
                &ctx,
                created.entry.inode,
                None,
                &AttributeChange {
                    mode: Some(0o600),
                    atime: Some(atime),
                    mtime: Some(mtime),
                    ..AttributeChange::default()
                },
            )
            .unwrap();
        assert_eq!(updated.mode & 0o7777, 0o600);
        assert_eq!(updated.atime, atime);
        assert_eq!(updated.mtime, mtime);
    }

    #[test]
    fn local_setattr_rejects_non_owner_chmod() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-deny"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o600,
                libc::O_RDWR,
            )
            .unwrap();
        let owner_ctx = context_for_attrs(ctx, &created.entry.attributes);
        let error = fs
            .setattr(
                &non_owner_context(owner_ctx),
                created.entry.inode,
                None,
                &AttributeChange {
                    mode: Some(0o644),
                    ..AttributeChange::default()
                },
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_PERMISSION_DENIED);
    }

    #[test]
    fn local_killpriv_write_clears_suid_and_executable_sgid_only_after_positive_write() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-killpriv-write"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o755,
                libc::O_RDWR,
            )
            .unwrap();
        let owner_ctx = context_for_attrs(ctx, &created.entry.attributes);
        fs.setattr(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o6755),
                ..AttributeChange::default()
            },
        )
        .unwrap();

        assert_eq!(
            fs.write_with_options(
                &owner_ctx,
                created.handle,
                0,
                b"x",
                WriteOptions { kill_suidgid: true },
            )
            .unwrap(),
            1
        );
        let attrs = fs
            .getattr(&owner_ctx, created.entry.inode, Some(created.handle))
            .unwrap();
        assert_eq!(attrs.mode & 0o6000, 0);
        fs.release(&owner_ctx, created.handle).unwrap();
    }

    #[test]
    fn local_killpriv_zero_and_failed_writes_do_not_clear_privilege_bits() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-killpriv-noop"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("zero"),
                0o755,
                libc::O_RDWR,
            )
            .unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &created.entry.attributes);
        fs.setattr(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o4755),
                ..AttributeChange::default()
            },
        )
        .unwrap();
        assert_eq!(
            fs.write_with_options(
                &owner_ctx,
                created.handle,
                0,
                b"",
                WriteOptions { kill_suidgid: true },
            )
            .unwrap(),
            0
        );
        let attrs = fs
            .getattr(&owner_ctx, created.entry.inode, Some(created.handle))
            .unwrap();
        assert_ne!(attrs.mode & libc::S_ISUID, 0);
        fs.release(&owner_ctx, created.handle).unwrap();

        let readonly = fs
            .open(&owner_ctx, created.entry.inode, libc::O_RDONLY)
            .unwrap();
        let error = fs
            .write_with_options(
                &owner_ctx,
                readonly,
                0,
                b"x",
                WriteOptions { kill_suidgid: true },
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_BAD_FILE_DESCRIPTOR);
        let attrs = fs
            .getattr(&owner_ctx, created.entry.inode, Some(readonly))
            .unwrap();
        assert_ne!(attrs.mode & libc::S_ISUID, 0);
        fs.release(&owner_ctx, readonly).unwrap();
    }

    #[test]
    fn local_killpriv_preserves_sgid_without_group_execute() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-killpriv-sgid"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let owner_ctx = context_for_attrs(ctx, &created.entry.attributes);
        fs.setattr(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o2644),
                ..AttributeChange::default()
            },
        )
        .unwrap();
        assert_eq!(
            fs.write_with_options(
                &owner_ctx,
                created.handle,
                0,
                b"x",
                WriteOptions { kill_suidgid: true },
            )
            .unwrap(),
            1
        );
        let attrs = fs
            .getattr(&owner_ctx, created.entry.inode, Some(created.handle))
            .unwrap();
        assert_ne!(attrs.mode & libc::S_ISGID, 0);
        assert_eq!(attrs.mode & libc::S_IXGRP, 0);
        fs.release(&owner_ctx, created.handle).unwrap();
    }

    #[test]
    fn local_killpriv_truncate_setattr_and_create_existing_clear_privilege_bits() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-killpriv-truncate"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o755,
                libc::O_RDWR,
            )
            .unwrap();
        let owner_ctx = context_for_attrs(ctx, &created.entry.attributes);
        fs.setattr(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o4755),
                ..AttributeChange::default()
            },
        )
        .unwrap();
        let trunc = fs
            .open_with_options(
                &owner_ctx,
                created.entry.inode,
                libc::O_WRONLY | libc::O_TRUNC,
                OpenOptions { kill_suidgid: true },
            )
            .unwrap();
        fs.release(&owner_ctx, trunc).unwrap();
        assert_eq!(
            fs.getattr(&owner_ctx, created.entry.inode, None)
                .unwrap()
                .mode
                & libc::S_ISUID,
            0
        );

        fs.setattr(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o4755),
                ..AttributeChange::default()
            },
        )
        .unwrap();
        fs.setattr_with_options(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                size: Some(0),
                ..AttributeChange::default()
            },
            SetAttrOptions {
                kill_suidgid: true,
                timestamps_now: false,
            },
        )
        .unwrap();
        assert_eq!(
            fs.getattr(&owner_ctx, created.entry.inode, None)
                .unwrap()
                .mode
                & libc::S_ISUID,
            0
        );

        fs.setattr(
            &owner_ctx,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o4755),
                ..AttributeChange::default()
            },
        )
        .unwrap();
        let opened_existing = fs
            .create_with_options(
                &owner_ctx,
                workspace.inode,
                OsStr::new("data"),
                0o755,
                libc::O_RDWR,
                OpenOptions { kill_suidgid: true },
            )
            .unwrap();
        assert_eq!(
            opened_existing.entry.attributes.mode & libc::S_ISUID,
            0,
            "create on an existing file must honor the kernel killpriv cause"
        );
        fs.release(&owner_ctx, opened_existing.handle).unwrap();
        fs.release(&owner_ctx, created.handle).unwrap();
    }

    #[test]
    fn legacy_kernel_mode_clear_preserves_permissions_and_rejects_stale_mode() {
        let (_temp, fs, ctx) = fixture();
        let workspace = fs
            .mkdir(
                &ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                OsStr::new("legacy-clear"),
                0o777,
            )
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o666,
                libc::O_RDWR,
            )
            .unwrap();
        let owner = context_for_attrs(ctx.clone(), &created.entry.attributes);
        let writer = non_owner_context(owner.clone());
        let change = AttributeChange {
            mode: Some(0o776),
            ..Default::default()
        };
        let options = SetAttrOptions {
            kill_suidgid: true,
            timestamps_now: false,
        };
        for handle in [None, Some(created.handle)] {
            fs.setattr(
                &owner,
                created.entry.inode,
                None,
                &AttributeChange {
                    mode: Some(0o6776),
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(
                fs.setattr(&writer, created.entry.inode, handle, &change)
                    .is_err(),
                "ordinary chmod must still require ownership"
            );
            let attrs = fs
                .setattr_with_options(&writer, created.entry.inode, handle, &change, options)
                .unwrap();
            assert_eq!(attrs.mode & 0o7777, 0o776);
            assert!(
                fs.setattr_with_options(&writer, created.entry.inode, handle, &change, options)
                    .is_err(),
                "stale clear cannot assign a previous mode"
            );
        }
        fs.setattr(
            &owner,
            created.entry.inode,
            None,
            &AttributeChange {
                mode: Some(0o4644),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            fs.setattr_with_options(&writer, created.entry.inode, None, &change, options)
                .is_err(),
            "clear must not add permission bits"
        );
        fs.release(&owner, created.handle).unwrap();
    }

    #[test]
    fn local_user_xattr_roundtrip_and_remove() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-xattr"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let ctx = context_for_attrs(ctx, &created.entry.attributes);
        let name = OsStr::new("user.afs.test");
        fs.setxattr(&ctx, created.entry.inode, name, b"value", 0)
            .unwrap();
        assert_eq!(
            fs.getxattr(&ctx, created.entry.inode, name).unwrap(),
            b"value"
        );
        let names = fs.listxattr(&ctx, created.entry.inode).unwrap();
        assert!(
            names
                .split(|byte| *byte == 0)
                .any(|name| name == b"user.afs.test")
        );
        fs.removexattr(&ctx, created.entry.inode, name).unwrap();
        let error = fs.getxattr(&ctx, created.entry.inode, name).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_NO_DATA);
    }

    #[test]
    fn local_non_user_xattr_does_not_disable_getxattr_operation() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-xattr-ns"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let ctx = context_for_attrs(ctx, &created.entry.attributes);

        // OwnerFs stores only `user.*`. A probe for another namespace means the
        // attribute is absent, so the answer is ENODATA; answering ENOTSUP made
        // the kernel treat every create as a failed xattr lookup.
        let absent = fs
            .getxattr(&ctx, created.entry.inode, OsStr::new("security.capability"))
            .unwrap_err();
        assert_eq!(absent.code(), afs_error::IO_NO_DATA);

        fs.setxattr(
            &ctx,
            created.entry.inode,
            OsStr::new("user.afs.after-security"),
            b"value",
            0,
        )
        .unwrap();
        assert_eq!(
            fs.getxattr(
                &ctx,
                created.entry.inode,
                OsStr::new("user.afs.after-security")
            )
            .unwrap(),
            b"value"
        );
    }

    #[test]
    fn local_symlink_readlink_roundtrip() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-symlink"), 0o755)
            .unwrap();
        let link = fs
            .symlink(
                &ctx,
                workspace.inode,
                OsStr::new("link"),
                OsStr::new("target-file"),
            )
            .unwrap();

        assert_eq!(link.attributes.kind, FileKind::Symlink);
        assert_eq!(
            fs.readlink(&ctx, link.inode).unwrap(),
            OsString::from("target-file")
        );
    }

    #[test]
    fn local_hardlink_refreshes_nlink_and_shares_data() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-hardlink"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.write(&ctx, created.handle, 0, b"same-bytes").unwrap();
        fs.flush(&ctx, created.handle).unwrap();
        fs.release(&ctx, created.handle).unwrap();

        let linked = fs
            .link(
                &ctx,
                created.entry.inode,
                workspace.inode,
                OsStr::new("linked"),
            )
            .unwrap();
        assert_eq!(linked.inode, created.entry.inode);
        assert_eq!(linked.attributes.nlink, 2);
        assert_eq!(
            fs.getattr(&ctx, created.entry.inode, None).unwrap().nlink,
            2
        );

        fs.unlink(&ctx, workspace.inode, OsStr::new("data"))
            .unwrap();
        assert_eq!(fs.getattr(&ctx, linked.inode, None).unwrap().nlink, 1);

        let handle = fs.open(&ctx, linked.inode, libc::O_RDONLY).unwrap();
        let mut data = [0_u8; 10];
        let read = fs.read(&ctx, handle, 0, &mut data).unwrap();
        fs.release(&ctx, handle).unwrap();
        assert_eq!(&data[..read], b"same-bytes");
    }

    #[test]
    fn local_rename_hardlink_to_itself_keeps_source_alias_cached() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-rename-hardlink"), 0o755)
            .unwrap();
        let created = fs
            .create(&ctx, workspace.inode, OsStr::new("a"), 0o644, libc::O_RDWR)
            .unwrap();
        fs.release(&ctx, created.handle).unwrap();
        let linked = fs
            .link(&ctx, created.entry.inode, workspace.inode, OsStr::new("b"))
            .unwrap();
        assert_eq!(linked.inode, created.entry.inode);

        fs.rename(
            &ctx,
            workspace.inode,
            OsStr::new("a"),
            workspace.inode,
            OsStr::new("b"),
            RenameFlags(0),
        )
        .unwrap();
        fs.unlink(&ctx, workspace.inode, OsStr::new("b")).unwrap();

        let remaining = fs.lookup(&ctx, workspace.inode, OsStr::new("a")).unwrap();
        assert_eq!(remaining.inode, created.entry.inode);
        assert_eq!(fs.getattr(&ctx, remaining.inode, None).unwrap().nlink, 1);
    }

    #[test]
    fn local_rename_over_linked_destination_rebinds_surviving_alias() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-rename-linked-dst"), 0o755)
            .unwrap();
        let source = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("src"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, source.handle).unwrap();
        let destination = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("dst"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, destination.handle).unwrap();

        let destination_primary = fs.lookup(&ctx, workspace.inode, OsStr::new("dst")).unwrap();
        assert_eq!(destination_primary.inode, destination.entry.inode);
        let alias = fs
            .link(
                &ctx,
                destination_primary.inode,
                workspace.inode,
                OsStr::new("dstlnk"),
            )
            .unwrap();
        assert_eq!(alias.inode, destination.entry.inode);

        fs.rename(
            &ctx,
            workspace.inode,
            OsStr::new("src"),
            workspace.inode,
            OsStr::new("dst"),
            RenameFlags(0),
        )
        .unwrap();

        let replacement = fs.lookup(&ctx, workspace.inode, OsStr::new("dst")).unwrap();
        assert_eq!(replacement.inode, source.entry.inode);
        let remaining = fs
            .lookup(&ctx, workspace.inode, OsStr::new("dstlnk"))
            .unwrap();
        assert_eq!(remaining.inode, destination.entry.inode);
        let remaining_attrs = fs.getattr(&ctx, remaining.inode, None).unwrap();
        assert_eq!(remaining_attrs.kind, FileKind::Regular);
        assert_eq!(remaining_attrs.nlink, 1);
    }

    #[test]
    fn writable_created_mode_zero_handle_can_ftruncate_but_readonly_cannot() {
        let (_temp, fs, ctx) = fixture();
        let workspace = fs
            .mkdir(
                &ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                OsStr::new("job-fd-truncate"),
                0o777,
            )
            .unwrap();
        let mut creator = non_owner_context(ctx.clone());
        // Physical chown is privileged; non-root runners exercise their own uid.
        if ctx.uid != 0 {
            creator = ctx.clone();
        }
        let created = fs
            .create(
                &creator,
                workspace.inode,
                OsStr::new("mode-zero"),
                if ctx.uid == 0 { 0 } else { 0o600 },
                libc::O_RDWR,
            )
            .unwrap();
        if ctx.uid != 0 {
            // Unprivileged daemon cannot reopen mode zero after create; make
            // the already writable descriptor's current mode zero instead.
            fs.setattr(
                &creator,
                created.entry.inode,
                Some(created.handle),
                &AttributeChange {
                    mode: Some(0),
                    ..Default::default()
                },
            )
            .unwrap();
        }
        fs.setattr(
            &creator,
            created.entry.inode,
            Some(created.handle),
            &AttributeChange {
                size: Some(3),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            fs.getattr(&creator, created.entry.inode, Some(created.handle))
                .unwrap()
                .size,
            3
        );
        fs.release(&creator, created.handle).unwrap();
        let readable = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("readonly"),
                0o644,
                libc::O_RDONLY,
            )
            .unwrap();
        assert_eq!(
            fs.setattr(
                &ctx,
                readable.entry.inode,
                Some(readable.handle),
                &AttributeChange {
                    size: Some(0),
                    ..Default::default()
                }
            )
            .unwrap_err()
            .code(),
            afs_error::IO_BAD_FILE_DESCRIPTOR
        );
        fs.release(&ctx, readable.handle).unwrap();
    }

    #[test]
    fn getattr_without_fh_observes_held_unlinked_inode_not_reused_path() {
        let (_temp, fs, ctx) = fixture();
        let workspace = fs
            .mkdir(
                &ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                OsStr::new("job-fstat-unlinked"),
                0o755,
            )
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("name"),
                0o644,
                libc::O_RDONLY,
            )
            .unwrap();
        fs.unlink(&ctx, workspace.inode, OsStr::new("name"))
            .unwrap();
        assert_eq!(
            fs.getattr(&ctx, created.entry.inode, None).unwrap().nlink,
            0
        );
        let replacement = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("name"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        assert_ne!(created.entry.inode, replacement.entry.inode);
        assert_eq!(
            fs.getattr(&ctx, created.entry.inode, None).unwrap().nlink,
            0
        );
        fs.release(&ctx, created.handle).unwrap();
        assert!(fs.getattr(&ctx, created.entry.inode, None).is_err());
        fs.release(&ctx, replacement.handle).unwrap();
    }

    #[test]
    fn local_namespace_mutations_enforce_parent_permissions_and_sticky() {
        let (_temp, fs, ctx) = fixture();
        let denied = non_owner_context(ctx.clone());
        for (name, mode, error) in [
            ("job-private-remove", 0o700, afs_error::IO_PERMISSION_DENIED),
            (
                "job-sticky-remove",
                0o1777,
                afs_error::IO_OPERATION_NOT_PERMITTED,
            ),
        ] {
            let workspace = fs
                .mkdir(
                    &ctx,
                    backend_inode(OWNERFS_ROOT_INODE),
                    OsStr::new(name),
                    mode,
                )
                .unwrap();
            let file = fs
                .create(
                    &ctx,
                    workspace.inode,
                    OsStr::new("file"),
                    0o600,
                    libc::O_RDWR,
                )
                .unwrap();
            fs.release(&ctx, file.handle).unwrap();
            fs.mkdir(&ctx, workspace.inode, OsStr::new("directory"), 0o700)
                .unwrap();
            assert_eq!(
                fs.unlink(&denied, workspace.inode, OsStr::new("file"))
                    .unwrap_err()
                    .code(),
                error
            );
            assert_eq!(
                fs.rmdir(&denied, workspace.inode, OsStr::new("directory"))
                    .unwrap_err()
                    .code(),
                error
            );
            assert_eq!(
                fs.rename(
                    &denied,
                    workspace.inode,
                    OsStr::new("file"),
                    workspace.inode,
                    OsStr::new("renamed"),
                    RenameFlags(0)
                )
                .unwrap_err()
                .code(),
                error
            );
            // Permission rejection must leave the original namespace intact.
            fs.lookup(&ctx, workspace.inode, OsStr::new("file"))
                .unwrap();
            fs.lookup(&ctx, workspace.inode, OsStr::new("directory"))
                .unwrap();
            fs.unlink(&ctx, workspace.inode, OsStr::new("file"))
                .unwrap();
            fs.rmdir(&ctx, workspace.inode, OsStr::new("directory"))
                .unwrap();
        }
    }

    #[test]
    fn peer_namespace_mutations_enforce_parent_permissions_and_sticky() {
        let (_temp, fs, ctx) = fixture();
        let denied = non_owner_context(ctx.clone());
        for (name, mode, error) in [
            (
                "job-peer-private-remove",
                0o700,
                afs_error::IO_PERMISSION_DENIED,
            ),
            (
                "job-peer-sticky-remove",
                0o1777,
                afs_error::IO_OPERATION_NOT_PERMITTED,
            ),
        ] {
            let workspace = fs
                .mkdir(
                    &ctx,
                    backend_inode(OWNERFS_ROOT_INODE),
                    OsStr::new(name),
                    mode,
                )
                .unwrap();
            let file = fs
                .create(
                    &ctx,
                    workspace.inode,
                    OsStr::new("file"),
                    0o600,
                    libc::O_RDWR,
                )
                .unwrap();
            fs.release(&ctx, file.handle).unwrap();
            let directory = fs
                .mkdir(&ctx, workspace.inode, OsStr::new("directory"), 0o700)
                .unwrap();
            let local = fs.require_local().unwrap();
            let parent = local.record(workspace.inode.value).unwrap();
            let source = local.record(file.entry.inode.value).unwrap();
            let victim_dir = local.record(directory.inode.value).unwrap();
            let root_use = local
                .roots
                .enter_root(&parent.root_id, RootRight::Lookup)
                .unwrap();
            let mut peer_grant = root_use.grant().clone();
            peer_grant.holder_node_id = "node-b".into();
            peer_grant.session_id = "session-b".into();
            drop(root_use);
            let access = presented(&peer_grant);
            assert_eq!(
                local
                    .peer_unlink(
                        &denied,
                        "node-b",
                        &access,
                        OsStr::new("file"),
                        Some(&source.identity),
                        &parent.identity
                    )
                    .unwrap_err()
                    .code(),
                error
            );
            assert_eq!(
                local
                    .peer_rmdir(
                        &denied,
                        "node-b",
                        &access,
                        OsStr::new("directory"),
                        Some(&victim_dir.identity),
                        &parent.identity
                    )
                    .unwrap_err()
                    .code(),
                error
            );
            assert_eq!(
                local
                    .peer_rename(
                        &denied,
                        "node-b",
                        &access,
                        OsStr::new("file"),
                        OsStr::new("renamed"),
                        Some(&source.identity),
                        None,
                        &parent.identity,
                        &parent.identity,
                        RenameFlags(0)
                    )
                    .unwrap_err()
                    .code(),
                error
            );
            fs.lookup(&ctx, workspace.inode, OsStr::new("file"))
                .unwrap();
            fs.lookup(&ctx, workspace.inode, OsStr::new("directory"))
                .unwrap();
        }
    }

    #[test]
    fn local_and_peer_rename_enforce_sticky_destination_victim() {
        let (_temp, fs, ctx) = fixture();
        let denied = non_owner_context(ctx.clone());
        let workspace = fs
            .mkdir(
                &ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                OsStr::new("job-sticky-destination"),
                0o777,
            )
            .unwrap();
        let destination = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("sticky"), 0o1777)
            .unwrap();
        let source = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("source"),
                0o600,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, source.handle).unwrap();
        let target = fs
            .create(
                &ctx,
                destination.inode,
                OsStr::new("target"),
                0o600,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, target.handle).unwrap();
        assert_eq!(
            fs.rename(
                &denied,
                workspace.inode,
                OsStr::new("source"),
                destination.inode,
                OsStr::new("target"),
                RenameFlags(0)
            )
            .unwrap_err()
            .code(),
            afs_error::IO_OPERATION_NOT_PERMITTED
        );
        let local = fs.require_local().unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let target_parent = local.record(destination.inode.value).unwrap();
        let source_record = local.record(source.entry.inode.value).unwrap();
        let access = presented(&test_grant(parent.root_id.clone()));
        // No expected_new_identity models an uncached existing destination.
        assert_eq!(
            local
                .peer_rename(
                    &denied,
                    "node-b",
                    &access,
                    OsStr::new("source"),
                    OsStr::new("sticky/target"),
                    Some(&source_record.identity),
                    None,
                    &parent.identity,
                    &target_parent.identity,
                    RenameFlags(0)
                )
                .unwrap_err()
                .code(),
            afs_error::IO_OPERATION_NOT_PERMITTED
        );
        fs.lookup(&ctx, workspace.inode, OsStr::new("source"))
            .unwrap();
        fs.lookup(&ctx, destination.inode, OsStr::new("target"))
            .unwrap();
    }

    #[test]
    fn namespace_remove_checks_search_and_sticky_source_or_destination() {
        let (_temp, fs, ctx) = fixture();
        let workspace = fs
            .mkdir(
                &ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                OsStr::new("job-permission-helper"),
                0o777,
            )
            .unwrap();
        let mut parent = workspace.attributes;
        let mut caller = non_owner_context(ctx.clone());
        let mut victim = parent.clone();
        victim.kind = FileKind::Regular;
        parent.mode = 0o666; // Write without directory search is insufficient.
        assert_eq!(
            authorize_namespace_remove(&caller, &parent, &victim)
                .unwrap_err()
                .code(),
            afs_error::IO_PERMISSION_DENIED
        );
        parent.mode = 0o1777;
        assert_eq!(
            authorize_namespace_remove(&caller, &parent, &victim)
                .unwrap_err()
                .code(),
            afs_error::IO_OPERATION_NOT_PERMITTED
        );
        victim.uid = caller.uid;
        authorize_namespace_remove(&caller, &parent, &victim).unwrap();
        victim.uid = ctx.uid;
        parent.uid = caller.uid;
        authorize_namespace_remove(&caller, &parent, &victim).unwrap();
        parent.uid = ctx.uid;
        caller.uid = 0;
        authorize_namespace_remove(&caller, &parent, &victim).unwrap();
    }

    #[test]
    fn local_and_peer_create_inherit_sgid_parent() {
        let (_temp, fs, ctx) = fixture();
        let workspace = fs
            .mkdir(
                &ctx,
                backend_inode(OWNERFS_ROOT_INODE),
                OsStr::new("job-sgid"),
                0o2777,
            )
            .unwrap();
        let mut creator = ctx.clone();
        // A privileged daemon can exercise a parent group different from the caller.
        // Unprivileged test runners still verify directory SGID bit inheritance.
        if ctx.uid == 0 {
            creator.gid = workspace.attributes.gid + 1;
        }
        let inherited = workspace.attributes.gid;
        let file = fs
            .create(
                &creator,
                workspace.inode,
                OsStr::new("file"),
                0o600,
                libc::O_RDWR,
            )
            .unwrap();
        assert_eq!(file.entry.attributes.gid, inherited);
        fs.release(&creator, file.handle).unwrap();
        let directory = fs
            .mkdir(&creator, workspace.inode, OsStr::new("directory"), 0o755)
            .unwrap();
        assert_eq!(directory.attributes.gid, inherited);
        assert_ne!(directory.attributes.mode & libc::S_ISGID, 0);
        let link = fs
            .symlink(
                &creator,
                workspace.inode,
                OsStr::new("link"),
                OsStr::new("target"),
            )
            .unwrap();
        assert_eq!(link.attributes.gid, inherited);
        let local = fs.require_local().unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let access = presented(&test_grant(parent.root_id.clone()));
        let peer_file = local
            .peer_create_with_options(
                &creator,
                "node-b",
                &access,
                OsStr::new("peer-file"),
                libc::O_RDWR,
                0o600,
                &parent.identity,
                OpenOptions::default(),
            )
            .unwrap();
        assert_eq!(peer_file.entry.attributes.gid, inherited);
        let peer_dir = local
            .peer_mkdir(
                &creator,
                "node-b",
                &access,
                OsStr::new("peer-directory"),
                0o755,
                &parent.identity,
            )
            .unwrap();
        assert_eq!(peer_dir.attributes.gid, inherited);
        assert_ne!(peer_dir.attributes.mode & libc::S_ISGID, 0);
        let peer_link = local
            .peer_symlink(
                &creator,
                "node-b",
                &access,
                OsStr::new("peer-link"),
                OsStr::new("target"),
                &parent.identity,
            )
            .unwrap();
        assert_eq!(peer_link.attributes.gid, inherited);
    }

    #[test]
    fn peer_symlink_uses_caller_permissions_and_parent_identity() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-symlink"), 0o700)
            .unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &workspace.attributes);
        let denied_ctx = non_owner_context(owner_ctx.clone());
        let local = fs.require_local().unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);

        let denied = local
            .peer_symlink(
                &denied_ctx,
                "node-b",
                &access,
                OsStr::new("link-denied"),
                OsStr::new("target"),
                &parent.identity,
            )
            .expect_err("remote non-owner cannot create under a private Home dir");
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);

        let link = local
            .peer_symlink(
                &owner_ctx,
                "node-b",
                &access,
                OsStr::new("link-ok"),
                OsStr::new("target"),
                &parent.identity,
            )
            .unwrap();
        assert_eq!(link.attributes.kind, FileKind::Symlink);
        assert_eq!(
            local
                .peer_readlink(
                    "node-b",
                    &access,
                    OsStr::new("link-ok"),
                    Some(&link.identity)
                )
                .unwrap(),
            b"target"
        );

        let stale_parent = files::FileIdentity(b"stale-parent".to_vec());
        let stale = local
            .peer_symlink(
                &owner_ctx,
                "node-b",
                &access,
                OsStr::new("link-stale"),
                OsStr::new("target"),
                &stale_parent,
            )
            .expect_err("stale parent identity must be rejected");
        assert_eq!(stale.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    }

    #[test]
    fn peer_hardlink_uses_caller_permissions_and_refreshes_nlink() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-link"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o600,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, created.handle).unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &created.entry.attributes);
        let denied_ctx = non_owner_context(owner_ctx.clone());
        let local = fs.require_local().unwrap();
        let source = local.record(created.entry.inode.value).unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);

        let denied = local
            .peer_link(
                &denied_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("linked-denied"),
                &source.identity,
                &parent.identity,
            )
            .expect_err("remote non-owner cannot link a private file");
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);

        let linked = local
            .peer_link(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("linked-ok"),
                &source.identity,
                &parent.identity,
            )
            .unwrap();
        assert_eq!(linked.attributes.nlink, 2);
        let linked_lookup = fs
            .lookup(&ctx, workspace.inode, OsStr::new("linked-ok"))
            .unwrap();
        assert_eq!(linked_lookup.inode, created.entry.inode);
        assert_eq!(
            fs.getattr(&ctx, created.entry.inode, None).unwrap().nlink,
            2
        );
        let stale_source = files::FileIdentity(b"stale-source".to_vec());
        let stale = local
            .peer_link(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("linked-stale"),
                &stale_source,
                &parent.identity,
            )
            .expect_err("stale source identity must be rejected");
        assert_eq!(stale.code(), afs_error::NODE_OWNER_STALE_HANDLE);

        local
            .peer_unlink(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                Some(&source.identity),
                &parent.identity,
            )
            .unwrap();
        assert_eq!(
            fs.getattr(&ctx, linked_lookup.inode, None).unwrap().nlink,
            1
        );
    }

    #[test]
    fn peer_rename_hardlink_to_itself_keeps_source_alias_cached() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-rename-hardlink"), 0o755)
            .unwrap();
        let created = fs
            .create(&ctx, workspace.inode, OsStr::new("a"), 0o644, libc::O_RDWR)
            .unwrap();
        fs.release(&ctx, created.handle).unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &created.entry.attributes);
        let local = fs.require_local().unwrap();
        let source = local.record(created.entry.inode.value).unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);
        let linked = local
            .peer_link(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("b"),
                &source.identity,
                &parent.identity,
            )
            .unwrap();

        local
            .peer_rename(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("b"),
                Some(&source.identity),
                Some(&linked.identity),
                &parent.identity,
                &parent.identity,
                RenameFlags(0),
            )
            .unwrap();
        local
            .peer_unlink(
                &owner_ctx,
                "node-b",
                &access,
                OsStr::new("b"),
                Some(&linked.identity),
                &parent.identity,
            )
            .unwrap();

        let remaining = fs.lookup(&ctx, workspace.inode, OsStr::new("a")).unwrap();
        assert_eq!(remaining.inode, created.entry.inode);
        assert_eq!(fs.getattr(&ctx, remaining.inode, None).unwrap().nlink, 1);
    }

    #[test]
    fn peer_rename_over_linked_destination_rebinds_surviving_alias() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-rename-linked-dst"), 0o755)
            .unwrap();
        let source = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("src"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, source.handle).unwrap();
        let destination = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("dst"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.release(&ctx, destination.handle).unwrap();

        let destination_primary = fs.lookup(&ctx, workspace.inode, OsStr::new("dst")).unwrap();
        assert_eq!(destination_primary.inode, destination.entry.inode);

        let owner_ctx = context_for_attrs(ctx.clone(), &destination.entry.attributes);
        let local = fs.require_local().unwrap();
        let source_record = local.record(source.entry.inode.value).unwrap();
        let destination_record = local.record(destination_primary.inode.value).unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);
        let alias = local
            .peer_link(
                &owner_ctx,
                "node-b",
                &access,
                destination_record.relative.as_path().as_os_str(),
                OsStr::new("dstlnk"),
                &destination_record.identity,
                &parent.identity,
            )
            .unwrap();
        assert_eq!(alias.attributes.nlink, 2);

        local
            .peer_rename(
                &owner_ctx,
                "node-b",
                &access,
                source_record.relative.as_path().as_os_str(),
                destination_record.relative.as_path().as_os_str(),
                Some(&source_record.identity),
                Some(&destination_record.identity),
                &parent.identity,
                &parent.identity,
                RenameFlags(0),
            )
            .unwrap();

        let replacement = fs.lookup(&ctx, workspace.inode, OsStr::new("dst")).unwrap();
        assert_eq!(replacement.inode, source.entry.inode);
        let remaining = fs
            .lookup(&ctx, workspace.inode, OsStr::new("dstlnk"))
            .unwrap();
        assert_eq!(remaining.inode, destination.entry.inode);
        let remaining_attrs = fs.getattr(&ctx, remaining.inode, None).unwrap();
        assert_eq!(remaining_attrs.kind, FileKind::Regular);
        assert_eq!(remaining_attrs.nlink, 1);
    }

    #[test]
    fn peer_rename_uncached_hardlink_destination_keeps_source_alias_cached() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(
                &ctx,
                root,
                OsStr::new("job-peer-rename-hardlink-uncached"),
                0o755,
            )
            .unwrap();
        let created = fs
            .create(&ctx, workspace.inode, OsStr::new("a"), 0o644, libc::O_RDWR)
            .unwrap();
        fs.release(&ctx, created.handle).unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &created.entry.attributes);
        let local = fs.require_local().unwrap();
        let source = local.record(created.entry.inode.value).unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);
        let linked = local
            .peer_link(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("b"),
                &source.identity,
                &parent.identity,
            )
            .unwrap();

        local
            .peer_rename(
                &owner_ctx,
                "node-b",
                &access,
                source.relative.as_path().as_os_str(),
                OsStr::new("b"),
                Some(&source.identity),
                None,
                &parent.identity,
                &parent.identity,
                RenameFlags(0),
            )
            .unwrap();
        local
            .peer_unlink(
                &owner_ctx,
                "node-b",
                &access,
                OsStr::new("b"),
                Some(&linked.identity),
                &parent.identity,
            )
            .unwrap();

        let remaining = fs.lookup(&ctx, workspace.inode, OsStr::new("a")).unwrap();
        assert_eq!(remaining.inode, created.entry.inode);
        assert_eq!(fs.getattr(&ctx, remaining.inode, None).unwrap().nlink, 1);
    }

    #[test]
    fn peer_user_xattr_roundtrip_uses_original_caller_permissions() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-xattr"), 0o755)
            .unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o600,
                libc::O_RDWR,
            )
            .unwrap();
        let owner_ctx = context_for_attrs(ctx.clone(), &created.entry.attributes);
        let denied_ctx = non_owner_context(owner_ctx.clone());
        let local = fs.require_local().unwrap();
        let record = local.record(created.entry.inode.value).unwrap();
        let grant = test_grant(record.root_id.clone());
        let access = presented(&grant);
        let path = record.relative.as_path().as_os_str();
        let name = OsStr::new("user.afs.peer");

        local
            .peer_setxattr(
                &owner_ctx,
                "node-b",
                &access,
                path,
                &record.identity,
                name,
                b"peer",
                0,
            )
            .unwrap();
        assert_eq!(
            local
                .peer_getxattr(&owner_ctx, "node-b", &access, path, &record.identity, name)
                .unwrap(),
            b"peer"
        );
        let names = local
            .peer_listxattr(&owner_ctx, "node-b", &access, path, &record.identity)
            .unwrap();
        assert!(
            names
                .split(|byte| *byte == 0)
                .any(|entry| entry == b"user.afs.peer")
        );

        let denied = local
            .peer_setxattr(
                &denied_ctx,
                "node-b",
                &access,
                path,
                &record.identity,
                OsStr::new("user.afs.denied"),
                b"no",
                0,
            )
            .unwrap_err();
        assert_eq!(denied.code(), afs_error::IO_PERMISSION_DENIED);

        local
            .peer_removexattr(&owner_ctx, "node-b", &access, path, &record.identity, name)
            .unwrap();
        let removed = local
            .peer_getxattr(&owner_ctx, "node-b", &access, path, &record.identity, name)
            .unwrap_err();
        assert_eq!(removed.code(), afs_error::IO_NO_DATA);
    }

    #[test]
    fn peer_read_positional_matches_the_locked_peer_read() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let content = (0..64 * 1024)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        fs.write(&ctx, created.handle, 0, &content).unwrap();
        let local = fs.require_local().unwrap();
        let access = presented(&test_grant(
            root::root_id_from_name(OsStr::new("job-a")).unwrap(),
        ));
        let file = {
            let slot = local.open_file_handle(created.handle).unwrap();
            let mut slot = slot.lock().unwrap();
            let OpenFileHandle::Local(open) = &mut slot.file else {
                unreachable!()
            };
            let identity = open.handle.identity.clone();
            open.handle.peer = Some(files::PeerOpenScope {
                node_id: "node-b".to_owned(),
                access: access.clone(),
            });
            remote_file(&access, identity, created.handle)
        };
        let mut locked = vec![0; 24 * 1024];
        let mut positional = vec![0; 24 * 1024];
        assert_eq!(
            local
                .peer_read("node-b", &access, &file, 8 * 1024, &mut locked)
                .unwrap(),
            24 * 1024
        );
        assert_eq!(
            local
                .peer_read_positional("node-b", &access, &file, 8 * 1024, &mut positional)
                .unwrap(),
            24 * 1024
        );
        assert_eq!(positional, locked);
        assert_eq!(positional, content[8 * 1024..32 * 1024]);
        let offset = (content.len() - 7) as u64;
        assert_eq!(
            local
                .peer_read_positional("node-b", &access, &file, offset, &mut positional)
                .unwrap(),
            7
        );
        assert_eq!(positional[..7], content[content.len() - 7..]);

        // A positional read must apply the same peer validation as a locked read.
        let locked_error = local
            .peer_read("node-c", &access, &file, 0, &mut locked)
            .unwrap_err()
            .code();
        assert_eq!(
            local
                .peer_read_positional("node-c", &access, &file, 0, &mut positional)
                .unwrap_err()
                .code(),
            locked_error,
        );
        let mut foreign = file.clone();
        foreign.identity = files::FileIdentity(vec![0]);
        assert_eq!(
            local
                .peer_read_positional("node-b", &access, &foreign, 0, &mut positional)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE,
        );
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn ownerfs_opt_nested_lookup_uses_checked_parent() {
        assert_nested_lookup(false);
        assert_nested_lookup(true);
    }

    fn assert_nested_lookup(native_home: bool) {
        use crate::node::storage::localfs::{PARENT_WALKS, PATH_METADATA_CALLS};

        let (_temp, fs, ctx, _disk) = native_home_tests::fixture(native_home);
        let root = backend_inode(OWNERFS_ROOT_INODE);
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        let sub = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("sub"), 0o755)
            .unwrap();
        fs.symlink(&ctx, sub.inode, OsStr::new("link"), OsStr::new("missing"))
            .unwrap();
        let local = fs.require_local().unwrap();
        let access = presented(&test_grant(
            root::root_id_from_name(OsStr::new("job-a")).unwrap(),
        ));
        let parent = local
            .peer_lookup("node-b", &access, OsStr::new("sub"), None)
            .unwrap();
        let lookup =
            |expected| local.peer_lookup("node-b", &access, OsStr::new("sub/link"), expected);
        assert_eq!(
            lookup(None).unwrap_err().code(),
            afs_error::NODE_VFS_INVALID
        );
        let before = PATH_METADATA_CALLS.get();
        let walks = PARENT_WALKS.get();
        let link = lookup(Some(&parent.identity)).unwrap();
        // The metadata walk opens each ancestor with O_RDONLY. A single
        // openat2 of the parent only checks search permission on ancestors.
        if !native_home {
            assert_eq!(PARENT_WALKS.get() - walks, 1);
        }
        assert_eq!(link.attributes.kind, FileKind::Symlink);
        assert_eq!(
            lookup(Some(&link.identity)).unwrap_err().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
        assert_eq!(PATH_METADATA_CALLS.get() - before, usize::from(native_home));
    }

    #[test]
    fn ownerfs_opt_only_remote_path_getattr_uses_peer_scheduling() {
        use crate::node::fuse::policy::FuseMountPolicy;

        let root = backend_inode(OWNERFS_ROOT_INODE);
        let (_temp, fs, ctx) = fixture();
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        let local = fuse_policy::OwnerFsFusePolicy(Arc::new(fs));
        assert!(!local.dispatch_getattr(root));
        assert!(!local.dispatch_getattr(workspace.inode));

        let (_temp, fs, ctx, _meta, _remote, _root_id) = remote_fixture();
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let remote = fuse_policy::OwnerFsFusePolicy(Arc::new(fs));
        assert!(remote.dispatch_getattr(workspace.inode));
    }

    #[test]
    fn peer_batch_directory_lists_and_opens_only_regular_files() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        for (name, length) in [("b", 300_usize), ("a", 200)] {
            let created = fs
                .create(&ctx, workspace.inode, OsStr::new(name), 0o644, libc::O_RDWR)
                .unwrap();
            fs.write(&ctx, created.handle, 0, &vec![name.as_bytes()[0]; length])
                .unwrap();
            fs.release(&ctx, created.handle).unwrap();
        }
        fs.mkdir(&ctx, workspace.inode, OsStr::new("sub"), 0o755)
            .unwrap();
        fs.symlink(&ctx, workspace.inode, OsStr::new("link"), OsStr::new("a"))
            .unwrap();
        let local = fs.require_local().unwrap();
        let access = presented(&test_grant(
            root::root_id_from_name(OsStr::new("job-a")).unwrap(),
        ));

        let directory = local
            .peer_batch_directory("node-b", &access, OsStr::new(""))
            .unwrap();
        let max_listing_bytes = 1024;
        let first_version = directory.version().unwrap();
        let names = directory
            .names_bounded(4, max_listing_bytes)
            .unwrap()
            .unwrap();
        assert_eq!(directory.version().unwrap(), first_version);
        assert_eq!(names, ["a", "b", "link", "sub"]);
        assert_eq!(directory.stat(OsStr::new("sub")).unwrap(), None);
        assert_eq!(directory.stat(OsStr::new("link")).unwrap(), None);
        assert!(directory.open(OsStr::new("link")).is_err());
        let entry = directory.stat(OsStr::new("b")).unwrap().unwrap();
        assert_eq!(entry.size, 300);
        let file = directory.open(OsStr::new("b")).unwrap();
        assert_eq!(*file.entry(), entry);
        let mut out = vec![0; 300];
        assert_eq!(file.read_at(0, &mut out).unwrap(), 300);
        assert!(out.iter().all(|byte| *byte == b'b'));
        // Metadata comes from the opened directory and reflects name changes.
        fs.mkdir(&ctx, workspace.inode, OsStr::new("new-sub"), 0o755)
            .unwrap();
        // Pin a distinct mtime so the assertion is independent of the backing
        // filesystem timestamp granularity.
        let physical = directory._root_use.data_dir();
        local
            .disk
            .set_times(physical, None, Some(UNIX_EPOCH))
            .unwrap();
        assert_ne!(directory.version().unwrap(), first_version);
        assert_eq!(
            directory
                .names_bounded(5, max_listing_bytes)
                .unwrap()
                .unwrap(),
            ["a", "b", "link", "new-sub", "sub"]
        );
        // The grant is validated for this peer, like any peer OPEN.
        assert!(
            local
                .peer_batch_directory("node-c", &access, OsStr::new(""))
                .is_err()
        );
    }

    #[test]
    fn home_handle_is_bound_to_its_peer_root_session_and_identity() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("data"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let local = fs.require_local().unwrap();
        let access_a = presented(&test_grant(
            root::root_id_from_name(OsStr::new("job-a")).unwrap(),
        ));
        let access_b = presented(&test_grant(
            root::root_id_from_name(OsStr::new("job-b")).unwrap(),
        ));
        let identity = {
            let slot = local.open_file_handle(created.handle).unwrap();
            let mut slot = slot.lock().unwrap();
            let OpenFileHandle::Local(open) = &mut slot.file else {
                unreachable!()
            };
            let identity = open.handle.identity.clone();
            open.handle.peer = Some(files::PeerOpenScope {
                node_id: "node-b".to_owned(),
                access: access_a.clone(),
            });
            identity
        };
        local
            .check_peer_file_handle(created.handle, "node-b", &access_a, &identity)
            .unwrap();
        for (peer, access, file_identity) in [
            ("node-b", &access_b, &identity),
            ("node-c", &access_a, &identity),
            ("node-b", &access_a, &files::FileIdentity(vec![0])),
        ] {
            assert_eq!(
                local
                    .check_peer_file_handle(created.handle, peer, access, file_identity)
                    .unwrap_err()
                    .code(),
                afs_error::NODE_OWNER_STALE_HANDLE,
            );
        }
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn write_session_tracks_holder_without_handles_until_authoritative_fence() {
        let (_temp, fs, _ctx) = fixture();
        let local = fs.require_local().unwrap();
        let executor = fs.peer_executor().unwrap();
        let old = executor.track_write_session("node-b", "session-b").unwrap();
        let again = executor.track_write_session("node-b", "session-b").unwrap();
        let new = executor.track_write_session("node-b", "next").unwrap();
        assert!(old.ptr_eq(&again));
        // LocalMeta does not implement the authoritative lookup. Failure must
        // not be interpreted as an absent session, even with no open handles.
        assert!(fs.reap_expired_peer_sessions().is_err());
        assert_eq!(old.strong_count(), 1);
        assert!(
            local
                .peer_handle_sessions()
                .unwrap()
                .contains(&("node-b".into(), "session-b".into()))
        );
        assert_eq!(local.reap_peer_session("node-b", "session-b").unwrap(), 0);
        assert_eq!(old.strong_count(), 0);
        assert_eq!(again.strong_count(), 0);
        assert_eq!(new.strong_count(), 1);
        assert!(executor.track_write_session("node-b", "session-b").is_err());
        assert!(
            !local
                .peer_handle_sessions()
                .unwrap()
                .contains(&("node-b".into(), "session-b".into()))
        );
    }

    #[test]
    fn expired_peer_session_reaps_only_its_home_handles() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        let peer_file = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("peer"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let local_file = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("local"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let peer_dir = fs.opendir(&ctx, workspace.inode).unwrap();
        let local = fs.require_local().unwrap();
        let access = presented(&test_grant(
            root::root_id_from_name(OsStr::new("job-a")).unwrap(),
        ));
        {
            let slot = local.open_file_handle(peer_file.handle).unwrap();
            let mut slot = slot.lock().unwrap();
            let OpenFileHandle::Local(open) = &mut slot.file else {
                unreachable!()
            };
            open.handle.peer = Some(files::PeerOpenScope {
                node_id: "node-b".to_owned(),
                access: access.clone(),
            });
        }
        {
            let mut state = local.state.lock().unwrap();
            let directory = state.dir_handles.get_mut(&peer_dir).unwrap();
            let OpenLocalDirectory::Local(open) = &mut directory.handle else {
                unreachable!()
            };
            open.peer = Some(files::PeerOpenScope {
                node_id: "node-b".to_owned(),
                access: access.clone(),
            });
        }
        assert!(
            local
                .peer_handle_sessions()
                .unwrap()
                .contains(&("node-b".to_owned(), "session-b".to_owned(),))
        );
        assert_eq!(local.reap_peer_session("node-b", "session-b").unwrap(), 1);
        assert_eq!(
            fs.write(&ctx, peer_file.handle, 0, b"denied")
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE,
        );
        assert_eq!(
            fs.readdir(&ctx, peer_dir, 0, 10).unwrap_err().code(),
            afs_error::NODE_OWNER_STALE_HANDLE,
        );
        assert_eq!(fs.write(&ctx, local_file.handle, 0, b"kept").unwrap(), 4);
        assert_eq!(
            local
                .state
                .lock()
                .unwrap()
                .ensure_peer_session("node-b", &access)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE,
        );
        fs.release(&ctx, local_file.handle).unwrap();
    }

    fn assert_eio(error: &Error) {
        assert_eq!(error.code(), afs_error::IO_OTHER, "{error:?}");
        assert_eq!(crate::error::errno(error), libc::EIO, "{error:?}");
    }

    fn run_strace_injected_child(
        child_env: &str,
        exact_test: &str,
        trace_name: &str,
        inject: &str,
    ) -> String {
        let temp = tempfile::tempdir().unwrap();
        let trace = temp.path().join(trace_name);
        let status = Command::new("strace")
            .arg("-qq")
            .arg("-f")
            .arg("-e")
            .arg("trace=fdatasync,fsync,ftruncate,pwrite64")
            .arg("-e")
            .arg(inject)
            .arg("-o")
            .arg(&trace)
            .env(child_env, "1")
            .arg(env::current_exe().unwrap())
            .arg("--exact")
            .arg(exact_test)
            .arg("--nocapture")
            .status()
            .expect("strace must be installed in the Linux validation environment");
        assert!(status.success(), "trace child failed with {status}");
        fs::read_to_string(&trace).unwrap()
    }

    fn insert_slow_remote_handle(
        fs: &OwnerFs,
        remote: Arc<SlowRemoteFiles>,
        identity_byte: u8,
    ) -> FileHandle {
        let local = fs.require_local().unwrap();
        let root_id = remote.root_id.clone();
        local.state.lock().unwrap().insert_remote_file_handle(
            test_grant(root_id.clone()),
            remote,
            files::RemoteFile {
                root_id,
                owner_node_id: "node-a".to_owned(),
                owner_session_id: "session-a".to_owned(),
                identity: files::FileIdentity(vec![identity_byte]),
                handle: vec![identity_byte],
            },
            false,
            true,
        )
    }

    #[test]
    fn independent_remote_file_handles_write_without_global_owner_lock() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::from_millis(120)));
        let first = insert_slow_remote_handle(&fs, remote.clone(), 1);
        let second = insert_slow_remote_handle(&fs, remote.clone(), 2);
        let fs = Arc::new(fs);
        let start = std::time::Instant::now();

        let left = {
            let fs = fs.clone();
            let ctx = ctx.clone();
            std::thread::spawn(move || fs.write(&ctx, first, 0, b"left").unwrap())
        };
        let right = {
            let fs = fs.clone();
            let ctx = ctx.clone();
            std::thread::spawn(move || fs.write(&ctx, second, 0, b"right").unwrap())
        };

        assert_eq!(left.join().unwrap(), 4);
        assert_eq!(right.join().unwrap(), 5);
        assert_eq!(remote.max_active_writes.load(Ordering::SeqCst), 2);
        assert!(
            start.elapsed() < Duration::from_millis(220),
            "independent handles serialized for {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn release_waits_for_same_handle_and_marks_it_closed() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::from_millis(120)));
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);
        let fs = Arc::new(fs);
        let writer = {
            let fs = fs.clone();
            let ctx = ctx.clone();
            std::thread::spawn(move || fs.write(&ctx, handle, 0, b"same").unwrap())
        };

        let wait_started = std::time::Instant::now();
        while remote.started_writes.load(Ordering::SeqCst) == 0 {
            assert!(
                wait_started.elapsed() < Duration::from_secs(1),
                "remote write did not start"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        let release_start = std::time::Instant::now();
        fs.release(&ctx, handle).unwrap();
        assert_eq!(writer.join().unwrap(), 4);
        assert!(
            release_start.elapsed() >= Duration::from_millis(80),
            "release did not wait for the in-flight same-handle write"
        );
        assert_eq!(remote.release_calls.load(Ordering::SeqCst), 1);

        let error = fs.write(&ctx, handle, 0, b"again").unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    }

    #[test]
    fn remote_write_receives_kernel_killpriv_cause() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        assert_eq!(
            fs.write_with_options(
                &ctx,
                handle,
                0,
                b"data",
                WriteOptions { kill_suidgid: true },
            )
            .unwrap(),
            4
        );
        assert!(remote.last_write_killpriv.load(Ordering::SeqCst));
        fs.release(&ctx, handle).unwrap();
    }

    #[test]
    fn checksum_rejection_does_not_leave_a_fatal_sync_error_on_the_fd() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        remote.reject_checksum_once.store(true, Ordering::SeqCst);
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);
        assert_eq!(
            fs.write(&ctx, handle, 0, b"bad").unwrap_err().code(),
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_CHECKSUM
        );
        assert_eq!(fs.write(&ctx, handle, 0, b"good").unwrap(), 4);
        fs.flush(&ctx, handle).unwrap();
        fs.fsync(&ctx, handle, SyncMode::Full).unwrap();
        assert_eq!(remote.fsync_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remote_unknown_write_fences_the_same_handle_but_releases_it() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        remote.lose_write_reply_once.store(true, Ordering::SeqCst);
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        let unknown = fs.write(&ctx, handle, 0, b"first").unwrap_err();
        assert_eq!(unknown.code(), afs_error::NODE_OWNER_WRITE_UNKNOWN);
        assert_eq!(fs.write(&ctx, handle, 5, b"second").unwrap_err(), unknown);
        assert_eq!(fs.flush(&ctx, handle).unwrap_err(), unknown);
        assert_eq!(fs.fsync(&ctx, handle, SyncMode::Full).unwrap_err(), unknown);
        assert_eq!(remote.started_writes.load(Ordering::SeqCst), 1);
        assert_eq!(remote.flush_calls.load(Ordering::SeqCst), 0);
        assert_eq!(remote.fsync_calls.load(Ordering::SeqCst), 0);

        fs.release(&ctx, handle).unwrap();
        assert_eq!(remote.release_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn home_write_meta_timeout_proves_no_file_mutation() {
        let msg = "Meta validation timed out";
        let timeout = Error::coded(afs_error::CLIENT_DEADLINE_EXCEEDED, msg);
        let status = write_authorization_failure(timeout);
        assert_eq!(
            status.code(),
            afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_TIMEOUT
        );
        assert_eq!(crate::error::errno(&status), libc::ETIMEDOUT);
        let unavailable = Error::coded(afs_error::IO_UNAVAILABLE, "Meta unavailable");
        let status = write_authorization_failure(unavailable);
        assert_eq!(crate::error::errno(&status), libc::EHOSTUNREACH);
        let denied = Error::coded(afs_error::NODE_OWNER_RIGHT_DENIED, "denied");
        assert_eq!(write_authorization_failure(denied.clone()), denied);
    }

    #[tokio::test]
    async fn home_partial_write_and_sync_failure_are_sticky_for_peer() {
        check_home_write_fault(TestHomeWriteFault::Partial, b"da").await;
        check_home_write_fault(TestHomeWriteFault::Sync, b"data").await;
    }

    #[tokio::test]
    async fn home_no_space_leaves_same_peer_handle_writable() {
        check_home_write_fault(TestHomeWriteFault::NoSpace, b"data").await;
    }

    #[tokio::test]
    async fn home_known_write_rejections_preserve_errno_and_peer_handle() {
        for errno in [
            libc::EDQUOT,
            libc::EFBIG,
            libc::EINVAL,
            libc::EBADF,
            libc::EFAULT,
            libc::EINTR,
            libc::EAGAIN,
            libc::EPERM,
        ] {
            check_home_write_fault(TestHomeWriteFault::Rejected(errno), b"data").await;
        }
    }

    #[test]
    fn directory_version_survives_overwriting_an_existing_file_only() {
        let (_temp, fs, ctx) = local_fixture(all_local_rights(), true);
        let root = backend_inode(OWNERFS_ROOT_INODE);
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-a"), 0o755)
            .unwrap()
            .inode;
        let id = root::root_id_from_name(OsStr::new("job-a")).unwrap();
        let roots = fs.root_manager().unwrap();
        let before = roots.directory_version(&id);
        let file = fs
            .create(&ctx, workspace, OsStr::new("file"), 0o600, libc::O_RDWR)
            .unwrap();
        fs.release(&ctx, file.handle).unwrap();
        let version = roots.directory_version(&id);
        assert_ne!(before, version);
        assert_ne!(version, 0);
        let handle = fs
            .open(&ctx, file.entry.inode, libc::O_RDWR | libc::O_TRUNC)
            .unwrap();
        fs.write(&ctx, handle, 0, b"new").unwrap();
        fs.release(&ctx, handle).unwrap();
        assert_eq!(roots.directory_version(&id), version);
        fs.unlink(&ctx, workspace, OsStr::new("file")).unwrap();
        assert_ne!(roots.directory_version(&id), version);
    }

    #[test]
    fn directory_version_requires_live_home_and_stable_namespace() {
        use crate::node::storage::localfs::PATH_METADATA_CALLS;
        use afs_protocol::node_data::{OwnerLookupRequest, RootAccess};

        for (native, enabled) in [(false, false), (true, true), (false, true)] {
            let (_temp, fs, ctx, _disk) =
                native_home_tests::fixture_with_directory_cache(native, enabled);
            let workspace = fs
                .mkdir(
                    &ctx,
                    backend_inode(OWNERFS_ROOT_INODE),
                    OsStr::new("job-a"),
                    0o755,
                )
                .unwrap();
            let local = fs.require_local().unwrap();
            let id = local.record(workspace.inode.value).unwrap().root_id.clone();
            let grant = test_grant(id.clone());
            let executor = fs.peer_executor().unwrap();
            let handler = crate::node::rpc::data::make_owner_files_handler(executor);
            let lookup = |version| {
                handler.lookup(
                    "node-b",
                    OwnerLookupRequest {
                        access: Some(RootAccess {
                            root_id: id.0.clone(),
                            root_epoch: grant.epoch,
                            access_generation: grant.access_generation,
                            holder_node_id: grant.holder_node_id.clone(),
                            home_node_id: grant.home_node_id.clone(),
                            session_id: grant.session_id.clone(),
                            fencing_token: grant.fencing_token.clone(),
                            home_session_id: grant.home_session_id.clone(),
                        }),
                        if_directory_version: version,
                        ..Default::default()
                    },
                )
            };
            let first = lookup(0).unwrap();
            let version = first.directory_version;
            assert!(first.attr.is_some());
            if !enabled {
                assert!(local.roots.directory_change(&id).is_none());
            }
            if native || !enabled {
                assert_eq!(version, 0);
                assert!(lookup(1).unwrap().attr.is_some());
                continue;
            }
            assert_ne!(version, 0);
            let calls = PATH_METADATA_CALLS.get();
            assert!(lookup(version).unwrap().attr.is_none());
            assert_eq!(PATH_METADATA_CALLS.get(), calls);
            let writer = local.roots.enter_root(&id, RootRight::Write).unwrap();
            let second = local.roots.enter_root(&id, RootRight::Write).unwrap();
            drop(writer);
            let during = lookup(version).unwrap();
            assert_eq!(during.directory_version, 0);
            assert!(during.attr.is_some());
            drop(second);
            let refreshed = lookup(version).unwrap();
            assert_ne!(refreshed.directory_version, version);
            assert!(refreshed.attr.is_some());
            fs.mkdir(&ctx, workspace.inode, OsStr::new("child"), 0o755)
                .unwrap();
            let changed = lookup(refreshed.directory_version).unwrap();
            assert!(changed.attr.is_some());
            assert_ne!(changed.directory_version, refreshed.directory_version);
            let handle = fs.opendir(&ctx, workspace.inode).unwrap();
            fs.readdir(&ctx, handle, 0, 16).unwrap();
            fs.releasedir(&ctx, handle).unwrap();
            let listed = lookup(changed.directory_version).unwrap();
            assert!(listed.attr.is_some());
            assert_ne!(listed.directory_version, changed.directory_version);
            local.roots.on_watch_disconnected();
            assert_eq!(
                lookup(listed.directory_version).unwrap_err().code(),
                afs_error::NODE_OWNER_GRANT_UNAVAILABLE
            );
        }
    }

    #[tokio::test]
    async fn directory_version_grpc_revalidates_chmod_rename_and_session_fence() {
        use super::remote::RemoteFiles as _;

        let (_temp, fs, ctx) = local_fixture(all_local_rights(), true);
        let root = backend_inode(OWNERFS_ROOT_INODE);
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-a"), 0o755)
            .unwrap()
            .inode;
        let path = OsStr::new("src");
        let src = fs.mkdir(&ctx, workspace, path, 0o755).unwrap().inode;
        let grant = test_grant(root::root_id_from_name(OsStr::new("job-a")).unwrap());
        let executor = fs.peer_executor().unwrap();
        let (client, server) = start_peer_server_with_executor(executor).await;
        crate::node::bridge::spawn_blocking(move || {
            let root = client.lookup(&grant, OsStr::new(""), None).unwrap();
            let lookup = || client.lookup(&grant, path, Some(&root.identity));
            let original = lookup().unwrap();
            let attr = || client.getattr(&grant, path, Some(&original.identity), None);
            assert_eq!(attr().unwrap(), original);
            fs.setattr(
                &ctx,
                src,
                None,
                &AttributeChange {
                    mode: Some(0o700),
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(attr().unwrap().attributes.mode & 0o777, 0o700);
            fs.rename(
                &ctx,
                workspace,
                path,
                workspace,
                OsStr::new("old"),
                RenameFlags(0),
            )
            .unwrap();
            assert_eq!(lookup().unwrap_err().code(), afs_error::IO_NOT_FOUND);
            fs.mkdir(&ctx, workspace, path, 0o755).unwrap();
            assert_eq!(
                attr().unwrap_err().code(),
                afs_error::NODE_OWNER_STALE_HANDLE
            );
            assert_ne!(lookup().unwrap().identity, original.identity);
            fs.root_manager()
                .unwrap()
                .fence_peer_session("node-b", "session-b")
                .unwrap();
            assert_eq!(
                lookup().unwrap_err().code(),
                afs_error::NODE_OWNER_INVALID_GRANT
            );
        })
        .await
        .unwrap();
        server.abort();
    }

    async fn start_peer_server(
        fs: &OwnerFs,
    ) -> (
        crate::node::rpc::peer::OwnerPeerClient,
        tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    ) {
        start_peer_server_with_executor(fs.peer_executor().unwrap()).await
    }

    async fn start_peer_server_with_executor(
        executor: OwnerFsPeerExecutor,
    ) -> (
        crate::node::rpc::peer::OwnerPeerClient,
        tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    ) {
        use crate::node::rpc::{
            data::{
                PeerAuthenticator, make_owner_files_handler, make_owner_files_server_with_handler,
            },
            peer::owner_files_client_from_channel_with_runtime,
        };

        struct TestPeer;

        impl PeerAuthenticator for TestPeer {
            fn authenticate(&self, _: Option<&[u8]>, _: Option<&str>) -> Result<String> {
                Ok("node-b".into())
            }
        }

        let handler = make_owner_files_handler(executor);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(make_owner_files_server_with_handler(
                    handler,
                    Arc::new(TestPeer),
                ))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let client = owner_files_client_from_channel_with_runtime(
            channel,
            tokio::runtime::Handle::current(),
        );
        (client, server)
    }

    async fn check_home_write_fault(fault: TestHomeWriteFault, expected: &[u8]) {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
        let local = fs.require_local().unwrap();
        let parent = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(parent.root_id.clone());
        let access = presented(&grant);
        let path = OsStr::new("file");
        let created = local
            .peer_create_with_options(
                &ctx,
                "node-b",
                &access,
                path,
                libc::O_RDWR | libc::O_SYNC,
                0o600,
                &parent.identity,
                OpenOptions::default(),
            )
            .unwrap();
        let remote = created.file;
        let handle = decode_file_handle(&remote).unwrap();
        let slot = local.open_file_handle(handle).unwrap();
        {
            let mut slot = slot.lock().unwrap();
            let OpenFileHandle::Local(open) = &mut slot.file else {
                unreachable!()
            };
            open.test_write_fault = Some(fault);
        }
        let (client, server) = start_peer_server(&fs).await;
        let (_caller_temp, caller, caller_ctx) = fixture();
        let caller_handle = caller
            .require_local()
            .unwrap()
            .state
            .lock()
            .unwrap()
            .insert_remote_file_handle(grant, Arc::new(client), remote, false, true);
        crate::node::bridge::spawn_blocking(move || {
            let before = caller
                .write(&caller_ctx, caller_handle, u64::MAX, b"data")
                .unwrap_err();
            assert_eq!(before.code(), afs_error::IO_INVALID);
            let error = caller
                .write(&caller_ctx, caller_handle, 0, b"data")
                .unwrap_err();
            if let Some(errno) = fault.rejected_errno() {
                assert_eq!(crate::error::errno(&error), errno);
                assert_eq!(
                    caller
                        .write(&caller_ctx, caller_handle, 0, b"data")
                        .unwrap(),
                    4
                );
                caller.flush(&caller_ctx, caller_handle).unwrap();
                caller
                    .fsync(&caller_ctx, caller_handle, SyncMode::Full)
                    .unwrap();
            } else {
                assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_UNKNOWN);
                assert_eq!(
                    caller
                        .write(&caller_ctx, caller_handle, 4, b"tail")
                        .unwrap_err(),
                    error
                );
                assert_eq!(caller.flush(&caller_ctx, caller_handle).unwrap_err(), error);
                assert_eq!(
                    caller
                        .fsync(&caller_ctx, caller_handle, SyncMode::Full)
                        .unwrap_err(),
                    error
                );
            }
            caller.release(&caller_ctx, caller_handle).unwrap();
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while local.open_file_handle(handle).is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("client release must remove the Home handle");
        {
            let slot = slot.lock().unwrap();
            let OpenFileHandle::Local(open) = &slot.file else {
                unreachable!()
            };
            assert_eq!(
                open.test_write_attempts,
                if fault.rejected_errno().is_some() {
                    2
                } else {
                    1
                }
            );
            let mut data = [0; 8];
            let len = open.handle.file.read_at(0, &mut data).unwrap();
            assert_eq!(&data[..len], expected);
        }
        server.abort();
    }

    #[test]
    fn remote_flush_runs_once_after_write_and_release_only_cleans_up() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        fs.flush(&ctx, handle).unwrap();
        assert_eq!(remote.flush_calls.load(Ordering::SeqCst), 0);

        assert_eq!(fs.write(&ctx, handle, 0, b"data").unwrap(), 4);
        fs.flush(&ctx, handle).unwrap();
        fs.flush(&ctx, handle).unwrap();
        assert_eq!(remote.flush_calls.load(Ordering::SeqCst), 1);

        fs.release(&ctx, handle).unwrap();
        assert_eq!(remote.release_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remote_resize_only_marks_handle_dirty_for_flush() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        fs.setattr_with_options(
            &ctx,
            backend_inode(42),
            Some(handle),
            &AttributeChange {
                size: Some(8192),
                ..AttributeChange::default()
            },
            SetAttrOptions::default(),
        )
        .unwrap();
        assert_eq!(remote.setattr_calls.load(Ordering::SeqCst), 1);

        fs.flush(&ctx, handle).unwrap();
        assert_eq!(remote.flush_calls.load(Ordering::SeqCst), 1);

        fs.release(&ctx, handle).unwrap();
    }

    #[test]
    fn remote_resize_flush_error_is_retained_by_caller_handle() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        remote.fail_flush_once.store(true, Ordering::SeqCst);
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        fs.setattr_with_options(
            &ctx,
            backend_inode(42),
            Some(handle),
            &AttributeChange {
                size: Some(8192),
                ..AttributeChange::default()
            },
            SetAttrOptions::default(),
        )
        .unwrap();
        assert_eq!(remote.setattr_calls.load(Ordering::SeqCst), 1);

        let first = fs.flush(&ctx, handle).unwrap_err();
        assert_eq!(first.code(), afs_error::IO_OTHER);
        let second = fs.flush(&ctx, handle).unwrap_err();
        assert_eq!(second.code(), afs_error::IO_OTHER);
        assert_eq!(remote.flush_calls.load(Ordering::SeqCst), 1);

        fs.release(&ctx, handle).unwrap();
    }

    #[test]
    fn remote_flush_hard_error_is_retained_by_caller_handle() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        remote.fail_flush_once.store(true, Ordering::SeqCst);
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        assert_eq!(fs.write(&ctx, handle, 0, b"data").unwrap(), 4);
        let first = fs.flush(&ctx, handle).unwrap_err();
        assert_eq!(first.code(), afs_error::IO_OTHER);
        let second = fs.flush(&ctx, handle).unwrap_err();
        assert_eq!(second.code(), afs_error::IO_OTHER);
        assert_eq!(remote.flush_calls.load(Ordering::SeqCst), 1);

        fs.release(&ctx, handle).unwrap();
        assert_eq!(remote.release_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remote_fsync_hard_error_is_retained_by_caller_handle() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let remote = Arc::new(SlowRemoteFiles::new(root_id, Duration::ZERO));
        remote.fail_fsync_once.store(true, Ordering::SeqCst);
        let handle = insert_slow_remote_handle(&fs, remote.clone(), 1);

        let first = fs.fsync(&ctx, handle, SyncMode::Full).unwrap_err();
        assert_eq!(first.code(), afs_error::IO_OTHER);
        let second = fs.fsync(&ctx, handle, SyncMode::DataOnly).unwrap_err();
        assert_eq!(second.code(), afs_error::IO_OTHER);
        assert_eq!(remote.fsync_calls.load(Ordering::SeqCst), 1);

        fs.release(&ctx, handle).unwrap();
        assert_eq!(remote.release_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remote_lookup_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };

        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let child = fs
            .lookup(&ctx, workspace.inode, OsStr::new("a.txt"))
            .unwrap();

        assert_eq!(child.attributes.kind, FileKind::Regular);
        assert!(remote.restarted.load(Ordering::SeqCst));
        assert_eq!(meta.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(remote.lookup_calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn remote_open_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let identity = files::FileIdentity(vec![1]);
        let child_inode = {
            let local = fs.require_local().unwrap();
            let mut state = local.state.lock().unwrap();
            state.inode_for_path(
                root_id,
                StoragePath::new("a.txt").unwrap(),
                identity,
                test_attrs(FileKind::Regular),
                FileKind::Regular,
            )
        };
        assert_eq!(workspace.attributes.kind, FileKind::Directory);

        let handle = fs
            .open(&ctx, backend_inode(child_inode), libc::O_RDONLY)
            .unwrap();

        assert!(remote.restarted.load(Ordering::SeqCst));
        assert_eq!(meta.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(remote.open_calls.load(Ordering::SeqCst), 2);
        fs.release(&ctx, handle).unwrap();
    }

    /// Root lookup caches the Home grant without touching a child path, so the
    /// following write starts from a grant the (now restarted) Home rejects.
    fn stale_remote_write_fixture() -> (
        tempfile::TempDir,
        OwnerFs,
        RequestContext,
        Arc<RestartingRemoteMeta>,
        Arc<RestartingRemoteFiles>,
        RootId,
        Entry,
    ) {
        let (temp, fs, ctx, meta, remote, root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        assert_eq!(workspace.attributes.kind, FileKind::Directory);
        assert_eq!(meta.acquire_calls.load(Ordering::SeqCst), 1);
        assert!(!remote.restarted.load(Ordering::SeqCst));
        (temp, fs, ctx, meta, remote, root_id, workspace)
    }

    fn seed_remote_child(fs: &OwnerFs, root_id: &RootId, name: &str) -> BackendInode {
        let local = fs.require_local().unwrap();
        let mut state = local.state.lock().unwrap();
        let epoch = state
            .inodes
            .values()
            .find(|record| &record.root_id == root_id)
            .and_then(|record| record.epoch);
        backend_inode(state.inode_for_path_in_epoch(
            root_id.clone(),
            StoragePath::new(name).unwrap(),
            files::FileIdentity(vec![1]),
            test_attrs(FileKind::Regular),
            FileKind::Regular,
            epoch,
        ))
    }

    fn assert_home_executed_write_once(
        meta: &RestartingRemoteMeta,
        remote: &RestartingRemoteFiles,
    ) {
        assert!(remote.restarted.load(Ordering::SeqCst));
        assert_eq!(meta.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 1);
    }

    /// Pauses the next accepted write until the test releases it.
    fn install_write_gate(
        remote: &RestartingRemoteFiles,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (started, started_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        *remote.write_gate.lock().unwrap() = Some(WriteGate {
            started,
            release: release_rx,
        });
        (started_rx, release)
    }

    #[test]
    fn remote_write_setattr_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, root_id, _workspace) = stale_remote_write_fixture();
        let inode = seed_remote_child(&fs, &root_id, "a.txt");

        fs.setattr(
            &ctx,
            inode,
            None,
            &AttributeChange {
                size: Some(7),
                ..AttributeChange::default()
            },
        )
        .unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_create_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("new"),
                0o644,
                libc::O_WRONLY,
            )
            .unwrap();

        assert_eq!(created.entry.attributes.kind, FileKind::Regular);
        assert_home_executed_write_once(&meta, &remote);
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn remote_write_mkdir_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        let entry = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap();

        assert_eq!(entry.attributes.kind, FileKind::Directory);
        assert_home_executed_write_once(&meta, &remote);
    }

    /// `GRANT_UNAVAILABLE` means Home refused the root before any side effect,
    /// so the entry node replays the write once, exactly like an invalid grant.
    #[test]
    fn remote_write_replays_a_grant_unavailable_rejection() {
        let (_temp, fs, ctx, _meta, remote, _root_id, workspace) = stale_remote_write_fixture();
        // The Home session changed without a new incarnation, so the grant
        // refreshed by the retry is accepted and only the injected rejection
        // drives the replay.
        remote.restarted.store(true, Ordering::SeqCst);
        remote
            .fail_write_unavailable_once
            .store(true, Ordering::SeqCst);

        let entry = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap();

        assert_eq!(entry.attributes.kind, FileKind::Directory);
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remote_write_mknod_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        fs.mknod(
            &ctx,
            workspace.inode,
            OsStr::new("fifo"),
            SpecialFileKind::Fifo,
            0o644,
        )
        .unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_unlink_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        fs.unlink(&ctx, workspace.inode, OsStr::new("a.txt"))
            .unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_rmdir_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        fs.rmdir(&ctx, workspace.inode, OsStr::new("dir")).unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_rename_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        fs.rename(
            &ctx,
            workspace.inode,
            OsStr::new("a.txt"),
            workspace.inode,
            OsStr::new("b.txt"),
            RenameFlags(0),
        )
        .unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_symlink_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();

        fs.symlink(
            &ctx,
            workspace.inode,
            OsStr::new("link"),
            OsStr::new("a.txt"),
        )
        .unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_link_refreshes_cached_grant_after_home_restart() {
        let (_temp, fs, ctx, meta, remote, root_id, workspace) = stale_remote_write_fixture();
        let inode = seed_remote_child(&fs, &root_id, "a.txt");

        fs.link(&ctx, inode, workspace.inode, OsStr::new("hard"))
            .unwrap();

        assert_home_executed_write_once(&meta, &remote);
    }

    #[test]
    fn remote_write_does_not_replay_unknown_connection_outcome() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();
        remote
            .fail_write_connection_once
            .store(true, Ordering::SeqCst);

        let error = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap_err();

        assert_eq!(error.code(), afs_error::CLIENT_CONNECTION_UNAVAILABLE);
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 0);
        assert!(!remote.restarted.load(Ordering::SeqCst));
        assert_eq!(meta.acquire_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn remote_write_returns_not_found_when_root_disappeared() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();
        meta.root_removed.store(true, Ordering::SeqCst);

        let error = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_VFS_NOT_FOUND);
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn remote_write_does_not_replay_into_a_recreated_root() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();
        meta.recreate();

        let error = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 0);
        assert_eq!(meta.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            fs.getattr(&ctx, workspace.inode, None).unwrap_err().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
    }

    #[test]
    fn remote_read_does_not_refresh_into_a_recreated_root() {
        let (_temp, fs, ctx, meta, _remote, _root_id, workspace) = stale_remote_write_fixture();
        meta.recreate();

        let error = fs
            .lookup(&ctx, workspace.inode, OsStr::new("child"))
            .unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert_eq!(
            fs.getattr(&ctx, workspace.inode, None).unwrap_err().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
    }

    /// The old inode stays bound to its incarnation even after a concurrent
    /// refresh publishes the new grant.
    #[test]
    fn remote_write_does_not_use_a_new_epoch_grant_for_an_old_inode() {
        let (_temp, fs, ctx, meta, remote, _root_id, workspace) = stale_remote_write_fixture();
        meta.recreate();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        // A concurrent lookup publishes the new incarnation first.
        let fresh = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();

        let error = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 0);
        assert_ne!(fresh.inode.value, workspace.inode.value);
    }

    /// Dropping the stale incarnation must not drop records that a concurrent
    /// lookup already published for the new one.
    #[test]
    fn stale_write_cleanup_keeps_a_newer_incarnation() {
        let (_temp, fs, ctx, meta, remote, root_id, workspace) = stale_remote_write_fixture();
        let local = fs.require_local().unwrap();
        let cached_old = local
            .remote_roots
            .lock()
            .unwrap()
            .get(&root_id)
            .cloned()
            .expect("fixture caches the first grant");
        meta.recreate();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let fresh = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        // A request that started earlier can still restore the previous grant.
        local
            .remote_roots
            .lock()
            .unwrap()
            .insert(root_id.clone(), cached_old);

        let error = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("dir"), 0o755)
            .unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        // Observing the new incarnation already retired the old record, so the
        // stale request stops at the index and never reaches Home.
        assert_eq!(remote.write_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 0);
        assert!(local.record(fresh.inode.value).is_ok());
        assert!(local.record(workspace.inode.value).is_err());
        assert_eq!(
            local
                .state
                .lock()
                .unwrap()
                .paths
                .get(&(root_id, StoragePath::root())),
            Some(&fresh.inode.value)
        );
        assert_ne!(fresh.inode.value, workspace.inode.value);
    }

    /// A lagging grant published after the new incarnation is in place must be
    /// refreshed, not taken as proof that the new records are stale.
    #[test]
    fn newer_incarnation_survives_a_lagging_grant_cache() {
        let (_temp, fs, ctx, meta, remote, root_id, workspace) = stale_remote_write_fixture();
        let local = fs.require_local().unwrap();
        let cached_old = local
            .remote_roots
            .lock()
            .unwrap()
            .get(&root_id)
            .cloned()
            .expect("fixture caches the first grant");
        meta.recreate();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let fresh = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        assert_ne!(fresh.inode.value, workspace.inode.value);

        // Write path: the paused request publishes the superseded grant late.
        local
            .remote_roots
            .lock()
            .unwrap()
            .insert(root_id.clone(), cached_old.clone());
        let entry = fs
            .mkdir(&ctx, fresh.inode, OsStr::new("dir"), 0o755)
            .unwrap();

        assert_eq!(entry.attributes.kind, FileKind::Directory);
        assert!(local.record(fresh.inode.value).is_ok());
        assert_eq!(
            local
                .remote_roots
                .lock()
                .unwrap()
                .get(&root_id)
                .map(|remote| remote.grant.epoch),
            Some(2)
        );

        // Read path: the same lagging cache must refresh as well.
        local
            .remote_roots
            .lock()
            .unwrap()
            .insert(root_id, cached_old);
        fs.lookup(&ctx, fresh.inode, OsStr::new("child")).unwrap();
        assert!(local.record(fresh.inode.value).is_ok());
        assert_eq!(remote.write_executions.load(Ordering::SeqCst), 1);
    }

    /// A create reply from the replaced incarnation must not rebind a path the
    /// new incarnation already owns.
    #[test]
    fn delayed_create_reply_keeps_the_new_path_index() {
        let (_temp, fs, ctx, meta, remote, root_id, workspace) = stale_remote_write_fixture();
        let fs = Arc::new(fs);
        let (started, release) = install_write_gate(&remote);
        let parent = workspace.inode;
        let worker = {
            let fs = fs.clone();
            let ctx = ctx.clone();
            std::thread::spawn(move || fs.mkdir(&ctx, parent, OsStr::new("x"), 0o755))
        };
        started
            .recv_timeout(Duration::from_secs(5))
            .expect("old incarnation write started");

        meta.recreate();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let current = {
            let local = fs.require_local().unwrap();
            backend_inode(local.state.lock().unwrap().inode_for_path_in_epoch(
                root_id.clone(),
                StoragePath::new("x").unwrap(),
                files::FileIdentity(vec![21]),
                test_attrs(FileKind::Regular),
                FileKind::Regular,
                Some(2),
            ))
        };

        release.send(()).unwrap();
        let outcome = worker.join().unwrap();
        let local = fs.require_local().unwrap();
        let state = local.state.lock().unwrap();
        assert_eq!(
            state
                .paths
                .get(&(root_id, StoragePath::new("x").unwrap()))
                .copied(),
            Some(current.value)
        );
        assert_eq!(state.inodes.get(&current.value).unwrap().epoch, Some(2));
        let error = outcome.unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    }

    /// A rename reply from the replaced incarnation must not move the paths the
    /// new incarnation already owns.
    #[test]
    fn delayed_rename_reply_keeps_the_new_path_index() {
        let (_temp, fs, ctx, meta, remote, root_id, workspace) = stale_remote_write_fixture();
        seed_remote_child(&fs, &root_id, "a");
        let fs = Arc::new(fs);
        let (started, release) = install_write_gate(&remote);
        let parent = workspace.inode;
        let worker = {
            let fs = fs.clone();
            let ctx = ctx.clone();
            std::thread::spawn(move || {
                fs.rename(
                    &ctx,
                    parent,
                    OsStr::new("a"),
                    parent,
                    OsStr::new("b"),
                    RenameFlags(0),
                )
            })
        };
        started
            .recv_timeout(Duration::from_secs(5))
            .expect("old incarnation rename started");

        meta.recreate();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let (new_a, new_b) = {
            let local = fs.require_local().unwrap();
            let mut state = local.state.lock().unwrap();
            (
                state.inode_for_path_in_epoch(
                    root_id.clone(),
                    StoragePath::new("a").unwrap(),
                    files::FileIdentity(vec![21]),
                    test_attrs(FileKind::Regular),
                    FileKind::Regular,
                    Some(2),
                ),
                state.inode_for_path_in_epoch(
                    root_id.clone(),
                    StoragePath::new("b").unwrap(),
                    files::FileIdentity(vec![22]),
                    test_attrs(FileKind::Regular),
                    FileKind::Regular,
                    Some(2),
                ),
            )
        };

        release.send(()).unwrap();
        let outcome = worker.join().unwrap();
        let local = fs.require_local().unwrap();
        let state = local.state.lock().unwrap();
        assert_eq!(
            state
                .paths
                .get(&(root_id.clone(), StoragePath::new("a").unwrap()))
                .copied(),
            Some(new_a)
        );
        assert_eq!(
            state
                .paths
                .get(&(root_id, StoragePath::new("b").unwrap()))
                .copied(),
            Some(new_b)
        );
        let error = outcome.unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    }

    #[test]
    fn remote_directory_close_releases_home_handle() {
        let (_temp, fs, ctx, _meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let handle = fs.opendir(&ctx, workspace.inode).unwrap();
        assert_eq!(remote.opendir_calls.load(Ordering::SeqCst), 1);

        fs.releasedir(&ctx, handle).unwrap();

        assert_eq!(remote.releasedir_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            remote.releasedir_handles.lock().unwrap().as_slice(),
            &[vec![1u8]]
        );
        let error = fs.releasedir(&ctx, handle).unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert_eq!(remote.releasedir_calls.load(Ordering::SeqCst), 1);
    }

    /// 返回 `(root_names 中有该名字, remote_roots 中有该 root 的 grant)`。
    fn entry_knows_workspace(fs: &OwnerFs, root_id: &RootId, name: &str) -> (bool, bool) {
        let local = fs.require_local().unwrap();
        (
            local
                .state
                .lock()
                .unwrap()
                .root_names
                .contains_key(OsStr::new(name)),
            local.remote_roots.lock().unwrap().contains_key(root_id),
        )
    }

    #[test]
    fn remote_workspace_rmdir_from_non_home_entry_forwards_to_home_and_forgets_root() {
        // Issue #88: deleting a workspace through a non-Home entry must reach
        // Home instead of failing locally with an EBUSY-mapped grant error.
        let (_temp, fs, ctx, meta, remote, root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        assert_eq!(entry_knows_workspace(&fs, &root_id, "job-42"), (true, true));

        fs.rmdir(&ctx, root, OsStr::new("job-42")).unwrap();

        assert_eq!(remote.rmdir_root_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            remote.rmdir_root_expected.lock().unwrap().as_ref(),
            Some(&remote.entry(FileKind::Directory).identity)
        );
        assert_eq!(
            entry_knows_workspace(&fs, &root_id, "job-42"),
            (false, false)
        );

        // The forgotten grant sends the next lookup to Meta, which no longer has it.
        meta.root_removed.store(true, Ordering::SeqCst);
        let error = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap_err();
        assert_eq!(crate::error::errno(&error), libc::ENOENT);
    }

    #[test]
    fn remote_workspace_rmdir_failure_is_not_replayed_and_keeps_entry_state() {
        for (code, errno) in [
            (afs_error::IO_DIRECTORY_NOT_EMPTY, libc::ENOTEMPTY),
            (afs_error::CLIENT_CONNECTION_UNAVAILABLE, libc::EHOSTUNREACH),
            (afs_error::CLIENT_DEADLINE_EXCEEDED, libc::ETIMEDOUT),
            // Meta 仍有该 root：授权错误不能当成已删除。
            (afs_error::NODE_OWNER_GRANT_UNAVAILABLE, libc::EHOSTUNREACH),
        ] {
            let (_temp, fs, ctx, _meta, remote, root_id) = remote_fixture();
            let root = BackendInode {
                value: OWNERFS_ROOT_INODE,
            };
            fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
            *remote.rmdir_root_error.lock().unwrap() = Some(code);

            let error = fs.rmdir(&ctx, root, OsStr::new("job-42")).unwrap_err();

            assert_eq!(error.code(), code);
            assert_eq!(crate::error::errno(&error), errno);
            assert_eq!(remote.rmdir_root_calls.load(Ordering::SeqCst), 1);
            assert_eq!(entry_knows_workspace(&fs, &root_id, "job-42"), (true, true));
        }
    }

    #[test]
    fn remote_workspace_rmdir_already_gone_on_home_forgets_root() {
        // (Home 返回的错误, Meta 是否已无该 root)。root 已从 Home 缓存移除时，
        // validate_peer 先返回 GRANT_UNAVAILABLE；NOT_FOUND 只出现在校验之后的窄窗口。
        for (code, removed_from_meta) in [
            (afs_error::NODE_OWNER_GRANT_UNAVAILABLE, true),
            (afs_error::CLIENT_DEADLINE_EXCEEDED, true),
            (afs_error::NODE_VFS_NOT_FOUND, false),
        ] {
            let (_temp, fs, ctx, meta, remote, root_id) = remote_fixture();
            let root = BackendInode {
                value: OWNERFS_ROOT_INODE,
            };
            fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
            *remote.rmdir_root_error.lock().unwrap() = Some(code);
            meta.root_removed.store(removed_from_meta, Ordering::SeqCst);

            let error = fs.rmdir(&ctx, root, OsStr::new("job-42")).unwrap_err();

            assert_eq!(error.code(), afs_error::NODE_VFS_NOT_FOUND);
            assert_eq!(crate::error::errno(&error), libc::ENOENT);
            assert_eq!(remote.rmdir_root_calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                entry_knows_workspace(&fs, &root_id, "job-42"),
                (false, false)
            );
        }
    }

    #[test]
    fn remote_workspace_rmdir_reply_after_same_name_recreate_keeps_new_version() {
        // Home 已生成删除成功的回复，入口清理之前同名 workspace 已重建，本机也已有新版本
        // 的记录（例如本机成为新 Home 后处理的 peer 请求）。入口只能清除被删版本。
        let (_temp, fs, ctx, _meta, remote, root_id) = remote_fixture();
        let fs = Arc::new(fs);
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let old_identity = remote.entry(FileKind::Directory).identity;
        let attributes = remote.entry(FileKind::Directory).attributes;
        let new_identity = files::FileIdentity(vec![0xab]);
        // 被删版本的子项：一个已 unlink（路径已解绑、记录仍在），一个仍挂在路径上。
        {
            let mut state = fs.require_local().unwrap().state.lock().unwrap();
            for (name, id) in [("old-unlinked", 0x01), ("old-attached", 0x02)] {
                state.inode_for_path(
                    root_id.clone(),
                    StoragePath::root()
                        .join_component(OsStr::new(name))
                        .unwrap(),
                    files::FileIdentity(vec![id]),
                    attributes.clone(),
                    FileKind::Regular,
                );
            }
            state.remove_path(
                &root_id,
                StoragePath::root()
                    .join_component(OsStr::new("old-unlinked"))
                    .unwrap(),
            );
        }
        let child = StoragePath::root()
            .join_component(OsStr::new("new-file"))
            .unwrap();
        let weak = Arc::downgrade(&fs);
        let (hook_root, hook_identity, hook_child) =
            (root_id.clone(), new_identity.clone(), child.clone());
        *remote.rmdir_root_hook.lock().unwrap() = Some(Box::new(move || {
            let fs = weak.upgrade().unwrap();
            let mut state = fs.require_local().unwrap().state.lock().unwrap();
            state.insert_root(
                "job-42".into(),
                hook_root.clone(),
                hook_identity,
                attributes.clone(),
                None,
            );
            state.inode_for_path(
                hook_root.clone(),
                hook_child,
                files::FileIdentity(vec![0xcd]),
                attributes.clone(),
                FileKind::Regular,
            );
            // 新版本中已 unlink、但可能仍被打开的文件，也必须保留。
            let unlinked = StoragePath::root()
                .join_component(OsStr::new("new-unlinked"))
                .unwrap();
            state.inode_for_path(
                hook_root.clone(),
                unlinked.clone(),
                files::FileIdentity(vec![0xce]),
                attributes,
                FileKind::Regular,
            );
            state.remove_path(&hook_root, unlinked);
        }));

        fs.rmdir(&ctx, root, OsStr::new("job-42")).unwrap();

        assert_eq!(remote.rmdir_root_calls.load(Ordering::SeqCst), 1);
        let local = fs.require_local().unwrap();
        let state = local.state.lock().unwrap();
        let inode = state.root_names[OsStr::new("job-42")];
        assert_eq!(state.inodes[&inode].identity, new_identity);
        assert!(state.paths.contains_key(&(root_id.clone(), child)));
        let mut identities: Vec<_> = state
            .inodes
            .values()
            .filter(|record| record.root_id == root_id)
            .map(|record| record.identity.clone())
            .collect();
        identities.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(
            identities,
            [
                new_identity.clone(),
                files::FileIdentity(vec![0xcd]),
                files::FileIdentity(vec![0xce]),
            ]
        );
        assert!(!identities.contains(&old_identity));
        drop(state);
        assert!(!local.remote_roots.lock().unwrap().contains_key(&root_id));
    }

    #[test]
    fn remote_workspace_rmdir_reclaims_child_records_across_rounds() {
        // 非 Home 入口反复“创建文件 → 清空 → 删除 workspace → 同名创建”，
        // 被删版本的子项记录必须随删除回收，记录数不随轮数增长。
        let (_temp, fs, ctx, _meta, remote, root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let attributes = remote.entry(FileKind::Regular).attributes;
        for round in 0..3_u8 {
            fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
            {
                let mut state = fs.require_local().unwrap().state.lock().unwrap();
                let child = StoragePath::root()
                    .join_component(OsStr::new("file"))
                    .unwrap();
                state.inode_for_path(
                    root_id.clone(),
                    child.clone(),
                    files::FileIdentity(vec![0x10, round]),
                    attributes.clone(),
                    FileKind::Regular,
                );
                state.remove_path(&root_id, child);
            }

            fs.rmdir(&ctx, root, OsStr::new("job-42")).unwrap();

            let state = fs.require_local().unwrap().state.lock().unwrap();
            assert!(state.inodes.is_empty(), "round {round}");
            assert!(state.paths.is_empty() && state.root_names.is_empty());
            assert!(state.identities.is_empty() && state.identity_members.is_empty());
        }
    }

    #[test]
    fn remote_result_arriving_after_workspace_cleanup_is_rejected() {
        // 子项查询在旧版本上发出，Home 已生成回复；回复到达前该版本已被删除并清理，
        // 之后又同名重建。迟到的结果不能发布成记录，否则无法按版本回收。
        let (_temp, fs, ctx, _meta, remote, root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let parent = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let local = fs.require_local().unwrap();
        let old_version = local.record(parent.inode.value).unwrap().version;
        let child = StoragePath::root()
            .join_component(OsStr::new("late"))
            .unwrap();
        let late = files::OwnerEntry {
            root_id: root_id.clone(),
            identity: files::FileIdentity(vec![0x20]),
            attributes: remote.entry(FileKind::Regular).attributes,
        };

        fs.rmdir(&ctx, root, OsStr::new("job-42")).unwrap();

        // 清理之后到达：本机已没有该版本的根目录记录。
        let error = local
            .insert_remote_entry(&old_version, child.clone(), late.clone(), 1)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert!(local.state.lock().unwrap().inodes.is_empty());

        // 同名重建之后到达：根目录记录已属于新版本，旧版本的结果同样拒绝，
        // 新版本的结果正常发布并标记为新版本。
        let new_version = files::FileIdentity(vec![0xab]);
        local.state.lock().unwrap().insert_root(
            "job-42".into(),
            root_id.clone(),
            new_version.clone(),
            remote.entry(FileKind::Directory).attributes,
            None,
        );
        let error = local
            .insert_remote_entry(&old_version, child.clone(), late.clone(), 1)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert_eq!(local.state.lock().unwrap().inodes.len(), 1);
        let inode = local
            .insert_remote_entry(&new_version, child, late, 1)
            .unwrap();
        assert_eq!(local.record(inode).unwrap().version, new_version);
    }

    /// Home-side fixture: a real local workspace and the access a peer presents.
    fn peer_rmdir_root_fixture(
        rights: Vec<RootRight>,
    ) -> (
        tempfile::TempDir,
        OwnerFs,
        RequestContext,
        RootId,
        files::FileIdentity,
        PresentedRootAccess,
    ) {
        let (temp, fs, ctx) = fixture_with_rights(rights);
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-rmdir"), 0o755)
            .unwrap();
        let record = fs
            .require_local()
            .unwrap()
            .record(workspace.inode.value)
            .unwrap();
        let (root_id, identity) = (record.root_id.clone(), record.identity.clone());
        let mut grant = test_grant(root_id.clone());
        grant.epoch = fs
            .require_local()
            .unwrap()
            .roots
            .lookup_root_location(&root_id)
            .unwrap()
            .unwrap()
            .epoch;
        let access = presented(&grant);
        // 删除挂载根下的目录需要 root 调用者（挂载根属 root、0755），与本机 FUSE 一致。
        let ctx = RequestContext {
            uid: 0,
            gid: 0,
            ..ctx
        };
        (temp, fs, ctx, root_id, identity, access)
    }

    fn home_data_dir(temp: &tempfile::TempDir, fs: &OwnerFs, id: &RootId) -> std::path::PathBuf {
        let data_dir = fs
            .require_local()
            .unwrap()
            .roots
            .local_root_data_dir(id)
            .unwrap()
            .unwrap()
            .0;
        temp.path().join(data_dir.as_path())
    }

    fn assert_workspace_untouched(fs: &OwnerFs, data_dir: &std::path::Path, id: &RootId) {
        let roots = &fs.require_local().unwrap().roots;
        assert!(data_dir.is_dir());
        assert!(roots.lookup_root_location(id).unwrap().is_some());
        assert!(roots.enter_root(id, RootRight::Lookup).is_ok());
    }

    /// 判空之后、物理目录删除之前有新写入（例如 outlet 客户端直连原生目录）时，
    /// ENOTEMPTY 必须回滚：workspace 保持可用，清空后重试可以删除。
    #[test]
    fn rmdir_root_rolls_back_when_directory_fills_after_empty_check() {
        let (temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-rollback"), 0o755)
            .unwrap();
        let local = fs.require_local().unwrap();
        let record = local.record(workspace.inode.value).unwrap();
        let (root_id, identity) = (record.root_id.clone(), record.identity.clone());
        let (data_dir, epoch) = local.roots.local_root_data_dir(&root_id).unwrap().unwrap();
        let data_dir = temp.path().join(data_dir.as_path());

        // 模拟 outlet 写者：直接写原生目录，绕过 FUSE 与授权。
        fs::write(data_dir.join("payload"), b"x").unwrap();
        let error = local
            .delete_local_root(&root_id, Some(epoch), Some(&identity), false)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);

        // 回滚：名字仍可 lookup，授权与 Meta 记录仍在。
        assert!(fs.lookup(&ctx, root, OsStr::new("job-rollback")).is_ok());
        assert!(local.roots.enter_root(&root_id, RootRight::Lookup).is_ok());
        assert!(
            local
                .roots
                .lookup_root_location(&root_id)
                .unwrap()
                .is_some()
        );

        // 写入方退出后重试成功。
        fs::remove_file(data_dir.join("payload")).unwrap();
        fs.rmdir(&ctx, root, OsStr::new("job-rollback")).unwrap();
        assert!(fs.lookup(&ctx, root, OsStr::new("job-rollback")).is_err());
    }

    #[test]
    fn peer_rmdir_root_deletes_empty_workspace_on_home() {
        let (temp, fs, ctx, root_id, identity, access) =
            peer_rmdir_root_fixture(all_local_rights());
        let data_dir = home_data_dir(&temp, &fs, &root_id);

        fs.peer_executor()
            .unwrap()
            .rmdir_root(&ctx, "node-b", &access, &identity)
            .unwrap();

        let roots = &fs.require_local().unwrap().roots;
        assert!(!data_dir.exists());
        assert!(roots.lookup_root_location(&root_id).unwrap().is_none());
        assert!(roots.cached_local_roots().unwrap().is_empty());
        let catalog_records = fs::read_dir(temp.path().join(".ownerfs-roots"))
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().extension() == Some(OsStr::new("json")))
            .count();
        assert_eq!(catalog_records, 0);
        assert_eq!(
            entry_knows_workspace(&fs, &root_id, "job-peer-rmdir"),
            (false, false)
        );
        let mount_root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let error = fs
            .lookup(&ctx, mount_root, OsStr::new("job-peer-rmdir"))
            .unwrap_err();
        assert_eq!(crate::error::errno(&error), libc::ENOENT);

        fs.mkdir(&ctx, mount_root, OsStr::new("job-peer-rmdir"), 0o755)
            .unwrap();
        let recreated = roots.lookup_root_location(&root_id).unwrap().unwrap();
        assert!(recreated.epoch > access.epoch);
    }

    #[test]
    fn workspace_delete_rejects_a_foreign_home() {
        let (_temp, fs, _ctx, meta, remote, root_id) = remote_fixture();
        let location = meta.lookup_root(&root_id).unwrap().unwrap();
        assert_eq!(
            fs.delete_workspace(&location).unwrap_err().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
        assert_eq!(remote.rmdir_root_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn peer_rmdir_root_rejects_without_changing_home_state() {
        // Stale identity: the workspace was recreated under the same name.
        let (temp, fs, ctx, root_id, _identity, access) =
            peer_rmdir_root_fixture(all_local_rights());
        let data_dir = home_data_dir(&temp, &fs, &root_id);
        let error = fs
            .peer_executor()
            .unwrap()
            .rmdir_root(&ctx, "node-b", &access, &files::FileIdentity(vec![0xff]))
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert_workspace_untouched(&fs, &data_dir, &root_id);

        // Wrong authenticated peer: the access was issued to node-b, not node-c.
        let (temp, fs, ctx, root_id, identity, access) =
            peer_rmdir_root_fixture(all_local_rights());
        let data_dir = home_data_dir(&temp, &fs, &root_id);
        let error = fs
            .peer_executor()
            .unwrap()
            .rmdir_root(&ctx, "node-c", &access, &identity)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_INVALID_GRANT);
        assert_workspace_untouched(&fs, &data_dir, &root_id);

        // Non-empty: the error comes back and Meta is not deactivated.
        let (temp, fs, ctx, root_id, identity, access) =
            peer_rmdir_root_fixture(all_local_rights());
        let data_dir = home_data_dir(&temp, &fs, &root_id);
        fs::write(data_dir.join("payload"), b"x").unwrap();
        let error = fs
            .peer_executor()
            .unwrap()
            .rmdir_root(&ctx, "node-b", &access, &identity)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);
        assert_eq!(crate::error::errno(&error), libc::ENOTEMPTY);
        assert!(data_dir.join("payload").exists());
        assert_workspace_untouched(&fs, &data_dir, &root_id);

        // The peer holds Write, but the caller it presents may not delete a directory
        // under the root-owned mount root: Home rechecks it like the kernel does locally.
        let (temp, fs, ctx, root_id, identity, access) =
            peer_rmdir_root_fixture(all_local_rights());
        let data_dir = home_data_dir(&temp, &fs, &root_id);
        let user = RequestContext {
            uid: 1000,
            gid: 1000,
            ..ctx
        };
        let error = fs
            .peer_executor()
            .unwrap()
            .rmdir_root(&user, "node-b", &access, &identity)
            .unwrap_err();
        assert_eq!(crate::error::errno(&error), libc::EACCES);
        assert_workspace_untouched(&fs, &data_dir, &root_id);

        // A peer holding no Write right cannot end the workspace lifecycle.
        let (temp, fs, ctx, root_id, identity, access) =
            peer_rmdir_root_fixture(vec![RootRight::Lookup, RootRight::Read]);
        let data_dir = home_data_dir(&temp, &fs, &root_id);
        let error = fs
            .peer_executor()
            .unwrap()
            .rmdir_root(&ctx, "node-b", &access, &identity)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_RIGHT_DENIED);
        assert_workspace_untouched(&fs, &data_dir, &root_id);
    }

    #[test]
    fn local_directory_close_never_calls_remote_release() {
        let (_temp, fs, ctx, _meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let handle = fs.opendir(&ctx, root).unwrap();
        fs.releasedir(&ctx, handle).unwrap();
        assert_eq!(remote.releasedir_calls.load(Ordering::SeqCst), 0);

        let (_local_temp, local_fs, local_ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let created = local_fs
            .mkdir(&local_ctx, root, OsStr::new("local-dir"), 0o755)
            .unwrap();
        let handle = local_fs.opendir(&local_ctx, created.inode).unwrap();
        local_fs.releasedir(&local_ctx, handle).unwrap();
        let error = local_fs.releasedir(&local_ctx, handle).unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    }

    #[test]
    fn remote_directory_close_surfaces_home_release_failure() {
        let (_temp, fs, ctx, _meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let handle = fs.opendir(&ctx, workspace.inode).unwrap();
        remote.fail_releasedir_once.store(true, Ordering::SeqCst);

        let error = fs.releasedir(&ctx, handle).unwrap_err();

        assert_eq!(error.code(), afs_error::IO_OTHER);
        assert_eq!(remote.releasedir_calls.load(Ordering::SeqCst), 1);
        // A failed release still drops the handle, so a retry cannot mask it.
        assert_eq!(
            fs.releasedir(&ctx, handle).unwrap_err().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
    }

    #[test]
    fn remote_readdir_refresh_releases_superseded_directory() {
        let (_temp, fs, ctx, _meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let handle = fs.opendir(&ctx, workspace.inode).unwrap();
        remote.fail_readdir_once.store(true, Ordering::SeqCst);
        // The old grant is rejected, so the superseded cursor cannot be released.
        remote.fail_releasedir_once.store(true, Ordering::SeqCst);

        let entries = fs.readdir(&ctx, handle, 0, 16).unwrap();

        assert!(entries.is_empty());
        assert_eq!(remote.opendir_calls.load(Ordering::SeqCst), 2);
        assert_eq!(remote.readdir_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            remote.releasedir_handles.lock().unwrap().as_slice(),
            &[vec![1u8]]
        );
        fs.releasedir(&ctx, handle).unwrap();
        assert_eq!(
            remote.releasedir_handles.lock().unwrap().as_slice(),
            &[vec![1u8], vec![2u8]]
        );
    }

    /// Refreshed readdir children carry the serving grant's epoch, not the
    /// superseded cursor's.
    #[test]
    fn remote_readdir_tags_children_with_the_serving_grant_epoch() {
        let (_temp, fs, ctx, meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let handle = fs.opendir(&ctx, workspace.inode).unwrap();
        let local = fs.require_local().unwrap();
        local
            .state
            .lock()
            .unwrap()
            .inodes
            .get_mut(&workspace.inode.value)
            .unwrap()
            .epoch = None;
        meta.recreate();
        remote.fail_readdir_once.store(true, Ordering::SeqCst);
        remote.readdir_returns_child.store(true, Ordering::SeqCst);

        let entries = fs.readdir(&ctx, handle, 0, 16).unwrap();

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, OsString::from("child"));
        let record = local.record(entries[0].inode.value).unwrap();
        assert_eq!(record.epoch, Some(2));
    }

    #[test]
    fn remote_open_receives_kernel_killpriv_cause() {
        let (_temp, fs, ctx, _meta, remote, root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        let identity = files::FileIdentity(vec![1]);
        let child_inode = {
            let local = fs.require_local().unwrap();
            let mut state = local.state.lock().unwrap();
            state.inode_for_path(
                root_id,
                StoragePath::new("a.txt").unwrap(),
                identity,
                test_attrs(FileKind::Regular),
                FileKind::Regular,
            )
        };
        assert_eq!(workspace.attributes.kind, FileKind::Directory);

        let handle = fs
            .open_with_options(
                &ctx,
                backend_inode(child_inode),
                libc::O_WRONLY | libc::O_TRUNC,
                OpenOptions { kill_suidgid: true },
            )
            .unwrap();

        assert!(remote.last_open_killpriv.load(Ordering::SeqCst));
        fs.release(&ctx, handle).unwrap();
    }

    #[test]
    fn local_root_and_file_round_trip_without_per_write_meta() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("log.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        assert_eq!(fs.write(&ctx, created.handle, 0, b"hello").unwrap(), 5);
        fs.fsync(&ctx, created.handle, SyncMode::DataOnly).unwrap();
        let mut out = [0_u8; 5];
        assert_eq!(fs.read(&ctx, created.handle, 0, &mut out).unwrap(), 5);
        assert_eq!(&out, b"hello");
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn local_home_statfs_reports_backing_capacity_and_root_fails_closed() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();

        let root_error = fs.statfs(&ctx, root).unwrap_err();
        assert_eq!(root_error.code(), afs_error::NODE_VFS_UNIMPLEMENTED);

        let capacity = fs.statfs(&ctx, workspace.inode).unwrap();
        let expected = fs.require_local().unwrap().disk.statvfs().unwrap();

        assert!(capacity.blocks > 0);
        assert_eq!(capacity.blocks, expected.blocks);
        assert_eq!(capacity.files, expected.files);
        assert_eq!(capacity.bsize, expected.bsize);
        assert_eq!(capacity.frsize, expected.frsize);
        assert_eq!(capacity.namelen, expected.namelen);
    }

    #[test]
    fn remote_home_statfs_reports_home_capacity_through_ownerfiles_rpc() {
        let (_temp, fs, ctx, _meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();

        let capacity = fs.statfs(&ctx, workspace.inode).unwrap();
        let local_capacity = fs.require_local().unwrap().disk.statvfs().unwrap();

        assert_eq!(capacity.blocks, 98_765);
        assert_ne!(capacity.blocks, local_capacity.blocks);
        assert_eq!(capacity.bsize, 8_192);
        assert_eq!(capacity.frsize, 4_096);
        assert_eq!(remote.statfs_calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn remote_home_statfs_preserves_ownerfiles_error_errno() {
        let (_temp, fs, ctx, _meta, remote, _root_id) = remote_fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        assert!(fs.statfs(&ctx, workspace.inode).is_ok());
        remote.fail_statfs_permission.store(true, Ordering::SeqCst);

        let error = fs.statfs(&ctx, workspace.inode).unwrap_err();

        assert_eq!(error.code(), afs_error::IO_PERMISSION_DENIED);
    }

    #[test]
    fn peer_statfs_requires_read_epoch_and_identity() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-statfs"), 0o755)
            .unwrap();
        let local = fs.require_local().unwrap();
        let executor = fs.peer_executor().unwrap();
        let record = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(record.root_id.clone());
        let access = presented(&grant);
        let path = record.relative.as_path().as_os_str();

        let capacity = executor
            .statfs("node-b", &access, path, Some(&record.identity))
            .unwrap();
        assert!(capacity.blocks > 0);

        let wrong_peer = executor
            .statfs("node-c", &access, path, Some(&record.identity))
            .unwrap_err();
        assert_eq!(wrong_peer.code(), afs_error::NODE_OWNER_INVALID_GRANT);

        let mut stale_epoch = access.clone();
        stale_epoch.epoch = stale_epoch.epoch.saturating_add(1);
        let stale_epoch_error = executor
            .statfs("node-b", &stale_epoch, path, Some(&record.identity))
            .unwrap_err();
        assert_eq!(
            stale_epoch_error.code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );

        let wrong_identity = executor
            .statfs(
                "node-b",
                &access,
                path,
                Some(&files::FileIdentity(b"wrong-statfs-identity".to_vec())),
            )
            .unwrap_err();
        assert_eq!(wrong_identity.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    }

    #[test]
    fn peer_statfs_requires_root_read_right() {
        let (_temp, fs, ctx) = fixture_with_rights(vec![RootRight::Lookup, RootRight::Write]);
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-peer-statfs-no-read"), 0o755)
            .unwrap();
        let local = fs.require_local().unwrap();
        let executor = fs.peer_executor().unwrap();
        let record = local.record(workspace.inode.value).unwrap();
        let grant = test_grant(record.root_id.clone());
        let access = presented(&grant);
        let path = record.relative.as_path().as_os_str();

        let error = executor
            .statfs("node-b", &access, path, Some(&record.identity))
            .unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_OWNER_RIGHT_DENIED);
    }

    #[test]
    fn local_home_statfs_requires_root_read_right() {
        let (_temp, fs, ctx) = fixture_with_rights(vec![RootRight::Lookup, RootRight::Write]);
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-no-read"), 0o755)
            .unwrap();

        let error = fs.statfs(&ctx, workspace.inode).unwrap_err();

        assert_eq!(error.code(), afs_error::NODE_OWNER_RIGHT_DENIED);
    }

    #[test]
    fn local_home_statfs_rejects_revoked_or_invalid_root_authority() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let revoked_name = OsStr::new("job-statfs-revoked");
        let revoked = fs.mkdir(&ctx, root, revoked_name, 0o755).unwrap();
        let revoked_id = root::root_id_from_name(revoked_name).unwrap();
        let invalid_name = OsStr::new("job-statfs-invalid");
        let invalid = fs.mkdir(&ctx, root, invalid_name, 0o755).unwrap();
        let local = fs.require_local().unwrap();

        assert!(fs.statfs(&ctx, revoked.inode).is_ok());
        local.roots.revoke_root(&revoked_id);
        assert_eq!(
            fs.statfs(&ctx, revoked.inode).unwrap_err().code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );

        assert!(fs.statfs(&ctx, invalid.inode).is_ok());
        local.roots.on_watch_disconnected();
        assert_eq!(
            fs.statfs(&ctx, invalid.inode).unwrap_err().code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );
    }

    #[test]
    fn local_home_statfs_authority_is_separate_from_posix_traversal_mode() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs
            .mkdir(&ctx, root, OsStr::new("job-no-traverse"), 0o000)
            .unwrap();

        let capacity = fs.statfs(&ctx, workspace.inode).unwrap();

        assert!(capacity.blocks > 0);
    }

    #[derive(Debug)]
    struct PythonStatvfs {
        blocks: u64,
        bfree: u64,
        bavail: u64,
        files: u64,
        ffree: u64,
        bsize: u64,
        frsize: u64,
        namelen: u64,
    }

    fn python_statvfs(path: &std::path::Path) -> io::Result<PythonStatvfs> {
        let output = Command::new("python3")
            .arg("-c")
            .arg(
                "import os,sys\n\
                 s=os.statvfs(sys.argv[1])\n\
                 print(s.f_blocks,s.f_bfree,s.f_bavail,s.f_files,s.f_ffree,s.f_bsize,s.f_frsize,s.f_namemax)",
            )
            .arg(path)
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(
                String::from_utf8_lossy(&output.stderr).into_owned(),
            ));
        }
        let stdout = String::from_utf8(output.stdout)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let values = stdout
            .split_whitespace()
            .map(|field| {
                field
                    .parse::<u64>()
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
            })
            .collect::<io::Result<Vec<_>>>()?;
        let [blocks, bfree, bavail, files, ffree, bsize, frsize, namelen] = values.as_slice()
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "python statvfs returned unexpected field count",
            ));
        };
        Ok(PythonStatvfs {
            blocks: *blocks,
            bfree: *bfree,
            bavail: *bavail,
            files: *files,
            ffree: *ffree,
            bsize: *bsize,
            frsize: *frsize,
            namelen: *namelen,
        })
    }

    fn wait_until_mounted(path: &std::path::Path) -> io::Result<()> {
        let start = std::time::Instant::now();
        loop {
            match fs::read_dir(path) {
                Ok(_) => return Ok(()),
                Err(error) if start.elapsed() < Duration::from_secs(5) => {
                    if !matches!(
                        error.raw_os_error(),
                        Some(libc::ENOTCONN | libc::ENOENT | libc::EAGAIN)
                    ) {
                        return Err(error);
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(error) => return Err(error),
            }
        }
    }

    struct OwnedFuseMount {
        session: Option<crate::node::fuse::MountedFuse>,
        mount: std::path::PathBuf,
    }

    impl Drop for OwnedFuseMount {
        fn drop(&mut self) {
            if let Some(session) = self.session.take() {
                let _ = session.join();
            }
            let _ = Command::new("fusermount3")
                .arg("-u")
                .arg(&self.mount)
                .status();
        }
    }

    #[test]
    #[ignore = "requires Linux /dev/fuse, fusermount3 and python3"]
    fn linux_fuse_owner_local_home_statfs_reports_backing_capacity() {
        if !cfg!(target_os = "linux") {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let mount = temp.path().join("mnt");
        fs::create_dir(&mount).unwrap();
        let disk = Arc::new(LocalFs::open(temp.path().join("home")).unwrap());
        let meta = Arc::new(LocalMeta {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            next_epoch: Mutex::new(1),
            recover_calls: Mutex::new(0),
            active: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            rights: all_local_rights(),
            prepare_ids: Mutex::new(HashMap::new()),
        });
        let roots = Arc::new(RootManager::new(
            "node-a".into(),
            "session-a".into(),
            meta,
            disk.clone(),
        ));
        let fs_backend = OwnerFs::new_local(roots, disk.clone());
        let ctx = test_context_for_path(temp.path());
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        fs_backend
            .mkdir(&ctx, root, OsStr::new("job-fuse-statfs"), 0o755)
            .unwrap();
        let expected = disk.statvfs().unwrap();
        let session = crate::node::fuse::mount_test_backend(Arc::new(fs_backend), &mount).unwrap();
        let _guard = OwnedFuseMount {
            session: Some(session),
            mount: mount.clone(),
        };
        wait_until_mounted(&mount).unwrap();

        let home_path = mount.join("job-fuse-statfs");
        let mounted = python_statvfs(&home_path).unwrap();
        assert_eq!(mounted.blocks, expected.blocks);
        assert_eq!(mounted.files, expected.files);
        assert_eq!(mounted.bsize, u64::from(expected.bsize));
        assert_eq!(mounted.frsize, u64::from(expected.frsize));
        assert_eq!(mounted.namelen, u64::from(expected.namelen));
        assert!(mounted.bfree <= mounted.blocks);
        assert!(mounted.bavail <= mounted.bfree);
        assert!(mounted.ffree <= mounted.files);

        Command::new("stat")
            .arg("-f")
            .arg("-c")
            .arg("%S %s %b %f %a %c %d %l")
            .arg(&home_path)
            .status()
            .unwrap()
            .success()
            .then_some(())
            .expect("stat -f on scoped Home must succeed");
        Command::new("df")
            .arg("-P")
            .arg(&home_path)
            .status()
            .unwrap()
            .success()
            .then_some(())
            .expect("df -P on scoped Home must succeed");

        assert!(python_statvfs(&mount).is_err());
        assert!(
            !Command::new("stat")
                .arg("-f")
                .arg(&mount)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            !Command::new("df")
                .arg("-P")
                .arg(&mount)
                .status()
                .unwrap()
                .success()
        );
    }

    #[test]
    fn fatal_sync_error_classification_keeps_retryable_errors_unpoisoned() {
        let eio = Error::from(io::Error::from_raw_os_error(libc::EIO));
        assert_eq!(eio.code(), afs_error::IO_OTHER);
        assert!(is_fatal_sync_error(&eio));

        let enospc = Error::from(io::Error::from_raw_os_error(libc::ENOSPC));
        assert_eq!(enospc.code(), afs_error::IO_CAPACITY);
        assert!(!is_fatal_sync_error(&enospc));

        let unavailable = Error::coded(afs_error::IO_UNAVAILABLE, "retryable transport outage");
        assert!(!is_fatal_sync_error(&unavailable));
    }

    #[test]
    fn local_fdatasync_eio_poison_blocks_later_barriers_and_mutations() {
        const CHILD_ENV: &str = "AFS_OWNERFS_FDATASYNC_EIO_CHILD";
        if env::var_os(CHILD_ENV).is_some() {
            run_local_fdatasync_eio_poison_child();
            return;
        }

        let raw = run_strace_injected_child(
            CHILD_ENV,
            "node::vfs::ownerfs::tests::local_fdatasync_eio_poison_blocks_later_barriers_and_mutations",
            "ownerfs-fdatasync-eio.strace",
            "inject=fdatasync:error=EIO:when=1",
        );
        assert!(
            raw.contains("fdatasync(") && raw.contains("EIO"),
            "OwnerFs test did not exercise injected fdatasync EIO:\n{raw}"
        );
    }

    fn run_local_fdatasync_eio_poison_child() {
        let (_temp, fs, ctx) = fixture();
        let root = backend_inode(OWNERFS_ROOT_INODE);
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("log.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();

        assert_eq!(fs.write(&ctx, created.handle, 0, b"hello").unwrap(), 5);
        assert_eio(
            &fs.fsync(&ctx, created.handle, SyncMode::DataOnly)
                .unwrap_err(),
        );
        assert_eio(&fs.fsync(&ctx, created.handle, SyncMode::Full).unwrap_err());
        assert_eio(&fs.flush(&ctx, created.handle).unwrap_err());
        assert_eio(&fs.write(&ctx, created.handle, 5, b"!").unwrap_err());
        assert_eio(
            &fs.setattr_with_options(
                &ctx,
                created.entry.inode,
                Some(created.handle),
                &AttributeChange {
                    size: Some(2),
                    ..AttributeChange::default()
                },
                SetAttrOptions::default(),
            )
            .unwrap_err(),
        );

        let attrs = fs
            .getattr(&ctx, created.entry.inode, Some(created.handle))
            .unwrap();
        assert_eq!(attrs.size, 5);
        let mut out = [0_u8; 5];
        assert_eq!(fs.read(&ctx, created.handle, 0, &mut out).unwrap(), 5);
        assert_eq!(&out, b"hello");
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn local_osync_eio_poison_is_reported_by_followup_flush() {
        const CHILD_ENV: &str = "AFS_OWNERFS_OSYNC_EIO_CHILD";
        if env::var_os(CHILD_ENV).is_some() {
            run_local_osync_eio_poison_child();
            return;
        }

        let raw = run_strace_injected_child(
            CHILD_ENV,
            "node::vfs::ownerfs::tests::local_osync_eio_poison_is_reported_by_followup_flush",
            "ownerfs-osync-eio.strace",
            "inject=fsync:error=EIO:when=1",
        );
        assert!(
            raw.contains("fsync(") && raw.contains("EIO"),
            "OwnerFs test did not exercise injected O_SYNC fsync EIO:\n{raw}"
        );
    }

    fn run_local_osync_eio_poison_child() {
        let (_temp, fs, ctx) = fixture_without_catalog_io();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let handle = {
            let local = fs.require_local().unwrap();
            let path = StoragePath::new("sync.log").unwrap();
            let file = local
                .disk
                .open_file(&path, OpenSpec::new(libc::O_RDWR | libc::O_CREAT, 0o644))
                .unwrap();
            let identity = identity_from_metadata(&file.metadata().unwrap()).unwrap();
            local.state.lock().unwrap().insert_file_handle(
                files::LocalOpenFile {
                    #[cfg(test)]
                    private_binding: None,
                    root_id,
                    identity,
                    file,
                    peer: None,
                },
                false,
                WriteSyncMode::Full,
                libc::O_RDWR | libc::O_SYNC,
            )
        };

        assert_eio(&fs.write(&ctx, handle, 0, b"sync").unwrap_err());
        assert_eio(&fs.flush(&ctx, handle).unwrap_err());
        fs.release(&ctx, handle).unwrap();
    }

    #[test]
    fn local_flush_after_write_reaches_file_data_sync() {
        const CHILD_ENV: &str = "AFS_OWNERFS_FLUSH_TRACE_CHILD";
        if env::var_os(CHILD_ENV).is_some() {
            run_local_flush_trace_child();
            return;
        }

        let temp = tempfile::tempdir().unwrap();
        let trace = temp.path().join("ownerfs-flush.strace");
        let status = Command::new("strace")
            .arg("-qq")
            .arg("-f")
            .arg("-e")
            .arg("trace=fdatasync,fsync")
            .arg("-o")
            .arg(&trace)
            .env(CHILD_ENV, "1")
            .arg(env::current_exe().unwrap())
            .arg("--exact")
            .arg("node::vfs::ownerfs::tests::local_flush_after_write_reaches_file_data_sync")
            .arg("--nocapture")
            .status()
            .expect("strace must be installed in the Linux validation environment");
        assert!(status.success(), "trace child failed with {status}");

        let raw = fs::read_to_string(&trace).unwrap();
        assert!(
            raw.contains("fdatasync("),
            "OwnerFs local flush returned without a file data sync syscall:\n{raw}"
        );
    }

    fn run_local_flush_trace_child() {
        let (_temp, fs, ctx) = fixture();
        let root_id = root::root_id_from_name(OsStr::new("job-42")).unwrap();
        let read_only = {
            let local = fs.require_local().unwrap();
            let path = StoragePath::new("readonly.txt").unwrap();
            let file = local
                .disk
                .open_file(&path, OpenSpec::new(libc::O_RDWR | libc::O_CREAT, 0o644))
                .unwrap();
            let identity = identity_from_metadata(&file.metadata().unwrap()).unwrap();
            local.state.lock().unwrap().insert_file_handle(
                files::LocalOpenFile {
                    #[cfg(test)]
                    private_binding: None,
                    root_id: root_id.clone(),
                    identity,
                    file,
                    peer: None,
                },
                false,
                WriteSyncMode::None,
                libc::O_RDONLY,
            )
        };
        fs.flush(&ctx, read_only).unwrap();
        fs.release(&ctx, read_only).unwrap();

        let writable = {
            let local = fs.require_local().unwrap();
            let path = StoragePath::new("log.txt").unwrap();
            let file = local
                .disk
                .open_file(&path, OpenSpec::new(libc::O_RDWR | libc::O_CREAT, 0o644))
                .unwrap();
            let identity = identity_from_metadata(&file.metadata().unwrap()).unwrap();
            local.state.lock().unwrap().insert_file_handle(
                files::LocalOpenFile {
                    #[cfg(test)]
                    private_binding: None,
                    root_id,
                    identity,
                    file,
                    peer: None,
                },
                false,
                WriteSyncMode::None,
                libc::O_RDWR,
            )
        };
        assert_eq!(fs.write(&ctx, writable, 0, b"hello").unwrap(), 5);
        fs.flush(&ctx, writable).unwrap();
        fs.flush(&ctx, writable).unwrap();
        fs.release(&ctx, writable).unwrap();
    }

    #[test]
    fn local_odsync_write_reaches_file_data_sync_before_return() {
        const CHILD_ENV: &str = "AFS_OWNERFS_ODSYNC_TRACE_CHILD";
        if env::var_os(CHILD_ENV).is_some() {
            run_local_odsync_write_trace_child();
            return;
        }

        let temp = tempfile::tempdir().unwrap();
        let trace = temp.path().join("ownerfs-odsync-write.strace");
        let status = Command::new("strace")
            .arg("-qq")
            .arg("-f")
            .arg("-e")
            .arg("trace=fdatasync,fsync,pwrite64")
            .arg("-o")
            .arg(&trace)
            .env(CHILD_ENV, "1")
            .arg(env::current_exe().unwrap())
            .arg("--exact")
            .arg("node::vfs::ownerfs::tests::local_odsync_write_reaches_file_data_sync_before_return")
            .arg("--nocapture")
            .status()
            .expect("strace must be installed in the Linux validation environment");
        assert!(status.success(), "trace child failed with {status}");

        let raw = fs::read_to_string(&trace).unwrap();
        let write_at = raw
            .find("pwrite64(")
            .expect("trace must include the write syscall");
        let sync_at = raw
            .find("fdatasync(")
            .expect("O_DSYNC OwnerFs write must call the file data sync boundary");
        assert!(
            sync_at > write_at,
            "O_DSYNC data sync must follow the write syscall:\n{raw}"
        );
    }

    fn run_local_odsync_write_trace_child() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-sync"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("log.txt"),
                0o644,
                libc::O_RDWR | libc::O_DSYNC,
            )
            .unwrap();
        assert_eq!(fs.write(&ctx, created.handle, 0, b"sync").unwrap(), 4);
        fs.release(&ctx, created.handle).unwrap();
    }

    #[test]
    fn write_sync_mode_distinguishes_odsync_from_osync() {
        assert_eq!(write_sync_mode_from_flags(0), WriteSyncMode::None);
        assert_eq!(
            write_sync_mode_from_flags(libc::O_DSYNC),
            WriteSyncMode::DataOnly
        );
        assert_eq!(
            write_sync_mode_from_flags(libc::O_SYNC),
            WriteSyncMode::Full
        );
    }

    #[test]
    fn cached_root_entry_allocates_fresh_inode_when_active_root_identity_changes() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let first = fs
            .mkdir(&ctx, root, OsStr::new("job-root-cache"), 0o755)
            .unwrap();
        let local = fs.require_local().unwrap();
        {
            let mut state = local.state.lock().unwrap();
            let record = state.inodes.get_mut(&first.inode.value).unwrap();
            record.identity = files::FileIdentity(b"stale-root-incarnation".to_vec());
            state.rebuild_identity_index();
        }

        let refreshed = fs.lookup(&ctx, root, OsStr::new("job-root-cache")).unwrap();

        assert_ne!(refreshed.inode, first.inode);
        assert_eq!(refreshed.attributes.kind, FileKind::Directory);
    }

    #[test]
    fn home_root_lookup_does_not_restore_workspace_deleted_by_peer() {
        // Home 本机查询根目录读完 metadata 后，另一节点经 RmdirRoot 完成删除，查询随后
        // 才发布：不能把已删除的根重新写回索引。之后同名重建，旧结果同样不能发布。
        let (temp, fs, ctx, root_id, identity, access) =
            peer_rmdir_root_fixture(all_local_rights());
        let local = fs.require_local().unwrap();
        let (data_dir, epoch) = local.roots.local_root_data_dir(&root_id).unwrap().unwrap();
        let attributes = attributes_from_metadata(
            std::fs::metadata(temp.path().join(data_dir.as_path())).unwrap(),
        )
        .unwrap();
        fs.peer_executor()
            .unwrap()
            .rmdir_root(&ctx, "node-b", &access, &identity)
            .unwrap();

        let name = OsStr::new("job-peer-rmdir");
        let error = local
            .publish_local_root_entry(
                name,
                root_id.clone(),
                &data_dir,
                epoch,
                identity.clone(),
                attributes.clone(),
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_VFS_NOT_FOUND);
        {
            let state = local.state.lock().unwrap();
            assert!(state.root_names.is_empty() && state.inodes.is_empty());
        }
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        assert!(local.root_directory_entries().unwrap().is_empty());

        let recreated = fs.mkdir(&ctx, root, name, 0o755).unwrap();
        let error = local
            .publish_local_root_entry(name, root_id, &data_dir, epoch, identity, attributes)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_VFS_NOT_FOUND);
        let state = local.state.lock().unwrap();
        assert_eq!(state.root_names[name], recreated.inode.value);
        assert_eq!(state.inodes.len(), 1);
    }

    #[test]
    fn freshly_created_root_getattr_uses_real_directory_identity() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();

        let attrs = fs.getattr(&ctx, workspace.inode, None).unwrap();

        assert_eq!(attrs.kind, FileKind::Directory);
    }

    #[test]
    fn old_fd_survives_unlink_and_same_name_recreate() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        let first = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("same.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.write(&ctx, first.handle, 0, b"AAAA").unwrap();
        fs.unlink(&ctx, workspace.inode, OsStr::new("same.txt"))
            .unwrap();
        let second = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("same.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.write(&ctx, second.handle, 0, b"BBBB").unwrap();

        let mut old = [0_u8; 4];
        fs.read(&ctx, first.handle, 0, &mut old).unwrap();
        assert_eq!(&old, b"AAAA");
        let mut new = [0_u8; 4];
        fs.read(&ctx, second.handle, 0, &mut new).unwrap();
        assert_eq!(&new, b"BBBB");
        assert_ne!(first.entry.inode, second.entry.inode);
    }

    #[test]
    fn stale_open_with_truncate_does_not_modify_recreated_path() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        let first = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("same.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.write(&ctx, first.handle, 0, b"AAAA").unwrap();
        fs.unlink(&ctx, workspace.inode, OsStr::new("same.txt"))
            .unwrap();
        let second = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("same.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        fs.write(&ctx, second.handle, 0, b"BBBB").unwrap();

        let error = fs
            .open(&ctx, first.entry.inode, libc::O_WRONLY | libc::O_TRUNC)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        let mut new = [0_u8; 4];
        fs.read(&ctx, second.handle, 0, &mut new).unwrap();
        assert_eq!(&new, b"BBBB");
    }

    /// Regression for the receive-thread blockage: a plain write used to be
    /// admitted on the FUSE receive thread whenever the handle looked idle,
    /// because `try_lock` made the probe non-blocking. That decision cannot see
    /// the FIFO turn wait and the synchronous `pwrite` behind it, so it is gone
    /// and every write must be dispatched to a worker.
    #[test]
    fn plain_write_is_never_admitted_on_the_receive_thread() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-77"), 0o755).unwrap();
        let created = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("plain.txt"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();

        // A private local root with a non-syncing handle is exactly the shape the
        // removed shortcut used to claim as "cannot block".
        assert_eq!(
            fs.write_admission_mode(created.handle),
            WriteAdmissionMode::Queued
        );

        // A second idle handle on the same file must not reopen the shortcut.
        let second = fs.open(&ctx, created.entry.inode, libc::O_WRONLY).unwrap();
        assert_eq!(fs.write_admission_mode(second), WriteAdmissionMode::Queued);
    }

    #[test]
    fn rename_no_replace_moves_when_destination_absent_and_preserves_existing_destination() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        fs.create(
            &ctx,
            workspace.inode,
            OsStr::new("old"),
            0o644,
            libc::O_RDWR,
        )
        .unwrap();

        fs.rename(
            &ctx,
            workspace.inode,
            OsStr::new("old"),
            workspace.inode,
            OsStr::new("new"),
            RenameFlags(RENAME_NOREPLACE_FLAG),
        )
        .unwrap();
        assert!(fs.lookup(&ctx, workspace.inode, OsStr::new("new")).is_ok());

        fs.create(
            &ctx,
            workspace.inode,
            OsStr::new("old"),
            0o644,
            libc::O_RDWR,
        )
        .unwrap();
        let error = fs
            .rename(
                &ctx,
                workspace.inode,
                OsStr::new("old"),
                workspace.inode,
                OsStr::new("new"),
                RenameFlags(RENAME_NOREPLACE_FLAG),
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_ALREADY_EXISTS);
    }

    #[test]
    fn rename_across_roots_returns_exdev_io_error() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let left = fs.mkdir(&ctx, root, OsStr::new("left"), 0o755).unwrap();
        let right = fs.mkdir(&ctx, root, OsStr::new("right"), 0o755).unwrap();
        fs.create(&ctx, left.inode, OsStr::new("a.txt"), 0o644, libc::O_RDWR)
            .unwrap();

        let error = fs
            .rename(
                &ctx,
                left.inode,
                OsStr::new("a.txt"),
                right.inode,
                OsStr::new("a.txt"),
                RenameFlags(0),
            )
            .unwrap_err();

        assert_eq!(error.code(), afs_error::IO_CROSS_DEVICE);
        assert_eq!(crate::error::errno(&error), libc::EXDEV);
        assert!(
            error.message().contains("cross-device")
                || error.message().contains("Invalid cross-device")
        );
    }

    #[test]
    fn startup_recovery_hydrates_root_entries_from_local_catalog() {
        let temp = tempfile::tempdir().unwrap();
        let meta = Arc::new(LocalMeta {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            next_epoch: Mutex::new(1),
            recover_calls: Mutex::new(0),
            active: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            rights: all_local_rights(),
            prepare_ids: Mutex::new(HashMap::new()),
        });
        let ctx = test_context_for_path(temp.path());
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        {
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let roots = Arc::new(RootManager::new(
                "node-a".into(),
                "session-a".into(),
                meta.clone(),
                disk.clone(),
            ));
            let fs = OwnerFs::new_local(roots, disk);
            fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        }

        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let recovered_roots = Arc::new(RootManager::new(
            "node-a".into(),
            "session-b".into(),
            meta.clone(),
            disk.clone(),
        ));
        let recovered = OwnerFs::new_local(recovered_roots, disk);
        let entry = recovered.lookup(&ctx, root, OsStr::new("job-42")).unwrap();
        assert_eq!(entry.attributes.kind, FileKind::Directory);
        assert_eq!(*meta.recover_calls.lock().unwrap(), 1);
    }

    /// Minimal view of the durable catalog record, for tests that must read it
    /// without taking the catalog's exclusive lock (a live RootManager holds it).
    struct CatalogRecordView {
        epoch: u64,
        local_prepare_id: String,
        data_dir: String,
        adopted: bool,
    }

    fn read_catalog_record(path: &std::path::Path) -> CatalogRecordView {
        let bytes = std::fs::read(path).expect("catalog record must exist");
        let value: serde_json::Value =
            serde_json::from_slice(&bytes).expect("catalog record must be JSON");
        CatalogRecordView {
            epoch: value["epoch"].as_u64().expect("epoch"),
            local_prepare_id: value["local_prepare_id"]
                .as_str()
                .expect("local_prepare_id")
                .to_owned(),
            data_dir: value["data_dir"].as_str().expect("data_dir").to_owned(),
            adopted: value["adopted"].as_bool().expect("adopted"),
        }
    }

    /// A lost local catalog record must be rebuilt from Meta's durable prepare
    /// identity when the workspace directory itself survived. Without this the
    /// node refuses to start and one missing 300-byte file takes the cluster down.
    #[test]
    fn startup_rebuilds_lost_catalog_record_from_meta_prepare_identity() {
        let temp = tempfile::tempdir().unwrap();
        let meta = Arc::new(LocalMeta {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            next_epoch: Mutex::new(1),
            recover_calls: Mutex::new(0),
            active: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            rights: all_local_rights(),
            prepare_ids: Mutex::new(HashMap::new()),
        });
        let ctx = test_context_for_path(temp.path());
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };

        // Create the workspace, then record Meta's copy of the prepare identity
        // exactly as the real Meta caller would surface it.
        let epoch;
        let id;
        let prepare_id;
        {
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let roots = Arc::new(RootManager::new(
                "node-a".into(),
                "session-a".into(),
                meta.clone(),
                disk.clone(),
            ));
            let fs = OwnerFs::new_local(roots, disk.clone());
            fs.mkdir(&ctx, root, OsStr::new("job-77"), 0o755).unwrap();

            id = root::root_id_from_name(OsStr::new("job-77")).unwrap();
            // Read the durable record straight from disk: the catalog
            // holds an exclusive lock while a RootManager is live.
            let stored = read_catalog_record(
                &disk
                    .root_path()
                    .join(".ownerfs-roots")
                    .join(format!("{}.json", id.0)),
            );
            epoch = stored.epoch;
            prepare_id = stored.local_prepare_id.clone();
            assert!(!prepare_id.is_empty());

            // Drop the local catalog record; the data directory stays.
            let record = disk
                .root_path()
                .join(".ownerfs-roots")
                .join(format!("{}.json", id.0));
            std::fs::remove_file(&record).unwrap();
            let data_dir = disk.root_path().join("job-77");
            assert!(data_dir.is_dir(), "workspace directory must survive");
        }

        // Meta still knows the root and its prepare identity.
        {
            let mut active = meta.active.lock().unwrap();
            active.insert(
                id.clone(),
                root::RootLocation {
                    quota_limit_bytes: None,
                    id: id.clone(),
                    epoch,
                    home_node_id: "node-a".into(),
                    home_session_id: "session-a".into(),
                },
            );
            meta.prepare_ids
                .lock()
                .unwrap()
                .insert(id.clone(), prepare_id.clone());
        }

        // Startup must rebuild the record rather than refuse to run.
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let roots = Arc::new(RootManager::new(
            "node-a".into(),
            "session-b".into(),
            meta.clone(),
            disk.clone(),
        ));
        let fs = OwnerFs::new_local(roots, disk.clone());

        // The rebuilt record keeps Meta's epoch and prepare identity.
        // Read the durable record straight from disk: the catalog
        // holds an exclusive lock while a RootManager is live.
        let stored = read_catalog_record(
            &disk
                .root_path()
                .join(".ownerfs-roots")
                .join(format!("{}.json", id.0)),
        );
        assert_eq!(stored.epoch, epoch, "epoch must not be re-assigned");
        assert_eq!(stored.local_prepare_id, prepare_id);
        assert_eq!(stored.data_dir, "job-77");
        // Meta cannot tell a normally created root from an adopted one, so the
        // rebuild fails closed and records `adopted`. On a real host a create
        // made by AFS itself reports `false` before the record is lost, so this
        // value does change; it is the safe side, not a recovered one.
        assert!(
            stored.adopted,
            "a rebuilt record must fail closed rather than reuse live data"
        );

        // And the workspace is usable again.
        let entry = fs.lookup(&ctx, root, OsStr::new("job-77")).unwrap();
        assert_eq!(entry.attributes.kind, FileKind::Directory);
    }

    /// Without Meta's prepare identity the node must keep refusing: that case is
    /// a genuine mismatch, not recoverable evidence.
    #[test]
    fn startup_still_refuses_when_meta_has_no_prepare_identity() {
        let temp = tempfile::tempdir().unwrap();
        let meta = Arc::new(LocalMeta {
            node_id: "node-a".into(),
            session_id: "session-a".into(),
            next_epoch: Mutex::new(1),
            recover_calls: Mutex::new(0),
            active: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            rights: all_local_rights(),
            prepare_ids: Mutex::new(HashMap::new()),
        });
        let ctx = test_context_for_path(temp.path());
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };

        let epoch;
        let id;
        {
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let roots = Arc::new(RootManager::new(
                "node-a".into(),
                "session-a".into(),
                meta.clone(),
                disk.clone(),
            ));
            let fs = OwnerFs::new_local(roots, disk.clone());
            fs.mkdir(&ctx, root, OsStr::new("job-88"), 0o755).unwrap();

            id = root::root_id_from_name(OsStr::new("job-88")).unwrap();
            // Read the durable record straight from disk: the catalog
            // holds an exclusive lock while a RootManager is live.
            let stored = read_catalog_record(
                &disk
                    .root_path()
                    .join(".ownerfs-roots")
                    .join(format!("{}.json", id.0)),
            );
            epoch = stored.epoch;
            let record = disk
                .root_path()
                .join(".ownerfs-roots")
                .join(format!("{}.json", id.0));
            std::fs::remove_file(&record).unwrap();
        }

        // Meta knows the root but carries no prepare identity.
        meta.active.lock().unwrap().insert(
            id.clone(),
            root::RootLocation {
                quota_limit_bytes: None,
                id,
                epoch,
                home_node_id: "node-a".into(),
                home_session_id: "session-a".into(),
            },
        );

        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let error = match RootManager::open("node-a".into(), "session-b".into(), meta, disk) {
            Ok(_) => panic!("startup must refuse without Meta prepare identity"),
            Err(error) => error,
        };
        assert!(
            error.message().contains("without local catalog evidence"),
            "unexpected error: {}",
            error.message()
        );
    }

    #[test]
    fn local_directory_listing_uses_backend_entries() {
        let (_temp, fs, ctx) = fixture();
        let root = BackendInode {
            value: OWNERFS_ROOT_INODE,
        };
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job-42"), 0o755).unwrap();
        fs.mkdir(&ctx, workspace.inode, OsStr::new("logs"), 0o755)
            .unwrap();
        fs.create(
            &ctx,
            workspace.inode,
            OsStr::new("README"),
            0o644,
            libc::O_RDWR,
        )
        .unwrap();
        let dir = fs.opendir(&ctx, workspace.inode).unwrap();
        let names: Vec<_> = fs
            .readdir(&ctx, dir, 0, 10)
            .unwrap()
            .into_iter()
            .map(|entry| entry.name)
            .collect();
        assert_eq!(
            names,
            vec![OsString::from("README"), OsString::from("logs")]
        );
    }

    #[test]
    fn renamed_directory_keeps_cached_descendant_inodes_at_new_path() {
        let (_temp, fs, ctx) = fixture();
        let root = backend_inode(OWNERFS_ROOT_INODE);
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job"), 0o755).unwrap();
        let dir = fs
            .mkdir(&ctx, workspace.inode, OsStr::new("before"), 0o755)
            .unwrap();
        let nested = fs
            .mkdir(&ctx, dir.inode, OsStr::new("nested"), 0o755)
            .unwrap();
        let child = fs
            .create(&ctx, nested.inode, OsStr::new("file"), 0o644, libc::O_RDWR)
            .unwrap();
        fs.rename(
            &ctx,
            workspace.inode,
            OsStr::new("before"),
            workspace.inode,
            OsStr::new("after"),
            RenameFlags(0),
        )
        .unwrap();
        fs.open(&ctx, child.entry.inode, libc::O_RDONLY).unwrap();
    }

    #[test]
    fn rename_uncached_source_purges_cached_destination_path() {
        let (_temp, fs, ctx) = fixture();
        let root = backend_inode(OWNERFS_ROOT_INODE);
        let workspace = fs.mkdir(&ctx, root, OsStr::new("job"), 0o755).unwrap();
        let cached = fs
            .create(
                &ctx,
                workspace.inode,
                OsStr::new("destination"),
                0o644,
                libc::O_RDWR,
            )
            .unwrap();
        let local = fs.local.as_ref().unwrap();
        let root_id = local.directory_record(workspace.inode).unwrap().root_id;
        let mut state = local.state.lock().unwrap();
        let destination = StoragePath::new("destination").unwrap();
        assert_eq!(
            state.paths.get(&(root_id.clone(), destination.clone())),
            Some(&cached.entry.inode.value)
        );
        state.rename_path(
            root_id.clone(),
            StoragePath::new("uncached-source").unwrap(),
            destination.clone(),
        );
        assert!(!state.paths.contains_key(&(root_id, destination)));
    }

    fn pf1_fixture() -> (
        tempfile::TempDir,
        OwnerFs,
        RequestContext,
        Entry,
        root::PrivateRootBinding,
    ) {
        let (temp, fs, ctx, _) = native_home_tests::fixture(true);
        let directory = native_home_tests::mkdir_root(&fs, &ctx, "pf1-root");
        let id = root::root_id_from_name(OsStr::new("pf1-root")).unwrap();
        let grant = fs
            .require_local()
            .unwrap()
            .roots
            .enter_root(&id, RootRight::Lookup)
            .unwrap();
        let binding = root::PrivateRootBinding::from_grant(grant.grant());
        drop(grant);
        (temp, fs, ctx, directory, binding)
    }

    fn pf1_fence(fs: &OwnerFs, binding: &root::PrivateRootBinding) -> root::PrivatePf1Fence {
        fs.require_local()
            .unwrap()
            .roots
            .private_pf1_fence(binding, "pf1-command")
            .unwrap()
    }

    fn pf1_assert(fs: &OwnerFs, fence: &root::PrivatePf1Fence) -> PrivatePf1Receipt {
        let receipt = fs.private_pf1_observe(fence).unwrap();
        assert_eq!(receipt.schema, "n2c-pf1-ownerfs-lifetime-observation-v1");
        assert_eq!(receipt.status, "PRIVATE_NON_AUTHORIZING");
        assert_eq!(receipt.binding, fence.binding);
        assert_eq!(receipt.command_id, fence.command_id);
        assert!(receipt.observed_local_sequence.0 >= 1);
        assert!(receipt.observed_local_sequence.1 >= 1);
        assert!(!receipt.opened_fd_native_physical_namespace_drained);
        assert!(!receipt.production_success_ack_allowed);
        assert!(!receipt.native_ready_allowed);
        assert_eq!(
            receipt.unknown_unobservable,
            [
                "classic_posix_kernel_locks",
                "mmap_writeback_watch",
                "scm_rights",
                "external_process_fd_table",
                "runtime_process_pidfd_cgroup",
                "source_mount_refs_outside_private_authority",
                "final_namespace_clone",
                "remote_peer_physical_release_without_receipt"
            ]
        );
        receipt
    }

    fn pf1_file(fs: &OwnerFs, ctx: &RequestContext, root: &Entry, flags: i32) -> CreatedFile {
        fs.create(ctx, root.inode, OsStr::new("file"), 0o600, flags)
            .unwrap()
    }

    #[test]
    fn n2c_pf1_01_root_use_zero_retains_real_local_file() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let created = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.release(&ctx, created.handle).unwrap();
        let opened = fs.open(&ctx, created.entry.inode, libc::O_RDONLY).unwrap();
        let fence = pf1_fence(&fs, &binding);
        let receipt = pf1_assert(&fs, &fence);
        assert_eq!(
            receipt.owned_refs["ordinary_root_use"],
            PrivatePf1Class::ObservedDrained
        );
        assert_eq!(
            receipt.owned_refs["local_file_handles"],
            PrivatePf1Class::ObservedPresent
        );
        assert!(fs.open(&ctx, created.entry.inode, libc::O_RDONLY).is_err());
        fs.release(&ctx, opened).unwrap();
    }

    #[test]
    fn n2c_pf1_02_release_clears_only_owned_file() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let file = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_file_handles"],
            PrivatePf1Class::ObservedPresent
        );
        {
            let local = fs.require_local().unwrap();
            let slot = local.open_file_handle(file.handle).unwrap();
            let mut slot = slot.lock().unwrap();
            let OpenFileHandle::Local(handle) = &mut slot.file else {
                panic!("expected real local handle");
            };
            handle.handle.private_binding = None;
        }
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_file_handles"],
            PrivatePf1Class::UnknownBindingMissing
        );
        fs.release(&ctx, file.handle).unwrap();
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_file_handles"],
            PrivatePf1Class::ObservedDrained
        );
    }

    #[test]
    fn n2c_pf1_03_opendir_releasedir_real_lifetime() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let handle = fs.opendir(&ctx, root.inode).unwrap();
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_dir_handles"],
            PrivatePf1Class::ObservedPresent
        );
        fs.releasedir(&ctx, handle).unwrap();
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_dir_handles"],
            PrivatePf1Class::ObservedDrained
        );
    }

    #[test]
    fn n2c_pf1_04_append_writable_retains_real_handle() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let file = pf1_file(&fs, &ctx, &root, libc::O_WRONLY | libc::O_APPEND);
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["writable_append_handles"],
            PrivatePf1Class::ObservedPresent
        );
        fs.release(&ctx, file.handle).unwrap();
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["writable_append_handles"],
            PrivatePf1Class::ObservedDrained
        );
    }

    #[test]
    fn n2c_pf1_05_real_remote_slot_grant_and_session_binding() {
        let (_temp, fs, _ctx, _root, binding) = pf1_fixture();
        let local = fs.require_local().unwrap();
        let root_use = local
            .roots
            .enter_root(&binding.root_id, RootRight::Read)
            .unwrap();
        let grant = root_use.grant().clone();
        let remote = Arc::new(RestartingRemoteFiles {
            root_id: binding.root_id.clone(),
            restarted: Arc::new(AtomicBool::new(false)),
            epoch: Arc::new(AtomicU64::new(1)),
            lookup_calls: AtomicUsize::new(0),
            statfs_calls: AtomicUsize::new(0),
            fail_statfs_permission: AtomicBool::new(false),
            open_calls: AtomicUsize::new(0),
            last_open_killpriv: AtomicBool::new(false),
            opendir_calls: AtomicUsize::new(0),
            readdir_calls: AtomicUsize::new(0),
            readdir_returns_child: AtomicBool::new(false),
            releasedir_calls: AtomicUsize::new(0),
            releasedir_handles: Mutex::new(Vec::new()),
            fail_readdir_once: AtomicBool::new(false),
            fail_releasedir_once: AtomicBool::new(false),
            rmdir_root_calls: AtomicUsize::new(0),
            rmdir_root_expected: Mutex::new(None),
            rmdir_root_error: Mutex::new(None),
            rmdir_root_hook: Mutex::new(None),
            write_attempts: AtomicUsize::new(0),
            write_executions: AtomicUsize::new(0),
            fail_write_connection_once: AtomicBool::new(false),
            fail_write_unavailable_once: AtomicBool::new(false),
            write_gate: Mutex::new(None),
        });
        let (remote_file, _) = remote::RemoteFiles::open(
            remote.as_ref(),
            &grant,
            OsStr::new("file"),
            libc::O_RDONLY,
            None,
        )
        .unwrap();
        let handle = local.state.lock().unwrap().insert_remote_file_handle(
            grant.clone(),
            remote.clone(),
            remote_file,
            false,
            false,
        );
        drop(root_use);
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["remote_handles_held"],
            PrivatePf1Class::ObservedPresent
        );
        local.release(handle).unwrap();
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["remote_handles_held"],
            PrivatePf1Class::ObservedDrained
        );
        let (mut stale_file, _) = remote::RemoteFiles::open(
            remote.as_ref(),
            &grant,
            OsStr::new("file"),
            libc::O_RDONLY,
            None,
        )
        .unwrap();
        stale_file.owner_session_id = "missing-session-binding".into();
        let handle = local
            .state
            .lock()
            .unwrap()
            .insert_remote_file_handle(grant, remote, stale_file, false, false);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["remote_handles_held"],
            PrivatePf1Class::UnknownBindingMissing
        );
        local.release(handle).unwrap();
    }

    fn pf1_peer(fs: &OwnerFs, binding: &root::PrivateRootBinding) -> PresentedRootAccess {
        let root_use = fs
            .require_local()
            .unwrap()
            .roots
            .enter_root(&binding.root_id, RootRight::Read)
            .unwrap();
        let mut access = presented(root_use.grant());
        access.holder_node_id = "node-b".into();
        access.session_id = "peer-session".into();
        access.fencing_token = "peer-token".into();
        access
    }

    #[test]
    fn n2c_pf1_06_peer_home_reap_fences_before_zero() {
        let (_temp, fs, _ctx, _root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let local = fs.require_local().unwrap();
        local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["peer_home_handles"],
            PrivatePf1Class::ObservedPresent
        );
        local.reap_peer_session("node-b", "peer-session").unwrap();
        assert!(
            local
                .state
                .lock()
                .unwrap()
                .fenced_peer_sessions
                .contains(&("node-b".into(), "peer-session".into()))
        );
        assert!(
            local
                .peer_opendir("node-b", &access, OsStr::new(""), None)
                .is_err()
        );
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["peer_home_handles"],
            PrivatePf1Class::ObservedDrained
        );
    }

    #[test]
    fn home_peer_releasedir_retry_is_stale_and_keeps_sibling_handles() {
        let (_temp, fs, _ctx, _root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let local = fs.require_local().unwrap();
        let closed = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        let sibling = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();

        local
            .peer_releasedir("node-b", &access, closed.clone())
            .unwrap();
        // A retry after a lost ACK must see stale, not close another handle.
        assert_eq!(
            local
                .peer_releasedir("node-b", &access, closed)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
        local
            .peer_readdir("node-b", &access, &sibling, 0, 16)
            .unwrap();
        local.peer_releasedir("node-b", &access, sibling).unwrap();
    }

    fn assert_fenced(error: Error) {
        assert_eq!(error.code(), afs_error::NODE_OWNER_GRANT_UNAVAILABLE);
    }

    fn peer_handle_counts(fs: &OwnerFs) -> (usize, usize) {
        let state = fs.require_local().unwrap().state.lock().unwrap();
        (state.dir_handles.len(), state.file_handles.len())
    }

    /// Real descriptors this process holds on `path` or below it.
    fn open_fds_under(path: &std::path::Path) -> usize {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                std::fs::read_link(entry.path())
                    .ok()
                    .is_some_and(|target| target.starts_with(path))
            })
            .count()
    }

    /// The wire shape the OwnerFiles adapter rebuilds for `Release`: root, node
    /// and session come from the presented access and the file identity is left
    /// empty, so a production close never compares identity.
    fn rpc_file(access: &PresentedRootAccess, handle: &[u8]) -> files::RemoteFile {
        files::RemoteFile {
            root_id: access.id.clone(),
            owner_node_id: access.home_node_id.clone(),
            owner_session_id: access.home_session_id.clone(),
            identity: files::FileIdentity(Vec::new()),
            handle: handle.to_vec(),
        }
    }

    /// Same reconstruction for `ReleaseDir`.
    fn rpc_dir(access: &PresentedRootAccess, handle: &[u8]) -> files::RemoteDirectory {
        files::RemoteDirectory {
            root_id: access.id.clone(),
            owner_node_id: access.home_node_id.clone(),
            owner_session_id: access.home_session_id.clone(),
            identity: files::FileIdentity(Vec::new()),
            handle: handle.to_vec(),
        }
    }

    #[test]
    fn peer_close_after_home_revoke_drops_file_and_directory_handles() {
        let (temp, fs, ctx, root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let created = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.release(&ctx, created.handle).unwrap();
        let executor = fs.peer_executor().unwrap();
        let local = fs.require_local().unwrap();
        let baseline = open_fds_under(temp.path());
        let directory = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        let sibling = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        let (file, _, _) = executor
            .open("node-b", &access, OsStr::new("file"), libc::O_RDONLY, None)
            .unwrap();
        // Close through the same wire shape the RPC adapter builds.
        let directory = rpc_dir(&access, &directory.handle);
        let sibling = rpc_dir(&access, &sibling.handle);
        let file = rpc_file(&access, &file.handle);
        assert_eq!(peer_handle_counts(&fs), (2, 1));
        assert_eq!(open_fds_under(temp.path()), baseline + 3);

        fs.require_local()
            .unwrap()
            .roots
            .revoke_root(&binding.root_id);

        // The revoked grant still fences everything that is not a close.
        assert_fenced(
            local
                .peer_readdir("node-b", &access, &directory, 0, 16)
                .unwrap_err(),
        );
        let mut byte = [0u8; 1];
        assert_fenced(
            local
                .peer_read("node-b", &access, &file, 0, &mut byte)
                .unwrap_err(),
        );

        executor.release("node-b", &access, file.clone()).unwrap();
        assert_eq!(
            peer_handle_counts(&fs),
            (2, 0),
            "close must drop the Home file handle"
        );
        local
            .peer_releasedir("node-b", &access, directory.clone())
            .unwrap();
        assert_eq!(
            peer_handle_counts(&fs),
            (1, 0),
            "close must drop the Home directory handle"
        );

        // A retry after Home applied RELEASE but lost its ACK is still a close:
        // the file handle is absent (success) and the directory one is stale,
        // which the client treats as success.
        executor.release("node-b", &access, file).unwrap();
        assert_eq!(
            local
                .peer_releasedir("node-b", &access, directory)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
        assert_eq!(peer_handle_counts(&fs), (1, 0));

        // A close stays bound to the recorded owner even without a grant check.
        assert_eq!(
            local
                .peer_releasedir("node-c", &access, sibling.clone())
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );

        local.peer_releasedir("node-b", &access, sibling).unwrap();
        assert_eq!(peer_handle_counts(&fs), (0, 0));
        assert_eq!(
            open_fds_under(temp.path()),
            baseline,
            "closes must drop the real fds"
        );
    }

    #[test]
    fn peer_create_reopens_read_only_o_direct_buffered() {
        let (temp, fs, ctx, root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let local = fs.require_local().unwrap();
        let parent = local.record(root.inode.value).unwrap();
        let created = local
            .peer_create_with_options(
                &ctx,
                "node-b",
                &access,
                OsStr::new("created"),
                libc::O_RDONLY | libc::O_DIRECT,
                0o600,
                &parent.identity,
                OpenOptions::default(),
            )
            .unwrap();
        let root_use = local
            .roots
            .enter_root(&binding.root_id, RootRight::Write)
            .unwrap();
        let path = temp
            .path()
            .join(root_use.data_dir().as_path())
            .join("created");
        std::fs::write(path, b"ab").unwrap();
        let mut buf = [0];
        let read = local
            .peer_read("node-b", &access, &created.file, 1, &mut buf)
            .unwrap();
        assert_eq!(read, 1);
        assert_eq!(&buf, b"b");
        local.peer_release("node-b", &access, created.file).unwrap();
    }

    fn open_peer_o_direct_reader(
        fs: &OwnerFs,
        ctx: &RequestContext,
        root: &Entry,
        access: &PresentedRootAccess,
    ) -> (OwnerFsPeerExecutor, files::RemoteFile) {
        let created = pf1_file(fs, ctx, root, libc::O_RDWR);
        let data = [0xAA; OPEN_PREFETCH_LIMIT as usize];
        assert_eq!(fs.write(ctx, created.handle, 0, &data).unwrap(), data.len());
        fs.release(ctx, created.handle).unwrap();

        let executor = fs.peer_executor().unwrap();
        let (reader, _, prefetched_data) = executor
            .open(
                "node-b",
                access,
                OsStr::new("file"),
                libc::O_RDONLY | libc::O_DIRECT,
                None,
            )
            .unwrap();
        assert!(prefetched_data.is_none());
        (executor, rpc_file(access, &reader.handle))
    }

    #[test]
    fn ownerfs_opt_peer_readdir_reuses_checked_directory_per_page() {
        use crate::node::storage::localfs::{PARENT_WALKS, PATH_METADATA_CALLS};

        for native in [false, true] {
            let (temp, fs, ctx, _disk) = native_home_tests::fixture(native);
            let root = backend_inode(OWNERFS_ROOT_INODE);
            let workspace = fs.mkdir(&ctx, root, OsStr::new("job-a"), 0o755).unwrap();
            let sub = fs
                .mkdir(&ctx, workspace.inode, OsStr::new("sub"), 0o755)
                .unwrap();
            fs.symlink(&ctx, sub.inode, OsStr::new("b"), OsStr::new("missing"))
                .unwrap();
            fs.mkdir(&ctx, sub.inode, OsStr::new("c"), 0o755).unwrap();
            let file = pf1_file(&fs, &ctx, &sub, libc::O_RDWR);
            fs.write(&ctx, file.handle, 0, b"data").unwrap();
            fs.release(&ctx, file.handle).unwrap();
            let local = fs.require_local().unwrap();
            let access = presented(&test_grant(
                root::root_id_from_name(OsStr::new("job-a")).unwrap(),
            ));
            let dir = local
                .peer_opendir("node-b", &access, OsStr::new("sub"), None)
                .unwrap();
            let read = |cookie, count| local.peer_readdir("node-b", &access, &dir, cookie, count);
            assert!(read(0, 0).unwrap().is_empty());
            let walks = PARENT_WALKS.get();
            let calls = PATH_METADATA_CALLS.get();
            let rows = read(0, 2).unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].name, "b");
            assert_eq!(rows[0].entry.attributes.kind, FileKind::Symlink);
            assert_eq!(rows[0].next_cookie, 1);
            assert_eq!(rows[1].name, "c");
            assert_eq!(rows[1].entry.attributes.kind, FileKind::Directory);
            assert_eq!(rows[1].next_cookie, 2);
            if native {
                assert!(PATH_METADATA_CALLS.get() > calls);
            } else {
                assert_eq!(PATH_METADATA_CALLS.get(), calls);
                assert_eq!(PARENT_WALKS.get() - walks, 1);
            }
            let tail = read(rows[1].next_cookie, 2).unwrap();
            assert_eq!(tail.len(), 1);
            assert_eq!(tail[0].name, "file");
            assert_eq!(tail[0].entry.attributes.size, 4);
            assert_eq!(tail[0].next_cookie, 3);
            assert!(read(3, 2).unwrap().is_empty());

            // The open directory still lists its original children. Never
            // resolve those names under a replacement at the same path.
            let grant = local
                .roots
                .enter_root(&access.id, RootRight::Lookup)
                .unwrap();
            let data = temp.path().join(grant.data_dir().as_path());
            std::fs::rename(data.join("sub"), data.join("old")).unwrap();
            std::fs::create_dir(data.join("sub")).unwrap();
            assert_eq!(
                read(0, 2).unwrap_err().code(),
                afs_error::NODE_OWNER_STALE_HANDLE
            );
            local.peer_releasedir("node-b", &access, dir).unwrap();
        }
    }

    #[test]
    fn ownerfs_opt_peer_readdir_rechecks_parent_between_batches() {
        use crate::node::storage::localfs::PARENT_WALKS;

        let (temp, fs, ctx, _) = native_home_tests::fixture(false);
        let root = native_home_tests::mkdir_root(&fs, &ctx, "job-a");
        let sub = fs
            .mkdir(&ctx, root.inode, OsStr::new("sub"), 0o755)
            .unwrap();
        let local = fs.require_local().unwrap();
        let parent = local.record(sub.inode.value).unwrap();
        let access = presented(&test_grant(parent.root_id.clone()));
        let data = home_data_dir(&temp, &fs, &parent.root_id);
        let path = data.join("sub");
        for i in 0..=129 {
            fs::write(path.join(format!("{i:03}")), []).unwrap();
        }
        let dir = local
            .peer_opendir("node-b", &access, OsStr::new("sub"), None)
            .unwrap();
        let walks = PARENT_WALKS.get();
        let rows = local.peer_readdir("node-b", &access, &dir, 1, 129).unwrap();
        assert_eq!(PARENT_WALKS.get() - walks, 2);
        assert_eq!(rows.len(), 129);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.name, format!("{:03}", i + 1).as_str());
            assert_eq!(row.next_cookie, i as u64 + 2);
        }

        // Replace the parent exactly as the second batch starts.
        let names = rows.into_iter().enumerate().map(|(i, row)| {
            if i == 0 || i == 128 {
                let _guard = local
                    .namespace_lock
                    .try_lock()
                    .expect("fetch each batch's first name before locking");
                if i == 128 {
                    fs::rename(&path, data.join("old")).unwrap();
                    fs::create_dir(&path).unwrap();
                }
            }
            (row.next_cookie, row.name)
        });
        assert_eq!(
            local
                .peer_readdir_entries("node-b", &access, &parent, names)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
        local.peer_releasedir("node-b", &access, dir).unwrap();
    }

    fn peer_readdir_parent(fs: &OwnerFs, ctx: &RequestContext, nested: bool) -> NodeRecord {
        let root = native_home_tests::mkdir_root(fs, ctx, "job-a");
        let dir = if nested {
            fs.mkdir(ctx, root.inode, OsStr::new("sub"), 0o755).unwrap()
        } else {
            root
        };
        fs.require_local().unwrap().record(dir.inode.value).unwrap()
    }

    #[test]
    fn ownerfs_opt_peer_readdir_rejects_replaced_parent_before_indexing() {
        for nested in [true, false] {
            let (temp, fs, ctx) = fixture();
            let parent = peer_readdir_parent(&fs, &ctx, nested);
            let local = fs.require_local().unwrap();
            let access = presented(&test_grant(parent.root_id.clone()));
            let path = home_data_dir(&temp, &fs, &access.id).join(parent.relative.as_path());
            let moved = temp.path().join("moved");
            fs::write(path.join("a"), b"a").unwrap();
            fs::write(path.join("z"), b"z").unwrap();
            let names = [(1, "a"), (2, "z")].into_iter().map(|(cookie, name)| {
                if cookie == 2 {
                    fs::rename(&path, &moved).unwrap();
                    fs::create_dir(&path).unwrap();
                    fs::write(path.join("z"), b"ab").unwrap();
                    fs::write(moved.join("z"), b"0123456789").unwrap();
                }
                (cookie, OsString::from(name))
            });
            let result = local.peer_readdir_entries("node-b", &access, &parent, names);
            assert_eq!(
                result.unwrap_err().code(),
                afs_error::NODE_OWNER_STALE_HANDLE
            );
            let state = local.state.lock().unwrap();
            for name in ["a", "z"] {
                let child = parent.relative.join_component(OsStr::new(name)).unwrap();
                assert!(!state.paths.contains_key(&(access.id.clone(), child)));
            }
        }
    }

    #[test]
    fn ownerfs_opt_peer_readdir_does_not_restore_a_removed_child() {
        let (temp, fs, ctx) = fixture();
        let parent = peer_readdir_parent(&fs, &ctx, false);
        let local = fs.require_local().unwrap();
        let access = presented(&test_grant(parent.root_id.clone()));
        let data = home_data_dir(&temp, &fs, &access.id);
        fs::write(data.join("a"), []).unwrap();
        fs::write(data.join("b"), []).unwrap();
        let names = [(1, "a"), (2, "b")].into_iter().map(|(cookie, name)| {
            if cookie == 2 {
                fs::remove_file(data.join("a")).unwrap();
                // Force a distinct directory timestamp even on coarse clocks.
                fs::File::open(&data)
                    .unwrap()
                    .set_modified(UNIX_EPOCH)
                    .unwrap();
            }
            (cookie, OsString::from(name))
        });
        assert!(
            local
                .peer_readdir_entries("node-b", &access, &parent, names)
                .unwrap()
                .is_none()
        );
        let key = (access.id.clone(), StoragePath::new("a").unwrap());
        assert!(!local.state.lock().unwrap().paths.contains_key(&key));
    }

    #[test]
    fn ownerfs_opt_peer_readdir_rechecks_access_after_last_child() {
        for recreate in [false, true] {
            let (temp, fs, ctx) = fixture();
            let parent = peer_readdir_parent(&fs, &ctx, false);
            let local = fs.require_local().unwrap();
            let access = presented(&test_grant(parent.root_id.clone()));
            let location = local
                .roots
                .lookup_root_location(&access.id)
                .unwrap()
                .unwrap();
            let data = home_data_dir(&temp, &fs, &access.id);
            fs::write(data.join("old"), b"old").unwrap();
            // Revoke at end of iteration, after the final child lookup.
            let end = std::iter::from_fn(|| {
                fs.delete_workspace(&location).unwrap();
                if recreate {
                    native_home_tests::mkdir_root(&fs, &ctx, "job-a");
                }
                None
            });
            let names = std::iter::once((1, OsString::from("old"))).chain(end);
            let result = local.peer_readdir_entries("node-b", &access, &parent, names);
            let expected = if recreate {
                afs_error::NODE_OWNER_INVALID_GRANT
            } else {
                afs_error::NODE_OWNER_GRANT_UNAVAILABLE
            };
            assert_eq!(result.unwrap_err().code(), expected);
            let key = (access.id.clone(), StoragePath::new("old").unwrap());
            assert!(!local.state.lock().unwrap().paths.contains_key(&key));
        }
    }

    #[test]
    fn ownerfs_opt_peer_readdir_allows_other_workspace_mkdir_during_batch() {
        for nested in [false, true] {
            let (temp, fs, ctx) = fixture();
            let parent = peer_readdir_parent(&fs, &ctx, nested);
            let local = fs.require_local().unwrap();
            let access = presented(&test_grant(parent.root_id.clone()));
            let path = home_data_dir(&temp, &fs, &access.id).join(parent.relative.as_path());
            let other = native_home_tests::mkdir_root(&fs, &ctx, "job-b");
            fs::write(path.join("a"), []).unwrap();
            fs::write(path.join("b"), []).unwrap();
            let names = [(1, "a"), (2, "b")].into_iter().map(|(cookie, name)| {
                if cookie == 2 {
                    // Check first so a regression fails rather than deadlocking.
                    drop(local.namespace_lock.try_lock().expect("batch blocks mkdir"));
                    fs.mkdir(&ctx, other.inode, OsStr::new("new"), 0o755)
                        .unwrap();
                }
                (cookie, OsString::from(name))
            });
            let rows = local
                .peer_readdir_entries("node-b", &access, &parent, names)
                .unwrap()
                .expect("other workspace should not invalidate the batch");
            assert_eq!(rows.len(), 2);
        }
    }

    #[test]
    fn ownerfs_opt_peer_open_refreshes_metadata_only_after_mutation() {
        use std::os::unix::fs::PermissionsExt;

        use crate::node::storage::localfs::FILE_METADATA_CALLS;

        let (temp, fs, ctx, root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let file = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.write(&ctx, file.handle, 0, b"data").unwrap();
        fs.release(&ctx, file.handle).unwrap();
        let path = home_data_dir(&temp, &fs, &binding.root_id).join("file");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o6755)).unwrap();
        let local = fs.require_local().unwrap();
        for (flags, kill_suidgid, size, calls) in [
            (libc::O_RDONLY, false, 4, 1),
            (libc::O_RDWR, false, 4, 1),
            (libc::O_RDWR, true, 4, 3),
            (libc::O_RDWR | libc::O_TRUNC, false, 0, 2),
        ] {
            if kill_suidgid {
                assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o6755);
            }
            let before = FILE_METADATA_CALLS.get();
            let (handle, attr, data) = local
                .peer_open_with_options(
                    "node-b",
                    &access,
                    OsStr::new("file"),
                    flags,
                    None,
                    OpenOptions { kill_suidgid },
                )
                .unwrap();
            assert_eq!(attr.size, size);
            assert_eq!(FILE_METADATA_CALLS.get() - before, calls);
            if kill_suidgid {
                assert_eq!(attr.mode & 0o7777, 0o755);
                assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o755);
            }
            if flags == libc::O_RDONLY {
                assert_eq!(data.as_deref(), Some(b"data".as_slice()));
            }
            local.peer_release("node-b", &access, handle).unwrap();
        }
    }

    #[test]
    fn peer_open_buffers_o_direct_reads_without_prefetch() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let (executor, reader) = open_peer_o_direct_reader(&fs, &ctx, &root, &access);
        let mut observed = [0u8; 1];
        executor
            .read("node-b", &access, &reader, 1, &mut observed)
            .unwrap();
        assert_eq!(observed, [0xAA]);
        executor.release("node-b", &access, reader).unwrap();
    }

    #[test]
    fn o_direct_write_is_visible_to_a_buffered_peer_read() {
        use std::os::unix::fs::{FileExt, OpenOptionsExt};

        let (temp, fs, ctx, root, binding) = pf1_fixture();
        let probe = tempfile::NamedTempFile::new_in(temp.path()).unwrap();
        let direct = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(probe.path())
        {
            Ok(file) => file,
            Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL | libc::EOPNOTSUPP)) => {
                eprintln!("skipping direct write: O_DIRECT open failed: {e}");
                return;
            }
            Err(e) => panic!("O_DIRECT open failed: {e}"),
        };
        match direct.write_at(&[0], 1) {
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {}
            Err(e) if e.raw_os_error() == Some(libc::EOPNOTSUPP) => {
                eprintln!("skipping direct write: {e}");
                return;
            }
            Ok(_) => {
                eprintln!("skipping direct write: filesystem accepts unaligned O_DIRECT writes");
                return;
            }
            Err(e) => panic!("O_DIRECT write probe failed: {e}"),
        }

        let access = pf1_peer(&fs, &binding);
        let (executor, reader) = open_peer_o_direct_reader(&fs, &ctx, &root, &access);
        let (writer, _, _) = executor
            .open(
                "node-b",
                &access,
                OsStr::new("file"),
                libc::O_RDWR | libc::O_DIRECT,
                None,
            )
            .unwrap();
        let writer = rpc_file(&access, &writer.handle);
        #[repr(align(4096))]
        struct AlignedBlock([u8; 4096]);
        let payload = AlignedBlock([0xBB; 4096]);
        let written = executor
            .write("node-b", &access, &writer, 0, &payload.0)
            .unwrap();
        assert_eq!(written, payload.0.len());

        // RPC decoding and exported slots do not preserve the caller's buffer address.
        #[repr(align(4096))]
        struct Shifted([u8; 4097]);
        let input = Shifted([0xBB; 4097]);
        let mut output = Shifted([0; 4097]);
        assert_eq!(
            executor
                .write("node-b", &access, &writer, 0, &input.0[1..])
                .unwrap(),
            4096
        );
        assert_eq!(
            executor
                .read("node-b", &access, &writer, 0, &mut output.0[1..])
                .unwrap(),
            4096
        );
        assert_eq!(output.0[1..], input.0[1..]);
        output.0.fill(0);
        assert_eq!(
            executor
                .peer_read_positional("node-b", &access, &writer, 0, &mut output.0[1..])
                .unwrap(),
            4096
        );
        assert_eq!(output.0[1..], input.0[1..]);
        assert_eq!(
            crate::error::errno(
                &executor
                    .write("node-b", &access, &writer, 1, &input.0[1..])
                    .unwrap_err()
            ),
            libc::EINVAL
        );

        let mut observed = [0u8; 4096];
        executor
            .read("node-b", &access, &reader, 0, &mut observed)
            .unwrap();
        assert_eq!(observed, payload.0);
        executor.release("node-b", &access, writer).unwrap();
        executor.release("node-b", &access, reader).unwrap();
    }

    #[test]
    fn peer_close_rejects_mismatched_access_and_keeps_handles() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let created = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.release(&ctx, created.handle).unwrap();
        let executor = fs.peer_executor().unwrap();
        let local = fs.require_local().unwrap();
        let directory = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        let (file, _, _) = executor
            .open("node-b", &access, OsStr::new("file"), libc::O_RDONLY, None)
            .unwrap();
        fs.require_local()
            .unwrap()
            .roots
            .revoke_root(&binding.root_id);

        let mut other_session = access.clone();
        other_session.session_id = "other-session".into();
        let mut other_generation = access.clone();
        other_generation.access_generation += 1;
        let mut other_token = access.clone();
        other_token.fencing_token = "other-token".into();
        for wrong in [other_session, other_generation, other_token] {
            // The wire handle is rebuilt from the wrong access, as the RPC
            // adapter does, so only the recorded scope can reject the close.
            assert_eq!(
                local
                    .peer_releasedir("node-b", &wrong, rpc_dir(&wrong, &directory.handle))
                    .unwrap_err()
                    .code(),
                afs_error::NODE_OWNER_STALE_HANDLE
            );
            assert_eq!(
                executor
                    .release("node-b", &wrong, rpc_file(&wrong, &file.handle))
                    .unwrap_err()
                    .code(),
                afs_error::NODE_OWNER_STALE_HANDLE
            );
        }
        assert_eq!(
            peer_handle_counts(&fs),
            (1, 1),
            "a rejected close must keep the Home handle"
        );

        // The access the handle was opened with still closes it.
        local
            .peer_releasedir("node-b", &access, rpc_dir(&access, &directory.handle))
            .unwrap();
        executor
            .release("node-b", &access, rpc_file(&access, &file.handle))
            .unwrap();
        assert_eq!(peer_handle_counts(&fs), (0, 0));
    }

    #[test]
    fn peer_releasedir_after_workspace_delete_drops_handle() {
        let (_temp, fs, _ctx, _root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let local = fs.require_local().unwrap();
        let directory = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        fs.require_local()
            .unwrap()
            .roots
            .delete_root(&binding.root_id, None)
            .unwrap();

        local
            .peer_releasedir("node-b", &access, rpc_dir(&access, &directory.handle))
            .unwrap();
        assert_eq!(peer_handle_counts(&fs), (0, 0));
    }

    #[test]
    fn peer_releasedir_after_workspace_recreate_drops_old_handle() {
        let (_temp, fs, ctx, _root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let local = fs.require_local().unwrap();
        let directory = local
            .peer_opendir("node-b", &access, OsStr::new(""), None)
            .unwrap();
        fs.require_local()
            .unwrap()
            .roots
            .delete_root(&binding.root_id, None)
            .unwrap();

        // Re-creating the workspace reuses the name-derived root id but issues a
        // new grant contract; the old handle is still recorded against the old
        // access, which is the "re-granted root, old handle" case.
        native_home_tests::mkdir_root(&fs, &ctx, "pf1-root");
        let recreated = fs
            .require_local()
            .unwrap()
            .roots
            .enter_root(&binding.root_id, RootRight::Lookup)
            .unwrap();
        let new_binding = root::PrivateRootBinding::from_grant(recreated.grant());
        drop(recreated);
        assert_ne!(new_binding.root_epoch, binding.root_epoch);

        local
            .peer_releasedir("node-b", &access, rpc_dir(&access, &directory.handle))
            .unwrap();
        assert_eq!(peer_handle_counts(&fs), (0, 0));

        // The re-created workspace still serves and releases its own handles.
        let new_access = pf1_peer(&fs, &new_binding);
        let fresh = local
            .peer_opendir("node-b", &new_access, OsStr::new(""), None)
            .unwrap();
        local
            .peer_releasedir("node-b", &new_access, rpc_dir(&new_access, &fresh.handle))
            .unwrap();
        assert_eq!(peer_handle_counts(&fs), (0, 0));
    }

    #[test]
    fn n2c_pf1_07_cached_peer_fence_is_non_authorizing() {
        let (_temp, fs, _ctx, _root, binding) = pf1_fixture();
        let access = pf1_peer(&fs, &binding);
        let roots = &fs.require_local().unwrap().roots;
        roots
            .validate_peer_root_access(&access, "node-b", RootRight::Read)
            .unwrap();
        assert!(
            roots
                .cached_peer_sessions()
                .unwrap()
                .contains(&("node-b".into(), "peer-session".into()))
        );
        let fence = pf1_fence(&fs, &binding);
        assert!(roots.cached_peer_sessions().unwrap().is_empty());
        assert!(
            roots
                .validate_peer_root_access(&access, "node-b", RootRight::Read)
                .is_err()
        );
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["cached_peer_grants"],
            PrivatePf1Class::ObservedDrained
        );
    }

    #[test]
    fn n2c_pf1_08_real_managed_lock_missing_generation_is_unknown() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let file = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.setlk(
            &ctx,
            file.entry.inode,
            file.handle,
            test_owner_lock("pf1-lock", 1, FileLockType::Write),
            None,
        )
        .unwrap();
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["managed_locks"],
            PrivatePf1Class::UnknownBindingMissing
        );
        fs.release_lock_session("pf1-lock").unwrap();
        fs.release(&ctx, file.handle).unwrap();
        // Retained table keys still cannot prove access generation/Home session.
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["managed_locks"],
            PrivatePf1Class::UnknownBindingMissing
        );
    }

    #[test]
    fn n2c_pf1_09_stale_tuple_and_other_root_isolation() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let file = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        native_home_tests::mkdir_root(&fs, &ctx, "pf1-other");
        let local = fs.require_local().unwrap();
        let other_id = root::root_id_from_name(OsStr::new("pf1-other")).unwrap();
        let other_use = local.roots.enter_root(&other_id, RootRight::Read).unwrap();
        let other = root::PrivateRootBinding::from_grant(other_use.grant());
        drop(other_use);
        let mut stale_binding = binding.clone();
        stale_binding.access_generation += 1;
        assert!(
            local
                .roots
                .private_pf1_fence(&stale_binding, "stale")
                .is_err()
        );
        assert!(
            local
                .roots
                .enter_root(&binding.root_id, RootRight::Read)
                .is_ok()
        );
        let fence = pf1_fence(&fs, &other);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_file_handles"],
            PrivatePf1Class::ObservedDrained
        );
        assert!(
            local
                .roots
                .enter_root(&binding.root_id, RootRight::Read)
                .is_ok()
        );
        fs.release(&ctx, file.handle).unwrap();
    }

    #[test]
    fn n2c_pf1_10_native_authority_real_anchor_drop() {
        let (_temp, fs, _ctx, _root, binding) = pf1_fixture();
        let authority = fs
            .native_home_export_for_current_namespace(OsStr::new("pf1-root"))
            .unwrap();
        authority.verify_current(&fs).unwrap();
        let fence = pf1_fence(&fs, &binding);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["native_test_authority"],
            PrivatePf1Class::ObservedPresent
        );
        drop(authority);
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["native_test_authority"],
            PrivatePf1Class::ObservedDrained
        );
    }

    #[test]
    fn n2c_pf1_11_unobserved_native_and_kernel_classes_block_success() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let file = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.release(&ctx, file.handle).unwrap();
        let fence = pf1_fence(&fs, &binding);
        let receipt = pf1_assert(&fs, &fence);
        for class in [
            "ordinary_root_use",
            "local_file_handles",
            "local_dir_handles",
            "writable_append_handles",
            "remote_handles_held",
            "remote_root_cache",
            "peer_home_handles",
            "cached_peer_grants",
        ] {
            assert_eq!(receipt.owned_refs[class], PrivatePf1Class::ObservedDrained);
        }
        assert_eq!(
            receipt.owned_refs["managed_locks"],
            PrivatePf1Class::UnknownBindingMissing
        );
        assert_eq!(
            receipt.owned_refs["native_test_authority"],
            PrivatePf1Class::UnknownBindingMissing
        );
    }

    #[test]
    fn n2c_pf1_12_real_admitted_handle_insertion_race_fails_closed() {
        let (_temp, fs, ctx, root, binding) = pf1_fixture();
        let file = pf1_file(&fs, &ctx, &root, libc::O_RDWR);
        fs.release(&ctx, file.handle).unwrap();
        let local = fs.require_local().unwrap();
        let admitted = local
            .roots
            .enter_root(&binding.root_id, RootRight::Read)
            .unwrap();
        let path = admitted
            .data_dir()
            .join_path(&StoragePath::new("file").unwrap())
            .unwrap();
        let os_file = local
            .disk
            .open_file(&path, OpenSpec::new(libc::O_RDONLY, 0))
            .unwrap();
        let identity = identity_from_metadata(&os_file.metadata().unwrap()).unwrap();
        let fence = pf1_fence(&fs, &binding);
        assert!(
            fs.private_pf1_observe_between(&fence, || {
                local.state.lock().unwrap().insert_file_handle(
                    files::LocalOpenFile {
                        root_id: binding.root_id.clone(),
                        private_binding: Some(Box::new(root::PrivateRootBinding::from_grant(
                            admitted.grant(),
                        ))),
                        identity,
                        file: os_file,
                        peer: None,
                    },
                    false,
                    WriteSyncMode::None,
                    libc::O_RDONLY,
                );
                drop(admitted);
                Ok(())
            })
            .is_err()
        );
        assert_eq!(
            pf1_assert(&fs, &fence).owned_refs["local_file_handles"],
            PrivatePf1Class::ObservedPresent
        );
        let handle = *local
            .state
            .lock()
            .unwrap()
            .file_handles
            .keys()
            .next()
            .unwrap();
        fs.release(&ctx, handle).unwrap();
    }
}
