//! OwnerFs 的根目录身份、授权缓存与创建合同。
//!
//! `mkdir /ownerfs/job-42` 与根内的 `open job-42/a.txt` 是两条不同的路径：
//! 前者先向 Meta 预留根，再由选定的 Home（本机或远端）准备目录并激活；
//! 后者应凭已缓存的有效根授权直接访问本地普通文件。这里不保存逐文件的
//! inode 或数据。
//!
//! 启动必须先核对 Meta 的 pending/active 状态、本机 catalog 与物理目录，
//! 才能把根放进热路径。目录存在或预留成功都不构成访问授权。

mod workspace_init;

use std::{
    collections::{HashMap, HashSet},
    ffi::{OsStr, OsString},
    os::unix::{
        ffi::{OsStrExt, OsStringExt},
        fs::MetadataExt,
    },
    sync::{
        Arc, Condvar, Mutex, RwLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use afs_error::{Error, Result};

use super::catalog::{
    LocalFsRootCatalog, LocalRootCatalog, LocalRootRecord, LockedLocalRootCatalog,
};
use crate::node::storage::{DirectoryHandle, FileStore, LocalFs, StoragePath};

/// 已隔离旧代次的回收目录，位于 OwnerFs 存储根内，仅 root 可访问。
const TRASH_DIR: &str = ".ownerfs-trash";
/// Meta accepts at most this many tombstones in one clear request.
const MAX_TOMBSTONE_CLEAR_BATCH: usize = crate::meta::owner_roots::MAX_CLEAR_ROOT_TOMBSTONES;
/// Upper bound on workers per batch when calling `recover_root` concurrently at
/// startup. N workspaces take `ceil(N / C)` batches: parallel within a batch,
/// serial across batches. It bounds the number of RPCs in flight at once (at
/// most C per batch), not the total thread count; N roots still spawn N threads
/// in total, just C at a time, so Meta is not flooded by every recover at once.
const STARTUP_RECOVER_CONCURRENCY: usize = 8;

/// Meta 使用的稳定根身份；与 FUSE inode、磁盘目录名均不同。
///
/// 一级目录名可以包含非 UTF-8 字节。未来从 `OsStr` 生成这个字符串时
/// 必须采用无损、无碰撞编码，不能使用 `to_string_lossy`。
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RootId(pub String);

/// 本次操作需要的粗粒度根权限；根内仍需执行 POSIX 文件权限检查。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootRight {
    Lookup,
    Read,
    Write,
    Admin,
}

/// 查询根位置的结果。位置不携带权利或 fencing token，不是读写授权。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootLocation {
    pub id: RootId,
    pub epoch: u64,
    pub home_node_id: String,
    pub home_session_id: String,
    /// 该 workspace 代际的磁盘硬配额（字节）。`None` 表示未启用配额；
    /// projid 由 `epoch` 派生（`quota::projid_from_epoch`）。
    pub quota_limit_bytes: Option<u64>,
}

/// Meta 的创建预留：只允许 Node 准备目录，不允许对外访问该根。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootReservation {
    pub id: RootId,
    pub epoch: u64,
    pub home_node_id: String,
    pub session_id: String,
    pub create_intent_id: String,
    pub prepare_token: String,
    pub requester_node_id: String,
    pub requester_session_id: String,
}

/// Transient parameters supplied by the mkdir caller, never persisted in Meta.
#[derive(Clone, Debug)]
pub struct RootCreateParams {
    pub name: Vec<u8>,
    pub uid: u32,
    pub gid: u32,
    /// Directory permissions after applying the caller's umask (0o7777 bits).
    pub mode: u32,
    /// 请求的磁盘硬配额（字节）。`None` 表示由 Home 的默认配额决定
    /// （quota_enforced 时取 default limit）。
    pub quota_limit_bytes: Option<u64>,
}

/// One consistent Meta observation of an active root or a pending creation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RootLookupState {
    pub location: Option<RootLocation>,
    pub reservation: Option<RootReservation>,
}

/// One linearizable Meta view for startup. Reading active and pending in two
/// separate RPCs could observe an Activate between them and misclassify a root.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OwnerRootInventory {
    pub active: Vec<RootLocation>,
    pub pending: Vec<RootReservation>,
    /// Deleted generations whose data this Home must reclaim, never adopt.
    pub tombstones: Vec<RootTombstoneState>,
    /// Durable prepare identity per active root, as Meta holds it.
    ///
    /// Kept beside `active` instead of inside `RootLocation` because the
    /// location is a general-purpose query result; only startup reconciliation
    /// needs the prepare identity, and that is exactly where a lost local
    /// catalog record has to be re-materialised from Meta's copy.
    pub prepare_ids: HashMap<RootId, String>,
}

/// A Meta tombstone as the Home reconciles it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootTombstoneState {
    pub tombstone: RootTombstone,
    /// The generation's data already left the live path; never touch it again.
    pub isolated: bool,
}

/// One deleted workspace generation whose data is not yet confirmed gone.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RootTombstone {
    pub id: RootId,
    pub epoch: u64,
}

/// Result of one startup adoption scan.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AdoptSummary {
    pub scanned: usize,
    pub adopted: usize,
    pub skipped: usize,
    pub failed: usize,
}

/// How a reserved workspace obtains its durable local directory.
#[derive(Clone, Copy)]
enum PrepareMode<'a> {
    /// The caller supplied uid/gid/mode; the directory is created or reused.
    Create(&'a RootCreateParams),
    /// The directory already exists and belongs to the business; never chmod,
    /// chown, or remove it.
    Adopt,
}

/// 本地目录及 Node 私有身份记录已准备完成的证据。
///
/// 首次创建应先写私有身份记录、同步目录及其父目录，再向 Meta 激活。
/// `data_dir` 必须区分 root epoch，防止同名根删除重建后误认旧目录。
/// 这些持久准备动作还未实现，不能仅构造本结构就声称已经完成。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedRoot {
    reservation: RootReservation,
    data_dir: StoragePath,
    local_prepare_id: String,
    parent_fsync_generation: u64,
    adopted: bool,
    /// 本次 Create 准备是否新 mkdir 了 `data_dir`（复用既有目录为 false，
    /// Adopt 恒为 false）。容量准入拒绝后的补偿据此决定能否移除目录：
    /// 只有自建的空目录可删，复用/纳管目录承载存量数据，绝不删除。
    created_now: bool,
    /// 该代际生效的磁盘硬配额（字节）；`None` 表示配额未启用。
    /// Create 时由门禁解析（请求值或 Home 默认），随激活写入 Meta。
    quota_limit_bytes: Option<u64>,
}

impl PreparedRoot {
    /// Build the evidence passed from the local prepare phase to Meta activate.
    ///
    /// This constructor does not perform I/O. Callers must already have created
    /// and synced the data directory plus the parent directory before using it.
    /// `adopted` names the preparation origin: adopted directories are
    /// pre-existing business data, never an AFS-created predecessor.
    /// `created_now` records whether this preparation itself created the
    /// directory (only then may a rollback remove it).
    pub fn new(
        reservation: RootReservation,
        data_dir: StoragePath,
        local_prepare_id: String,
        parent_fsync_generation: u64,
        adopted: bool,
        created_now: bool,
        quota_limit_bytes: Option<u64>,
    ) -> Self {
        Self {
            reservation,
            data_dir,
            local_prepare_id,
            parent_fsync_generation,
            adopted,
            created_now,
            quota_limit_bytes,
        }
    }

    pub fn reservation(&self) -> &RootReservation {
        &self.reservation
    }

    pub fn data_dir(&self) -> &StoragePath {
        &self.data_dir
    }

    pub fn local_prepare_id(&self) -> &str {
        &self.local_prepare_id
    }

    pub fn parent_fsync_generation(&self) -> u64 {
        self.parent_fsync_generation
    }

    pub fn quota_limit_bytes(&self) -> Option<u64> {
        self.quota_limit_bytes
    }

    pub fn created_now(&self) -> bool {
        self.created_now
    }

    /// 该准备是否来自存量纳管（Adopt）；纳管目录承载既有业务数据，
    /// 任何回滚都不得删除或改动其内容。
    pub fn adopted(&self) -> bool {
        self.adopted
    }
}

/// Meta 签发的访问权。每个根内操作在本机检查一次缓存授权；
/// 已授权本地热路径不逐文件调用 Meta。
///
/// Grant 不携带“独享/共享模式”。Home 始终是同一份普通文件的事实源；
/// 远端节点加入时，Meta 可以同时给 Home 与远端签发 grant，不要求 Home
/// 先撤销本地授权、推进 access_generation 或发送 ACK。`access_generation`
/// 是同一根的围栏代，A/B 授权必须同代；仅删除、显式撤权或 Home 会话恢复等
/// 真正会淘汰旧授权的事件。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootGrant {
    pub id: RootId,
    pub epoch: u64,
    pub home_node_id: String,
    /// 当前 Home 进程会话；旧会话返回的句柄与访问权不能跨重启复用。
    pub home_session_id: String,
    pub holder_node_id: String,
    pub session_id: String,
    pub access_generation: u64,
    pub rights: Vec<RootRight>,
    pub fencing_token: String,
}

/// P2P 请求里远端节点出示的根访问事实。
///
/// 这不是完整 `RootGrant`：P2P data/control 消息不携带 rights，Home 也不
/// 信任 peer 自报的权限集合。Home 首次见到这组字段时必须带上连接层
/// 认证出的 peer node id 请求 Meta 校验；Meta 返回的 `RootGrant` 才能
/// 决定本次操作是否有 Read/Write/Admin 等权利。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PresentedRootAccess {
    pub id: RootId,
    pub epoch: u64,
    pub home_node_id: String,
    pub home_session_id: String,
    pub holder_node_id: String,
    pub session_id: String,
    pub access_generation: u64,
    pub fencing_token: String,
}

/// Authoritative Meta request to stop admitting new work on the current Home grant.
///
/// This is intentionally narrower than a complete RootCommand receipt. It fences
/// this process' cached authority only when every identity field matches the
/// currently active Home grant. It does not durably advance a command cursor,
/// claim ACK completion, or wait for already admitted `RootUse` instances.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct HomeRootRevocation {
    pub command_id: String,
    pub root_id: RootId,
    pub root_epoch: u64,
    pub home_node_id: String,
    pub home_session_id: String,
    pub access_generation: u64,
}

/// Node→Meta 的业务边界。gRPC/Proto 转换归 `node/rpc/meta.rs`，这里
/// 不直接使用生成的 wire 类型。与当前同步 VFS 回调一致，控制调用
/// 只发生于创建、未命中和恢复等慢路径；适配器不得在 Tokio worker
/// 上直接阻塞，也不得让调用方持有根状态锁等待网络。
pub trait RootMeta: Send + Sync {
    /// Reserve a root for this entry session; Meta determines its Home.
    ///
    /// `pin_home` asks Meta to keep the configured `preferred_home_node_id`
    /// instead of overriding it with load balancing. Adoption sets it because
    /// the data directory already lives on the scanning node.
    fn reserve_root(
        &self,
        id: &RootId,
        create_intent_id: &str,
        pin_home: bool,
    ) -> Result<RootReservation>;
    /// 激活本地已准备的根。`capacity_available_bytes` 是 Home 现取的
    /// statvfs 卷当前可用字节：配额启用时 Meta 用它做容量准入（不超卖），
    /// 未启用（0）时 Meta 跳过检查。
    fn activate_root(
        &self,
        prepared: &PreparedRoot,
        capacity_available_bytes: u64,
    ) -> Result<RootGrant>;
    fn abort_root(&self, reservation: &RootReservation) -> Result<()>;
    /// D4: 权威删除一个已 activate 的 active root。
    ///
    /// Meta 移除 Root，使旧 grant 校验失败。`retain_tombstone` 表示该代数据
    /// 已隔离进 trash、尚未回收：Meta 在同一事务写 tombstone，回收后由
    /// `clear_root_tombstones` 清除。
    /// 幂等：root 已不在 Meta active 列表时返回 Ok(())。
    fn deactivate_root(
        &self,
        root_id: &RootId,
        epoch: u64,
        home_node_id: &str,
        session_id: &str,
        retain_tombstone: bool,
    ) -> Result<()>;
    /// Records that this Home moved these generations' data off the live path.
    fn mark_root_tombstones_isolated(
        &self,
        home_node_id: &str,
        session_id: &str,
        tombstones: &[RootTombstone],
    ) -> Result<()> {
        let _ = (home_node_id, session_id, tombstones);
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta tombstone marking is not wired",
        ))
    }
    /// Removes this Home's tombstones for generations whose data is confirmed
    /// gone. Already absent tombstones count as cleared; Meta refuses to clear
    /// a tombstone that is not isolated yet.
    fn clear_root_tombstones(
        &self,
        home_node_id: &str,
        session_id: &str,
        tombstones: &[RootTombstone],
    ) -> Result<()> {
        let _ = (home_node_id, session_id, tombstones);
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta tombstone clearing is not wired",
        ))
    }
    fn lookup_root(&self, id: &RootId) -> Result<Option<RootLocation>>;
    /// Return active and pending state in one linearizable observation.
    fn lookup_root_state(&self, id: &RootId) -> Result<RootLookupState> {
        let _ = id;
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta root state lookup is not wired",
        ))
    }
    /// Linearizable Home inventory, including prior process sessions. An
    /// active root without catalog must prevent mount; a pending root must be
    /// canceled or reconciled before access is enabled.
    fn list_owner_roots(&self, home_node_id: &str) -> Result<OwnerRootInventory>;
    fn acquire_root(&self, id: &RootId, right: RootRight) -> Result<RootGrant>;
    /// Resolve a node id from a RootGrant into the current node-to-node data endpoint.
    ///
    /// Remote OwnerFs uses this only on connection/cache miss. It is not part
    /// of the local file hot path and must not be called per file write.
    /// Implementations backed by older Meta services may return UNIMPLEMENTED.
    fn lookup_node_endpoint(&self, node_id: &str) -> Result<String> {
        let _ = node_id;
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta node endpoint lookup is not wired",
        ))
    }
    /// Authoritative current process session for a node. `None` means the
    /// prior session is absent or its Meta lease has expired. An RPC failure
    /// must be returned as an error, never interpreted as peer death.
    fn current_node_session(&self, node_id: &str) -> Result<Option<String>> {
        let _ = node_id;
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta node session lookup is not wired",
        ))
    }
    /// Home 首次看到远端节点出示的访问事实时调用 Meta 校验一次。
    ///
    /// AFS Node 的认证层必须把连接身份转换为 `authenticated_peer_node_id`。
    /// Meta 返回当前权威 grant 后，Home 可以在本根运行态缓存它；后续该
    /// peer 在同一 grant 上的根内文件操作不得逐个调用 Meta。这个调用
    /// 不是“B 加入要求 A ACK”，只是 Home 防止伪造或过期 grant 的慢路径。
    fn validate_root_access(
        &self,
        presented: &PresentedRootAccess,
        authenticated_peer_node_id: &str,
    ) -> Result<RootGrant>;
    /// A 重启时以已验证的本机根记录重新绑定 Home 会话；失败时不准入热路径。
    fn recover_root(
        &self,
        record: &super::catalog::LocalRootRecord,
        new_session_id: &str,
    ) -> Result<RootGrant>;
    /// Global snapshot of Active roots, for the cross-node outlet mirror.
    ///
    /// `known_digest` is the digest the caller already holds; `Some` lets Meta
    /// answer `unchanged` without a payload. This is a read-only projection:
    /// it issues no grant and confers no authority.
    ///
    /// Default is UNIMPLEMENTED so existing in-process implementations keep
    /// compiling; the gRPC client overrides it.
    fn list_active_outlet_roots(&self, known_digest: Option<&str>) -> Result<ActiveOutletRoots> {
        let _ = known_digest;
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta outlet snapshot lookup is not wired",
        ))
    }
    /// 5.5 动态调额的 Meta 持久化：Home 已在内核生效并读回校验后更新
    /// RootRecord 的权威 limit。`capacity_available_bytes` 为 Home 现取的
    /// statvfs 当前可用字节，提额与创建过同一容量准入。默认
    /// UNIMPLEMENTED，gRPC client 覆写。
    fn update_root_quota(
        &self,
        id: &RootId,
        epoch: u64,
        limit: u64,
        capacity_available_bytes: u64,
    ) -> Result<()> {
        let _ = (id, epoch, limit, capacity_available_bytes);
        Err(Error::coded(
            afs_error::META_STORE_UNIMPLEMENTED,
            "RootMeta quota update is not wired",
        ))
    }
}

/// Global snapshot of Active roots as seen by one outlet mirror.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ActiveOutletRoots {
    /// Ordered by `root_id`. Empty when `unchanged` is true — callers must
    /// keep their previous snapshot rather than interpreting this as "no roots".
    pub roots: Vec<OutletRoot>,
    /// Digest of the returned set; a pure function of the triples below.
    pub digest: String,
    /// True when the caller's `known_digest` matched and `roots` was omitted.
    pub unchanged: bool,
}

impl ActiveOutletRoots {
    /// Interpret a reply against a cached snapshot.
    ///
    /// `unchanged` replies carry no payload by design, so a caller that needs
    /// the roots must keep them from the previous round. Folding that rule into
    /// one function keeps callers from mistaking an empty `roots` for "Meta has
    /// no active roots", which would wipe the public directory (spec H14).
    pub fn merge_into(&self, cached: Vec<OutletRoot>) -> Vec<OutletRoot> {
        if self.unchanged {
            cached
        } else {
            self.roots.clone()
        }
    }
}

/// One Active root as the outlet mirror needs it.
///
/// Deliberately excludes `home_session_id`: the mirror never reads it, and it
/// is roughly a third of the payload. Consumers that need session liveness use
/// `list_owner_roots` instead.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutletRoot {
    pub root_id: RootId,
    pub root_epoch: u64,
    pub home_node_id: String,
    /// Address the home advertises for its NFS export.
    ///
    /// Carried by the snapshot so the mirror never resolves a node id: a node id
    /// is an AFS identity and need not be a DNS name. Empty means the home has
    /// not advertised one; the import layer must skip that home rather than
    /// guess.
    pub home_nfs_addr: String,
    /// 该 root 代际的磁盘硬配额上限（字节）；`None` 表示未启用配额。
    /// 仅随快照透传给 workspace API 的用量查询，镜像层不消费它。
    pub quota_limit_bytes: Option<u64>,
}

/// 缓存中的一个本机根；只在 Meta 已激活且身份校验通过后发布。
/// `data_dir` 是 LocalFs 根下的私有路径，不由调用者凭文件名自行拼接。
pub struct LocalRoot {
    pub id: RootId,
    pub name: OsString,
    pub data_dir: StoragePath,
    /// 与 `data_dir` 同一版本的 epoch；同名重建后 `id` 不变，删除时按它区分版本。
    epoch: u64,
    state: Mutex<RootRuntime>,
    drained: Condvar,
}

/// 授权状态和在途计数在同一把短锁下改变；磁盘 I/O 不持有它。
struct RootRuntime {
    phase: GrantPhase,
    #[cfg(test)]
    pf1_refusal: Option<PrivateRootBinding>,
    in_flight: usize,
    /// Home 已经向 Meta 校验过的远端 grant。缓存键带 grant 代与 token，
    /// 使真正撤权、删除重建或 Home 重启后的旧 grant 无法误命中新授权。
    validated_peer_grants: HashMap<PeerGrantKey, RootGrant>,
    /// A lease-expired process session may not resurrect its cached grant.
    fenced_peer_sessions: HashSet<(String, String)>,
}

enum GrantPhase {
    Active(RootGrant),
    /// 删除已开始：拒绝新准入，但保留原授权供物理目录判空失败后恢复。
    Deleting(RootGrant),
    Invalid,
}

/// 一个代次的数据目录位置：原路径、同 epoch trash、两处都没有或两处冲突。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Placement {
    Live,
    Isolated,
    Missing,
    Conflict,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct PeerGrantKey {
    holder_node_id: String,
    session_id: String,
    access_generation: u64,
    fencing_token: String,
}

impl PeerGrantKey {
    fn from_presented(access: &PresentedRootAccess) -> Self {
        Self {
            holder_node_id: access.holder_node_id.clone(),
            session_id: access.session_id.clone(),
            access_generation: access.access_generation,
            fencing_token: access.fencing_token.clone(),
        }
    }
}

/// Private observation identity captured from the grant admitted for an actual open.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PrivateRootBinding {
    pub root_id: RootId,
    pub root_epoch: u64,
    pub access_generation: u64,
    pub home_node_id: String,
    pub home_session_id: String,
}

#[cfg(test)]
impl PrivateRootBinding {
    pub(super) fn from_grant(grant: &RootGrant) -> Self {
        Self {
            root_id: grant.id.clone(),
            root_epoch: grant.epoch,
            access_generation: grant.access_generation,
            home_node_id: grant.home_node_id.clone(),
            home_session_id: grant.home_session_id.clone(),
        }
    }
}

#[cfg(test)]
pub(super) struct PrivatePf1Fence {
    root: Arc<LocalRoot>,
    pub binding: PrivateRootBinding,
    pub command_id: String,
}

#[cfg(test)]
impl RootManager {
    pub(super) fn private_pf1_fence(
        &self,
        binding: &PrivateRootBinding,
        command_id: &str,
    ) -> Result<PrivatePf1Fence> {
        if command_id.is_empty() {
            return Err(invalid_grant("empty PF1 command identity"));
        }
        let root = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache poisoned"))?
            .get(&binding.root_id)
            .cloned()
            .ok_or_else(|| invalid_grant("PF1 root missing"))?;
        {
            let mut state = root
                .state
                .lock()
                .map_err(|_| invalid_grant("PF1 root poisoned"))?;
            let GrantPhase::Active(grant) = &state.phase else {
                return Err(invalid_grant("PF1 root inactive"));
            };
            if PrivateRootBinding::from_grant(grant) != *binding
                || !self.control_valid.load(Ordering::Acquire)
            {
                return Err(invalid_grant("PF1 generation changed"));
            }
            if state
                .pf1_refusal
                .as_ref()
                .is_some_and(|prior| prior != binding)
            {
                return Err(invalid_grant("PF1 refusal differs"));
            }
            // Refuse before interpreting zero. Exact peer grants cannot be repopulated.
            state.pf1_refusal = Some(binding.clone());
            let peers: Vec<_> = state
                .validated_peer_grants
                .keys()
                .map(|key| (key.holder_node_id.clone(), key.session_id.clone()))
                .collect();
            state.fenced_peer_sessions.extend(peers);
            state.validated_peer_grants.clear();
        }
        Ok(PrivatePf1Fence {
            root,
            binding: binding.clone(),
            command_id: command_id.into(),
        })
    }

    pub(super) fn private_pf1_root_counts(
        &self,
        fence: &PrivatePf1Fence,
    ) -> Result<(usize, usize)> {
        // Root-only lock order: map read -> root runtime. Never called under an Owner lock.
        let roots = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache poisoned"))?;
        if roots
            .get(&fence.binding.root_id)
            .is_none_or(|current| !Arc::ptr_eq(current, &fence.root))
        {
            return Err(invalid_grant("PF1 root instance replaced"));
        }
        let state = fence
            .root
            .state
            .lock()
            .map_err(|_| invalid_grant("PF1 root poisoned"))?;
        let GrantPhase::Active(grant) = &state.phase else {
            return Err(invalid_grant("PF1 root inactive"));
        };
        if PrivateRootBinding::from_grant(grant) != fence.binding
            || state.pf1_refusal.as_ref() != Some(&fence.binding)
            || !self.control_valid.load(Ordering::Acquire)
        {
            return Err(invalid_grant("PF1 root or refusal changed"));
        }
        Ok((state.in_flight, state.validated_peer_grants.len()))
    }
}

/// 一次操作的准入凭证。创建时增加在途计数，Drop 时减少；旧句柄
/// 后续再次发起操作也必须重新准入，不能无限沿用旧授权。
pub struct RootUse {
    root: Arc<LocalRoot>,
    grant: RootGrant,
}

impl RootUse {
    pub fn root_id(&self) -> &RootId {
        &self.root.id
    }

    pub fn data_dir(&self) -> &StoragePath {
        &self.root.data_dir
    }

    pub fn grant(&self) -> &RootGrant {
        &self.grant
    }
}

impl Drop for RootUse {
    fn drop(&mut self) {
        // 即使调用者 panic，也必须归还计数；锁中毒时仍不允许伪造 ACK。
        let mut state = self
            .root
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.in_flight -= 1;
        self.root.drained.notify_all();
    }
}

/// OwnerFs 磁盘硬配额门禁设置（ext4 project quota）。
///
/// `enforced` 为 true 时，workspace 创建必须在激活前通过
/// apply_project → set_limit → verify 门禁（fail-closed）；
/// `max_limit_bytes` 来自 statvfs 的卷容量派生。
/// 默认值关闭门禁，服务于未配置的测试与节点。
#[derive(Clone, Debug, Default)]
pub struct QuotaSettings {
    pub enforced: bool,
    pub default_limit_bytes: u64,
    pub max_limit_bytes: u64,
    /// 容量准入线（静态）：启动时对数据卷 statvfs 取一次的 f_bavail
    /// 可用字节，随 create/调额请求复述给 Meta 做准入分母。预分配
    /// 语义下 Σ 限额 ≤ 线即不超卖；线不随运行期写入收缩（收缩只会
    /// 引入"Σ 未满却拒绝"的难解释行为），重启重取一次即收敛敞口。
    /// 未启用配额时为 0（Meta 跳过容量准入）。
    pub capacity_available_bytes: u64,
}

impl QuotaSettings {
    /// 注入前的启动自洽校验（B4）：`default_limit_bytes` 超过卷容量推导
    /// 的 `max_limit_bytes` 时，所有缺省 create 与存量 adopt 都会被 400
    /// 拒绝——与其运行期逐条失败，不如启动即失败关闭（配置错误）。
    pub fn validate(&self) -> Result<()> {
        if self.enforced && self.default_limit_bytes > self.max_limit_bytes {
            return Err(Error::coded(
                afs_error::CONFIG_INVALID,
                format!(
                    "ownerfs_quota_default_limit_bytes ({}) exceeds the volume \
                     capacity limit ({})",
                    self.default_limit_bytes, self.max_limit_bytes
                ),
            ));
        }
        Ok(())
    }
}

/// 磁盘硬配额账面（内核 project quota 语义），见 `ownerfs::quota`。
pub(crate) use super::quota::QuotaState;

/// 启动配额 reconcile 对单个 workspace 的校验结果。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QuotaReconcile {
    /// 账面与 Meta 权威值一致。
    Consistent,
    /// 账面漂移，已按 Meta 权威值重放门禁修复。
    Repaired,
    /// 无需校验（无 limit 记录、配额未启用、代次或 Home 归属已变）。
    Skipped,
}

/// OwnerFs 内部的根管理器。缓存只含已激活或正在删除的根；预留中的根不得进入。
/// 本机目录存在本身不构成授权。Meta 不可达且无有效授权时须拒绝访问。
pub struct RootManager {
    local_node_id: String,
    session_id: String,
    meta: Arc<dyn RootMeta>,
    disk: Arc<LocalFs>,
    catalog: Box<dyn LockedLocalRootCatalog>,
    /// 磁盘硬配额门禁设置；启动时一次性注入，默认关闭（测试/未配置）。
    /// `enforced` 时创建流程必须通过 `quota` 门禁才能激活。
    quota: RwLock<QuotaSettings>,
    jiuwenswarm_source: Option<std::path::PathBuf>,
    control_valid: AtomicBool,
    roots: RwLock<HashMap<RootId, Arc<LocalRoot>>>,
    /// 启动第一轮 `list_owner_roots` 拿到的权威快照（含各根的
    /// `quota_limit_bytes`）。第二轮逐根 `lookup_root` 失败时用它复核：
    /// Meta 的清单已经证明这一代要硬限，就不能因为一次查询失败把根留在
    /// 可写路径上。
    startup_locations: RwLock<HashMap<RootId, RootLocation>>,
    quarantined_legacy_roots: RwLock<HashSet<(RootId, u64)>>,
    pending_legacy_cleanup: Mutex<HashSet<(RootId, u64)>>,
    workspace_locks: Mutex<HashMap<RootId, Weak<Mutex<()>>>>,
    /// Last cleanup error per trash entry, so a permanent failure warns once.
    trash_failures: Mutex<HashMap<(RootId, u64), String>>,
    /// Meta tombstones this process still has to finish.
    tombstones: Mutex<TombstoneReclaim>,
}

/// Progress on Meta tombstones (deleted generations whose data is reclaimed,
/// never adopted). Both sets are rebuilt from Meta on the next startup, which
/// is complete for this process: a forced deactivation needs this Home's
/// session to be gone, and an expired session stops the process.
#[derive(Default)]
struct TombstoneReclaim {
    /// Generations not yet marked isolated in Meta, with the last error: their
    /// data may still be on the live path. Adoption and creation refuse these
    /// names, trash collection keeps their trash entries, maintenance retries.
    pending: HashMap<RootTombstone, String>,
    /// Isolated generations whose data is confirmed gone but whose Meta
    /// tombstone is not cleared yet.
    clear: HashSet<RootTombstone>,
}

impl RootManager {
    #[must_use]
    pub fn node_id(&self) -> &str {
        &self.local_node_id
    }

    /// 存储根内的 trash：与 workspace 同一目录树，rename 不会跨挂载点。
    fn trash_path(&self) -> std::path::PathBuf {
        self.disk.root_path().join(TRASH_DIR)
    }

    /// 由原目录与同 epoch trash 的位置判断该代次是否已隔离。
    fn placement(&self, record: &LocalRootRecord) -> Result<Placement> {
        let directory = |path: std::path::PathBuf| match std::fs::symlink_metadata(path) {
            Ok(metadata) => Ok(Some(metadata.is_dir())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Error::from(error)),
        };
        let live = directory(self.disk.root_path().join(record.data_dir.as_path()))?;
        let trash = directory(
            self.trash_path()
                .join(trash_name(&record.id, record.epoch)?.as_path()),
        )?;
        Ok(match (live, trash) {
            (Some(true), None) => Placement::Live,
            (None, Some(true)) => Placement::Isolated,
            (None, None) => Placement::Missing,
            _ => Placement::Conflict,
        })
    }

    /// rename 本身失败时原目录不动；调用方已确认 trash 中没有同 epoch 目录。
    fn rename_to_trash(&self, record: &LocalRootRecord) -> Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        let trash = self.trash_path();
        match std::fs::DirBuilder::new().mode(0o700).create(&trash) {
            Ok(()) => self.disk.sync_root()?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let source = self.disk.root_path().join(record.data_dir.as_path());
        if std::fs::symlink_metadata(&source)?.dev() != std::fs::metadata(&trash)?.dev() {
            return Err(invalid_grant(
                "trash must be a directory on the same filesystem",
            ));
        }
        std::fs::rename(
            &source,
            trash.join(trash_name(&record.id, record.epoch)?.as_path()),
        )?;
        Ok(())
    }

    /// 已隔离或目录已缺失的代次只向前完成：同步目录、撤下本机准入，
    /// 会话变化时先换绑当前会话（不安装缓存），再条件注销并移除 catalog。
    fn finish_isolated(&self, record: &LocalRootRecord) -> Result<()> {
        self.sync_trash()?;
        {
            let mut roots = self
                .roots
                .write()
                .map_err(|_| invalid_grant("root cache lock poisoned"))?;
            if roots
                .get(&record.id)
                .is_some_and(|root| root.epoch == record.epoch)
                && let Some(root) = roots.remove(&record.id)
            {
                let mut state = root.state.lock().unwrap_or_else(|error| error.into_inner());
                state.phase = GrantPhase::Invalid;
                state.validated_peer_grants.clear();
            }
        }
        match self.meta.lookup_root(&record.id)? {
            Some(location)
                if location.epoch == record.epoch
                    && location.home_node_id == self.local_node_id =>
            {
                if location.home_session_id != self.session_id {
                    self.meta.recover_root(record, &self.session_id)?;
                }
                // Data still in trash keeps a tombstone until `collect_trash`
                // removes it; a generation whose directory is already gone has
                // nothing left to reclaim.
                let in_trash = self.trash_entry_exists(&record.id, record.epoch)?;
                self.meta.deactivate_root(
                    &record.id,
                    record.epoch,
                    &self.local_node_id,
                    &self.session_id,
                    in_trash,
                )?;
            }
            Some(location) if location.epoch <= record.epoch => {
                return Err(invalid_grant("Meta root does not match the isolated epoch"));
            }
            _ => {}
        }
        self.catalog.remove_prepared_root(record)
    }

    /// Makes a rename into trash durable before Meta may forget the generation.
    fn sync_trash(&self) -> Result<()> {
        match std::fs::File::open(self.trash_path()) {
            Ok(trash) => trash.sync_all()?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.disk.sync_root()?;
        Ok(())
    }

    fn trash_entry_exists(&self, id: &RootId, epoch: u64) -> Result<bool> {
        match std::fs::symlink_metadata(self.trash_path().join(trash_name(id, epoch)?.as_path())) {
            Ok(metadata) => Ok(metadata.is_dir()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    fn trash_entries(&self) -> Result<Vec<(RootId, u64, StoragePath)>> {
        let trash = self.trash_path();
        if !trash.try_exists()? {
            return Ok(Vec::new());
        }
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(&trash)? {
            let name = entry?.file_name();
            let Some((id, epoch)) = name.to_str().and_then(|name| name.rsplit_once("-e")) else {
                continue;
            };
            let Ok(epoch) = epoch.parse::<u64>() else {
                continue;
            };
            let id = RootId(id.into());
            let path = match trash_name(&id, epoch) {
                Ok(path) => path,
                Err(_) => continue,
            };
            if path.as_path().as_os_str() == name && epoch != 0 {
                entries.push((id, epoch, path));
            }
        }
        Ok(entries)
    }

    /// 后台重试已隔离代次的注销。注销完成后仍持有 workspace 锁时调用 `retire`
    /// 清理调用方的索引，避免与同名重建交错；返回完成的代次。
    pub(crate) fn finish_isolated_roots(
        &self,
        retire: impl Fn(&RootId, u64) -> Result<()>,
    ) -> Result<Vec<(RootId, u64)>> {
        let pending = self
            .pending_legacy_cleanup
            .lock()
            .map_err(|_| invalid_grant("legacy cleanup lock poisoned"))?
            .clone();
        let mut candidates = pending.clone();
        candidates.extend(
            self.trash_entries()?
                .into_iter()
                .map(|(id, epoch, _)| (id, epoch)),
        );
        let mut completed = Vec::new();
        for key in candidates {
            let (id, epoch) = &key;
            let from_startup = pending.contains(&key);
            let lock = self.workspace_lock(id)?;
            let _guard = lock
                .lock()
                .map_err(|_| invalid_grant("workspace lock poisoned"))?;
            let Some(record) = self
                .catalog
                .lookup_root(id)?
                .filter(|record| record.epoch == *epoch)
            else {
                if from_startup {
                    self.forget_legacy_cleanup(&key)?;
                }
                continue;
            };
            if self.check_legacy_path(&record).is_err() {
                continue;
            }
            let placement = self.placement(&record)?;
            if placement != Placement::Isolated
                && !(placement == Placement::Missing && from_startup)
            {
                continue;
            }
            let cleanup = (|| {
                if from_startup && self.meta.lookup_root_state(id)?.reservation.is_some() {
                    return Err(isolated());
                }
                self.finish_isolated(&record)?;
                if from_startup {
                    self.forget_legacy_cleanup(&key)?;
                }
                retire(id, *epoch)
            })();
            match cleanup {
                Ok(()) => completed.push(key),
                Err(error) => {
                    afs_logging::warn!("ownerfs.delete_retry_failed"; "root_id" => ?id, "epoch" => epoch, "error" => error.to_string());
                }
            }
        }
        Ok(completed)
    }

    fn forget_legacy_cleanup(&self, key: &(RootId, u64)) -> Result<()> {
        self.pending_legacy_cleanup
            .lock()
            .map_err(|_| invalid_grant("legacy cleanup lock poisoned"))?
            .remove(key);
        Ok(())
    }

    fn legacy_cleanup_pending(&self, record: &LocalRootRecord) -> Result<bool> {
        if !record.has_legacy_layout() {
            return Ok(false);
        }
        Ok(self
            .pending_legacy_cleanup
            .lock()
            .map_err(|_| invalid_grant("legacy cleanup lock poisoned"))?
            .contains(&(record.id.clone(), record.epoch)))
    }

    /// 递归清理 Meta 已不再持有该 epoch、且 catalog 已不引用的 trash 目录。
    pub(crate) fn collect_trash(&self) -> Result<usize> {
        let entries = self.trash_entries()?;
        if entries.is_empty() {
            self.flush_tombstone_clears()?;
            return Ok(0);
        }
        let disk = LocalFs::open(self.trash_path())?;
        let mut removed = 0;
        let pending = self
            .tombstones
            .lock()
            .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
            .pending
            .keys()
            .cloned()
            .collect::<HashSet<_>>();
        for (id, epoch, path) in entries {
            // Until Meta records the isolation, this entry is the only proof
            // that the generation's data already left the live path.
            if pending.contains(&RootTombstone {
                id: id.clone(),
                epoch,
            }) || self
                .meta
                .lookup_root(&id)?
                .is_some_and(|root| root.epoch <= epoch)
                || self
                    .catalog
                    .lookup_root(&id)?
                    .is_some_and(|record| record.epoch == epoch)
            {
                continue;
            }
            let result = disk.remove_tree(&path);
            let mut failures = self
                .trash_failures
                .lock()
                .map_err(|_| invalid_grant("trash failure log poisoned"))?;
            let key = (id, epoch);
            match result {
                Ok(()) => {
                    if failures.remove(&key).is_some() {
                        afs_logging::info!("ownerfs.trash_cleanup_recovered"; "path" => ?path);
                    }
                    disk.sync_root()?;
                    removed += 1;
                    self.tombstones
                        .lock()
                        .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
                        .clear
                        .insert(RootTombstone {
                            id: key.0.clone(),
                            epoch: key.1,
                        });
                }
                Err(error) => {
                    let error = error.to_string();
                    if failures.get(&key) == Some(&error) {
                        afs_logging::debug!("ownerfs.trash_cleanup_failed"; "path" => ?path, "error" => error);
                    } else {
                        afs_logging::warn!("ownerfs.trash_cleanup_failed"; "path" => ?path, "error" => error.clone());
                        failures.insert(key, error);
                    }
                }
            }
        }
        if removed > 0 {
            // 递归删除的数据在 trash 里，只有真正移除后才释放空间；此时
            // 抬高容量线，避免“删了 workspace 仍无法新建”。
            self.refresh_capacity_line();
        }
        self.flush_tombstone_clears()?;
        Ok(removed)
    }

    /// Moves a not-yet-isolated generation's data off the live path, at most
    /// once, and records that in Meta. Only this generation's own catalog
    /// record proves the live directory is its data; without it the directory
    /// may be new business data and is kept. A newer generation owning the
    /// path, or an empty live path, proves the data already left. A live
    /// directory beside a same-epoch trash entry is ambiguous and kept.
    fn isolate_tombstone(&self, tombstone: &RootTombstone) -> Result<()> {
        let name = root_name_from_id(&tombstone.id)?;
        let lock = self.workspace_lock(&tombstone.id)?;
        let _guard = lock
            .lock()
            .map_err(|_| invalid_grant("workspace lock poisoned"))?;
        let record = self.catalog.lookup_root(&tombstone.id)?;
        let newer = record
            .as_ref()
            .is_some_and(|record| record.epoch > tombstone.epoch)
            || self
                .roots
                .read()
                .map_err(|_| invalid_grant("root cache lock poisoned"))?
                .get(&tombstone.id)
                // An admitted root is never moved, even if Meta's view contradicts it.
                .is_some_and(|root| root.epoch >= tombstone.epoch);
        let own = record.filter(|record| record.epoch == tombstone.epoch);
        if !newer {
            // The generation's own record names where its data lives, which
            // for a legacy-layout record is not the native name.
            let data_dir = match &own {
                Some(record) => record.data_dir.clone(),
                None => root_data_dir(&name, tombstone.epoch)?,
            };
            let live =
                match std::fs::symlink_metadata(self.disk.root_path().join(data_dir.as_path())) {
                    Ok(metadata) => metadata.is_dir(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                    Err(error) => return Err(error.into()),
                };
            let in_trash = self.trash_entry_exists(&tombstone.id, tombstone.epoch)?;
            match (live, in_trash) {
                // Either copy may be the deleted data: keep both until an
                // operator resolves it, and never clear the tombstone meanwhile.
                (true, true) => {
                    return Err(invalid_grant(
                        "a live directory and a same-epoch trash entry both exist for a deleted generation; kept",
                    ));
                }
                (true, false) => {
                    let Some(record) = own.as_ref() else {
                        return Err(invalid_grant(
                            "live directory of a deleted generation has no catalog evidence; kept",
                        ));
                    };
                    // 摘账（5.4）在隔离 rename 之前：mv 不清账，且摘账失败
                    // 保持该代次可重试（tombstone 仍 pending）。rename 失败
                    // 无需配额补偿：该代次已在 Meta 注销、无任何准入路径，
                    // 无配额可写的"fail-open"危害不存在；重试时摘账幂等
                    // 跳过（目录已剥标），rename 继续收敛。
                    self.release_workspace_quota(
                        &record.id,
                        &record.data_dir,
                        tombstone.epoch,
                        false,
                    )?;
                    self.rename_to_trash(record)?;
                    self.sync_trash()?;
                    afs_logging::info!("root.reconcile.tombstone_isolated";
                        "root_id" => ?tombstone.id, "epoch" => tombstone.epoch);
                }
                // Nothing on the live path: the data is in trash or already gone.
                (false, _) => {}
            }
        }
        self.meta.mark_root_tombstones_isolated(
            &self.local_node_id,
            &self.session_id,
            std::slice::from_ref(tombstone),
        )?;
        // The isolated mark is the durable evidence now; the record would only
        // let a same-name create take the trash entry's place.
        if let Some(record) = own {
            self.catalog.remove_prepared_root(&record)?;
        }
        Ok(())
    }

    /// Queues the clear of an isolated tombstone whose trash entry is gone;
    /// one still in trash is cleared by `collect_trash` after removal.
    fn settle_isolated_tombstone(&self, tombstone: RootTombstone) -> Result<()> {
        if !self.trash_entry_exists(&tombstone.id, tombstone.epoch)? {
            self.tombstones
                .lock()
                .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
                .clear
                .insert(tombstone);
        }
        Ok(())
    }

    /// Isolates pending tombstones; a failure keeps the name refused for
    /// adoption and creation and is retried by maintenance.
    fn isolate_pending_tombstones(&self) -> Result<()> {
        let pending = self
            .tombstones
            .lock()
            .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
            .pending
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for tombstone in pending {
            let result = self.isolate_tombstone(&tombstone);
            let isolated = {
                let mut state = self
                    .tombstones
                    .lock()
                    .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?;
                match result {
                    Ok(()) => {
                        state.pending.remove(&tombstone);
                        true
                    }
                    Err(error) => {
                        let error = error.to_string();
                        if state.pending.get(&tombstone) != Some(&error) {
                            afs_logging::warn!("root.reconcile.tombstone_pending";
                                "root_id" => ?tombstone.id, "epoch" => tombstone.epoch,
                                "error" => error.clone());
                        }
                        state.pending.insert(tombstone.clone(), error);
                        false
                    }
                }
            };
            if isolated {
                self.settle_isolated_tombstone(tombstone)?;
            }
        }
        Ok(())
    }

    /// Background retry of tombstoned generations not yet isolated.
    pub(crate) fn retry_pending_tombstones(&self) -> Result<()> {
        self.isolate_pending_tombstones()?;
        self.flush_tombstone_clears()
    }

    /// Clears acknowledged-gone tombstones in Meta. A failed clear stays queued
    /// for the next round; a restart rediscovers it from Meta.
    fn flush_tombstone_clears(&self) -> Result<()> {
        let pending = self
            .tombstones
            .lock()
            .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
            .clear
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        for batch in pending.chunks(MAX_TOMBSTONE_CLEAR_BATCH) {
            match self
                .meta
                .clear_root_tombstones(&self.local_node_id, &self.session_id, batch)
            {
                Ok(()) => {
                    let mut state = self
                        .tombstones
                        .lock()
                        .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?;
                    for tombstone in batch {
                        state.clear.remove(tombstone);
                        afs_logging::info!("root.tombstone.cleared";
                            "root_id" => ?tombstone.id, "epoch" => tombstone.epoch);
                    }
                }
                Err(error) => {
                    afs_logging::warn!("root.tombstone.clear_failed";
                        "count" => batch.len(), "error" => error.to_string());
                }
            }
        }
        Ok(())
    }

    /// A deleted generation of this name may still have data on the live path.
    fn tombstone_pending(&self, id: &RootId) -> Result<bool> {
        Ok(self
            .tombstones
            .lock()
            .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
            .pending
            .keys()
            .any(|tombstone| &tombstone.id == id))
    }

    /// Open the production root manager, hold the local catalog lock for the
    /// process lifetime, and recover all durable local roots through Meta before
    /// the VFS is mounted. Any invalid durable root fails closed by returning an
    /// error instead of silently publishing a partial namespace.
    pub fn open(
        local_node_id: String,
        session_id: String,
        meta: Arc<dyn RootMeta>,
        disk: Arc<LocalFs>,
    ) -> Result<Self> {
        let catalog = LocalFsRootCatalog::new(disk.clone()).lock_and_open()?;
        Self::open_with_catalog(local_node_id, session_id, meta, disk, catalog)
    }

    /// Test/advanced constructor that accepts an already locked catalog.
    pub fn open_with_catalog(
        local_node_id: String,
        session_id: String,
        meta: Arc<dyn RootMeta>,
        disk: Arc<LocalFs>,
        catalog: Box<dyn LockedLocalRootCatalog>,
    ) -> Result<Self> {
        let manager = Self {
            local_node_id,
            session_id,
            meta,
            disk,
            catalog,
            quota: RwLock::new(QuotaSettings::default()),
            jiuwenswarm_source: None,
            control_valid: AtomicBool::new(true),
            roots: RwLock::new(HashMap::new()),
            startup_locations: RwLock::new(HashMap::new()),
            quarantined_legacy_roots: RwLock::new(HashSet::new()),
            pending_legacy_cleanup: Mutex::new(HashSet::new()),
            workspace_locks: Mutex::new(HashMap::new()),
            trash_failures: Mutex::new(HashMap::new()),
            tombstones: Mutex::new(TombstoneReclaim::default()),
        };
        manager.reconcile_on_startup()?;
        manager.recover_workspace_init()?;
        Ok(manager)
    }

    /// 注入磁盘硬配额门禁设置。Assembly 在 `open` 之后、任何流量之前调用
    /// 一次；默认 `QuotaSettings::default()` 为关闭状态，保持既有测试与
    /// 未配置节点的行为不变。
    pub fn set_quota_settings(&self, settings: QuotaSettings) {
        *self
            .quota
            .write()
            .unwrap_or_else(|error| error.into_inner()) = settings;
    }

    /// 在删除/trash 回收释放空间后抬高容量线。容量线的语义是“只增不减”：
    /// 运行期写入导致 `f_bavail` 收缩时不降低它（否则 Σ 未满也会拒绝），
    /// 但删除确实腾出了空间时必须允许它上升；否则满盘重启后容量线为 0，
    /// 即使删掉 workspace 也永远无法再创建，只能再次重启。
    ///
    /// 这里只取当前 `f_bavail` 与旧线取较大值，不改变“启动快照 + 不随
    /// 写入收缩”的预分配语义。
    fn refresh_capacity_line(&self) {
        self.refresh_capacity_line_from(|| {
            super::quota::volume_available_bytes(self.disk.root_path())
        });
    }

    fn refresh_capacity_line_from(&self, available_bytes: impl FnOnce() -> Result<u64>) {
        let quota = self
            .quota
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if !quota.enforced {
            return;
        }
        match available_bytes() {
            Ok(available) => {
                let mut settings = self
                    .quota
                    .write()
                    .unwrap_or_else(|error| error.into_inner());
                if available > settings.capacity_available_bytes {
                    let previous = settings.capacity_available_bytes;
                    settings.capacity_available_bytes = available;
                    afs_logging::info!(
                        "ownerfs.quota.capacity_line_raised";
                        "previous_bytes" => previous,
                        "available_bytes" => available
                    );
                }
            }
            Err(error) => afs_logging::warn!(
                "ownerfs.quota.capacity_line_refresh_failed";
                "error" => error.to_string()
            ),
        }
    }

    /// Compatibility constructor used by existing tests and temporary Node wiring.
    /// It still opens the default LocalFs catalog and panics if the process lock
    /// cannot be acquired; production startup should call `open` and surface the
    /// error instead.
    pub fn new(
        local_node_id: String,
        session_id: String,
        meta: Arc<dyn RootMeta>,
        disk: Arc<LocalFs>,
    ) -> Self {
        Self::open(local_node_id, session_id, meta, disk)
            .expect("OwnerFs root catalog must open before mounting")
    }

    /// Adopt pre-existing first-level directories as workspaces.
    ///
    /// Assembly calls this after startup reconciliation and before mounting.
    /// One failed directory is logged and never stops the scan.
    pub fn adopt_pre_existing_roots(&self) -> AdoptSummary {
        let mut summary = AdoptSummary::default();
        let root = self.disk.root_path();
        let root_dev = match std::fs::metadata(root) {
            Ok(metadata) => metadata.dev(),
            Err(error) => {
                afs_logging::warn!("ownerfs.adopt.root_unavailable";
                    "error" => error.to_string());
                return summary;
            }
        };
        let entries = match std::fs::read_dir(root) {
            Ok(entries) => entries,
            Err(error) => {
                afs_logging::warn!("ownerfs.adopt.root_unreadable";
                    "error" => error.to_string());
                return summary;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    summary.failed += 1;
                    afs_logging::warn!("ownerfs.adopt.entry_failed";
                        "error" => error.to_string());
                    continue;
                }
            };
            summary.scanned += 1;
            let name = entry.file_name();
            match self.adopt_entry(&name, root_dev) {
                Ok(true) => summary.adopted += 1,
                Ok(false) => summary.skipped += 1,
                Err(error) => {
                    summary.failed += 1;
                    afs_logging::warn!("ownerfs.adopt.failed";
                        "name" => name.to_string_lossy().into_owned(),
                        "error" => error.to_string());
                }
            }
        }
        afs_logging::info!("ownerfs.adopt.summary";
            "scanned" => summary.scanned,
            "adopted" => summary.adopted,
            "skipped" => summary.skipped,
            "failed" => summary.failed);
        summary
    }

    fn adopt_entry(&self, name: &OsStr, root_dev: u64) -> Result<bool> {
        let bytes = name.as_bytes();
        if bytes.first() == Some(&b'.') || bytes == b"lost+found" {
            return Ok(false);
        }
        if std::str::from_utf8(bytes).is_err() || !bytes.is_ascii() {
            afs_logging::warn!("ownerfs.adopt.non_ascii_name";
                "name" => String::from_utf8_lossy(bytes).into_owned());
            return Ok(false);
        }
        if 7 + bytes.len() * 2 + 20 > 255 {
            afs_logging::error!("ownerfs.adopt.name_too_long";
                "name" => String::from_utf8_lossy(bytes).into_owned());
            return Ok(false);
        }
        let path = self.disk.root_path().join(name);
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.is_dir() {
            afs_logging::warn!("ownerfs.adopt.not_a_directory";
                "name" => String::from_utf8_lossy(bytes).into_owned());
            return Ok(false);
        }
        if metadata.dev() != root_dev {
            afs_logging::warn!("ownerfs.adopt.mount_point";
                "name" => String::from_utf8_lossy(bytes).into_owned());
            return Ok(false);
        }
        if self.legacy_catalog_owns(&StoragePath::new(name)?)? {
            return Ok(false);
        }
        let id = root_id_from_name(name)?;
        if self.tombstone_pending(&id)? {
            afs_logging::warn!("ownerfs.adopt.tombstoned";
                "name" => String::from_utf8_lossy(bytes).into_owned());
            return Ok(false);
        }
        if self.catalog.lookup_root(&id)?.is_some() {
            return Ok(false);
        }
        if let Some(location) = self.meta.lookup_root_state(&id)?.location {
            if location.home_node_id != self.local_node_id {
                afs_logging::warn!("ownerfs.adopt.foreign_home";
                    "root_id" => ?id,
                    "home_node_id" => location.home_node_id);
            }
            return Ok(false);
        }

        let lock = self.workspace_lock(&id)?;
        let _guard = lock
            .lock()
            .map_err(|_| invalid_grant("workspace lock poisoned"))?;
        if self.catalog.lookup_root(&id)?.is_some()
            || self.meta.lookup_root_state(&id)?.location.is_some()
        {
            return Ok(false);
        }
        let create_intent_id = format!("{}:{}:{}", self.local_node_id, self.session_id, id.0);
        let reservation = self.meta.reserve_root(&id, &create_intent_id, true)?;
        if reservation.id != id
            || reservation.create_intent_id != create_intent_id
            || reservation.requester_node_id != self.local_node_id
            || reservation.requester_session_id != self.session_id
            || reservation.epoch == 0
            || reservation.home_node_id != self.local_node_id
        {
            let _ = self.meta.abort_root(&reservation);
            return Err(invalid_grant(
                "adoption reservation did not stay on this node",
            ));
        }
        let prepared = match self.prepare_local_root(&reservation, PrepareMode::Adopt) {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Err(abort_error) = self.meta.abort_root(&reservation) {
                    afs_logging::warn!("ownerfs.adopt_abort_unconfirmed";
                        "root_id" => id.0.clone(),
                        "prepare_error" => error.to_string(),
                        "abort_error" => abort_error.to_string());
                }
                return Err(error);
            }
        };
        // 纳管激活豁免容量准入（Meta 侧 adopted=true 不推容量条件），
        // 因此这里不再有容量拒绝的补偿分支。其他激活错误（回复丢失的
        // 网络歧义）交由启动 reconcile 收口。
        self.activate_prepared(name.to_os_string(), &prepared)?;
        afs_logging::info!("ownerfs.adopt.adopted";
            "root_id" => ?id,
            "epoch" => reservation.epoch);
        Ok(true)
    }

    /// A historical physical directory must never be reused as a different
    /// workspace whose logical name happens to match the generated path.
    fn legacy_catalog_owns(&self, path: &StoragePath) -> Result<bool> {
        let Some((id, epoch)) = path
            .as_path()
            .to_str()
            .and_then(|path| path.rsplit_once("-e"))
        else {
            return Ok(false);
        };
        let Ok(epoch) = epoch.parse::<u64>() else {
            return Ok(false);
        };
        let id = RootId(id.into());
        if !trash_name(&id, epoch).is_ok_and(|canonical| canonical == *path) {
            return Ok(false);
        }
        Ok(self
            .catalog
            .lookup_root(&id)?
            .is_some_and(|record| record.has_legacy_layout() && record.data_dir == *path))
    }

    fn workspace_lock(&self, id: &RootId) -> Result<Arc<Mutex<()>>> {
        let mut locks = self
            .workspace_locks
            .lock()
            .map_err(|_| invalid_grant("workspace lock map poisoned"))?;
        locks.retain(|_, lock| lock.upgrade().is_some());
        if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
            return Ok(lock);
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(id.clone(), Arc::downgrade(&lock));
        Ok(lock)
    }

    /// Reserve a first-level workspace for this entry session.
    /// Same-session retries reuse a pending Home reservation.
    pub fn reserve_workspace(&self, name: &OsStr) -> Result<RootReservation> {
        validate_root_name(name)?;
        let id = root_id_from_name(name)?;
        let create_intent_id = format!("{}:{}:{}", self.local_node_id, self.session_id, id.0);
        let reservation = self.meta.reserve_root(&id, &create_intent_id, false)?;
        if reservation.id != id
            || reservation.create_intent_id != create_intent_id
            || reservation.requester_node_id != self.local_node_id
            || reservation.requester_session_id != self.session_id
            || reservation.epoch == 0
            || reservation.home_node_id.is_empty()
            || reservation.session_id.is_empty()
            || reservation.prepare_token.is_empty()
        {
            return Err(invalid_grant(
                "reserved workspace does not match this entry session",
            ));
        }
        Ok(reservation)
    }

    /// Prepare a reserved workspace on this node when it is the selected Home.
    /// Reusing a prepared directory with different uid, gid or mode returns
    /// IO_INVALID without cancelling the pending reservation.
    /// The workspace lock covers the Meta identity check, local directory
    /// preparation, catalog publication and activation, preventing duplicate notifications from interleaving with the create.
    pub fn prepare_owner_root(
        &self,
        requester_node_id: &str,
        reservation: &RootReservation,
        params: &RootCreateParams,
    ) -> Result<()> {
        let lock = self.workspace_lock(&reservation.id)?;
        let _guard = lock
            .lock()
            .map_err(|_| invalid_grant("workspace lock poisoned"))?;
        self.validate_home_reservation(requester_node_id, reservation, params)?;
        let state = self.meta.lookup_root_state(&reservation.id)?;
        if state.location.is_some() {
            return Err(Error::coded(
                afs_error::IO_ALREADY_EXISTS,
                "workspace is already active",
            ));
        }
        if state.reservation.as_ref() != Some(reservation) {
            return Err(invalid_grant(
                "workspace reservation changed before Home preparation",
            ));
        }
        let prepared = match self.prepare_local_root(reservation, PrepareMode::Create(params)) {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Err(abort_error) = self.meta.abort_root(reservation) {
                    afs_logging::warn!("ownerfs.prepare_abort_unconfirmed";
                        "root_id" => reservation.id.0.clone(),
                        "home_node_id" => self.local_node_id.clone(),
                        "create_intent_id" => reservation.create_intent_id.clone(),
                        "prepare_error" => error.to_string(),
                        "abort_error" => abort_error.to_string());
                }
                return Err(error);
            }
        };
        let metadata = self.disk.metadata(prepared.data_dir())?;
        if metadata.uid() != params.uid
            || metadata.gid() != params.gid
            || metadata.mode() & 0o7777 != params.mode
        {
            return Err(Error::coded(
                afs_error::IO_INVALID,
                "workspace creation parameters differ from the prepared directory",
            ));
        }
        // Activation may commit before a reply is lost. Keep the durable catalog
        // on any activation error; startup recovery resolves the current state.
        // 容量准入拒绝是例外：Meta 事务从未提交（确定性失败），必须当场
        // 回收 prepare 留下的目录、账目、catalog 记录与悬挂预留，否则同会话
        // 无法重试，空目录还会被启动扫描纳管成幽灵 workspace（§5.6）。
        let name = OsString::from_vec(params.name.clone());
        match self.activate_prepared(name.clone(), &prepared) {
            Ok(()) => {
                if self.jiuwenswarm_source.is_some() {
                    self.finish_workspace_init(
                        reservation.epoch,
                        prepared.quota_limit_bytes().is_some(),
                        prepared.data_dir(),
                        &metadata,
                    );
                }
                Ok(())
            }
            Err(error) if error.code() == afs_error::META_OWNER_QUOTA_CAPACITY => {
                self.compensate_activation_capacity_rejection(&prepared, &name, &metadata);
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn validate_home_reservation(
        &self,
        requester_node_id: &str,
        reservation: &RootReservation,
        params: &RootCreateParams,
    ) -> Result<()> {
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        if requester_node_id.is_empty()
            || reservation.epoch == 0
            || reservation.home_node_id != self.local_node_id
            || reservation.session_id != self.session_id
            || reservation.prepare_token.is_empty()
            || reservation.requester_node_id != requester_node_id
            || reservation.requester_session_id.is_empty()
        {
            return Err(invalid_grant(
                "workspace reservation identity is incomplete",
            ));
        }
        // Home 侧也要拒保留名：entry 侧已经拦过一次，但 Home 收到的是对端
        // 传来的 name，不能假定对端跑的是同一版策略。
        validate_root_name(OsStr::from_bytes(&params.name))?;
        if root_id_from_name(OsStr::from_bytes(&params.name))? != reservation.id
            || params.mode & !0o7777 != 0
            || params.uid == u32::MAX
            || params.gid == u32::MAX
        {
            return Err(invalid_grant("workspace name or permissions are invalid"));
        }
        let expected = format!(
            "{}:{}:{}",
            reservation.requester_node_id, reservation.requester_session_id, reservation.id.0
        );
        if reservation.create_intent_id != expected {
            return Err(invalid_grant("workspace create intent id is not canonical"));
        }
        Ok(())
    }

    /// Prepare durable local evidence while the caller holds the workspace lock.
    /// Errors here precede activation and can safely cancel this reservation.
    fn prepare_local_root(
        &self,
        reservation: &RootReservation,
        mode: PrepareMode<'_>,
    ) -> Result<PreparedRoot> {
        let name = match mode {
            PrepareMode::Create(params) => OsString::from_vec(params.name.clone()),
            PrepareMode::Adopt => root_name_from_id(&reservation.id)?,
        };
        let data_dir = root_data_dir(&name, reservation.epoch)?;
        let local_prepare_id = format!("{}:{}", reservation.prepare_token, self.session_id);
        let adopted = matches!(mode, PrepareMode::Adopt);
        // 生效的磁盘硬配额：Create 时由请求值（缺省则 Home 默认）解析，
        // Adopt（存量纳管，5.2）回落 Home 默认额度——目录已有数据可能超
        // 过该额度，照常设满额，查询侧自然呈现 over_quota。
        let quota_limit = match &mode {
            PrepareMode::Create(params) => self.resolve_quota_limit(params.quota_limit_bytes)?,
            PrepareMode::Adopt => self.resolve_quota_limit(None)?,
        };
        // 卷能力必须早于任何目录创建/打标：缺 prjquota 时在这里就失败，
        // 不会留下“整棵树已被改号、限额却没生效”的现场。`resolve_quota_limit`
        // 保持纯解析，便于单测覆盖额度语义。
        if quota_limit.is_some() {
            super::quota::require_capability(self.disk.root_path())?;
        }
        // A deleted generation's data may still be on this path, and its kept
        // catalog record would let the code below reuse it in place.
        if self.tombstone_pending(&reservation.id)? {
            return Err(Error::coded(
                afs_error::META_OWNER_ROOT_BUSY,
                "an earlier deleted generation of this workspace is not reclaimed yet",
            ));
        }
        let mut local_record = self.catalog.lookup_root(&reservation.id)?;
        if local_record
            .as_ref()
            .is_some_and(LocalRootRecord::has_legacy_layout)
            || self.legacy_catalog_owns(&data_dir)?
        {
            return Err(invalid_grant(
                "workspace path is owned by a legacy OwnerFs catalog record",
            ));
        }
        // Native names map every generation of one workspace to the same
        // directory, so a same-name create may find its predecessor on disk.
        // Without initialization, a prior Create record allows in-place reuse.
        // A seeded tree instead requires its per-generation marker below.
        let prior_create_preparation = self.jiuwenswarm_source.is_none()
            && local_record.as_ref().is_some_and(|record| !record.adopted);
        if let Some(record) = &local_record
            && record.epoch < reservation.epoch
        {
            // The current reservation was verified under the workspace lock.
            // Retire only a fenced, canonical generation without a local runtime.
            if record.epoch == 0
                || record.name != name
                || root_id_from_name(&record.name)? != record.id
                || root_data_dir(&record.name, record.epoch)? != record.data_dir
                || record.local_prepare_id.is_empty()
                || self
                    .roots
                    .read()
                    .map_err(|_| invalid_grant("root cache lock poisoned"))?
                    .contains_key(&record.id)
            {
                return Err(invalid_grant(
                    "conflicting local catalog record already exists",
                ));
            }
            // Never reuse an earlier seed with the new request's identity or
            // template. Without a matching marker the existing-data guard applies.
            if !adopted && !record.adopted && self.jiuwenswarm_source.is_some() {
                self.reclaim_initialized_root(record.epoch, &data_dir)?;
            }
            self.retire_fenced_root(record)?;
            local_record = None;
        }
        // 容量拒绝补偿只回收本次创建的目录，绝不删除纳管或复用的存量数据。
        let mut created_now = false;
        if let Some(record) = local_record {
            // Same-epoch reuse: adoption and create mint byte-identical intents,
            // so the same session re-reserves and Meta hands back this very
            // reservation. A create must still never take over a directory an
            // interrupted adoption recorded; the scene is left for the startup
            // scan to close. Adopt-mode retries of that preparation keep working.
            if record.adopted && matches!(mode, PrepareMode::Create(_)) {
                return Err(invalid_grant(
                    "workspace record holds adopted data; resolve it before creating this name",
                ));
            }
            if record.name != name
                || record.epoch != reservation.epoch
                || record.data_dir != data_dir
                || record.local_prepare_id != local_prepare_id
            {
                return Err(invalid_grant(
                    "conflicting local catalog record already exists",
                ));
            }
            if !self.disk.metadata(&data_dir)?.is_dir() {
                return Err(invalid_grant(
                    "local catalog points to a missing workspace directory",
                ));
            }
            // 重复准备同一预留（重试 / 保留目录）：幂等重放配额门禁，维持
            // “本地记录存在 ⇒ 配额已生效” 的不变式。目录与记录是此前一次
            // Create 准备的持久产物，失败时按既有策略保留现场，由启动
            // 扫描收口。
            //
            // 这一步在 workspace 锁内，而整树打标是同步全量递归 ioctl：大
            // 目录上每次重试都重扫一遍会长时间挡住该 workspace 的删除/调额。
            // 先做一次只读的"已全部归属本代际"判定，满足时只需确认 root 的
            // 限额，不走整树。
            let path = self.disk.root_path().join(data_dir.as_path());
            let already_tagged = match (
                quota_limit,
                super::quota::projid_from_epoch(reservation.epoch),
            ) {
                (Some(limit), Ok(projid)) if super::quota::project_tree_matches(&path, projid) => {
                    self.apply_quota_limit(&path, projid, limit)?;
                    true
                }
                _ => false,
            };
            if !already_tagged {
                self.enforce_quota_gate(&data_dir, reservation.epoch, quota_limit, true)?;
            }
        } else {
            match (mode, self.jiuwenswarm_source.as_deref()) {
                (PrepareMode::Create(params), Some(source))
                    if self
                        .disk
                        .metadata(&data_dir)
                        .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    self.initialize_workspace(reservation, params, &data_dir, quota_limit, source)?;
                    created_now = true;
                }
                (PrepareMode::Create(params), _) => {
                    // Keep the directory owner-readable while opening the durability
                    // handle. The requested final mode may be 000, and LocalFs opens
                    // directories with O_RDONLY.
                    let temporary_mode = params.mode | 0o700;
                    match self.disk.mkdir(&data_dir, temporary_mode) {
                        Ok(()) => created_now = true,
                        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                            let existing = self.disk.metadata(&data_dir)?;
                            if !existing.is_dir() {
                                return Err(invalid_grant(
                                    "reserved workspace path exists but is not a directory",
                                ));
                            }
                            // Creation may only keep an existing directory in
                            // place. Startup cleanup deliberately retains
                            // native-named directories, and replacing an empty
                            // one would silently change the inode behind the
                            // same name. Keeping it in place promises the
                            // inode only: the request's uid/gid/mode are
                            // applied below exactly as to a fresh directory —
                            // an empty directory holds no data to protect. A
                            // nonempty predecessor is kept only when the
                            // retired record proves an earlier Create
                            // preparation made it (never activated, so it is
                            // this workspace's own data); adopted records and
                            // unrecorded directories hold business data that a
                            // new create must never take over: fail closed and
                            // keep the evidence.
                            if !prior_create_preparation
                                && std::fs::read_dir(
                                    self.disk.root_path().join(data_dir.as_path()),
                                )?
                                .next()
                                .is_some()
                            {
                                return Err(Error::coded(
                                    afs_error::IO_DIRECTORY_NOT_EMPTY,
                                    "workspace path already contains data; resolve it before creating this name",
                                ));
                            }
                            // The reuse rewrites the directory's identity to
                            // the request; say so instead of leaving a silent
                            // drift for an operator watching the directory.
                            if existing.mode() & 0o7777 != params.mode
                                || existing.uid() != params.uid
                                || existing.gid() != params.gid
                            {
                                afs_logging::warn!("root.create.reused_retained_directory";
                                    "data_dir" => ?data_dir,
                                    "previous_mode" => format!("{:o}", existing.mode() & 0o7777));
                            }
                        }
                        Err(error) => return Err(Error::from(error)),
                    }
                    // A daemon umask may have removed the temporary owner bits from
                    // mkdir; chmod before open makes the handle acquisition reliable.
                    self.disk.chmod(&data_dir, temporary_mode)?;
                    let directory = self.disk.open_dir(&data_dir)?;
                    self.disk
                        .chown(&data_dir, Some(params.uid), Some(params.gid))?;
                    self.disk.chmod(&data_dir, params.mode)?;
                    directory.sync_all()?;
                    self.disk.sync_root()?;
                    // 磁盘硬配额门禁（fail-closed）：打 projid → 设硬限制 →
                    // 自证。任一步失败，回滚本次创建并让上层 abort Meta 预留，
                    // workspace 绝不进入可写路径。目录尚未写入 catalog，无需
                    // 目录记录回滚。
                    if let Err(error) = self.enforce_quota_gate(
                        &data_dir,
                        reservation.epoch,
                        quota_limit,
                        !created_now,
                    ) {
                        self.rollback_quota_failure(
                            &data_dir,
                            reservation.epoch,
                            created_now,
                            &error,
                        );
                        return Err(error);
                    }
                }
                (PrepareMode::Adopt, _) => {
                    if !self.disk.metadata(&data_dir)?.is_dir() {
                        return Err(invalid_grant("adopted workspace directory is missing"));
                    }
                    // 存量纳管（5.2）：根目录先打 projid（此后新建条目自动
                    // 继承），再递归迁移存量条目——文件系统经 dquot_transfer
                    // 自动把用量迁入新 projid 账户（穿刺实证，无需 du 预扫），
                    // 最后设满额并自证。纳管在启动扫描（mount 前、目录不可
                    // 写期间）执行；任一步失败则本次 adoption 失败关闭，上层
                    // abort Meta 预留，下次启动重试幂等收敛。
                    if let Some(limit) = quota_limit {
                        let path = self.disk.root_path().join(data_dir.as_path());
                        let projid = super::quota::projid_from_epoch(reservation.epoch)?;
                        // 纳管先改整棵树、后设限，能力检查必须前置。
                        super::quota::require_capability(&path)?;
                        // 大目录树的迁移是同步全量扫描，可能长时间无诊断；
                        // 记录耗时并在超过 10 秒时告警（M4 可运维性）。
                        let started = std::time::Instant::now();
                        let entries = super::quota::apply_project_tree(&path, projid)?;
                        super::quota::set_limit(&path, projid, limit)?;
                        super::quota::verify(&path, projid, limit)?;
                        let elapsed = started.elapsed();
                        if elapsed > std::time::Duration::from_secs(10) {
                            afs_logging::warn!(
                                "ownerfs.quota.adopt_slow";
                                "data_dir" => ?data_dir,
                                "epoch" => reservation.epoch,
                                "adopted_entries" => entries,
                                "elapsed_ms" => elapsed.as_millis() as u64
                            );
                        }
                        afs_logging::info!(
                            "ownerfs.quota.adopted";
                            "data_dir" => ?data_dir,
                            "epoch" => reservation.epoch,
                            "adopted_entries" => entries,
                            "elapsed_ms" => elapsed.as_millis() as u64
                        );
                    }
                    self.disk.open_dir(&data_dir)?.sync_all()?;
                    self.disk.sync_root()?;
                }
            }
            let record = LocalRootRecord {
                id: reservation.id.clone(),
                name,
                epoch: reservation.epoch,
                data_dir: data_dir.clone(),
                local_prepare_id: local_prepare_id.clone(),
                adopted,
            };
            if let Err(error) = self.catalog.persist_prepared_root(&record) {
                if created_now && self.jiuwenswarm_source.is_some() {
                    self.rollback_initialized_root(reservation, &data_dir);
                }
                return Err(error);
            }
        }
        Ok(PreparedRoot::new(
            reservation.clone(),
            data_dir,
            local_prepare_id,
            1,
            adopted,
            created_now,
            quota_limit,
        ))
    }

    /// 解析本次创建生效的硬配额上限。配额未启用时返回 `None`；启用时
    /// 请求值优先（0 视为未提供），缺省回落到 Home 默认，并校验
    /// `0 < limit <= quota_max_limit`。
    fn resolve_quota_limit(&self, requested: Option<u64>) -> Result<Option<u64>> {
        let quota = self
            .quota
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let requested = requested.filter(|limit| *limit > 0);
        if !quota.enforced {
            // 显式要硬限而这个 Home 不执行配额：拒绝，绝不静默降成无限额。
            // 普通创建（不带 quota_limit_bytes）照常返回 None。
            if requested.is_some() {
                return Err(Error::coded(
                    afs_error::IO_QUOTA_NOT_SUPPORTED,
                    "quota_limit_bytes was requested but hard quota is not enforced on \
                     this Home (ownerfs_quota_enforced=false); omit quota_limit_bytes \
                     or enable quota on the Home",
                ));
            }
            return Ok(None);
        }
        let using_default = requested.is_none();
        let limit = requested.unwrap_or(quota.default_limit_bytes);
        if limit == 0 {
            return Err(Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                "quota is enforced but the workspace limit is missing",
            ));
        }
        if limit > quota.max_limit_bytes {
            // 参数越界走参数错误（API 400），与门禁/内核失败（500）区分。
            // 默认额度越界是配置错误：不能悄悄按卷上限截断。
            let message = if using_default {
                format!(
                    "ownerfs_quota_default_limit_bytes ({limit}) exceeds the volume \
                     capacity limit ({}); lower the default, enlarge the volume, or pass \
                     quota_limit_bytes explicitly",
                    quota.max_limit_bytes
                )
            } else {
                format!(
                    "workspace quota limit {limit} bytes exceeds the volume capacity {} bytes",
                    quota.max_limit_bytes
                )
            };
            return Err(Error::coded(afs_error::CLIENT_ARGUMENT_INVALID, message));
        }
        Ok(Some(limit))
    }

    /// 磁盘硬配额门禁：目录打 projid + `PROJINHERIT`，为该 projid 设置
    /// 硬限制，然后自证目录归属与内核账面。`limit` 为 `None` 时门禁
    /// 关闭（未启用配额）。
    ///
    /// `whole_tree` 决定存量条目是否也要迁移到本代际的 projid：新建空目录
    /// 只需要根目录；复用/纳管的目录可能已有子目录和文件，它们不会因为
    /// 根目录换 projid 而自动迁移，必须整树打标，否则既有数据和新写入仍
    /// 记在旧 projid（甚至 projid 0）账上，绕过本 workspace 的硬限。
    /// 返回本次打标的条目数（根目录计 1）。
    fn enforce_quota_gate(
        &self,
        data_dir: &StoragePath,
        epoch: u64,
        limit: Option<u64>,
        whole_tree: bool,
    ) -> Result<u64> {
        let Some(limit) = limit else {
            return Ok(0);
        };
        let path = self.disk.root_path().join(data_dir.as_path());
        let projid = super::quota::projid_from_epoch(epoch)?;
        // 门禁重放（启动 reconcile、删除补偿、调额持平）同样先判能力：
        // apply_project_tree 会改整棵树的 project 号，不可回滚。
        super::quota::require_capability(&path)?;
        let applied = if whole_tree {
            super::quota::apply_project_tree(&path, projid)?
        } else {
            super::quota::apply_project(&path, projid)?;
            1
        };
        self.apply_quota_limit(&path, projid, limit)?;
        Ok(applied)
    }

    /// 在已打标的目录上设置并自证硬限额。Set 与 verify 必须成对出现，
    /// 避免只写内核账面而没有读回校验。
    fn apply_quota_limit(&self, path: &std::path::Path, projid: u32, limit: u64) -> Result<()> {
        super::quota::set_limit(path, projid, limit)?;
        super::quota::verify(path, projid, limit)
    }

    /// 门禁失败后的尽力回滚。`IO_QUOTA_UPDATE_FAILED` 表示内核侧可能已
    /// 留下半状态，需要清空该 projid 的配额账目并撤销目录的 project 归
    /// 属；`IO_QUOTA_NOT_SUPPORTED` 则从未生效，仅清理目录本身。回滚失
    /// 败只记录告警，不掩盖原始门禁错误。
    fn rollback_quota_failure(
        &self,
        data_dir: &StoragePath,
        epoch: u64,
        created_now: bool,
        error: &Error,
    ) {
        let path = self.disk.root_path().join(data_dir.as_path());
        if error.code() == afs_error::IO_QUOTA_UPDATE_FAILED
            && let Ok(projid) = super::quota::projid_from_epoch(epoch)
        {
            if let Err(zero) = super::quota::zero_limit(&path, projid) {
                afs_logging::warn!("ownerfs.quota.rollback.zero_limit_failed";
                    "data_dir" => ?data_dir,
                    "error" => zero.to_string());
            }
            if let Err(strip) = super::quota::strip_project(&path) {
                afs_logging::warn!("ownerfs.quota.rollback.strip_failed";
                    "data_dir" => ?data_dir,
                    "error" => strip.to_string());
            }
        }
        if created_now {
            // 回滚也走 LocalFs 原语并 fsync 根目录：绕过它的裸 std::fs 调用
            // 会留下未持久化的目录条目（m5）。
            if let Err(remove) = self.disk.remove_dir(data_dir) {
                afs_logging::warn!("ownerfs.quota.rollback.remove_dir_failed";
                    "data_dir" => ?data_dir,
                    "error" => remove.to_string());
            } else if let Err(sync) = self.disk.sync_root() {
                afs_logging::warn!("ownerfs.quota.rollback.sync_root_failed";
                    "data_dir" => ?data_dir,
                    "error" => sync.to_string());
            }
        }
    }

    /// 5.3 重启配额 reconcile：在 quota settings 注入之后、挂载之前由
    /// assembly 调用（构造期 `reconcile_on_startup` 早于 settings 注入，
    /// 配额校验必须在这里补跑）。对每个已恢复的 live workspace 对照 Meta
    /// 权威 limit 读回校验（`reconcile_root_quota`），不一致时重放完整
    /// 门禁修复。
    ///
    /// 只有**确定的内核故障**才把 workspace 移出授权缓存（degraded，读写均
    /// 拒绝）。Meta 暂时查不到不构成配额故障——该 root 的归属已由
    /// `reconcile_on_startup` 按 Meta 权威快照准入，这里保持现状，留给下一次
    /// 启动或缓存重建时的门禁重放。把瞬时不可达当成 degraded 会让一次 Meta
    /// 抖动静默下线本节点的一批 workspace，而环境本身完全正常。
    pub fn reconcile_quota_on_startup(&self) -> Result<()> {
        let entries: Vec<(RootId, u64, StoragePath)> = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .values()
            .map(|root| (root.id.clone(), root.epoch, root.data_dir.clone()))
            .collect();
        let total = entries.len();
        let mut verified = 0usize;
        let mut repaired = 0usize;
        let mut unverified = 0usize;
        // degraded 聚合诊断（M12）：整个卷缺 prjquota 等环境问题会让每个
        // workspace 逐条降级，这里汇总一条 error，避免只在逐条日志里可见。
        let mut degraded = 0usize;
        for (id, epoch, data_dir) in entries {
            let location = match self.meta.lookup_root(&id) {
                Ok(location) => location,
                Err(error) => {
                    // 查询失败不等于“没有配额要求”：首轮清单里这一代若已
                    // 带限额，就按那份权威快照继续复核，复核不过照样降级。
                    // 只有清单里也没有记录的根才真正无事可做。
                    let snapshot = self
                        .startup_locations
                        .read()
                        .map_err(|_| invalid_grant("startup quota snapshot lock poisoned"))?
                        .get(&id)
                        .cloned();
                    let Some(location) = snapshot.filter(|location| location.epoch == epoch) else {
                        unverified += 1;
                        afs_logging::warn!(
                            "root.reconcile.quota_unverified";
                            "root_id" => ?id,
                            "epoch" => epoch,
                            "error" => error.to_string()
                        );
                        continue;
                    };
                    afs_logging::warn!(
                        "root.reconcile.quota_lookup_failed_using_startup_snapshot";
                        "root_id" => ?id,
                        "epoch" => epoch,
                        "quota_limit_bytes" => location.quota_limit_bytes,
                        "error" => error.to_string()
                    );
                    Some(location)
                }
            };
            match self.reconcile_root_quota(&id, epoch, &data_dir, location.as_ref()) {
                Ok(QuotaReconcile::Consistent) => verified += 1,
                Ok(QuotaReconcile::Repaired) => repaired += 1,
                Ok(QuotaReconcile::Skipped) => {}
                Err(error) => {
                    // degraded：从缓存移除，读写均拒绝；catalog 记录保留，
                    // 修复环境后重启或重建缓存即恢复。
                    self.roots
                        .write()
                        .map_err(|_| invalid_grant("root cache lock poisoned"))?
                        .remove(&id);
                    degraded += 1;
                    afs_logging::error!(
                        "root.reconcile.quota_degraded";
                        "root_id" => ?id,
                        "epoch" => epoch,
                        "error" => error.to_string()
                    );
                }
            }
        }
        // 正常启动没有任何逐条日志，缺了汇总就无法区分"校验跑过且全绿"与
        // "校验根本没跑"，也就无从确认 fail-closed 门禁真的生效。
        if total > 0 {
            afs_logging::info!(
                "root.reconcile.quota_summary";
                "total" => total,
                "verified" => verified,
                "repaired" => repaired,
                "unverified" => unverified,
                "degraded" => degraded
            );
        }
        if degraded > 0 {
            afs_logging::error!(
                "root.reconcile.quota_degraded_summary";
                "degraded" => degraded,
                "total" => total
            );
        }
        Ok(())
    }

    /// 5.3 单 workspace 的配额校验：对照 Meta 权威 limit 读回（verify）；
    /// 不一致（账面漂移或环境未就绪）时重放完整门禁（apply + set +
    /// verify）重设并记日志。Meta 无 limit 记录（未启用配额期间创建的
    /// workspace）、配额未启用、Meta 代次或 Home 归属已越过缓存条目（并发
    /// 删除/重建/迁移中）时跳过，由删除/创建流程自行收口。
    ///
    /// 额度超过当前卷容量的上限不是"故障"：容量变小（换盘、缩容）时若按
    /// 故障处理，这些 workspace 会被移出授权缓存，而调额接口又要求它在缓存
    /// 里，等于删掉了唯一的自救入口。这里按上限生效并记录偏差，写入时由内核
    /// 硬限继续兜底。
    fn reconcile_root_quota(
        &self,
        id: &RootId,
        epoch: u64,
        data_dir: &StoragePath,
        location: Option<&RootLocation>,
    ) -> Result<QuotaReconcile> {
        let Some(location) = location else {
            return Ok(QuotaReconcile::Skipped);
        };
        // 缓存条目只对"本机是这个代次的 Home"有意义；归属已迁走的代次不该
        // 在这里被校验或修复，日志也不该把它报成配额故障。
        if location.epoch != epoch || location.home_node_id != self.local_node_id {
            return Ok(QuotaReconcile::Skipped);
        }
        let Some(limit) = location.quota_limit_bytes else {
            return Ok(QuotaReconcile::Skipped);
        };
        let quota = self
            .quota
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if !quota.enforced {
            return Ok(QuotaReconcile::Skipped);
        }
        // 额度超过当前卷容量**不是故障，也不改写它**：Meta 是 limit 的唯一
        // 权威来源，内核把超容量的额度当作普通上限接受，写入时先撞住自己
        // 的 quota、再由 ENOSPC 兜底。若在这里按 `max_limit_bytes` 截断并
        // 重设内核，就会产生"GET 报大额度、写入按小额度被拒"的长期矛盾，
        // 而且每次重启都再截一次，把运维配置的额度永久性地悄悄缩小。
        // 只记录偏差，让运维能用 `PUT /v1/workspaces/{owner}/quota` 主动收敛。
        if limit > quota.max_limit_bytes {
            afs_logging::warn!(
                "root.reconcile.quota_limit_exceeds_volume";
                "root_id" => ?id,
                "epoch" => epoch,
                "limit_bytes" => limit,
                "max_limit_bytes" => quota.max_limit_bytes,
                "action" => "kept: Meta is authoritative for the limit"
            );
        }
        let path = self.disk.root_path().join(data_dir.as_path());
        let projid = super::quota::projid_from_epoch(epoch)?;
        match super::quota::verify(&path, projid, limit) {
            Ok(()) => Ok(QuotaReconcile::Consistent),
            Err(error) => {
                // verify 失败无法区分"账面漂移"与"环境未就绪"：统一重放
                // 完整门禁（幂等），成功即修复，失败由调用方标记 degraded。
                self.enforce_quota_gate(data_dir, epoch, Some(limit), true)?;
                afs_logging::warn!(
                    "root.reconcile.quota_repaired";
                    "root_id" => ?id,
                    "epoch" => epoch,
                    "limit_bytes" => limit,
                    "verify_error" => error.to_string()
                );
                Ok(QuotaReconcile::Repaired)
            }
        }
    }

    /// 删除回收（5.4）：移入 trash / 删除目录之前摘除该代次的配额账目
    /// 并剥离目录的 project 归属（穿刺实证：mv 进 trash 不清账，账目残
    /// 留会持续占用 projid 记录并触发泄漏告警）。删除失败回滚时调用方
    /// 一律按 Meta 权威记录重放门禁补偿（N1），不区分本次是否真的摘过账。
    ///
    /// 是否“摘”不能只看目录上的号：`ownerfs_data_dir` 是客户卷上的普通
    /// 目录，ext4 的 project 继承会让新建的 workspace 直接带上父目录的
    /// 外部 projid，而配额关闭（默认部署）时 AFS 一次都不碰 xattr。是否
    /// 由本代次设过，只认两种证据：Meta 该代次的 `quota_limit_bytes`，
    /// 或目录号等于本代次派生值（见 `release_claim`）。
    ///
    /// `IO_QUOTA_NOT_SUPPORTED` 表示卷/文件系统根本不支持 project quota
    /// 的 xattr（典型：配额关闭后把数据根放到 NFS/tmpfs/overlay，或
    /// `FS_IOC_FSGETXATTR` 不可用）。此时没有可摘的账目，删除不能因此
    /// 失败；按未打标处理并告警，保证 `ownerfs_quota_enforced=false`
    /// 的回退开关仍能正常删除 workspace。
    fn release_workspace_quota(
        &self,
        id: &RootId,
        data_dir: &StoragePath,
        epoch: u64,
        applied_here: bool,
    ) -> Result<()> {
        let path = self.disk.root_path().join(data_dir.as_path());
        let projid = super::quota::projid_from_epoch(epoch)?;
        // 本次刚完成打标的路径（容量拒绝补偿）不需要查 Meta：它自己就是
        // 权威证据；其余路径只认 Meta 的代次记录。
        let claim = if applied_here {
            super::quota::ReleaseClaim::Ours
        } else {
            self.release_claim(id, epoch)
        };
        match super::quota::release_quota(&path, projid, claim) {
            Ok(outcome) => {
                afs_logging::info!("ownerfs.quota.release";
                    "root_id" => ?id,
                    "data_dir" => ?data_dir,
                    "epoch" => epoch,
                    "outcome" => ?outcome);
                Ok(())
            }
            Err(error) if error.code() == afs_error::IO_QUOTA_NOT_SUPPORTED => {
                afs_logging::warn!(
                    "ownerfs.quota.release_unsupported";
                    "data_dir" => ?data_dir,
                    "epoch" => epoch,
                    "error" => error.to_string()
                );
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// 这一代次的磁盘配额是否由 AFS 设过。Meta 的 `quota_limit_bytes` 是
    /// 唯一的持久证据（创建与纳管都在激活事务里落账）；查不到时说明记录
    /// 已注销（tombstone 回收）或暂时不可达，返回 `Maybe` 让
    /// `release_quota` 只在目录号与本代次派生值相等时才回收——外部项目号
    /// 因此原样不动，删除照常完成。
    fn release_claim(&self, id: &RootId, epoch: u64) -> super::quota::ReleaseClaim {
        match self.meta.lookup_root(id) {
            Ok(Some(location))
                if location.epoch == epoch && location.quota_limit_bytes.is_some() =>
            {
                super::quota::ReleaseClaim::Ours
            }
            Ok(_) => super::quota::ReleaseClaim::Maybe,
            Err(error) => {
                // 摘账不能因为一次 Meta 抖动阻塞删除：退回“只认派生值”
                // 的判定，宁可漏清一条账目，也不让普通 workspace 删不掉。
                afs_logging::warn!("ownerfs.quota.release.claim_unavailable";
                    "root_id" => ?id,
                    "epoch" => epoch,
                    "error" => error.to_string());
                super::quota::ReleaseClaim::Maybe
            }
        }
    }

    /// 容量准入拒绝（§5.6）后的立即补偿。`META_OWNER_QUOTA_CAPACITY` 是
    /// Meta 的确定性拒绝——激活事务从未提交；而本地 prepare 已经打标设限、
    /// 写入 catalog 并悬挂预留。不补偿会留下"目录已记账而 Meta 无根"的
    /// 隐形记账状态与同会话无法重试的悬挂预留。与其他激活错误（回复丢失
    /// 的网络歧义，交由启动 reconcile 收口）不同，这里必须当场收口：
    /// 撤销预留、清掉 prepared 记录并摘账。仅移除本次自建空目录或标记
    /// 确认属于同一预留的初始化目录，复用的存量目录保留等待重试/纳管。
    /// 补偿步失败只告警不吞并原始错误：残留的限额账目不会影响
    /// 任何 workspace 的写入（目录已无 projid，不再记账），但也**没有自动
    /// 回收机制**。需要收敛时由运维在该卷上手工枚举 project quota 并清零。
    fn compensate_activation_capacity_rejection(
        &self,
        prepared: &PreparedRoot,
        name: &OsStr,
        metadata: &std::fs::Metadata,
    ) {
        let reservation = prepared.reservation();
        // A seeded tree is released only after its private marker is verified
        // and the tree has been moved out of the native namespace.
        let initialized = self.jiuwenswarm_source.is_some()
            && (prepared.created_now() || self.may_have_init_marker(prepared, metadata));
        if !initialized
            && prepared.quota_limit_bytes().is_some()
            && let Err(release_error) = self.release_workspace_quota(
                &reservation.id,
                prepared.data_dir(),
                reservation.epoch,
                true,
            )
        {
            afs_logging::warn!("ownerfs.quota.capacity_rollback_release_failed";
                "root_id" => ?reservation.id,
                "data_dir" => ?prepared.data_dir(),
                "release_error" => release_error.to_string());
        }
        if let Err(abort_error) = self.meta.abort_root(reservation) {
            afs_logging::warn!("ownerfs.quota.capacity_rollback_abort_failed";
                "root_id" => ?reservation.id,
                "abort_error" => abort_error.to_string());
        }
        let record = LocalRootRecord {
            id: reservation.id.clone(),
            name: name.to_os_string(),
            epoch: reservation.epoch,
            data_dir: prepared.data_dir().clone(),
            local_prepare_id: prepared.local_prepare_id().to_owned(),
            adopted: prepared.adopted(),
        };
        if let Err(record_error) = self.catalog.remove_prepared_root(&record) {
            afs_logging::warn!("ownerfs.quota.capacity_rollback_record_failed";
                "root_id" => ?reservation.id,
                "record_error" => record_error.to_string());
        } else if initialized {
            self.rollback_initialized_root(reservation, prepared.data_dir());
        } else if prepared.created_now() {
            // 走 LocalFs 原语并 fsync 根目录（m5），与门禁失败的回滚同构。
            if let Err(remove_error) = self.disk.remove_dir(prepared.data_dir()) {
                afs_logging::warn!("ownerfs.quota.capacity_rollback_remove_dir_failed";
                    "root_id" => ?reservation.id,
                    "data_dir" => ?prepared.data_dir(),
                    "remove_error" => remove_error.to_string());
            } else if let Err(sync_error) = self.disk.sync_root() {
                afs_logging::warn!("ownerfs.quota.capacity_rollback_sync_root_failed";
                    "root_id" => ?reservation.id,
                    "data_dir" => ?prepared.data_dir(),
                    "sync_error" => sync_error.to_string());
            }
        }
    }

    /// 删除失败路径上的配额补偿（B1/N1）：删除（remove_dir /
    /// rename_to_trash）失败、workspace 恢复可用前，按 Meta 权威 limit
    /// 幂等重放门禁——同时覆盖本次已摘账与前次失败重试时已摘账的半状态，
    /// 回滚后的 workspace 必须仍然受限。补偿失败由调用方封闭准入，
    /// 不得静默放行一个无配额可写的 workspace。
    fn restore_workspace_quota(&self, record: &LocalRootRecord) -> Result<()> {
        let Some(location) = self.meta.lookup_root(&record.id)? else {
            return Err(Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                format!(
                    "cannot restore quota after a failed delete: workspace {} \
                     is missing its Meta record",
                    record.id.0
                ),
            ));
        };
        if location.epoch != record.epoch {
            return Err(Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                format!(
                    "cannot restore quota after a failed delete: workspace {} \
                     changed epoch ({}) while deleting epoch {}",
                    record.id.0, location.epoch, record.epoch
                ),
            ));
        }
        // Meta 无 limit ⇒ 配额未启用（该 workspace 创建于配额关闭期间），
        // 无可补偿；这也是调用方无条件幂等补偿的依据（N1）：补偿只在
        // Meta 权威记录持有 limit 时进行。
        let Some(limit) = location.quota_limit_bytes else {
            return Ok(());
        };
        self.enforce_quota_gate(&record.data_dir, record.epoch, Some(limit), false)?;
        Ok(())
    }

    /// 把内核限额恢复成 Meta 的旧值（调额失败且确定未提交时）。恢复失败
    /// 只告警：内核比 Meta 低是欠配的安全方向，由重启 reconcile 收敛。
    fn restore_kernel_quota(
        &self,
        path: &std::path::Path,
        projid: u32,
        limit: u64,
        location: &RootLocation,
    ) {
        if let Err(restore) = self.apply_quota_limit(path, projid, limit) {
            afs_logging::warn!(
                "ownerfs.quota.update_kernel_restore_failed";
                "root_id" => ?location.id,
                "epoch" => location.epoch,
                "limit_bytes" => limit,
                "error" => restore.to_string()
            );
        }
    }

    /// Meta 调额失败是否**可能已经提交**。容量准入拒绝、参数错误、身份/
    /// 代次不符都在事务提交前返回；超时、传输不可用、取消与内部错误可能
    /// 发生在提交之后（回复丢失），必须按“结果未知”处理，不能据此把内核
    /// 放宽回旧额度。
    fn quota_update_outcome_unknown(error: &Error) -> bool {
        matches!(
            error.kind(),
            afs_error::ErrorKind::DeadlineExceeded
                | afs_error::ErrorKind::Unavailable
                | afs_error::ErrorKind::Cancelled
                | afs_error::ErrorKind::Internal
                | afs_error::ErrorKind::Unknown
        )
    }

    /// 查询 workspace 的配额账面（Home 侧执行）。`None` 表示该
    /// workspace 未启用配额；limit 以 Meta 记录为准，used 来自内核账目。
    pub fn workspace_quota(
        &self,
        location: &RootLocation,
    ) -> Result<Option<super::quota::QuotaState>> {
        let Some(limit) = location.quota_limit_bytes else {
            return Ok(None);
        };
        let projid = super::quota::projid_from_epoch(location.epoch)?;
        let state = super::quota::read_state(self.disk.root_path(), projid)?;
        Ok(Some(super::quota::QuotaState {
            limit_bytes: limit,
            used_bytes: state.used_bytes,
        }))
    }

    /// 5.5 动态调额（Home 侧执行）：校验（0 < limit ≤ quota_max_limit）→
    /// 按方向选择顺序：提额先 Meta 容量准入再改内核；降额/持平先改内核
    /// 再落 Meta。任何失败路径上内核限额都不高于 Meta 权威值，因此保留
    /// root 在授权缓存中，由重试或重启 reconcile 收敛，不封闭 workspace。
    /// 与创建/删除共用 workspace 锁，避免与删除/重建竞态。`None` 表示该
    /// workspace 未启用配额。
    pub fn update_workspace_quota(
        &self,
        location: &RootLocation,
        limit: u64,
    ) -> Result<Option<super::quota::QuotaState>> {
        if location.quota_limit_bytes.is_none() {
            // 未纳管的 workspace 不能凭 PUT 启用配额：门禁（打标）只在
            // 创建/纳管路径发生，此处缺目录归属校验，必须拒绝。
            return Err(Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "workspace has no disk quota to update",
            ));
        }
        let quota = self
            .quota
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if !quota.enforced {
            return Err(Error::coded(
                afs_error::IO_QUOTA_NOT_SUPPORTED,
                "quota is not enforced on this Home",
            ));
        }
        if limit == 0 {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "workspace quota limit must be positive",
            ));
        }
        if limit > quota.max_limit_bytes {
            return Err(Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                format!(
                    "workspace quota limit {limit} bytes exceeds the volume capacity {} bytes",
                    quota.max_limit_bytes
                ),
            ));
        }
        let capacity_available_bytes = quota.capacity_available_bytes;
        let lock = self.workspace_lock(&location.id)?;
        let _guard = lock
            .lock()
            .map_err(|_| invalid_grant("workspace lock poisoned"))?;
        let root = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(&location.id)
            .cloned()
            .ok_or_else(|| {
                Error::coded(
                    afs_error::NODE_OWNER_STALE_HANDLE,
                    "workspace is offline on Home",
                )
            })?;
        if root.epoch != location.epoch {
            return Err(Error::coded(
                afs_error::NODE_OWNER_STALE_HANDLE,
                "workspace epoch changed",
            ));
        }
        let path = self.disk.root_path().join(root.data_dir.as_path());
        let projid = super::quota::projid_from_epoch(location.epoch)?;
        // 方向判定必须用**锁内**读到的 Meta 当前值，不能改用调用方快照或锁外
        // 预读：方向一旦判错，降额路径会先在内核上把额度放宽到超过 Meta 的
        // 权威值，直接违反"内核限额 ≤ Meta 限额"这条不变式（预读值与当前值
        // 之间恰好发生并发降额时就会踩到）。这里的额外一次 Meta 往返是为此
        // 付的必要代价，它的超时由 `GrpcRootMeta::run` 的请求 deadline 限定，
        // 不会无限期占住 workspace 锁。
        let current = self.meta.lookup_root(&location.id)?.ok_or_else(|| {
            Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "workspace has no disk quota to update",
            )
        })?;
        if current.epoch != location.epoch {
            return Err(Error::coded(
                afs_error::NODE_OWNER_STALE_HANDLE,
                "workspace epoch changed",
            ));
        }
        let Some(old_limit) = current.quota_limit_bytes else {
            return Err(Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "workspace has no disk quota to update",
            ));
        };
        // 调额按方向选择顺序，保证任何失败路径上“内核限额 ≤ Meta 权威
        // 限额”，因此不需要把 workspace 移出授权缓存：
        //
        // - 提额：Meta 先做容量准入并落账，再改内核。Meta 拒绝时内核不动；
        //   set 失败时把 Meta 降回旧值（降额不校验容量），内核仍是旧值。
        // - 降额/持平：不需要容量准入。降额先改内核、再落 Meta；失败时
        //   内核最多比 Meta 低（欠配），不会超出权威限额。
        //
        // 失败后保留 root 在授权缓存中，由调用方重试或重启 reconcile 收敛；
        // 只有删除路径的配额补偿失败才需要封闭准入（那里语义不同）。
        if limit > old_limit {
            if let Err(error) = self.meta.update_root_quota(
                &location.id,
                location.epoch,
                limit,
                capacity_available_bytes,
            ) {
                afs_logging::warn!(
                    "ownerfs.quota.update_meta_rejected";
                    "root_id" => ?location.id,
                    "epoch" => location.epoch,
                    "limit_bytes" => limit,
                    "error" => error.to_string()
                );
                return Err(error);
            }
            if let Err(error) = super::quota::set_limit(&path, projid, limit) {
                // set 失败时内核仍是旧值。把 Meta 回滚为旧值，恢复到调额
                // 前的状态；回滚失败只会留下 Meta 新/内核旧（欠配），
                // workspace 继续可用，重启 reconcile 按 Meta 新值收敛。
                match self.meta.update_root_quota(
                    &location.id,
                    location.epoch,
                    old_limit,
                    capacity_available_bytes,
                ) {
                    Ok(()) => afs_logging::info!(
                        "ownerfs.quota.update_meta_rolled_back";
                        "root_id" => ?location.id,
                        "epoch" => location.epoch,
                        "limit_bytes" => old_limit
                    ),
                    Err(rollback) => afs_logging::warn!(
                        "ownerfs.quota.update_meta_rollback_failed";
                        "root_id" => ?location.id,
                        "epoch" => location.epoch,
                        "limit_bytes" => old_limit,
                        "error" => rollback.to_string()
                    ),
                }
                return Err(error);
            }
            if let Err(error) = super::quota::verify(&path, projid, limit) {
                // `verify` 失败意味着内核**没有**达到 Meta 已落账的新额度
                // （`set_limit` 返回成功但读回不符、目录归属漂移、或外部
                // `setquota` 留下了 soft < hard 的宽限期）。所以这里是
                // "Meta 新 / 内核旧"的欠配，不是"两边都已生效"。
                //
                // 保留欠配、不回滚 Meta：欠配是安全方向（写入比 Meta 声明
                // 的更受限，绝不超发），而回滚会把一次已经落账的提额改回
                // 被拒，调用方无法区分。不一致由重启 reconcile 按 Meta 权威
                // 值重放门禁收敛。
                afs_logging::warn!(
                    "ownerfs.quota.update_verify_failed";
                    "root_id" => ?location.id,
                    "epoch" => location.epoch,
                    "limit_bytes" => limit,
                    "meta_limit_bytes" => limit,
                    "action" => "kept: Meta holds the new limit, the kernel stays lower until reconcile",
                    "error" => error.to_string()
                );
                return Err(error);
            }
        } else if limit < old_limit {
            // 降额先改内核、再落 Meta：任何失败点上都只会"内核 ≤ Meta"。
            super::quota::set_limit(&path, projid, limit)?;
            if let Err(error) = super::quota::verify(&path, projid, limit) {
                // 内核可能已降到新值，Meta 仍是旧值（内核更低，欠配）。
                // 尝试恢复旧内核限额；恢复失败也保持可用。
                self.restore_kernel_quota(&path, projid, old_limit, location);
                return Err(error);
            }
            if let Err(error) = self.meta.update_root_quota(
                &location.id,
                location.epoch,
                limit,
                capacity_available_bytes,
            ) {
                // 失败分两种：确定未提交（容量准入、参数、身份/代次不符）
                // 与提交结果未知（超时、连接中断、内部错误）。后者可能已经
                // 落账，把内核恢复成旧值会让实际可写超过 Meta 的承诺，所以
                // 先保住较严的新额度，再查权威结果收敛。
                if !Self::quota_update_outcome_unknown(&error) {
                    // 确定未提交：恢复旧内核限额，回到调额前状态。
                    self.restore_kernel_quota(&path, projid, old_limit, location);
                    return Err(error);
                }
                match self.meta.lookup_root(&location.id) {
                    Ok(Some(current))
                        if current.epoch == location.epoch
                            && current.quota_limit_bytes == Some(limit) =>
                    {
                        // Meta 已提交：两边都在较严的新额度上，按生效继续。
                        afs_logging::warn!(
                            "ownerfs.quota.update_reply_lost";
                            "root_id" => ?location.id,
                            "epoch" => location.epoch,
                            "limit_bytes" => limit,
                            "action" => "kept: Meta already holds the new limit",
                            "error" => error.to_string()
                        );
                    }
                    Ok(Some(current))
                        if current.epoch == location.epoch
                            && current.quota_limit_bytes == Some(old_limit) =>
                    {
                        // Meta 明确仍是旧值：确实没提交，恢复旧内核额度。
                        self.restore_kernel_quota(&path, projid, old_limit, location);
                        return Err(error);
                    }
                    Ok(Some(current)) if current.epoch == location.epoch => {
                        // 并发改成了第三个值：内核不得高于新的权威值。
                        if let Some(authoritative) = current.quota_limit_bytes
                            && authoritative < limit
                        {
                            super::quota::set_limit(&path, projid, authoritative)?;
                        }
                        afs_logging::warn!(
                            "ownerfs.quota.update_reply_lost_concurrent";
                            "root_id" => ?location.id,
                            "epoch" => location.epoch,
                            "limit_bytes" => limit,
                            "authoritative_limit_bytes" => current.quota_limit_bytes,
                            "action" => "kept: kernel stays at or below the authoritative limit"
                        );
                        return Err(error);
                    }
                    _ => {
                        // 权威值也查不到：内核保持较严的新额度（欠配是安全
                        // 方向），由重启 reconcile 收敛。
                        afs_logging::warn!(
                            "ownerfs.quota.update_reply_lost_unverified";
                            "root_id" => ?location.id,
                            "epoch" => location.epoch,
                            "limit_bytes" => limit,
                            "action" => "kept stricter kernel limit; reconcile will converge",
                            "error" => error.to_string()
                        );
                        return Err(error);
                    }
                }
            }
        } else {
            // 值不变：Meta 无需写入，只读回校验内核账面。这里不能调
            // `set_limit`——额度没有变化，写一次内核没有收益，反而让一个
            // 本来"什么都没变"的请求因为内核写失败而返回错误。
            match super::quota::verify(&path, projid, limit) {
                Ok(()) => {}
                Err(error) => {
                    // 账面与实际不一致：按 Meta 权威值重放门禁修正，而不是
                    // 直接报错——持平请求正是运维用来触发一次校正的入口。
                    afs_logging::warn!(
                        "ownerfs.quota.update_verify_mismatch";
                        "root_id" => ?location.id,
                        "epoch" => location.epoch,
                        "limit_bytes" => limit,
                        "error" => error.to_string()
                    );
                    self.enforce_quota_gate(&root.data_dir, location.epoch, Some(limit), true)?;
                }
            }
        }
        // 读账失败不回滚已成功的更新，只把 used 置 0 并显式告警；`verify`
        // 刚刚成功过，这一步失败属于瞬时观测问题，不应让调用方误以为
        // Meta 没有落账。
        let used_bytes = match super::quota::read_state(&path, projid) {
            Ok(state) => state.used_bytes,
            Err(error) => {
                afs_logging::warn!(
                    "ownerfs.quota.updated_used_unavailable";
                    "root_id" => ?location.id,
                    "epoch" => location.epoch,
                    "limit_bytes" => limit,
                    "error" => error.to_string()
                );
                0
            }
        };
        afs_logging::info!(
            "ownerfs.quota.updated";
            "root_id" => ?location.id,
            "epoch" => location.epoch,
            "limit_bytes" => limit,
            "used_bytes" => used_bytes
        );
        Ok(Some(super::quota::QuotaState {
            limit_bytes: limit,
            used_bytes,
        }))
    }

    /// B-side slow path: locate a root without granting file access.
    pub fn lookup_root_location(&self, id: &RootId) -> Result<Option<RootLocation>> {
        self.meta.lookup_root(id)
    }

    /// B-side slow path: acquire a remote grant for a root. This does not place
    /// the root into the local Home cache because data remains owned by Home.
    pub fn acquire_remote_root(&self, id: &RootId, right: RootRight) -> Result<RootGrant> {
        self.meta.acquire_root(id, right)
    }

    /// 本地准备完成后调用 Meta 激活；只有返回的授权与预留、当前 Node
    /// 会话完全吻合，且目标确实是目录，才放进热路径缓存。
    /// 调用方必须先完成 PreparedRoot 所声明的落盘步骤；本函数不能替代它。
    pub fn activate_prepared(&self, name: OsString, prepared: &PreparedRoot) -> Result<()> {
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        if prepared.reservation.home_node_id != self.local_node_id
            || prepared.reservation.session_id != self.session_id
        {
            return Err(invalid_grant(
                "root reservation belongs to another Node session",
            ));
        }
        if self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .contains_key(&prepared.reservation.id)
        {
            return Err(invalid_grant(
                "root is already cached; reconcile before reactivation",
            ));
        }
        if !self
            .disk
            .metadata(&prepared.data_dir)
            .map_err(Error::from)?
            .is_dir()
        {
            return Err(invalid_grant("prepared root is not a directory"));
        }
        // 容量准入上报值：节点会话启动时取一次的 statvfs f_bavail 静态线
        // （随 QuotaSettings 注入，运行期不刷新）。Meta 据此做"Σ 同 Home
        // 活跃根限额 + 新根限额 ≤ 线"的确定性拒绝；未启用配额时为 0，
        // Meta 跳过整条检查。
        let capacity_available_bytes = self
            .quota
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .capacity_available_bytes;
        let grant = self
            .meta
            .activate_root(prepared, capacity_available_bytes)?;
        self.cache_local_root(
            &LocalRootRecord {
                id: prepared.reservation.id.clone(),
                name,
                epoch: prepared.reservation.epoch,
                data_dir: prepared.data_dir.clone(),
                local_prepare_id: prepared.local_prepare_id.clone(),
                adopted: prepared.adopted,
            },
            grant,
        )
    }

    fn cache_local_root(&self, record: &LocalRootRecord, grant: RootGrant) -> Result<()> {
        if grant.id != record.id
            || grant.epoch != record.epoch
            || grant.home_node_id != self.local_node_id
            || grant.home_session_id != self.session_id
            || grant.holder_node_id != self.local_node_id
            || grant.session_id != self.session_id
            || grant.access_generation == 0
            || grant.fencing_token.is_empty()
        {
            return Err(invalid_grant(
                "Home grant does not match local durable record",
            ));
        }
        let root = Arc::new(LocalRoot {
            id: record.id.clone(),
            name: record.name.clone(),
            data_dir: record.data_dir.clone(),
            epoch: record.epoch,
            state: Mutex::new(RootRuntime {
                phase: GrantPhase::Active(grant),
                #[cfg(test)]
                pf1_refusal: None,
                in_flight: 0,
                validated_peer_grants: HashMap::new(),
                fenced_peer_sessions: HashSet::new(),
            }),
            drained: Condvar::new(),
        });
        let mut roots = self
            .roots
            .write()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?;
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant(
                "Meta control session changed during activation",
            ));
        }
        if roots.contains_key(&root.id) {
            return Err(invalid_grant(
                "root is already cached; reconcile before reactivation",
            ));
        }
        roots.insert(root.id.clone(), root);
        Ok(())
    }

    /// Restore only the requested durable epoch after an uncertain activation.
    pub(crate) fn recover_local_root(&self, id: &RootId, epoch: u64) -> Result<()> {
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        if self.local_root_data_dir(id)?.is_some() {
            return Ok(());
        }
        let lock = self.workspace_lock(id)?;
        let _guard = lock
            .lock()
            .map_err(|_| invalid_grant("workspace lock poisoned"))?;
        if self.local_root_data_dir(id)?.is_some() {
            return Ok(());
        }
        let record = self
            .catalog
            .lookup_root(id)?
            .ok_or_else(|| invalid_grant("local root catalog record not found"))?;
        if record.id != *id
            || record.epoch != epoch
            || epoch == 0
            || root_id_from_name(&record.name)? != record.id
            || (!record.has_legacy_layout()
                && root_data_dir(&record.name, record.epoch)? != record.data_dir)
            || record.local_prepare_id.is_empty()
        {
            return Err(invalid_grant(
                "local root catalog does not match requested epoch",
            ));
        }
        self.check_legacy_path(&record)?;
        if self.legacy_cleanup_pending(&record)? {
            return Err(isolated());
        }
        match self.placement(&record)? {
            Placement::Live => {}
            Placement::Isolated | Placement::Conflict => return Err(isolated()),
            Placement::Missing => {
                return Err(invalid_grant(
                    "local root catalog does not match requested epoch",
                ));
            }
        }
        let grant = self.meta.recover_root(&record, &self.session_id)?;
        // 入缓存前自证配额（与删除回滚的 `restore_workspace_quota` 同一
        // 契约）：缓存条目一旦存在，热路径就按"配额已生效"放行。启动
        // reconcile 判定的 degraded 因此不是永久状态——环境下修好后这次
        // 重建会重新过门禁并恢复；环境下仍坏着时重建同样失败，不会被一次
        // 管理面查询顺手放行成无配额可写。
        self.replay_quota_gate_on_recovery(&record)?;
        self.cache_local_root(&record, grant)
    }

    /// 授权缓存重建前的配额门禁重放。limit 以 Meta 为准；未启用配额、
    /// 无 limit 记录或代次已变时跳过（与启动 reconcile 同一判定）。账面
    /// 已一致时只读校验，不碰内核状态。
    fn replay_quota_gate_on_recovery(&self, record: &LocalRootRecord) -> Result<()> {
        let Some(location) = self.meta.lookup_root(&record.id)? else {
            return Ok(());
        };
        if location.epoch != record.epoch {
            return Ok(());
        }
        let Some(limit) = location.quota_limit_bytes else {
            return Ok(());
        };
        let quota = self
            .quota
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if !quota.enforced {
            return Ok(());
        }
        // 额度超过当前卷容量不是故障：按 Meta 原值生效（写入仍受内核硬限
        // 兜底），与启动 reconcile 保持同一处置——两处都不截断，Meta 是
        // limit 的权威来源。
        let path = self.disk.root_path().join(record.data_dir.as_path());
        let projid = super::quota::projid_from_epoch(record.epoch)?;
        if super::quota::verify(&path, projid, limit).is_ok() {
            return Ok(());
        }
        self.enforce_quota_gate(&record.data_dir, record.epoch, Some(limit), true)?;
        Ok(())
    }

    /// 根内热路径：按已解析 RootId 查缓存并短锁准入，不访问 Meta。
    /// 缓存未命中的查询/授权获取由下方生命周期接口负责，不能把未命中
    /// 当成“本地数据目录不存在”。
    pub fn enter_root(&self, id: &RootId, right: RootRight) -> Result<RootUse> {
        let root = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| {
                Error::coded(
                    afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                    "root grant not cached",
                )
            })?;
        let mut state = root
            .state
            .lock()
            .map_err(|_| invalid_grant("root grant lock poisoned"))?;
        let GrantPhase::Active(grant) = &state.phase else {
            return Err(Error::coded(
                afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                "root grant is not active",
            ));
        };
        #[cfg(test)]
        if state.pf1_refusal.is_some() {
            return Err(unavailable_grant("private PF1 admission is fenced"));
        }
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        if !grant.rights.contains(&right) {
            return Err(Error::coded(
                afs_error::NODE_OWNER_RIGHT_DENIED,
                "root right not granted",
            ));
        }
        let grant = grant.clone();
        state.in_flight += 1;
        drop(state);
        Ok(RootUse { root, grant })
    }

    /// Home 首次接收某个远端 peer 的根操作前调用；成功后同一 peer grant
    /// 被缓存，根内文件操作不再逐个访问 Meta。
    ///
    /// 这里校验的是 peer 身份与授权事实，不改变 Home 自己的本地授权。
    /// 远端加入不是模式切换，也不是 access_generation 推进点。`right`
    /// 来自本次 P2P 文件命令，必须由 Meta 返回的权威 grant 覆盖。
    pub fn validate_peer_root_access(
        &self,
        presented: &PresentedRootAccess,
        authenticated_peer_node_id: &str,
        right: RootRight,
    ) -> Result<RootGrant> {
        self.validate_peer_root_access_with_right(
            presented,
            authenticated_peer_node_id,
            Some(right),
        )
    }

    pub fn validate_peer_root_transport(
        &self,
        presented: &PresentedRootAccess,
        authenticated_peer_node_id: &str,
    ) -> Result<RootGrant> {
        self.validate_peer_root_access_with_right(presented, authenticated_peer_node_id, None)
    }

    fn validate_peer_root_access_with_right(
        &self,
        presented: &PresentedRootAccess,
        authenticated_peer_node_id: &str,
        right: Option<RootRight>,
    ) -> Result<RootGrant> {
        self.check_presented_shape(presented, authenticated_peer_node_id)?;
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        let root = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(&presented.id)
            .cloned()
            .ok_or_else(|| {
                Error::coded(
                    afs_error::NODE_OWNER_GRANT_UNAVAILABLE,
                    "home root grant not cached",
                )
            })?;
        let key = PeerGrantKey::from_presented(presented);
        {
            let state = root
                .state
                .lock()
                .map_err(|_| invalid_grant("root grant lock poisoned"))?;
            self.check_presented_against_home(&state, presented)?;
            self.check_peer_not_fenced(&state, presented)?;
            if let Some(cached) = state.validated_peer_grants.get(&key) {
                self.check_authoritative_matches_presented(cached, presented)?;
                if let Some(right) = right {
                    self.check_grant_right(cached, right)?;
                }
                return Ok(cached.clone());
            }
        }

        let authoritative = self
            .meta
            .validate_root_access(presented, authenticated_peer_node_id)?;
        self.check_authoritative_matches_presented(&authoritative, presented)?;
        if let Some(right) = right {
            self.check_grant_right(&authoritative, right)?;
        }

        let mut state = root
            .state
            .lock()
            .map_err(|_| invalid_grant("root grant lock poisoned"))?;
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant(
                "Meta control session changed during peer grant validation",
            ));
        }
        self.check_presented_against_home(&state, presented)?;
        self.check_peer_not_fenced(&state, presented)?;
        state
            .validated_peer_grants
            .insert(key, authoritative.clone());
        Ok(authoritative)
    }

    fn check_peer_not_fenced(
        &self,
        state: &RootRuntime,
        access: &PresentedRootAccess,
    ) -> Result<()> {
        if state
            .fenced_peer_sessions
            .contains(&(access.holder_node_id.clone(), access.session_id.clone()))
        {
            return Err(invalid_grant("peer process session has expired"));
        }
        Ok(())
    }

    pub fn current_node_session(&self, node_id: &str) -> Result<Option<String>> {
        self.meta.current_node_session(node_id)
    }

    /// Include validated grants even when the peer currently owns no open
    /// handle. Otherwise an expired session can keep using a cached grant
    /// indefinitely after its last file has been closed.
    pub fn cached_peer_sessions(&self) -> Result<HashSet<(String, String)>> {
        let roots = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?;
        let mut sessions = HashSet::new();
        for root in roots.values() {
            let state = root
                .state
                .lock()
                .map_err(|_| invalid_grant("root grant lock poisoned"))?;
            sessions.extend(
                state
                    .validated_peer_grants
                    .keys()
                    .map(|key| (key.holder_node_id.clone(), key.session_id.clone())),
            );
        }
        Ok(sessions)
    }

    /// Fence an expired peer process session before its Home handles are
    /// reclaimed. A concurrent Meta validation cannot repopulate the cache:
    /// both its first and final cache checks consult this tombstone.
    pub fn fence_peer_session(&self, node_id: &str, session_id: &str) -> Result<()> {
        let roots = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?;
        for root in roots.values() {
            let mut state = root
                .state
                .lock()
                .map_err(|_| invalid_grant("root grant lock poisoned"))?;
            state
                .fenced_peer_sessions
                .insert((node_id.to_owned(), session_id.to_owned()));
            state
                .validated_peer_grants
                .retain(|key, _| key.holder_node_id != node_id || key.session_id != session_id);
        }
        Ok(())
    }

    /// Apply a precise Home revocation received from Meta's control plane.
    ///
    /// `Ok(true)` means this process held exactly that active Home grant and
    /// now rejects new local/peer admissions for it. `Ok(false)` means the tuple
    /// is well-formed but stale, unrelated, already inactive, or absent here.
    /// Existing `RootUse` holders drain through their normal lifecycle.
    pub(crate) fn revoke_matching_home(&self, revocation: &HomeRootRevocation) -> Result<bool> {
        self.check_home_revocation_shape(revocation)?;
        if revocation.home_node_id != self.local_node_id
            || revocation.home_session_id != self.session_id
        {
            return Ok(false);
        }
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        let Some(root) = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(&revocation.root_id)
            .cloned()
        else {
            return Ok(false);
        };
        let mut state = root
            .state
            .lock()
            .map_err(|_| invalid_grant("root grant lock poisoned"))?;
        Ok(self.invalidate_matching_home_locked(&mut state, revocation))
    }

    fn check_presented_shape(
        &self,
        access: &PresentedRootAccess,
        authenticated_peer_node_id: &str,
    ) -> Result<()> {
        if access.home_node_id != self.local_node_id
            || access.home_session_id != self.session_id
            || access.holder_node_id != authenticated_peer_node_id
            || access.holder_node_id == self.local_node_id
            || access.session_id.is_empty()
            || access.access_generation == 0
            || access.fencing_token.is_empty()
        {
            return Err(invalid_grant(
                "presented peer root access does not match this Home",
            ));
        }
        Ok(())
    }

    fn check_presented_against_home(
        &self,
        state: &RootRuntime,
        access: &PresentedRootAccess,
    ) -> Result<()> {
        #[cfg(test)]
        if state.pf1_refusal.is_some() {
            return Err(unavailable_grant("private PF1 peer admission is fenced"));
        }
        let GrantPhase::Active(home_grant) = &state.phase else {
            return Err(unavailable_grant("home root grant is not active"));
        };
        if home_grant.id != access.id
            || home_grant.epoch != access.epoch
            || home_grant.access_generation != access.access_generation
            || home_grant.home_node_id != self.local_node_id
            || home_grant.home_session_id != self.session_id
            || home_grant.holder_node_id != self.local_node_id
            || home_grant.session_id != self.session_id
        {
            return Err(invalid_grant(
                "presented peer root access does not match active Home",
            ));
        }
        Ok(())
    }

    fn check_home_revocation_shape(&self, revocation: &HomeRootRevocation) -> Result<()> {
        if revocation.command_id.is_empty()
            || revocation.root_id.0.is_empty()
            || revocation.root_epoch == 0
            || revocation.home_node_id.is_empty()
            || revocation.home_session_id.is_empty()
            || revocation.access_generation == 0
        {
            return Err(invalid_grant("home root revocation identity is incomplete"));
        }
        Ok(())
    }

    fn invalidate_matching_home_locked(
        &self,
        state: &mut RootRuntime,
        revocation: &HomeRootRevocation,
    ) -> bool {
        // Deleting 也持有原授权：删除期间收到撤销时同样要封闭，不能让它被回滚恢复。
        let grant = match &state.phase {
            GrantPhase::Active(grant) | GrantPhase::Deleting(grant) => grant,
            GrantPhase::Invalid => return false,
        };
        if grant.id != revocation.root_id
            || grant.epoch != revocation.root_epoch
            || grant.home_node_id != revocation.home_node_id
            || grant.home_session_id != revocation.home_session_id
            || grant.holder_node_id != self.local_node_id
            || grant.session_id != self.session_id
            || grant.access_generation != revocation.access_generation
        {
            return false;
        }
        let fenced: Vec<_> = state
            .validated_peer_grants
            .keys()
            .map(|key| (key.holder_node_id.clone(), key.session_id.clone()))
            .collect();
        state.phase = GrantPhase::Invalid;
        state.validated_peer_grants.clear();
        state.fenced_peer_sessions.extend(fenced);
        true
    }

    fn check_authoritative_matches_presented(
        &self,
        grant: &RootGrant,
        access: &PresentedRootAccess,
    ) -> Result<()> {
        if grant.id != access.id
            || grant.epoch != access.epoch
            || grant.home_node_id != access.home_node_id
            || grant.home_session_id != access.home_session_id
            || grant.holder_node_id != access.holder_node_id
            || grant.session_id != access.session_id
            || grant.access_generation != access.access_generation
            || grant.fencing_token != access.fencing_token
        {
            return Err(invalid_grant(
                "Meta returned root grant that differs from presented access",
            ));
        }
        Ok(())
    }

    fn check_grant_right(&self, grant: &RootGrant, right: RootRight) -> Result<()> {
        if !grant.rights.contains(&right) {
            return Err(Error::coded(
                afs_error::NODE_OWNER_RIGHT_DENIED,
                "peer root right not granted",
            ));
        }
        Ok(())
    }

    /// Meta watch 断线时先 fail-closed：拒绝新的本地/远端准入，直到上层
    /// 重新建立可证明的控制会话并完成对账。本方法不把缓存改写成撤销态，
    /// 也不宣称旧 grant 已经被持久撤销或 peer 已 ACK。
    pub fn on_watch_disconnected(&self) {
        self.control_valid.store(false, Ordering::Release);
    }

    /// 真正收到 Meta 撤销或本地恢复判定旧授权失效时，封闭单个根。
    /// 已准入操作仍由 RootUse 计数；撤销完成条件由后续持久协议定义。
    pub fn revoke_root(&self, id: &RootId) {
        if let Ok(roots) = self.roots.read()
            && let Some(root) = roots.get(id)
        {
            let mut state = root.state.lock().unwrap_or_else(|error| error.into_inner());
            state.phase = GrantPhase::Invalid;
            state.validated_peer_grants.clear();
        }
    }

    /// D4: 删除空 root；递归删除由 `delete_root_with` 的 `recursive` 参数指定。
    /// 空目录删除以物理目录的原子判空为决策点：封闭准入 → 物理目录 → Meta
    /// deactivate → catalog → 缓存移除。判空失败时恢复授权，workspace 保持可用；
    /// 之后的失败只向前收敛，由重试或启动 reconcile 补完。
    /// 递归删除先 rename 到 trash 隔离，再撤销准入并条件注销归属；物理回收在后台执行。
    /// 隔离后的失败保留 trash 与 catalog，供同一代重试。全部步骤持有 workspace 锁。
    /// `expected_epoch` 不匹配时返回 NODE_OWNER_STALE_HANDLE，不执行删除。
    pub fn delete_root(&self, id: &RootId, expected_epoch: Option<u64>) -> Result<()> {
        self.delete_root_with(id, expected_epoch, false, || Ok(()), || Ok(()))
    }

    /// 与 [`RootManager::delete_root`] 相同，另在 workspace 锁内执行调用方的两个步骤：
    /// `before` 在 epoch 检查之后、目录移除之前（空目录删除时在封闭准入之后；递归
    /// 删除时在目录隔离成功之后），`after` 在 catalog 移除之后。同名创建
    /// 同样持有该锁，两个步骤因此只会作用于被删版本，不会影响同名重建的新 workspace。
    /// `before` 的效果（例如已卸载的 egress bind）在空目录删除失败时由调用方恢复。
    pub fn delete_root_with(
        &self,
        id: &RootId,
        expected_epoch: Option<u64>,
        recursive: bool,
        before: impl FnOnce() -> Result<()>,
        after: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        afs_logging::info!("root.delete_root.start"; "root_id" => ?id);
        let result = self.delete_root_inner(id, expected_epoch, recursive, before, after);
        match &result {
            Ok(()) => afs_logging::info!("root.delete_root.completed"; "root_id" => ?id),
            Err(error) => {
                afs_logging::info!("root.delete_root.failed"; "root_id" => ?id, "error" => ?error)
            }
        }
        result
    }

    /// 本机是 Home 时返回 root 的数据目录及同一版本的 epoch；`None` 表示缓存中没有，
    /// 调用方不能本地删除。按缓存成员判断而不是 `enter_root`：root 被撤销或控制会话
    /// 失效时，后者同样返回 NODE_OWNER_GRANT_UNAVAILABLE，会让 Home 把删除转发给自己。
    pub fn local_root_data_dir(&self, id: &RootId) -> Result<Option<(StoragePath, u64)>> {
        Ok(self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(id)
            .map(|root| (root.data_dir.clone(), root.epoch)))
    }

    /// The outlet can publish only folders that this Home has admitted.
    pub(crate) fn outlet_root_layout(&self, id: &RootId, epoch: u64) -> Result<Option<bool>> {
        let roots = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?;
        let Some(root) = roots.get(id).filter(|root| root.epoch == epoch) else {
            return Ok(None);
        };
        let state = root
            .state
            .lock()
            .map_err(|_| invalid_grant("root grant lock poisoned"))?;
        if !self.control_valid.load(Ordering::Acquire)
            || !matches!(state.phase, GrantPhase::Active(_))
        {
            return Ok(None);
        }
        Ok(Some(
            root.data_dir != root_data_dir(&root.name, root.epoch)?,
        ))
    }

    pub(crate) fn outlet_session_matches(&self, session_id: &str) -> bool {
        self.session_id == session_id && self.control_valid.load(Ordering::Acquire)
    }

    /// 执行步骤见 [`RootManager::delete_root`] 文档；每步成功后记录 info，
    /// 任一步失败时提前返回（Meta 下线之后的本地收尾除外），统一由外层
    /// `delete_root` 记录结果日志。
    fn delete_root_inner(
        &self,
        id: &RootId,
        expected_epoch: Option<u64>,
        recursive: bool,
        before: impl FnOnce() -> Result<()>,
        after: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let lock = self.workspace_lock(id)?;
        let _guard = lock
            .lock()
            .map_err(|_| invalid_grant("workspace lock poisoned"))?;
        // 创建同样持有 workspace 锁，这里的 epoch 不会在删除过程中被替换。
        if let Some(expected_epoch) = expected_epoch
            && let Some(record) = self.catalog.lookup_root(id)?
            && record.epoch != expected_epoch
        {
            return Err(Error::coded(
                afs_error::NODE_OWNER_STALE_HANDLE,
                "workspace was recreated after the delete request was validated",
            ));
        }
        if recursive {
            return self.isolate_and_deactivate(id, before, after);
        }
        // 1. 并发 rmdir 的线性化点：另一个删除完成缓存移除后，这里查不到 root。
        //
        // 缓存未命中不等于"没有这个 workspace"：配额 degraded 的根同样不在
        // 缓存里（启动 reconcile 移出），但它的 catalog 记录仍在，必须仍然可
        // 删——否则管理面递归 DELETE 能删、FUSE rmdir 不能删，两条删除路径对
        // 同一个状态给出相反结论。degraded 根从未准入，没有在途 `RootUse`，
        // 相位机无对象可保护，直接走无相位的删除序列。
        //
        // 并发 rmdir 的败者与此不同：胜者已经把 catalog 记录一起清掉，所以
        // "缓存未命中 且 无 catalog 记录"才是真正的不存在，保持 NOT_FOUND。
        let root = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(id)
            .cloned();
        let record = self.catalog.lookup_root(id)?;
        let Some(root) = root else {
            let Some(record) = record else {
                return Err(Error::coded(
                    afs_error::NODE_VFS_NOT_FOUND,
                    "root not found for deletion",
                ));
            };
            return self.delete_uncached_root(&record, before, after);
        };
        let record = record.ok_or_else(|| invalid_grant("root catalog record not found"))?;

        // 2. 封闭新准入并保留原授权；before 失败时恢复到调用前的状态。
        self.begin_delete(&root)?;
        if let Err(error) = before() {
            self.rollback_delete(&root)?;
            return Err(error);
        }

        // 3. 决策点：内核原子判空后删除。只有 remove_dir 本身失败才回滚；它成功后的
        //    fsync 失败只影响持久性，目录已经不在了。
        // 空目录删除同样先摘账（5.4）：目录自身块计在该 projid 账面上，
        // remove_dir 前清账可让 qtree 记录随 dquot 释放消失。
        // 摘账失败与 remove_dir 失败同等回滚（B2）：不留"Deleting 卡死"
        // 的 workspace。remove_dir 失败时先补偿、后恢复准入（N1）：补偿
        // 按 Meta 权威 limit 幂等重放门禁（无 limit ⇒ 无可补偿），同时
        // 覆盖前次失败重试时已摘账的半状态；补偿失败置 Invalid 封闭准入，
        // 由删除重试或重启 reconcile（偏差 15）收敛，不放行无配额可写
        // 的 workspace。
        if let Err(error) =
            self.release_workspace_quota(&record.id, &record.data_dir, record.epoch, false)
        {
            self.rollback_delete(&root)?;
            return Err(error);
        }
        match self.disk.remove_dir(&record.data_dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                if let Err(restore_error) = self.restore_workspace_quota(&record) {
                    self.fence_root_after_failed_restore(&root);
                    return Err(Error::coded(
                        afs_error::IO_QUOTA_UPDATE_FAILED,
                        format!(
                            "quota restore after a failed delete of workspace {} \
                             failed: {restore_error}",
                            record.id.0
                        ),
                    ));
                }
                self.rollback_delete(&root)?;
                return Err(Error::from(error));
            }
        }
        afs_logging::info!("root.delete_root.dir_removed"; "root_id" => ?id, "data_dir" => ?record.data_dir);
        self.disk.sync_root().map_err(Error::from)?;
        self.refresh_capacity_line();

        // 4. Meta deactivate。数据已删，失败只补完不回滚（见 `deactivate_removed_root`）。
        self.deactivate_removed_root(&record)?;
        afs_logging::info!("root.delete_root.meta_deactivated"; "root_id" => ?id, "epoch" => record.epoch);

        // 5. 清除 catalog 条目。Meta 已下线即删除达成，剩下的只是本机记账：清理失败
        //    只告警，残留记录由启动 reconcile 按"Meta 已无该 id"回收。
        match self.catalog.remove_prepared_root(&record) {
            Ok(()) => {
                afs_logging::info!("root.delete_root.catalog_removed"; "root_id" => ?id);
            }
            Err(error) => afs_logging::warn!(
                "root.delete_root.catalog_cleanup_failed";
                "root_id" => ?id, "epoch" => record.epoch, "error" => error.to_string()
            ),
        }

        // 6. 从缓存移除，之后新请求按"root 不存在"处理。
        self.roots
            .write()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .remove(id);
        afs_logging::info!("root.delete_root.cache_removed"; "root_id" => ?id);

        after()
    }

    /// 非递归删除一个不在授权缓存里的根（典型：配额 degraded 的 workspace，
    /// 或另一个删除已完成缓存移除后的重试）。
    ///
    /// 与缓存内路径的区别只有相位机：没有 `LocalRoot` 就没有 `Deleting`
    /// 可以切换，也没有在途 `RootUse` 需要排空。摘账、`remove_dir`、失败
    /// 补偿、Meta 下线与 catalog 清理逐条复用同一语义。补偿失败时没有相位
    /// 可以置 `Invalid`，等价效果是**不把它放回缓存**：workspace 保持封闭
    /// （热路径 `enter_root` 取不到缓存即拒绝），由删除重试或重启 reconcile
    /// 收敛，绝不放行一个无配额可写的根。
    fn delete_uncached_root(
        &self,
        record: &LocalRootRecord,
        before: impl FnOnce() -> Result<()>,
        after: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        afs_logging::info!(
            "root.delete_root.uncached"; "root_id" => ?record.id, "epoch" => record.epoch
        );
        before()?;
        // 摘账失败即从未摘账：workspace 状态不变，直接可重试。
        self.release_workspace_quota(&record.id, &record.data_dir, record.epoch, false)?;
        match self.disk.remove_dir(&record.data_dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                if let Err(restore_error) = self.restore_workspace_quota(record) {
                    afs_logging::warn!(
                        "root.delete_root.uncached_restore_failed";
                        "root_id" => ?record.id,
                        "error" => restore_error.to_string()
                    );
                    return Err(Error::coded(
                        afs_error::IO_QUOTA_UPDATE_FAILED,
                        format!(
                            "quota restore after a failed delete of workspace {} \
                             failed: {restore_error}",
                            record.id.0
                        ),
                    ));
                }
                return Err(Error::from(error));
            }
        }
        afs_logging::info!("root.delete_root.dir_removed"; "root_id" => ?record.id, "data_dir" => ?record.data_dir);
        self.disk.sync_root().map_err(Error::from)?;
        self.refresh_capacity_line();
        self.deactivate_removed_root(record)?;
        afs_logging::info!("root.delete_root.meta_deactivated"; "root_id" => ?record.id, "epoch" => record.epoch);
        match self.catalog.remove_prepared_root(record) {
            Ok(()) => {
                afs_logging::info!("root.delete_root.catalog_removed"; "root_id" => ?record.id);
            }
            Err(error) => afs_logging::warn!(
                "root.delete_root.catalog_cleanup_failed";
                "root_id" => ?record.id, "epoch" => record.epoch, "error" => error.to_string()
            ),
        }
        self.roots
            .write()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .remove(&record.id);
        afs_logging::info!("root.delete_root.cache_removed"; "root_id" => ?record.id);
        after()
    }

    /// 决策点之后的下线。RPC 超时无法区分"已提交"与"未提交"：lookup 查不到、或
    /// 名字已被新代次取代，都视为已下线；其余失败原样返回。
    fn deactivate_removed_root(&self, record: &LocalRootRecord) -> Result<()> {
        let error = match self.meta.deactivate_root(
            &record.id,
            record.epoch,
            &self.local_node_id,
            &self.session_id,
            false,
        ) {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        match self.meta.lookup_root(&record.id) {
            Ok(None) => Ok(()),
            Ok(Some(location)) if location.epoch > record.epoch => Ok(()),
            _ => Err(error),
        }
    }

    /// 删除开始时封闭新准入，并保留原授权供判空失败后恢复；已撤销的 root
    /// 保持 `Invalid`，没有可恢复的授权。
    fn begin_delete(&self, root: &LocalRoot) -> Result<()> {
        self.update_phase(root, |phase| match phase {
            GrantPhase::Active(grant) => GrantPhase::Deleting(grant),
            other => other,
        })
    }

    /// 判空失败时恢复授权；期间收到撤销或控制会话失效会把状态改成 `Invalid`，
    /// 此时不能恢复。
    fn rollback_delete(&self, root: &LocalRoot) -> Result<()> {
        self.update_phase(root, |phase| match phase {
            GrantPhase::Deleting(grant) => GrantPhase::Active(grant),
            other => other,
        })
    }

    /// 补偿失败后的准入封闭（N1）：相位置 `Invalid`，既不再准入、也不可
    /// 经 rollback_delete 复活；workspace 保持封闭，直至删除重试完成、
    /// 或启动 reconcile（偏差 15）按 Meta 重新校验收敛。封闭失败只记日志：
    /// 调用方已在上抛删除错误，准入控制仍以相位记录为准。
    fn fence_root_after_failed_restore(&self, root: &LocalRoot) {
        if let Err(error) = self.update_phase(root, |_| GrantPhase::Invalid) {
            afs_logging::warn!("root.delete_root.fence_failed";
                "root_id" => ?root.id, "error" => error.to_string());
        }
    }

    fn update_phase(
        &self,
        root: &LocalRoot,
        update: impl FnOnce(GrantPhase) -> GrantPhase,
    ) -> Result<()> {
        let mut state = root
            .state
            .lock()
            .map_err(|_| invalid_grant("root grant lock poisoned"))?;
        // 先取出再写回，避免同时借用并修改 phase。
        let phase = std::mem::replace(&mut state.phase, GrantPhase::Invalid);
        state.phase = update(phase);
        Ok(())
    }

    /// 递归删除：workspace 锁内核对 Meta 与 catalog，rename 到 trash 隔离后
    /// 只向前完成注销。rename 之前的确定失败保持原 workspace 可用；之后的失败
    /// 统一为可重试错误，由同 epoch 重试或后台维护收敛。
    fn isolate_and_deactivate(
        &self,
        id: &RootId,
        detach: impl FnOnce() -> Result<()>,
        after: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if !self.control_valid.load(Ordering::Acquire) {
            return Err(unavailable_grant("Meta control session is invalid"));
        }
        let Some(record) = self.catalog.lookup_root(id)? else {
            return if self.meta.lookup_root(id)?.is_none() {
                after()
            } else {
                Err(invalid_grant("root catalog record not found"))
            };
        };
        if root_id_from_name(&record.name)? != record.id
            || (!record.has_legacy_layout()
                && root_data_dir(&record.name, record.epoch)? != record.data_dir)
        {
            return Err(invalid_grant(
                "local root catalog identity is not canonical",
            ));
        }
        self.check_legacy_path(&record)?;
        match self.placement(&record)? {
            Placement::Live => {
                if self.legacy_cleanup_pending(&record)? {
                    return Err(isolated());
                }
                if !self.meta.lookup_root(id)?.is_some_and(|location| {
                    location.epoch == record.epoch
                        && location.home_node_id == self.local_node_id
                        && location.home_session_id == self.session_id
                }) {
                    return Err(Error::coded(
                        afs_error::NODE_OWNER_STALE_HANDLE,
                        "Meta root does not match the local Home epoch",
                    ));
                }
                // 摘账（5.4）在隔离 rename 之前完成；失败则 workspace 保持
                // Live 可用，整个删除可重试。rename 失败同样保持 Live，但补偿
                // 先于准入恢复（N1）：补偿按 Meta 权威 limit 幂等重放门禁（无
                // limit ⇒ 无可补偿），同时覆盖前次失败重试时已摘账的半状态；
                // 补偿失败置 Invalid 封闭准入，由删除重试或重启 reconcile
                // （偏差 15）收敛，不放行无配额可写的 workspace。
                self.release_workspace_quota(&record.id, &record.data_dir, record.epoch, false)?;
                if let Err(error) = self.rename_to_trash(&record) {
                    if let Err(restore_error) = self.restore_workspace_quota(&record) {
                        if let Ok(roots) = self.roots.read()
                            && let Some(root) = roots.get(id).cloned()
                        {
                            self.fence_root_after_failed_restore(&root);
                        }
                        return Err(Error::coded(
                            afs_error::IO_QUOTA_UPDATE_FAILED,
                            format!(
                                "quota restore after a failed delete of workspace {} \
                                 failed: {restore_error}",
                                record.id.0
                            ),
                        ));
                    }
                    return Err(error);
                }
                afs_logging::info!("root.delete_root.isolated"; "root_id" => ?id, "epoch" => record.epoch);
            }
            Placement::Isolated => {}
            Placement::Missing => {
                afs_logging::warn!("root.delete_root.data_dir_missing"; "root_id" => ?id, "epoch" => record.epoch);
            }
            Placement::Conflict => {
                return Err(invalid_grant(
                    "both live and trash paths exist or trash is invalid",
                ));
            }
        }
        // Detach only after isolation: a failed rename must leave the workspace usable.
        detach()
            .and_then(|()| self.finish_isolated(&record))
            .and_then(|()| after())
            .map_err(|error| {
                if error.kind() == afs_error::ErrorKind::Unavailable {
                    error
                } else {
                    Error::coded(
                        afs_error::IO_UNAVAILABLE,
                        format!("workspace is isolated; deletion is pending: {error}"),
                    )
                }
            })
    }

    /// 本进程会话确认失效时封闭全部根，不能继续用旧授权准入。
    /// 已准入操作仍由 RootUse 计数；本方法不代表远端撤销已经完成或已 ACK。
    pub fn invalidate_all(&self) {
        self.control_valid.store(false, Ordering::Release);
        // 连缓存锁中毒时也要尽力封闭所有根，不能提前返回留下活动授权。
        let roots = self.roots.read().unwrap_or_else(|error| error.into_inner());
        for root in roots.values() {
            let mut state = root.state.lock().unwrap_or_else(|error| error.into_inner());
            state.phase = GrantPhase::Invalid;
            state.validated_peer_grants.clear();
        }
    }

    /// Snapshot of already recovered/activated local roots for OwnerFs inode table hydration.
    pub fn cached_local_roots(&self) -> Result<Vec<LocalRootSnapshot>> {
        let roots = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?;
        Ok(roots
            .values()
            .map(|root| LocalRootSnapshot {
                id: root.id.clone(),
                name: root.name.clone(),
                data_dir: root.data_dir.clone(),
            })
            .collect())
    }

    /// Fast, conservative answer for the FUSE private-cache policy. A root
    /// without an active local grant must never receive the private TTL.
    pub fn has_active_local_root(&self, id: &RootId) -> bool {
        if !self.control_valid.load(Ordering::Acquire) {
            return false;
        }
        self.roots.read().is_ok_and(|roots| {
            roots.get(id).is_some_and(|root| {
                root.state
                    .lock()
                    .is_ok_and(|state| matches!(state.phase, GrantPhase::Active(_)))
            })
        })
    }

    /// Rebuild the active root cache from durable local records and Meta grants.
    pub fn reconcile_on_startup(&self) -> Result<()> {
        let mut records = HashMap::new();
        let mut paths = HashSet::new();
        for record in self.catalog.scan_roots()? {
            let legacy = record.has_legacy_layout();
            if record.epoch == 0
                || root_id_from_name(&record.name)? != record.id
                || (!legacy && root_data_dir(&record.name, record.epoch)? != record.data_dir)
            {
                return Err(invalid_grant(
                    "local root catalog identity is not canonical",
                ));
            }
            if !paths.insert(record.data_dir.clone()) {
                return Err(invalid_grant(
                    "local root catalog records share a data directory",
                ));
            }
            if records.insert(record.id.clone(), record).is_some() {
                return Err(invalid_grant("duplicate local root catalog identity"));
            }
        }
        let inventory = self.meta.list_owner_roots(&self.local_node_id)?;
        let mut active = HashMap::new();
        for location in inventory.active {
            if location.home_node_id != self.local_node_id || location.epoch == 0 {
                return Err(invalid_grant("Meta returned a foreign active root"));
            }
            if active.insert(location.id.clone(), location).is_some() {
                return Err(invalid_grant("Meta returned a duplicate active root"));
            }
        }
        // 第一轮清单就是这一代配额要求的权威证据：第二轮逐根 `lookup_root`
        // 可能因为 Meta 抖动失败，那份清单必须留给配额复核用，否则一次
        // 查询失败就会把“要硬限的根”当成“没有配额要求”放行。
        *self
            .startup_locations
            .write()
            .map_err(|_| invalid_grant("startup quota snapshot lock poisoned"))? = active.clone();
        // A local catalog record can be lost independently of the data it
        // describes — a wiped `.ownerfs-roots` directory, a restored `.users`
        // tree, a node re-provisioned under the same identity. Meta still holds
        // the authoritative epoch and prepare identity, and the workspace
        // directory is the actual business data, so refusing to start only
        // converts one missing 300-byte record into a cluster-wide outage.
        //
        // Re-materialise the record from Meta's copy when the data directory is
        // still there. `persist_prepared_root` rejects a non-directory target and
        // refuses to move an epoch backwards, so this cannot overwrite a newer
        // generation. When the directory is gone too the original refusal stands:
        // that is a genuine mismatch, not recoverable evidence.
        let missing: Vec<RootId> = active
            .keys()
            .filter(|id| !records.contains_key(*id))
            .cloned()
            .collect();
        for id in missing {
            let location = &active[&id];
            let name = root_name_from_id(&id)?;
            let data_dir = root_data_dir(&name, location.epoch)?;
            let present = self
                .disk
                .metadata(&data_dir)
                .map(|metadata| metadata.is_dir())
                .unwrap_or(false);
            let prepare_id = inventory.prepare_ids.get(&id).cloned().unwrap_or_default();
            if !present || prepare_id.is_empty() {
                afs_logging::error!("root.reconcile.catalog_missing";
                    "root_id" => ?id,
                    "epoch" => location.epoch,
                    "data_dir" => ?data_dir,
                    "data_dir_present" => present,
                    "prepare_id_present" => !prepare_id.is_empty(),
                );
                return Err(invalid_grant(
                    "Meta has an active Home root without local catalog evidence",
                ));
            }
            // Meta does not record the preparation origin, and it cannot be
            // inferred from what Meta does keep: a root AFS created normally
            // and a root adopted from pre-existing data look identical here
            // (both carry an active Root entity, both completed activation).
            // The two differ only in this local flag.
            //
            // Claim `adopted`: it is the fail-closed side. If the value is ever
            // consulted, `adopted` refuses a same-name create from reusing the
            // directory in place, while `false` would let a create take live
            // data over. In practice neither happens for a rebuilt record:
            // reading the flag requires a successful reserve, and `reserve_root`
            // refuses any root whose entity already exists, so a same-name
            // create is rejected before it reaches the catalog.
            let record = LocalRootRecord {
                id: id.clone(),
                name,
                epoch: location.epoch,
                data_dir: data_dir.clone(),
                local_prepare_id: prepare_id,
                adopted: true,
            };
            self.catalog.persist_prepared_root(&record)?;
            afs_logging::warn!("root.reconcile.catalog_rebuilt";
                "root_id" => ?id,
                "epoch" => location.epoch,
                "data_dir" => ?data_dir,
            );
            records.insert(id, record);
        }

        // Tombstones first, while a deleted generation's own catalog record —
        // the only proof that its live directory is its data — still exists.
        // Isolation moves that data into trash before startup adoption can
        // publish it again; a failure keeps the name refused and is retried in
        // the background rather than blocking the mount.
        let mut isolated = Vec::new();
        {
            let mut state = self
                .tombstones
                .lock()
                .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?;
            for entry in inventory.tombstones {
                if entry.tombstone.epoch == 0 {
                    return Err(invalid_grant("Meta returned a tombstone without an epoch"));
                }
                if entry.isolated {
                    isolated.push(entry.tombstone);
                } else {
                    state.pending.insert(entry.tombstone, String::new());
                }
            }
        }
        self.isolate_pending_tombstones()?;
        for tombstone in isolated {
            self.settle_isolated_tombstone(tombstone)?;
        }
        let pending = self
            .tombstones
            .lock()
            .map_err(|_| invalid_grant("tombstone reclaim state poisoned"))?
            .pending
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let mut settled = Vec::new();
        for (id, record) in &records {
            // Keep the evidence of a generation still pending isolation, and
            // forget records the isolation above already removed.
            if pending
                .iter()
                .any(|tombstone| &tombstone.id == id && tombstone.epoch == record.epoch)
                || self.catalog.lookup_root(id)?.as_ref() != Some(record)
            {
                settled.push(id.clone());
            }
        }
        for id in settled {
            records.remove(&id);
        }

        // The catalog alone cannot see a crash between Reserve and catalog
        // fsync. A pending reservation is never a grant. Cancel it with a
        // reservation CAS before deleting any local evidence; if the process
        // crashes mid-cleanup, the next startup repeats the remaining steps.
        let mut legacy_pending = HashSet::new();
        for reservation in inventory.pending {
            if reservation.home_node_id != self.local_node_id || reservation.epoch == 0 {
                return Err(invalid_grant("Meta returned a foreign pending root"));
            }
            if active.contains_key(&reservation.id) {
                return Err(invalid_grant(
                    "Meta reported the same root as active and pending",
                ));
            }
            if let Some(record) = records.get(&reservation.id) {
                if record.has_legacy_layout() {
                    legacy_pending.insert(record.id.clone());
                    continue;
                }
                let expected_dir = root_data_dir(&record.name, reservation.epoch)?;
                let expected_prepare_id =
                    format!("{}:{}", reservation.prepare_token, reservation.session_id);
                // A newer reservation fences older local preparation. The
                // same epoch still requires its exact durable prepare identity.
                if record.epoch > reservation.epoch
                    || record.local_prepare_id.is_empty()
                    || (record.epoch == reservation.epoch
                        && (record.data_dir != expected_dir
                            || record.local_prepare_id != expected_prepare_id))
                {
                    return Err(invalid_grant(
                        "pending reservation does not match local durable root",
                    ));
                }
            }
            let data_dir = pending_data_dir(&reservation)?;
            self.meta.abort_root(&reservation)?;
            // Never rmdir a live data directory here: it is the business
            // directory itself, and an empty one would be deleted silently.
            // Leaving it lets the next startup adopt it again.
            afs_logging::warn!("root.reconcile.pending_data_dir_retained";
                "root_id" => ?reservation.id,
                "epoch" => reservation.epoch,
                "data_dir" => ?data_dir);
            if let Some(record) = records.remove(&reservation.id) {
                if record.epoch < reservation.epoch {
                    self.retire_fenced_root(&record)?;
                } else {
                    self.catalog.remove_prepared_root(&record)?;
                }
            }
        }

        // Collect native live roots to recover from Meta concurrently. Legacy,
        // isolated, conflict, zombie and records without an active identity keep
        // their original serial paths and are settled in place.
        let mut recover_batch: Vec<LocalRootRecord> = Vec::new();
        for record in records.into_values() {
            if record.has_legacy_layout() {
                self.reconcile_legacy_root(
                    &record,
                    active.get(&record.id),
                    legacy_pending.contains(&record.id),
                )?;
                continue;
            }
            let Some(location) = active.get(&record.id) else {
                // Meta no longer exposes this generation. Never rmdir the
                // native-named directory: it may hold user data or already be
                // the next generation's live directory. Dropping the catalog
                // entry keeps it eligible for adoption on the next startup;
                // a deleted generation's data was reclaimed above.
                afs_logging::warn!(
                    "root.reconcile.deferred_data_dir";
                    "root_id" => ?record.id,
                    "data_dir" => ?record.data_dir,
                );
                self.catalog.remove_prepared_root(&record)?;
                continue;
            };
            if location.epoch != record.epoch || location.home_node_id != self.local_node_id {
                return Err(invalid_grant(
                    "active Meta root does not match local durable root",
                ));
            }
            match self.placement(&record)? {
                Placement::Isolated => {
                    if let Err(error) = self.finish_isolated(&record) {
                        afs_logging::warn!("ownerfs.delete_recovery_pending"; "root_id" => ?record.id, "error" => error.to_string());
                    }
                    continue;
                }
                Placement::Conflict => {
                    afs_logging::warn!("root.reconcile.isolation_conflict"; "root_id" => ?record.id, "data_dir" => ?record.data_dir);
                    continue;
                }
                Placement::Live | Placement::Missing => {}
            }
            // Zombie root detection (spec §4.2): catalog 和 Meta 都有记录，
            // 但物理目录已不存在时，执行完整清理而不是启动失败。
            if !self
                .disk
                .metadata(&record.data_dir)
                .map(|metadata| metadata.is_dir())
                .unwrap_or(false)
            {
                afs_logging::warn!(
                    "root.reconcile.zombie_detected";
                    "root_id" => ?record.id,
                    "data_dir" => ?record.data_dir,
                );
                self.meta.recover_root(&record, &self.session_id)?;
                self.meta.deactivate_root(
                    &record.id,
                    record.epoch,
                    &self.local_node_id,
                    &self.session_id,
                    false,
                )?;
                self.catalog.remove_prepared_root(&record)?;
                continue;
            }
            recover_batch.push(record);
        }

        // Recover concurrently, then cache serially in RootId order once every
        // recover has succeeded (fail-closed semantics unchanged).
        let grants = self.recover_live_roots(recover_batch)?;
        for (record, grant) in grants {
            self.cache_local_root(&record, grant)?;
        }

        if let Err(error) = self.flush_tombstone_clears() {
            afs_logging::warn!("root.tombstone.clear_failed"; "error" => error.to_string());
        }
        Ok(())
    }

    /// Recover live roots from Meta in batches: parallel within a batch, serial
    /// across batches, at most `STARTUP_RECOVER_CONCURRENCY` workers per batch.
    ///
    /// Failure semantics (unchanged from the serial version):
    /// - **Fail-closed**: any recover failure returns an error and yields none of
    ///   the grants that already succeeded.
    /// - **Fail-fast across batches**: each chunk is checked when it finishes; the
    ///   first failing chunk returns immediately and later chunks issue no further
    ///   recover RPCs, so no surplus writes reach Meta for the remaining roots.
    /// - **All-or-nothing within a batch**: `std::thread::scope` must join every
    ///   spawned thread, so the other recovers in a failing chunk still run to
    ///   completion; an RPC already sent cannot be cancelled.
    /// - **No partial publish**: grants are returned only when every recover
    ///   succeeds, and only then does the caller run `cache_local_root`.
    /// - **Deterministic error**: results are sorted by `RootId` and the first
    ///   failure is reported, so the error does not drift with scheduling order.
    fn recover_live_roots(
        &self,
        batch: Vec<LocalRootRecord>,
    ) -> Result<Vec<(LocalRootRecord, RootGrant)>> {
        let meta = &self.meta;
        let session_id = &self.session_id;
        let mut recovered: Vec<(LocalRootRecord, Result<RootGrant>)> =
            Vec::with_capacity(batch.len());

        for chunk in batch.chunks(STARTUP_RECOVER_CONCURRENCY) {
            let chunk_results = std::thread::scope(|scope| {
                let handles: Vec<_> = chunk
                    .iter()
                    .map(|record| {
                        let record = record.clone();
                        let meta = std::sync::Arc::clone(meta);
                        let session_id = session_id.clone();
                        scope.spawn(move || {
                            // Worker threads run outside the runtime, so block_on
                            // is allowed here.
                            let grant = meta.recover_root(&record, &session_id);
                            (record, grant)
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| {
                        handle.join().map_err(|_| {
                            afs_error::Error::coded(
                                afs_error::CLIENT_WORKER_FAILED,
                                "ownerfs startup recover worker panicked",
                            )
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })?;
            // Fail fast across batches: return as soon as this chunk has a
            // failure so later batches issue no recover RPC. Pick the first
            // failure in RootId order within the chunk to keep the error
            // deterministic.
            if chunk_results.iter().any(|(_, result)| result.is_err()) {
                let failed = chunk_results
                    .into_iter()
                    .filter(|(_, result)| result.is_err())
                    .min_by_key(|(record, _)| record.id.0.clone())
                    .map(|(_, result)| result)
                    .expect("checked above");
                return Err(failed.expect_err("checked above"));
            }
            recovered.extend(chunk_results);
        }

        // Deterministic error: sort by RootId and report the first failure.
        recovered.sort_by(|a, b| a.0.id.0.cmp(&b.0.id.0));
        let mut successes = Vec::with_capacity(recovered.len());
        for (record, result) in recovered {
            successes.push((record, result?));
        }
        Ok(successes)
    }

    fn legacy_has_competing_path(&self, record: &LocalRootRecord) -> Result<bool> {
        let native = root_data_dir(&record.name, record.epoch)?;
        match std::fs::symlink_metadata(self.disk.root_path().join(native.as_path())) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    fn check_legacy_path(&self, record: &LocalRootRecord) -> Result<()> {
        if record.has_legacy_layout()
            && (self
                .quarantined_legacy_roots
                .read()
                .map_err(|_| invalid_grant("legacy root quarantine lock poisoned"))?
                .contains(&(record.id.clone(), record.epoch))
                || self.legacy_has_competing_path(record)?)
        {
            return Err(Error::coded(
                afs_error::META_OWNER_ROOT_BUSY,
                "legacy OwnerFs workspace is quarantined",
            ));
        }
        Ok(())
    }

    fn quarantine_legacy_root(&self, record: &LocalRootRecord, reason: &str) -> Result<()> {
        self.quarantined_legacy_roots
            .write()
            .map_err(|_| invalid_grant("legacy root quarantine lock poisoned"))?
            .insert((record.id.clone(), record.epoch));
        afs_logging::warn!(
            "ownerfs.legacy_root_quarantined";
            "root_id" => ?record.id,
            "epoch" => record.epoch,
            "data_dir" => ?record.data_dir,
            "reason" => reason
        );
        Ok(())
    }

    fn reconcile_legacy_root(
        &self,
        record: &LocalRootRecord,
        active: Option<&RootLocation>,
        pending: bool,
    ) -> Result<()> {
        if pending
            || active.is_some_and(|location| location.epoch != record.epoch)
            || self.legacy_has_competing_path(record)?
        {
            return self.quarantine_legacy_root(record, "competing directory or Meta identity");
        }
        let cleanup = match (self.placement(record)?, active) {
            (Placement::Live, Some(_)) => {
                return match self.meta.recover_root(record, &self.session_id) {
                    Ok(grant) => self.cache_local_root(record, grant),
                    Err(error)
                        if matches!(
                            error.code(),
                            afs_error::META_CATALOG_INVALID_REQUEST
                                | afs_error::NODE_OWNER_INVALID_GRANT
                        ) =>
                    {
                        self.quarantine_legacy_root(record, &error.to_string())
                    }
                    Err(error) => Err(error),
                };
            }
            // A live path without an active identity may still hold customer
            // data. A conflict never authorizes moving or removing either path.
            (Placement::Live, None) | (Placement::Conflict, _) => {
                return self.quarantine_legacy_root(record, "unproven local placement");
            }
            (Placement::Missing, None) => self.catalog.remove_prepared_root(record),
            (Placement::Missing, Some(_)) | (Placement::Isolated, _) => {
                self.finish_isolated(record)
            }
        };
        if let Err(error) = cleanup {
            if matches!(
                error.code(),
                afs_error::META_CATALOG_INVALID_REQUEST | afs_error::NODE_OWNER_INVALID_GRANT
            ) {
                self.quarantine_legacy_root(record, &error.to_string())?;
            } else {
                self.pending_legacy_cleanup
                    .lock()
                    .map_err(|_| invalid_grant("legacy cleanup lock poisoned"))?
                    .insert((record.id.clone(), record.epoch));
                afs_logging::warn!("ownerfs.delete_recovery_pending"; "root_id" => ?record.id, "error" => error.to_string());
            }
        }
        Ok(())
    }

    fn retire_fenced_root(&self, record: &LocalRootRecord) -> Result<()> {
        // The fenced generation and the incoming one share the same native
        // path, so removing the directory would delete the live workspace.
        afs_logging::warn!("root.retire.retained_data";
            "root_id" => ?record.id, "epoch" => record.epoch,
            "data_dir" => ?record.data_dir);
        self.catalog.remove_prepared_root(record)
    }

    /// The active roots recovered by `reconcile_on_startup`, as `(id, name)`.
    ///
    /// Node startup calls this after wiring the MountManager to reconcile
    /// residual egress binds (D4 §4.4) and to re-trigger mounts for recovered
    /// roots whose claims were lost with the previous process (v3 §6.1).
    pub(crate) fn recovered_roots(&self) -> Vec<(RootId, OsString)> {
        self.roots
            .read()
            .map(|roots| {
                roots
                    .iter()
                    .map(|(id, root)| (id.clone(), root.name.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }
}

fn pending_data_dir(reservation: &RootReservation) -> Result<StoragePath> {
    let name = root_name_from_id(&reservation.id)
        .map_err(|_| invalid_grant("pending root id is not a canonical name"))?;
    root_data_dir(&name, reservation.epoch)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalRootSnapshot {
    pub id: RootId,
    pub name: OsString,
    pub data_dir: StoragePath,
}

impl RootReservation {
    pub fn id(&self) -> &RootId {
        &self.id
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrivateRootCommandType {
    RevokeAccess,
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
struct PrivateRootCommand {
    command_id: String,
    home_node_id: String,
    home_session_id: String,
    root_id: RootId,
    root_epoch: u64,
    access_generation: u64,
    command_type: PrivateRootCommandType,
}

#[cfg(test)]
impl PrivateRootCommand {
    fn exact_bytes(&self) -> Vec<u8> {
        let mut bytes = b"AFS-private-root-command-v1\0".to_vec();
        for value in [
            &self.command_id,
            &self.home_node_id,
            &self.home_session_id,
            &self.root_id.0,
        ] {
            bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
            bytes.extend_from_slice(value.as_bytes());
        }
        bytes.extend_from_slice(&self.root_epoch.to_le_bytes());
        bytes.extend_from_slice(&self.access_generation.to_le_bytes());
        bytes.push(match self.command_type {
            PrivateRootCommandType::RevokeAccess => 1,
        });
        bytes
    }
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
struct PrivateFoundationReceipt {
    command_id: String,
    root_id: RootId,
    root_epoch: u64,
    access_generation: u64,
    ordinary_root_use_drained: bool,
    opened_fd_native_physical_namespace_drained: bool,
}

#[cfg(test)]
struct PrivateRootCommandJournal {
    dir: std::path::PathBuf,
}

#[cfg(test)]
impl PrivateRootCommandJournal {
    fn open(dir: impl Into<std::path::PathBuf>) -> Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir).map_err(Error::from)?;
        Ok(Self { dir })
    }

    fn record_exact(&self, command: &PrivateRootCommand) -> Result<()> {
        let path = self.command_path(&command.command_id);
        let bytes = command.exact_bytes();
        if path.exists() {
            let existing = std::fs::read(&path).map_err(Error::from)?;
            if existing == bytes {
                return std::fs::File::open(&self.dir)
                    .map_err(Error::from)?
                    .sync_all()
                    .map_err(Error::from);
            }
            return Err(invalid_grant("journal command id maps to different bytes"));
        }
        let tmp = path.with_extension("tmp");
        {
            let mut file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&tmp)
                .map_err(Error::from)?;
            std::io::Write::write_all(&mut file, &bytes).map_err(Error::from)?;
            file.sync_all().map_err(Error::from)?;
        }
        // Never replace a command published by a concurrent journal instance.
        std::fs::hard_link(&tmp, &path).map_err(Error::from)?;
        std::fs::remove_file(&tmp).map_err(Error::from)?;
        std::fs::File::open(&self.dir)
            .map_err(Error::from)?
            .sync_all()
            .map_err(Error::from)
    }

    fn command_path(&self, command_id: &str) -> std::path::PathBuf {
        self.dir.join(hex(command_id.as_bytes()))
    }
}

#[cfg(test)]
impl RootManager {
    fn apply_private_foundation_command(
        &self,
        command: &PrivateRootCommand,
        journal: &PrivateRootCommandJournal,
        timeout: std::time::Duration,
    ) -> Result<PrivateFoundationReceipt> {
        journal.record_exact(command)?;
        if command.command_type != PrivateRootCommandType::RevokeAccess
            || command.home_node_id != self.local_node_id
            || command.home_session_id != self.session_id
            || command.root_epoch == 0
            || command.access_generation == 0
        {
            return Err(invalid_grant(
                "private root command does not match this Home",
            ));
        }
        let revocation = HomeRootRevocation {
            command_id: command.command_id.clone(),
            root_id: command.root_id.clone(),
            root_epoch: command.root_epoch,
            home_node_id: command.home_node_id.clone(),
            home_session_id: command.home_session_id.clone(),
            access_generation: command.access_generation,
        };
        self.check_home_revocation_shape(&revocation)?;
        let root = self
            .roots
            .read()
            .map_err(|_| invalid_grant("root cache lock poisoned"))?
            .get(&command.root_id)
            .cloned()
            .ok_or_else(|| unavailable_grant("private root command target is not cached"))?;
        let deadline = std::time::Instant::now() + timeout;
        let mut state = root
            .state
            .lock()
            .map_err(|_| invalid_grant("root grant lock poisoned"))?;
        if !self.invalidate_matching_home_locked(&mut state, &revocation) {
            return Err(invalid_grant(
                "private root command does not match active grant",
            ));
        }
        while state.in_flight != 0 {
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(unavailable_grant("ordinary RootUse drain timed out"));
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next_state, wait) = root
                .drained
                .wait_timeout(state, remaining)
                .unwrap_or_else(|error| error.into_inner());
            state = next_state;
            if wait.timed_out() && state.in_flight != 0 {
                return Err(unavailable_grant("ordinary RootUse drain timed out"));
            }
        }
        Ok(PrivateFoundationReceipt {
            command_id: command.command_id.clone(),
            root_id: command.root_id.clone(),
            root_epoch: command.root_epoch,
            access_generation: command.access_generation,
            ordinary_root_use_drained: true,
            opened_fd_native_physical_namespace_drained: false,
        })
    }
}

/// 首次创建、按名字查找、恢复的业务接口。它们尚无实现：必须等 Meta
/// 持久状态机、本地准备记录和 FUSE 根 inode 接线完成后才能提供成功结果。
pub trait RootLifecycle: Send + Sync {
    fn create_root(&self, name: &OsStr, mode: u32) -> Result<RootUse>;
    fn lookup_root(&self, name: &OsStr) -> Result<Option<RootUse>>;
    fn reconcile_on_startup(&self) -> Result<()>;
}

fn invalid_grant(message: &'static str) -> Error {
    Error::coded(afs_error::NODE_OWNER_INVALID_GRANT, message)
}

fn isolated() -> Error {
    Error::coded(
        afs_error::META_OWNER_ROOT_BUSY,
        "workspace is isolated for deletion",
    )
}

fn unavailable_grant(message: &'static str) -> Error {
    Error::coded(afs_error::NODE_OWNER_GRANT_UNAVAILABLE, message)
}

/// 名字层（`/public`）自己占用的目录名，不能作为 workspace 名。
///
/// `/public` 下这两个名字归 outlet 所有：`.pub` 是原子发布的暂存目录（暂存文件
/// 放在 `<public_root>/.pub/`，也就是"以 workspace 名命名的目录"里），
/// `.quarantine` 是消费方违约时的隔离区。
///
/// 允许它们成为 workspace 会让发布与隔离互相搬运：镜像先把 `/public/.pub`
/// 挪进隔离区，发布时 `staging_path` 又用 `create_dir_all` 把同名目录建回来，
/// `rename` 撞上目录失败，下一轮重来。实测单节点每轮 250ms 循环一次、隔离目录
/// 按秒净增且无上限，tmpfs 堆满后整个名字层的发布一起失败。
///
/// 与 [`crate::node::outlet::mirror`] 的发布过滤共用同一份定义，两边不会漂移。
pub const RESERVED_ROOT_NAMES: [&str; 2] = [".pub", ".quarantine"];

/// 拒绝名字层的保留名。创建 workspace 的两个入口（entry 侧
/// [`RootManager::reserve_workspace`]、Home 侧校验）都要过这一关。
///
/// 单独成一个函数、不塞进 [`root_id_from_name`]，是因为后者是**纯编码**，也被
/// 用来核对存量 catalog 记录的规范性（启动 reconcile 与 prepare 都拿它比对
/// `record.id`）。若它开始按策略拒名字，一条历史遗留的 `.pub` 记录就会让节点在
/// 启动校验里直接失败——把名字层的策略问题升级成不可启动。
pub fn validate_root_name(name: &OsStr) -> Result<()> {
    let bytes = name.as_bytes();
    if RESERVED_ROOT_NAMES
        .iter()
        .any(|reserved| reserved.as_bytes() == bytes)
    {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root name is reserved by the name layer",
        ));
    }
    if bytes.starts_with(b".ownerfs-") {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root name is reserved by OwnerFs bookkeeping",
        ));
    }
    if std::str::from_utf8(bytes).is_err() {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root name must be valid UTF-8",
        ));
    }
    // An isolated generation is named root-<hex(name)>-e<epoch>; reserve room
    // for the longest possible epoch so every create stays renameable into
    // trash (5 + 2*n + 2 + 20 bytes).
    if 7 + bytes.len() * 2 + 20 > 255 {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root name is too long for a trash entry",
        ));
    }
    Ok(())
}

/// Encode arbitrary Linux root names without lossy UTF-8 conversion.
pub fn root_id_from_name(name: &OsStr) -> Result<RootId> {
    let bytes = name.as_bytes();
    if bytes.is_empty()
        || bytes == b"."
        || bytes == b".."
        || bytes.contains(&b'/')
        || bytes.contains(&0)
    {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root name must be one non-empty path component",
        ));
    }
    Ok(RootId(format!("root-{}", hex(bytes))))
}

/// Recover the workspace name from a root id.
///
/// The encoding is injective (`root-` + hex of the raw name bytes), so this is
/// the exact inverse of [`root_id_from_name`]. The outlet mirror needs it to
/// publish `/public/<name>`: the name a caller used to create the workspace is
/// the only name they can bind, and Meta deliberately does not store it
/// separately.
pub fn root_name_from_id(id: &RootId) -> Result<OsString> {
    let hex_part = id.0.strip_prefix("root-").ok_or_else(|| {
        Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root id lacks the root- prefix",
        )
    })?;
    if hex_part.is_empty() || hex_part.len() % 2 != 0 {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root id hex part must be non-empty and even-length",
        ));
    }
    let mut bytes = Vec::with_capacity(hex_part.len() / 2);
    let raw = hex_part.as_bytes();
    for pair in raw.chunks_exact(2) {
        let hi = hex_digit(pair[0])?;
        let lo = hex_digit(pair[1])?;
        bytes.push((hi << 4) | lo);
    }
    // Reject anything the forward function could not have produced, so a
    // malformed id can never surface as a name with a separator in it.
    if bytes.is_empty()
        || bytes == b"."
        || bytes == b".."
        || bytes.contains(&b'/')
        || bytes.contains(&0)
    {
        return Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root id does not decode to a single path component",
        ));
    }
    Ok(OsString::from_vec(bytes))
}

fn hex_digit(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(Error::coded(
            afs_error::NODE_VFS_INVALID,
            "root id contains a non-lowercase-hex character",
        )),
    }
}

/// Physical data directory for a root generation: the workspace name itself.
///
/// `epoch` is kept in the signature so every caller shares one path formula and
/// catalog validation stays in one place, but the native name does not encode
/// the generation: fencing lives in the catalog and in Meta, not in the path.
pub(crate) fn root_data_dir(name: &OsStr, _epoch: u64) -> Result<StoragePath> {
    StoragePath::new(name).map_err(Error::from)
}

/// Name of an isolated generation inside the trash directory.
///
/// Isolated generations keep the id+epoch encoding because the trash entry is
/// the only place where two generations of the same workspace may coexist.
pub(crate) fn trash_name(id: &RootId, epoch: u64) -> Result<StoragePath> {
    root_name_from_id(id)?;
    let name = format!("{}-e{epoch}", id.0);
    if name.len() > 255 {
        return Err(invalid_grant("trash entry name exceeds 255 bytes"));
    }
    StoragePath::new(name).map_err(Error::from)
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::storage::FileStore;
    use crate::node::vfs::ownerfs::quota;
    use std::os::unix::fs::MetadataExt;

    /// The outlet mirror republishes `/public/<name>` by decoding the id, so
    /// the encode/decode pair must round-trip exactly — including bytes that
    /// are not valid UTF-8, since workspace names are arbitrary path
    /// components rather than strings.
    #[test]
    fn root_id_and_name_round_trip() {
        for name in [
            "job-42",
            "a",
            "perfA001",
            "with space",
            "dot.in.name",
            "中文名",
            "-leading-dash",
            "trailing.dot.",
        ] {
            let os = OsStr::new(name);
            let id = root_id_from_name(os).unwrap();
            let back = root_name_from_id(&id).unwrap();
            assert_eq!(back, os, "round trip failed for {name}");
        }
        // Non-UTF-8 bytes must survive too.
        let raw = OsStr::from_bytes(b"bad-\xff\xfe-utf8");
        let id = root_id_from_name(raw).unwrap();
        assert_eq!(root_name_from_id(&id).unwrap(), raw);
    }

    #[test]
    fn root_name_from_id_rejects_malformed_ids() {
        for bad in [
            "nope",
            "root-",
            "root-6",
            "root-zz",
            "root-2e2e", // ".." must not come back as a name
            "root-2f",   // "/" must not come back as a name
        ] {
            let id = RootId(bad.to_owned());
            assert!(
                root_name_from_id(&id).is_err(),
                "malformed id {bad} must be rejected"
            );
        }
    }

    struct FixedMeta {
        activate: RootGrant,
        peer: Mutex<Option<RootGrant>>,
        validate_calls: std::sync::atomic::AtomicUsize,
    }

    impl RootMeta for FixedMeta {
        fn reserve_root(&self, _: &RootId, _: &str, _: bool) -> Result<RootReservation> {
            unreachable!("not used by activation test")
        }

        fn activate_root(
            &self,
            _: &PreparedRoot,
            _capacity_available_bytes: u64,
        ) -> Result<RootGrant> {
            Ok(self.activate.clone())
        }

        fn abort_root(&self, _: &RootReservation) -> Result<()> {
            unreachable!("not used by activation test")
        }

        fn deactivate_root(&self, _: &RootId, _: u64, _: &str, _: &str, _: bool) -> Result<()> {
            unreachable!("not used by activation test")
        }

        fn lookup_root(&self, _: &RootId) -> Result<Option<RootLocation>> {
            unreachable!("not used by activation test")
        }

        fn list_owner_roots(&self, _: &str) -> Result<OwnerRootInventory> {
            Ok(OwnerRootInventory::default())
        }

        fn acquire_root(&self, _: &RootId, _: RootRight) -> Result<RootGrant> {
            unreachable!("not used by activation test")
        }

        fn validate_root_access(&self, _: &PresentedRootAccess, _: &str) -> Result<RootGrant> {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            self.peer
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| unavailable_grant("test peer grant not configured"))
        }

        fn recover_root(
            &self,
            _: &super::super::catalog::LocalRootRecord,
            _: &str,
        ) -> Result<RootGrant> {
            unreachable!("not used by activation test")
        }
    }

    fn fixed_meta(activate: RootGrant, peer: Option<RootGrant>) -> Arc<FixedMeta> {
        Arc::new(FixedMeta {
            activate,
            peer: Mutex::new(peer),
            validate_calls: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn fixture(
        grant_session: &str,
        home_session: &str,
    ) -> (tempfile::TempDir, RootManager, PreparedRoot) {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let data_dir = StoragePath::new("job-42-e1").unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let id = RootId("job-42".into());
        let prepared = PreparedRoot {
            quota_limit_bytes: None,
            reservation: RootReservation {
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                session_id: "session-a".into(),
                create_intent_id: "intent-a".into(),
                prepare_token: "prepare-a".into(),
                requester_node_id: String::new(),
                requester_session_id: String::new(),
            },
            data_dir,
            local_prepare_id: "local-a".into(),
            adopted: false,
            created_now: true,
            parent_fsync_generation: 1,
        };
        let grant = RootGrant {
            id,
            epoch: 1,
            home_node_id: "node-a".into(),
            holder_node_id: "node-a".into(),
            home_session_id: home_session.into(),
            session_id: grant_session.into(),
            access_generation: 7,
            rights: vec![RootRight::Lookup],
            fencing_token: "fence-a".into(),
        };
        let manager = RootManager::new(
            "node-a".into(),
            "session-a".into(),
            fixed_meta(grant, None),
            disk,
        );
        (temp, manager, prepared)
    }

    #[test]
    fn only_activated_root_with_requested_right_can_enter() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        let id = &prepared.reservation.id;
        assert!(manager.enter_root(id, RootRight::Lookup).is_err());
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let use_guard = manager.enter_root(id, RootRight::Lookup).unwrap();
        assert_eq!(use_guard.grant().access_generation, 7);
        assert_eq!(
            manager
                .enter_root(id, RootRight::Write)
                .err()
                .unwrap()
                .code(),
            afs_error::NODE_OWNER_RIGHT_DENIED
        );
        manager.invalidate_all();
        assert!(manager.enter_root(id, RootRight::Lookup).is_err());
        drop(use_guard);
    }

    #[test]
    fn peer_access_is_validated_once_then_cached() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let data_dir = StoragePath::new("job-42-e1").unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let id = RootId("job-42".into());
        let prepared = PreparedRoot {
            quota_limit_bytes: None,
            reservation: RootReservation {
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                session_id: "session-a".into(),
                create_intent_id: "intent-a".into(),
                prepare_token: "prepare-a".into(),
                requester_node_id: String::new(),
                requester_session_id: String::new(),
            },
            data_dir,
            local_prepare_id: "local-a".into(),
            adopted: false,
            created_now: true,
            parent_fsync_generation: 1,
        };
        let local_grant = RootGrant {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-a".into(),
            session_id: "session-a".into(),
            access_generation: 7,
            rights: vec![RootRight::Lookup],
            fencing_token: "fence-a".into(),
        };
        let peer_grant = RootGrant {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-b".into(),
            session_id: "session-b".into(),
            access_generation: 7,
            rights: vec![RootRight::Read],
            fencing_token: "fence-b".into(),
        };
        let meta = fixed_meta(local_grant, Some(peer_grant.clone()));
        let manager = RootManager::new("node-a".into(), "session-a".into(), meta.clone(), disk);
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let presented = PresentedRootAccess {
            id,
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-b".into(),
            session_id: "session-b".into(),
            access_generation: 7,
            fencing_token: "fence-b".into(),
        };

        let validated = manager
            .validate_peer_root_access(&presented, "node-b", RootRight::Read)
            .unwrap();
        assert_eq!(validated, peer_grant);
        assert_eq!(meta.validate_calls.load(Ordering::SeqCst), 1);
        manager
            .validate_peer_root_access(&presented, "node-b", RootRight::Read)
            .unwrap();
        assert_eq!(meta.validate_calls.load(Ordering::SeqCst), 1);
        assert!(
            manager
                .cached_peer_sessions()
                .unwrap()
                .contains(&("node-b".to_owned(), "session-b".to_owned()))
        );
        let mut old_generation = presented.clone();
        old_generation.access_generation -= 1;
        assert_eq!(
            manager
                .validate_peer_root_access(&old_generation, "node-b", RootRight::Read)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        assert_eq!(meta.validate_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            manager
                .validate_peer_root_access(&presented, "node-x", RootRight::Read)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        assert_eq!(
            manager
                .validate_peer_root_access(&presented, "node-b", RootRight::Write)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_RIGHT_DENIED
        );
        manager.fence_peer_session("node-b", "session-b").unwrap();
        assert!(
            !manager
                .cached_peer_sessions()
                .unwrap()
                .contains(&("node-b".to_owned(), "session-b".to_owned()))
        );
        assert_eq!(
            manager
                .validate_peer_root_access(&presented, "node-b", RootRight::Read)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_INVALID_GRANT,
        );
        assert_eq!(meta.validate_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn mismatched_node_session_never_enters_cache() {
        let (_temp, manager, prepared) = fixture("session-other", "session-a");
        assert_eq!(
            manager
                .activate_prepared(OsString::from("job-42"), &prepared)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        assert!(
            manager
                .enter_root(&prepared.reservation.id, RootRight::Lookup)
                .is_err()
        );
    }

    #[test]
    fn old_home_session_never_enters_new_process_cache() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a-old");
        assert_eq!(
            manager
                .activate_prepared(OsString::from("job-42"), &prepared)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        assert!(
            manager
                .enter_root(&prepared.reservation.id, RootRight::Lookup)
                .is_err()
        );
    }

    #[test]
    fn invalidation_prevents_new_local_operations() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        manager.invalidate_all();
        assert!(
            manager
                .enter_root(&prepared.reservation.id, RootRight::Lookup)
                .is_err()
        );
        assert_eq!(
            manager
                .activate_prepared(OsString::from("job-42"), &prepared)
                .err()
                .unwrap()
                .code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );
    }

    #[test]
    fn watch_disconnect_blocks_new_admission_without_marking_revoke_ack_done() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        manager.on_watch_disconnected();
        assert_eq!(
            manager
                .enter_root(&prepared.reservation.id, RootRight::Lookup)
                .err()
                .unwrap()
                .code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );
    }

    fn home_revocation(id: &RootId, command_id: &str) -> HomeRootRevocation {
        HomeRootRevocation {
            command_id: command_id.to_owned(),
            root_id: id.clone(),
            root_epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            access_generation: 7,
        }
    }

    #[test]
    fn home_revocation_refuses_matching_active_home_without_waiting_for_rootuse() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let use_guard = manager
            .enter_root(&prepared.reservation.id, RootRight::Lookup)
            .unwrap();
        assert!(
            manager
                .revoke_matching_home(&home_revocation(&prepared.reservation.id, "cmd-a"))
                .unwrap()
        );
        assert_eq!(
            manager
                .enter_root(&prepared.reservation.id, RootRight::Lookup)
                .err()
                .expect("revoked Home must refuse new RootUse")
                .code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );
        drop(use_guard);
    }

    #[test]
    fn home_revocation_wrong_tuple_and_missing_root_do_not_revoke_current_home() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let mut stale = home_revocation(&prepared.reservation.id, "cmd-stale");
        stale.access_generation += 1;
        assert!(!manager.revoke_matching_home(&stale).unwrap());
        let _still_active = manager
            .enter_root(&prepared.reservation.id, RootRight::Lookup)
            .unwrap();
        let missing = home_revocation(&RootId("missing-root".into()), "cmd-missing");
        assert!(!manager.revoke_matching_home(&missing).unwrap());
    }

    #[test]
    fn foreign_home_revocation_is_false_and_does_not_touch_current_home() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let mut foreign = home_revocation(&prepared.reservation.id, "cmd-foreign-home");
        foreign.home_node_id = "node-z".into();
        assert!(!manager.revoke_matching_home(&foreign).unwrap());
        let mut wrong_session = home_revocation(&prepared.reservation.id, "cmd-foreign-session");
        wrong_session.home_session_id = "session-z".into();
        assert!(!manager.revoke_matching_home(&wrong_session).unwrap());
        let _still_active = manager
            .enter_root(&prepared.reservation.id, RootRight::Lookup)
            .unwrap();
    }

    #[test]
    fn home_revocation_is_idempotent_after_match() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let revocation = home_revocation(&prepared.reservation.id, "cmd-idempotent");
        assert!(manager.revoke_matching_home(&revocation).unwrap());
        assert!(!manager.revoke_matching_home(&revocation).unwrap());
    }

    #[test]
    fn malformed_home_revocation_is_rejected_before_touching_current_home() {
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let mut malformed = home_revocation(&prepared.reservation.id, "");
        assert_eq!(
            manager.revoke_matching_home(&malformed).unwrap_err().code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        malformed.command_id = "cmd-zero".into();
        malformed.access_generation = 0;
        assert_eq!(
            manager.revoke_matching_home(&malformed).unwrap_err().code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        let _still_active = manager
            .enter_root(&prepared.reservation.id, RootRight::Lookup)
            .unwrap();
    }

    #[test]
    fn home_revocation_fences_cached_peer_grants() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let data_dir = StoragePath::new("job-42-e1").unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let id = RootId("job-42".into());
        let prepared = PreparedRoot {
            quota_limit_bytes: None,
            reservation: RootReservation {
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                session_id: "session-a".into(),
                create_intent_id: "intent-a".into(),
                prepare_token: "prepare-a".into(),
                requester_node_id: String::new(),
                requester_session_id: String::new(),
            },
            data_dir,
            local_prepare_id: "local-a".into(),
            adopted: false,
            created_now: true,
            parent_fsync_generation: 1,
        };
        let local_grant = RootGrant {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-a".into(),
            session_id: "session-a".into(),
            access_generation: 7,
            rights: vec![RootRight::Lookup],
            fencing_token: "fence-a".into(),
        };
        let peer_grant = RootGrant {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-b".into(),
            session_id: "session-b".into(),
            access_generation: 7,
            rights: vec![RootRight::Read],
            fencing_token: "fence-b".into(),
        };
        let meta = fixed_meta(local_grant, Some(peer_grant));
        let manager = RootManager::new("node-a".into(), "session-a".into(), meta.clone(), disk);
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let presented = PresentedRootAccess {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-b".into(),
            session_id: "session-b".into(),
            access_generation: 7,
            fencing_token: "fence-b".into(),
        };
        manager
            .validate_peer_root_access(&presented, "node-b", RootRight::Read)
            .unwrap();
        assert_eq!(meta.validate_calls.load(Ordering::SeqCst), 1);
        assert!(
            manager
                .revoke_matching_home(&home_revocation(&id, "cmd-peer-fence"))
                .unwrap()
        );
        assert!(manager.cached_peer_sessions().unwrap().is_empty());
        assert_eq!(
            manager
                .validate_peer_root_access(&presented, "node-b", RootRight::Read)
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );
        assert_eq!(meta.validate_calls.load(Ordering::SeqCst), 1);
    }

    fn private_command(id: &RootId, command_id: &str) -> PrivateRootCommand {
        PrivateRootCommand {
            command_id: command_id.to_owned(),
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            root_id: id.clone(),
            root_epoch: 1,
            access_generation: 7,
            command_type: PrivateRootCommandType::RevokeAccess,
        }
    }

    #[test]
    fn private_foundation_journal_records_exact_command_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let journal = PrivateRootCommandJournal::open(temp.path()).unwrap();
        let id = RootId("job-42".into());
        let command = private_command(&id, "cmd-a");
        journal.record_exact(&command).unwrap();
        journal.record_exact(&command).unwrap();
        drop(journal);
        let journal = PrivateRootCommandJournal::open(temp.path()).unwrap();
        journal.record_exact(&command).unwrap();
        let mut changed = command.clone();
        changed.home_session_id = "session-other".into();
        assert_eq!(
            journal.record_exact(&changed).unwrap_err().code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
    }

    #[test]
    fn private_foundation_journal_rejects_same_id_field_boundary_injection() {
        let temp = tempfile::tempdir().unwrap();
        let journal = PrivateRootCommandJournal::open(temp.path()).unwrap();
        let mut first = private_command(&RootId("job-42".into()), "cmd-a");
        first.home_node_id = "node-a\nhome_session_id=session-extra".into();
        first.home_session_id = "session-a".into();
        let mut second = first.clone();
        second.home_node_id = "node-a".into();
        second.home_session_id = "session-extra\nhome_session_id=session-a".into();
        assert_ne!(first.exact_bytes(), second.exact_bytes());
        journal.record_exact(&first).unwrap();
        drop(journal);
        let reopened = PrivateRootCommandJournal::open(temp.path()).unwrap();
        assert_eq!(
            reopened.record_exact(&second).unwrap_err().code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        reopened.record_exact(&first).unwrap();
    }

    #[test]
    fn private_foundation_wrong_tuple_does_not_refuse_current_generation() {
        let journal_temp = tempfile::tempdir().unwrap();
        let journal = PrivateRootCommandJournal::open(journal_temp.path()).unwrap();
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let mut command = private_command(&prepared.reservation.id, "cmd-wrong-generation");
        command.access_generation += 1;
        assert_eq!(
            manager
                .apply_private_foundation_command(
                    &command,
                    &journal,
                    std::time::Duration::from_millis(10),
                )
                .unwrap_err()
                .code(),
            afs_error::NODE_OWNER_INVALID_GRANT
        );
        let _still_active = manager
            .enter_root(&prepared.reservation.id, RootRight::Lookup)
            .unwrap();
    }

    #[test]
    fn private_foundation_refuses_new_admission_and_waits_for_ordinary_rootuse_drop() {
        let journal_temp = tempfile::tempdir().unwrap();
        let journal = PrivateRootCommandJournal::open(journal_temp.path()).unwrap();
        let (_temp, manager, prepared) = fixture("session-a", "session-a");
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let manager = Arc::new(manager);
        let use_guard = manager
            .enter_root(&prepared.reservation.id, RootRight::Lookup)
            .unwrap();
        let command = private_command(&prepared.reservation.id, "cmd-drain");
        let worker = {
            let manager = manager.clone();
            std::thread::spawn(move || {
                manager.apply_private_foundation_command(
                    &command,
                    &journal,
                    std::time::Duration::from_secs(5),
                )
            })
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match manager.enter_root(&prepared.reservation.id, RootRight::Lookup) {
                Ok(guard) => drop(guard),
                Err(error) => {
                    assert_eq!(error.code(), afs_error::NODE_OWNER_GRANT_UNAVAILABLE);
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "refusal was not installed"
            );
            std::thread::yield_now();
        }
        assert!(!worker.is_finished());
        assert_eq!(
            manager
                .enter_root(&prepared.reservation.id, RootRight::Lookup)
                .err()
                .unwrap()
                .code(),
            afs_error::NODE_OWNER_GRANT_UNAVAILABLE
        );
        drop(use_guard);
        let receipt = worker.join().unwrap().unwrap();
        assert!(receipt.ordinary_root_use_drained);
        assert!(!receipt.opened_fd_native_physical_namespace_drained);
        assert_eq!(receipt.command_id, "cmd-drain");
    }

    #[test]
    fn private_foundation_fences_cached_peer_grants_without_native_authority() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let data_dir = StoragePath::new("job-42-e1").unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let id = RootId("job-42".into());
        let prepared = PreparedRoot {
            quota_limit_bytes: None,
            reservation: RootReservation {
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                session_id: "session-a".into(),
                create_intent_id: "intent-a".into(),
                prepare_token: "prepare-a".into(),
                requester_node_id: String::new(),
                requester_session_id: String::new(),
            },
            data_dir,
            local_prepare_id: "local-a".into(),
            adopted: false,
            created_now: true,
            parent_fsync_generation: 1,
        };
        let local_grant = RootGrant {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-a".into(),
            session_id: "session-a".into(),
            access_generation: 7,
            rights: vec![RootRight::Lookup],
            fencing_token: "fence-a".into(),
        };
        let peer_grant = RootGrant {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-b".into(),
            session_id: "session-b".into(),
            access_generation: 7,
            rights: vec![RootRight::Read],
            fencing_token: "fence-b".into(),
        };
        let manager = RootManager::new(
            "node-a".into(),
            "session-a".into(),
            fixed_meta(local_grant, Some(peer_grant)),
            disk,
        );
        manager
            .activate_prepared(OsString::from("job-42"), &prepared)
            .unwrap();
        let presented = PresentedRootAccess {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            holder_node_id: "node-b".into(),
            session_id: "session-b".into(),
            access_generation: 7,
            fencing_token: "fence-b".into(),
        };
        manager
            .validate_peer_root_access(&presented, "node-b", RootRight::Read)
            .unwrap();
        assert!(
            manager
                .cached_peer_sessions()
                .unwrap()
                .contains(&("node-b".to_owned(), "session-b".to_owned()))
        );

        let journal_temp = tempfile::tempdir().unwrap();
        let journal = PrivateRootCommandJournal::open(journal_temp.path()).unwrap();
        let receipt = manager
            .apply_private_foundation_command(
                &private_command(&id, "cmd-peer-fence"),
                &journal,
                std::time::Duration::from_millis(10),
            )
            .unwrap();
        assert!(manager.cached_peer_sessions().unwrap().is_empty());
        assert!(receipt.ordinary_root_use_drained);
        assert!(!receipt.opened_fd_native_physical_namespace_drained);
    }

    #[derive(Default)]
    struct RecoveryMetaState {
        pending: Option<RootReservation>,
        active: Option<RootLocation>,
        active_prepare_id: Option<String>,
        lose_activate_reply: bool,
        /// 注入 `META_OWNER_QUOTA_CAPACITY`：镜像真实 Meta 的容量准入拒绝
        /// ——事务在提交前失败，预留原样悬挂（pending 不被消费）。
        fail_activate_capacity: bool,
        /// 注入调额的容量准入拒绝：镜像 Meta 在持久化前拒绝提额。
        fail_update_capacity: bool,
        /// 注入 `update_root_quota` 的通用失败（非容量）：用于验证调额落账
        /// 失败时内核被恢复成 Meta 的旧值。
        fail_update_meta: bool,
        fail_deactivate: bool,
        timeout_deactivate: bool,
        lose_deactivate_reply: bool,
        fail_reserve: Option<RootId>,
        /// `pin_home` of every `reserve_root` call, in order.
        pin_home_calls: Vec<bool>,
        /// Sessions whose pending reservation still counts as live; a reserve
        /// against one of them mirrors Meta's ROOT_BUSY.
        live_sessions: Vec<String>,
        tombstones: Vec<RootTombstoneState>,
        fail_clear: bool,
        fail_mark: bool,
        /// Meta 权威 limit：activate 时落入 RootLocation。
        active_limit: Option<u64>,
        /// 最近一次 activate/调额随请求上报的容量（statvfs 现取值）。
        reported_capacity: Option<u64>,
        /// 注入 `lookup_root` 失败（M3：reconcile 隔离回归）。
        fail_lookup: Option<RootId>,
        /// 注入“调额已提交、回复丢失”：事务生效后返回超时。
        lose_update_reply: bool,
        /// 同一 Home 上的额外活跃根：`active` 只有一个，组合用例需要
        /// “有额度的根 + 普通根”并存才能断言两者被区别对待。
        extra_active: Vec<RootLocation>,
    }

    #[derive(Default)]
    struct RecoveryMeta(Mutex<RecoveryMetaState>);

    impl RootMeta for RecoveryMeta {
        fn reserve_root(
            &self,
            id: &RootId,
            intent: &str,
            pin_home: bool,
        ) -> Result<RootReservation> {
            let mut state = self.0.lock().unwrap();
            state.pin_home_calls.push(pin_home);
            if state.fail_reserve.as_ref() == Some(id) {
                return Err(invalid_grant("reserve rejected by test"));
            }
            if let Some(existing) = state.pending.as_ref().filter(|pending| pending.id == *id)
                && state
                    .live_sessions
                    .iter()
                    .any(|session| session == &existing.requester_session_id)
            {
                return Err(Error::coded(
                    afs_error::META_OWNER_ROOT_BUSY,
                    "root is reserved by another live request",
                ));
            }
            let epoch = state
                .pending
                .as_ref()
                .filter(|pending| pending.id == *id)
                .map_or(1, |pending| pending.epoch + 1);
            let reservation = RootReservation {
                id: id.clone(),
                epoch,
                home_node_id: "node-a".into(),
                session_id: "old-session".into(),
                create_intent_id: intent.into(),
                prepare_token: "prepare-1".into(),
                requester_node_id: "node-a".into(),
                requester_session_id: "old-session".into(),
            };
            state.pending = Some(reservation.clone());
            Ok(reservation)
        }

        fn activate_root(
            &self,
            prepared: &PreparedRoot,
            capacity_available_bytes: u64,
        ) -> Result<RootGrant> {
            let mut state = self.0.lock().unwrap();
            let reservation = prepared.reservation();
            assert_eq!(state.pending.as_ref(), Some(reservation));
            if state.fail_activate_capacity && !prepared.adopted() {
                // 镜像真实 Meta：配额启用时新建的容量准入在事务提交前拒绝
                // （预留保持悬挂）；存量纳管豁免该检查。
                return Err(Error::coded(
                    afs_error::META_OWNER_QUOTA_CAPACITY,
                    "injected capacity rejection",
                ));
            }
            state.pending = None;
            // 镜像真实 Meta：activate 事务把 prepared 的配额限制持久化进
            // active location（owner_roots.rs activate_root txn）；容量上报
            // 值随请求到达，供断言 Home 现取 statvfs 的动态线。
            state.reported_capacity = Some(capacity_available_bytes);
            state.active_limit = prepared.quota_limit_bytes();
            state.active = Some(RootLocation {
                quota_limit_bytes: state.active_limit,
                id: reservation.id.clone(),
                epoch: reservation.epoch,
                home_node_id: reservation.home_node_id.clone(),
                home_session_id: reservation.session_id.clone(),
            });
            state.active_prepare_id = Some(prepared.local_prepare_id().into());
            if state.lose_activate_reply {
                return Err(unavailable_grant("injected lost Activate reply"));
            }
            let mut grant = recovery_grant(reservation.id.clone(), "old-session");
            grant.epoch = reservation.epoch;
            Ok(grant)
        }

        fn abort_root(&self, reservation: &RootReservation) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            if state.pending.as_ref() != Some(reservation) {
                return Err(invalid_grant("stale abort"));
            }
            state.pending = None;
            Ok(())
        }

        fn update_root_quota(
            &self,
            id: &RootId,
            epoch: u64,
            limit: u64,
            capacity_available_bytes: u64,
        ) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            let Some(active) = state.active.as_ref() else {
                return Err(invalid_grant("quota update without an active root"));
            };
            if active.id != *id || active.epoch != epoch {
                return Err(invalid_grant("quota update on a stale root"));
            }
            if state.fail_update_capacity {
                return Err(Error::coded(
                    afs_error::META_OWNER_QUOTA_CAPACITY,
                    "injected quota update capacity rejection",
                ));
            }
            if std::mem::take(&mut state.fail_update_meta) {
                return Err(invalid_grant("injected quota update persistence failure"));
            }
            state.reported_capacity = Some(capacity_available_bytes);
            state.active_limit = Some(limit);
            state.active.as_mut().unwrap().quota_limit_bytes = Some(limit);
            if std::mem::take(&mut state.lose_update_reply) {
                // 事务已提交，但回复在网络上丢失。
                return Err(Error::coded(
                    afs_error::CLIENT_DEADLINE_EXCEEDED,
                    "injected lost quota update reply",
                ));
            }
            Ok(())
        }

        fn deactivate_root(
            &self,
            root_id: &RootId,
            epoch: u64,
            home: &str,
            session: &str,
            retain_tombstone: bool,
        ) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            if std::mem::take(&mut state.fail_deactivate) {
                return Err(invalid_grant("injected deactivation failure"));
            }
            if std::mem::take(&mut state.timeout_deactivate) {
                return Err(Error::coded(
                    afs_error::CLIENT_DEADLINE_EXCEEDED,
                    "injected deactivation timeout",
                ));
            }
            if retain_tombstone
                && state
                    .active
                    .as_ref()
                    .is_some_and(|location| &location.id == root_id)
            {
                state.tombstones.push(RootTombstoneState {
                    tombstone: RootTombstone {
                        id: root_id.clone(),
                        epoch,
                    },
                    isolated: true,
                });
            }
            if state.active.as_ref().is_some_and(|location| {
                location.id == *root_id
                    && (location.epoch != epoch
                        || location.home_node_id != home
                        || location.home_session_id != session)
            }) {
                return Err(invalid_grant("deactivate identity mismatch"));
            }
            if state
                .active
                .as_ref()
                .is_some_and(|location| &location.id == root_id)
            {
                state.active = None;
            }
            if std::mem::take(&mut state.lose_deactivate_reply) {
                return Err(unavailable_grant("injected lost Deactivate reply"));
            }
            Ok(())
        }

        fn lookup_root(&self, id: &RootId) -> Result<Option<RootLocation>> {
            let state = self.0.lock().unwrap();
            if state.fail_lookup.as_ref() == Some(id) {
                return Err(unavailable_grant("injected lookup failure"));
            }
            Ok(state
                .active
                .clone()
                .filter(|root| &root.id == id)
                .or_else(|| {
                    state
                        .extra_active
                        .iter()
                        .find(|root| &root.id == id)
                        .cloned()
                }))
        }

        fn lookup_root_state(&self, id: &RootId) -> Result<RootLookupState> {
            let state = self.0.lock().unwrap();
            Ok(RootLookupState {
                location: state.active.clone().filter(|root| &root.id == id),
                reservation: state.pending.clone().filter(|root| &root.id == id),
            })
        }

        fn list_owner_roots(&self, home: &str) -> Result<OwnerRootInventory> {
            let state = self.0.lock().unwrap();
            Ok(OwnerRootInventory {
                pending: state
                    .pending
                    .clone()
                    .filter(|root| root.home_node_id == home)
                    .into_iter()
                    .collect(),
                active: state
                    .active
                    .clone()
                    .filter(|root| root.home_node_id == home)
                    .into_iter()
                    .chain(
                        state
                            .extra_active
                            .iter()
                            .filter(|root| root.home_node_id == home)
                            .cloned(),
                    )
                    .collect(),
                tombstones: state.tombstones.clone(),
                // These mocks model Meta without a durable prepare identity, so
                // startup keeps refusing a missing catalog record.
                prepare_ids: Default::default(),
            })
        }

        fn mark_root_tombstones_isolated(
            &self,
            home: &str,
            _: &str,
            tombstones: &[RootTombstone],
        ) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            assert_eq!(home, "node-a");
            if std::mem::take(&mut state.fail_mark) {
                return Err(unavailable_grant("injected tombstone mark failure"));
            }
            for entry in &mut state.tombstones {
                if tombstones.contains(&entry.tombstone) {
                    entry.isolated = true;
                }
            }
            Ok(())
        }

        /// Mirrors Meta: a tombstone that is not isolated yet is refused.
        fn clear_root_tombstones(
            &self,
            home: &str,
            _: &str,
            tombstones: &[RootTombstone],
        ) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            assert_eq!(home, "node-a");
            if std::mem::take(&mut state.fail_clear) {
                return Err(unavailable_grant("injected tombstone clear failure"));
            }
            if state
                .tombstones
                .iter()
                .any(|entry| !entry.isolated && tombstones.contains(&entry.tombstone))
            {
                return Err(Error::coded(
                    afs_error::META_OWNER_ROOT_BUSY,
                    "tombstone is not isolated yet",
                ));
            }
            state
                .tombstones
                .retain(|entry| !tombstones.contains(&entry.tombstone));
            Ok(())
        }

        fn acquire_root(&self, _: &RootId, _: RootRight) -> Result<RootGrant> {
            unreachable!()
        }

        fn validate_root_access(&self, _: &PresentedRootAccess, _: &str) -> Result<RootGrant> {
            unreachable!()
        }

        fn recover_root(&self, record: &LocalRootRecord, session: &str) -> Result<RootGrant> {
            let mut state = self.0.lock().unwrap();
            if state.active_prepare_id.as_deref() != Some(record.local_prepare_id.as_str()) {
                return Err(invalid_grant("local prepare identity mismatch"));
            }
            let matches = |root: &RootLocation| root.id == record.id && root.epoch == record.epoch;
            let active = if state.active.as_ref().is_some_and(matches) {
                state.active.as_mut().expect("checked above")
            } else {
                state
                    .extra_active
                    .iter_mut()
                    .find(|root| matches(root))
                    .ok_or_else(|| invalid_grant("local prepare identity mismatch"))?
            };
            active.home_session_id = session.into();
            let mut grant = recovery_grant(record.id.clone(), session);
            grant.epoch = record.epoch;
            Ok(grant)
        }
    }

    impl RecoveryMeta {
        /// Models Meta's force deactivation while the Home is unreachable.
        fn force_delete(&self, id: &RootId) {
            let mut state = self.0.lock().unwrap();
            let active = state.active.take().filter(|root| &root.id == id);
            let epoch = active.expect("force delete needs an active root").epoch;
            state.tombstones.push(RootTombstoneState {
                tombstone: RootTombstone {
                    id: id.clone(),
                    epoch,
                },
                isolated: false,
            });
        }

        fn tombstones(&self) -> Vec<RootTombstone> {
            self.tombstones_with_state()
                .into_iter()
                .map(|entry| entry.tombstone)
                .collect()
        }

        fn tombstones_with_state(&self) -> Vec<RootTombstoneState> {
            self.0.lock().unwrap().tombstones.clone()
        }
    }

    /// #142: force delete while the Home is down, then a Home restart with
    /// startup adoption must neither revive the workspace nor leave its data live.
    #[test]
    fn force_deleted_workspace_is_not_adopted_after_home_restart() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join("alice")).unwrap();
        std::fs::write(temp.path().join("alice/marker.txt"), b"old").unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 1);
        let id = root_id_from_name(OsStr::new("alice")).unwrap();
        drop(manager);

        meta.force_delete(&id);
        // The fake binds reservations to "old-session"; Meta would use the new one.
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        manager.adopt_pre_existing_roots();

        assert!(
            meta.lookup_root(&id).unwrap().is_none(),
            "force-deleted workspace was adopted again"
        );
        assert!(!temp.path().join("alice").exists());
        let trash = temp
            .path()
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        assert_eq!(std::fs::read(trash.join("marker.txt")).unwrap(), b"old");
        assert_eq!(meta.tombstones().len(), 1, "data is not reclaimed yet");
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(!trash.exists());
        assert!(meta.tombstones().is_empty());
        // The name is free again: a new workspace starts empty.
        std::fs::create_dir(temp.path().join("alice")).unwrap();
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 1);
        assert!(!temp.path().join("alice/marker.txt").exists());
    }

    /// A Home-initiated recursive delete keeps a tombstone while the data sits in
    /// trash and clears it once `collect_trash` has removed the data.
    #[test]
    fn recursive_delete_tombstone_lives_until_trash_is_collected() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let (id, _) = prepared_job(&manager, temp.path());
        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        assert_eq!(
            meta.tombstones(),
            vec![RootTombstone {
                id: id.clone(),
                epoch: 1
            }]
        );
        meta.0.lock().unwrap().fail_clear = true;
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert_eq!(meta.tombstones().len(), 1, "a failed clear stays queued");
        assert_eq!(manager.collect_trash().unwrap(), 0);
        assert!(meta.tombstones().is_empty(), "the queued clear is retried");
    }

    /// An empty-directory rmdir removes the data before Meta forgets the root,
    /// so it leaves no tombstone behind.
    #[test]
    fn empty_rmdir_leaves_no_tombstone() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        std::fs::remove_file(path.join("payload")).unwrap();
        manager.delete_root(&id, Some(1)).unwrap();
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert!(meta.tombstones().is_empty());
    }

    fn adopted_then_force_deleted(
        name: &str,
    ) -> (tempfile::TempDir, Arc<LocalFs>, Arc<RecoveryMeta>, RootId) {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join(name)).unwrap();
        std::fs::write(temp.path().join(name).join("data"), b"old").unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 1);
        let id = root_id_from_name(OsStr::new(name)).unwrap();
        drop(manager);
        meta.force_delete(&id);
        (temp, disk, meta, id)
    }

    /// Review #1: until Meta records the isolation, neither trash collection
    /// nor a restart may lose it — the trash entry stays, the tombstone stays
    /// uncleared, and the next startup marks it instead of adopting the name.
    #[test]
    fn unmarked_isolation_survives_trash_collection_and_restart() {
        let (temp, disk, meta, id) = adopted_then_force_deleted("alice");
        let trash = temp
            .path()
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        meta.0.lock().unwrap().fail_mark = true;
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert!(!temp.path().join("alice").exists());
        assert!(trash.join("data").exists());
        assert_eq!(
            manager.collect_trash().unwrap(),
            0,
            "unmarked trash is kept"
        );
        assert!(trash.exists());
        assert!(!meta.tombstones_with_state()[0].isolated);
        // A same-name directory must neither be adopted nor created meanwhile.
        std::fs::create_dir(temp.path().join("alice")).unwrap();
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 0);
        std::fs::remove_dir(temp.path().join("alice")).unwrap();
        drop(manager);

        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert!(meta.tombstones_with_state()[0].isolated);
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 0);
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(meta.tombstones().is_empty());
    }

    /// Review #2: an isolated generation never touches the live path again,
    /// even after its trash is gone and its tombstone is still uncleared.
    #[test]
    fn isolated_tombstone_never_moves_a_new_same_name_directory() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        meta.0.lock().unwrap().fail_clear = true;
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert_eq!(meta.tombstones().len(), 1);
        drop(manager);
        // New business data appears under the same name before the restart.
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("new"), b"keep").unwrap();

        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert_eq!(std::fs::read(path.join("new")).unwrap(), b"keep");
        assert!(meta.tombstones().is_empty());
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 1);
    }

    /// Second review: live old data beside a same-epoch trash entry is ambiguous.
    /// A maintenance round followed by a restart must neither clear the
    /// tombstone nor adopt the live directory.
    #[test]
    fn live_data_beside_same_epoch_trash_is_held_across_maintenance_and_restart() {
        let (temp, disk, meta, id) = adopted_then_force_deleted("dave");
        let trash = temp
            .path()
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        std::fs::create_dir_all(&trash).unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.retry_pending_tombstones().unwrap();
        manager.collect_trash().unwrap();
        assert_eq!(
            meta.tombstones().len(),
            1,
            "tombstone cleared by maintenance"
        );
        assert!(!meta.tombstones_with_state()[0].isolated);
        assert!(trash.exists(), "the ambiguous trash entry is kept");
        drop(manager);

        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(
            manager.adopt_pre_existing_roots().adopted,
            0,
            "revived after restart"
        );
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert_eq!(
            std::fs::read(temp.path().join("dave/data")).unwrap(),
            b"old"
        );

        // An operator resolves it by removing the live copy; maintenance finishes.
        std::fs::remove_dir_all(temp.path().join("dave")).unwrap();
        manager.retry_pending_tombstones().unwrap();
        assert!(meta.tombstones_with_state()[0].isolated);
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(meta.tombstones().is_empty());
    }

    /// A legacy-layout record names a generation directory rather than the
    /// native name; reclaim must move that recorded directory, not leave it at
    /// the storage root for adoption under its generated name.
    #[test]
    fn force_deleted_legacy_workspace_is_isolated_from_its_recorded_directory() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let (id, path, _) = write_legacy_record(&disk, "legacy");
        disk.mkdir(&path, 0o700).unwrap();
        std::fs::write(temp.path().join(path.as_path()).join("payload"), b"old").unwrap();
        meta.0.lock().unwrap().tombstones.push(RootTombstoneState {
            tombstone: RootTombstone {
                id: id.clone(),
                epoch: 1,
            },
            isolated: false,
        });

        let manager =
            RootManager::open("node-a".into(), "session-b".into(), meta.clone(), disk).unwrap();
        assert!(!temp.path().join(path.as_path()).exists());
        let trash = manager
            .trash_path()
            .join(trash_name(&id, 1).unwrap().as_path());
        assert_eq!(std::fs::read(trash.join("payload")).unwrap(), b"old");
        assert!(meta.tombstones_with_state()[0].isolated);
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 0);
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(meta.tombstones().is_empty());
    }

    /// Without the generation's own catalog record, a live directory may be new
    /// business data: it is kept and its name refused until an operator acts.
    #[test]
    fn live_directory_without_catalog_evidence_is_kept() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("carol")).unwrap();
        meta.0.lock().unwrap().tombstones.push(RootTombstoneState {
            tombstone: RootTombstone {
                id: id.clone(),
                epoch: 3,
            },
            isolated: false,
        });
        std::fs::create_dir(temp.path().join("carol")).unwrap();
        std::fs::write(temp.path().join("carol/data"), b"unknown").unwrap();

        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert!(temp.path().join("carol/data").exists());
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 0);
        assert!(!meta.tombstones_with_state()[0].isolated);

        std::fs::remove_dir_all(temp.path().join("carol")).unwrap();
        manager.retry_pending_tombstones().unwrap();
        assert!(meta.tombstones().is_empty());
    }

    /// A kept catalog record of a deleted generation must not let a same-name
    /// create reuse its directory in place.
    #[test]
    fn pending_tombstone_refuses_same_name_creation() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        drop(manager);
        meta.force_delete(&id);
        meta.0.lock().unwrap().fail_mark = true;
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert!(!path.exists(), "the deleted data moved into trash");
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let owner = std::fs::metadata(temp.path()).unwrap();
        let error = manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o700,
                },
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::META_OWNER_ROOT_BUSY);
    }

    /// A tombstone for an older generation never touches the newer generation
    /// that now owns the same path.
    #[test]
    fn tombstone_of_an_older_generation_leaves_the_newer_one_alone() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let (id, _) = prepared_job(&manager, temp.path());
        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        // A stale reservation makes the fake mint epoch 2 for the recreate.
        meta.0.lock().unwrap().pending = Some(RootReservation {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            session_id: "gone".into(),
            create_intent_id: "gone".into(),
            prepare_token: "gone".into(),
            requester_node_id: "node-a".into(),
            requester_session_id: "gone".into(),
        });
        let (_, path) = prepared_job(&manager, temp.path());
        drop(manager);

        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert_eq!(
            manager
                .enter_root(&id, RootRight::Read)
                .unwrap()
                .grant()
                .epoch,
            2
        );
        assert_eq!(meta.tombstones().len(), 1, "generation 1 is still in trash");
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(meta.tombstones().is_empty());
        assert_eq!(std::fs::read(path.join("payload")).unwrap(), b"a");
    }

    /// 纳管成功：目录原地保留，catalog 与 Meta 都指向本节点，第二次扫描为幂等。
    #[test]
    fn adoption_takes_over_first_level_directories_without_moving_data() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let dir = temp.path().join("alpha");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("payload"), b"hello").unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1);
        assert_eq!(summary.failed, 0);
        assert_eq!(summary.skipped, summary.scanned - 1);

        let id = root_id_from_name(OsStr::new("alpha")).unwrap();
        let root = manager.enter_root(&id, RootRight::Read).unwrap();
        assert_eq!(root.grant().epoch, 1);
        assert_eq!(
            std::fs::read(temp.path().join("alpha/payload")).unwrap(),
            b"hello"
        );
        assert!(meta.0.lock().unwrap().active.is_some());
        assert_eq!(
            meta.0.lock().unwrap().pin_home_calls,
            vec![true],
            "adoption must pin the reserved home to the scanning node"
        );

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 0, "second scan must be idempotent");
        assert_eq!(summary.failed, 0);
    }

    #[test]
    fn adoption_skips_hidden_system_non_ascii_and_non_directory_entries() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join(".hidden")).unwrap();
        std::fs::create_dir(temp.path().join("lost+found")).unwrap();
        std::fs::create_dir(temp.path().join("中文")).unwrap();
        std::fs::write(temp.path().join("afile"), b"x").unwrap();
        let too_long = "a".repeat(255);
        std::fs::create_dir(temp.path().join(&too_long)).unwrap();
        // 文件名是字节串，可以合法地不是 UTF-8；扫描本轮不纳管。
        let non_utf8 = {
            use std::os::unix::ffi::OsStringExt;
            OsString::from_vec(b"bad\xff".to_vec())
        };
        std::fs::create_dir(temp.path().join(&non_utf8)).unwrap();
        std::fs::create_dir(temp.path().join("plain")).unwrap();
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta, disk.clone()).unwrap();
        let total = std::fs::read_dir(temp.path()).unwrap().count();

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.scanned, total, "every first-level entry is counted");
        assert_eq!(summary.adopted, 1, "only `plain` is eligible");
        assert_eq!(summary.failed, 0);
        assert_eq!(
            summary.skipped,
            total - 1,
            "hidden, system, non-ASCII, non-UTF-8, file and overlong entries are all skipped"
        );

        for name in [".hidden", "lost+found", "中文"] {
            let id = root_id_from_name(OsStr::new(name)).unwrap();
            assert!(
                manager.catalog.lookup_root(&id).unwrap().is_none(),
                "{name} must not be adopted"
            );
        }
        assert_eq!(manager.catalog.scan_roots().unwrap().len(), 1);
        assert!(
            temp.path().join("plain").is_dir(),
            "adoption must not move the directory"
        );
    }

    /// 存储根里只有一个无法纳管的目录时，连续两次启动都必须成功。
    ///
    /// 这是「扫描不阻塞启动」的最小回归用例：坏目录每次都被跳过并保留，
    /// 既不产生 Meta 记录也不影响下一次启动。
    #[test]
    fn adoption_survives_restarts_with_only_a_non_utf8_directory() {
        use std::os::unix::ffi::OsStringExt;

        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let bad = OsString::from_vec(b"bad\xffname".to_vec());
        std::fs::create_dir(temp.path().join(&bad)).unwrap();

        for attempt in 0..2 {
            let manager = RootManager::open(
                "node-a".into(),
                format!("session-{attempt}"),
                meta.clone(),
                disk.clone(),
            )
            .expect("a skipped entry must not block startup");
            let total = std::fs::read_dir(temp.path()).unwrap().count();

            let summary = manager.adopt_pre_existing_roots();
            assert_eq!(summary.scanned, total, "attempt {attempt}");
            assert_eq!(summary.adopted, 0, "attempt {attempt}");
            assert_eq!(summary.failed, 0, "attempt {attempt}");
            assert_eq!(
                summary.skipped, total,
                "the bad entry plus OwnerFs bookkeeping are all skipped"
            );
            assert!(
                temp.path().join(&bad).is_dir(),
                "attempt {attempt} must not touch the bad directory"
            );
            assert!(manager.catalog.scan_roots().unwrap().is_empty());
        }
        assert!(meta.0.lock().unwrap().active.is_none());
        assert_eq!(
            std::fs::read_dir(temp.path())
                .unwrap()
                .flatten()
                .filter(|entry| entry.file_name() == bad)
                .count(),
            1
        );
    }

    /// Meta 已经知道这个 root 时不得重复纳管，尤其不能把别人的 Home 抢过来。
    #[test]
    fn adoption_skips_a_root_meta_already_knows_about() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("beta")).unwrap();
        std::fs::create_dir(temp.path().join("beta")).unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        // Meta 在启动后才发现这个 root（例如对端刚刚登记）；扫描仍必须让路。
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 9,
            home_node_id: "node-a".into(),
            home_session_id: "session-old".into(),
        });

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 0);
        assert_eq!(summary.failed, 0);
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
    }

    /// 纳管是「认目录」而不是「造目录」：inode、mode、mtime 一个都不能变。
    #[test]
    fn adoption_preserves_inode_mode_and_mtime() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let dir = temp.path().join("keep");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("payload"), b"hello").unwrap();
        let before = std::fs::metadata(&dir).unwrap();

        let manager = RootManager::open("node-a".into(), "old-session".into(), meta, disk).unwrap();
        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1);
        assert_eq!(summary.failed, 0);

        let after = std::fs::metadata(&dir).unwrap();
        assert_eq!(
            before.ino(),
            after.ino(),
            "adoption must not move the directory"
        );
        assert_eq!(before.dev(), after.dev());
        assert_eq!(before.mode(), after.mode(), "adoption must not chmod");
        assert_eq!(
            before.mtime(),
            after.mtime(),
            "adoption must not touch mtime"
        );
        assert_eq!(before.mtime_nsec(), after.mtime_nsec());
        assert_eq!(std::fs::read(dir.join("payload")).unwrap(), b"hello");
    }

    /// 同一个名字在两端都有目录时，Meta 只会授一个 Home；另一端必须让路。
    #[test]
    fn adoption_does_not_steal_a_workspace_homed_on_another_node() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("shared")).unwrap();
        std::fs::create_dir(temp.path().join("shared")).unwrap();
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 4,
            home_node_id: "node-b".into(),
            home_session_id: "session-b".into(),
        });

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 0);
        assert_eq!(summary.failed, 0);
        assert_eq!(summary.skipped, summary.scanned);
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        assert!(temp.path().join("shared").is_dir());
    }

    /// Meta 只剩一个失效会话的 pending 时，扫描不得跳过，必须以新 epoch 接管
    /// （§6.2 判定表的 pending 行，例 2 的 `test005`）。
    #[test]
    fn adoption_takes_over_a_stale_meta_pending_reservation_with_a_new_epoch() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("beta")).unwrap();
        std::fs::create_dir(temp.path().join("beta")).unwrap();
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        // 上一会话崩溃后只留下 pending；接管必须越过它。
        meta.0.lock().unwrap().pending = Some(RootReservation {
            id: id.clone(),
            epoch: 3,
            home_node_id: "node-a".into(),
            session_id: "gone-session".into(),
            create_intent_id: "node-a:gone-session:crashed".into(),
            prepare_token: "prepare-0".into(),
            requester_node_id: "node-a".into(),
            requester_session_id: "gone-session".into(),
        });

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1);
        assert_eq!(summary.failed, 0);

        let root = manager.enter_root(&id, RootRight::Read).unwrap();
        assert_eq!(
            root.grant().epoch,
            4,
            "takeover must mint a fresh epoch past the stale reservation"
        );
        assert_eq!(
            meta.0.lock().unwrap().pin_home_calls,
            vec![true],
            "takeover is still adoption: the home must be pinned to this node"
        );
    }

    /// Meta 的 pending 会话仍存活时返回 ROOT_BUSY，扫描计入 `failed` 而不是抢占
    /// （§6.2 判定表的 pending 行，例 2 的 `test006`）。
    #[test]
    fn adoption_counts_a_live_meta_pending_reservation_as_failed() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("beta")).unwrap();
        std::fs::create_dir(temp.path().join("beta")).unwrap();
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        {
            let mut state = meta.0.lock().unwrap();
            state.pending = Some(RootReservation {
                id: id.clone(),
                epoch: 2,
                home_node_id: "node-a".into(),
                session_id: "peer-session".into(),
                create_intent_id: "node-a:peer-session:busy".into(),
                prepare_token: "prepare-0".into(),
                requester_node_id: "node-a".into(),
                requester_session_id: "peer-session".into(),
            });
            state.live_sessions.push("peer-session".into());
        }

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 0);
        assert_eq!(
            summary.failed, 1,
            "a live pending reservation must surface as ROOT_BUSY, not a skip"
        );
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
        assert!(
            temp.path().join("beta").is_dir(),
            "a failed takeover must not remove data"
        );
        assert!(
            meta.0.lock().unwrap().pending.is_some(),
            "the node must not abort the peer's live reservation"
        );
    }

    /// 单个目录纳管失败只记账，不中断同批次的其它目录。
    #[test]
    fn adoption_isolates_a_failed_directory_and_keeps_scanning() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join("alpha")).unwrap();
        std::fs::create_dir(temp.path().join("beta")).unwrap();
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let beta = root_id_from_name(OsStr::new("beta")).unwrap();
        meta.0.lock().unwrap().fail_reserve = Some(beta.clone());

        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1, "alpha must still be adopted");
        assert_eq!(summary.failed, 1, "beta is counted, not fatal");
        assert_eq!(
            summary.scanned,
            summary.adopted + summary.failed + summary.skipped
        );
        let alpha = root_id_from_name(OsStr::new("alpha")).unwrap();
        assert!(manager.catalog.lookup_root(&alpha).unwrap().is_some());
        assert!(manager.catalog.lookup_root(&beta).unwrap().is_none());
        assert!(
            temp.path().join("beta").is_dir(),
            "a failed adoption must not remove data"
        );
    }

    /// 挂载点无法 `rename` 进 trash，必须在纳管时拒掉。用不同的 `root_dev`
    /// 直接触发该分支，避免单测依赖真实挂载。
    #[test]
    fn adoption_skips_an_entry_on_another_device() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join("mount")).unwrap();
        let manager = RootManager::open("node-a".into(), "old-session".into(), meta, disk).unwrap();
        let foreign_dev = std::fs::metadata(temp.path()).unwrap().dev() + 1;

        assert!(
            !manager
                .adopt_entry(OsStr::new("mount"), foreign_dev)
                .unwrap(),
            "an entry on another device must be skipped"
        );
        let id = root_id_from_name(OsStr::new("mount")).unwrap();
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
    }

    fn recovery_grant(id: RootId, session: &str) -> RootGrant {
        RootGrant {
            id,
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: session.into(),
            holder_node_id: "node-a".into(),
            session_id: session.into(),
            access_generation: 1,
            rights: vec![RootRight::Lookup, RootRight::Read, RootRight::Write],
            fencing_token: "fence-1".into(),
        }
    }

    /// Scripted Meta stub for startup recovery: serves many active roots, can
    /// inject a failure or panic per root, and records the recover call count
    /// and peak concurrency (used to verify batch boundaries, fail-fast and
    /// worker panics). `prepare_ids` is matched per root; a root without an
    /// entry is not checked so tests can focus on concurrency alone.
    #[derive(Default)]
    struct StartupRecoverMeta {
        active: Mutex<HashMap<RootId, RootLocation>>,
        prepare_ids: Mutex<HashMap<RootId, String>>,
        fail_recover: Mutex<HashMap<RootId, afs_error::Error>>,
        panic_recover: Mutex<HashSet<RootId>>,
        recover_calls: std::sync::atomic::AtomicUsize,
        peak: std::sync::atomic::AtomicUsize,
        inflight: std::sync::atomic::AtomicUsize,
        delay: Mutex<Option<std::time::Duration>>,
    }

    impl RootMeta for StartupRecoverMeta {
        fn reserve_root(&self, _: &RootId, _: &str, _: bool) -> Result<RootReservation> {
            unreachable!("not used by startup recover tests")
        }

        fn activate_root(&self, _: &PreparedRoot, _: u64) -> Result<RootGrant> {
            unreachable!("not used by startup recover tests")
        }

        fn abort_root(&self, _: &RootReservation) -> Result<()> {
            unreachable!("not used by startup recover tests")
        }

        fn deactivate_root(&self, _: &RootId, _: u64, _: &str, _: &str, _: bool) -> Result<()> {
            unreachable!("not used by startup recover tests")
        }

        fn lookup_root(&self, id: &RootId) -> Result<Option<RootLocation>> {
            Ok(self.active.lock().unwrap().get(id).cloned())
        }

        fn list_owner_roots(&self, home: &str) -> Result<OwnerRootInventory> {
            let active = self
                .active
                .lock()
                .unwrap()
                .values()
                .filter(|root| root.home_node_id == home)
                .cloned()
                .collect();
            Ok(OwnerRootInventory {
                active,
                pending: Vec::new(),
                tombstones: Vec::new(),
                prepare_ids: self.prepare_ids.lock().unwrap().clone(),
            })
        }

        fn acquire_root(&self, _: &RootId, _: RootRight) -> Result<RootGrant> {
            unreachable!("not used by startup recover tests")
        }

        fn validate_root_access(&self, _: &PresentedRootAccess, _: &str) -> Result<RootGrant> {
            unreachable!("not used by startup recover tests")
        }

        fn recover_root(&self, record: &LocalRootRecord, session: &str) -> Result<RootGrant> {
            use std::sync::atomic::Ordering;
            let current = self.inflight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(current, Ordering::SeqCst);
            if let Some(delay) = *self.delay.lock().unwrap() {
                std::thread::sleep(delay);
            }
            self.recover_calls.fetch_add(1, Ordering::SeqCst);
            if self.panic_recover.lock().unwrap().contains(&record.id) {
                self.inflight.fetch_sub(1, Ordering::SeqCst);
                panic!("injected recover panic for {}", record.id.0);
            }
            if let Some(error) = self.fail_recover.lock().unwrap().get(&record.id).cloned() {
                self.inflight.fetch_sub(1, Ordering::SeqCst);
                return Err(error);
            }
            let prepare_ok = self
                .prepare_ids
                .lock()
                .unwrap()
                .get(&record.id)
                .map(|id| id == &record.local_prepare_id)
                .unwrap_or(true);
            if !prepare_ok {
                self.inflight.fetch_sub(1, Ordering::SeqCst);
                return Err(invalid_grant("prepare identity mismatch"));
            }
            if let Some(location) = self.active.lock().unwrap().get_mut(&record.id) {
                location.home_session_id = session.to_string();
            }
            self.inflight.fetch_sub(1, Ordering::SeqCst);
            let mut grant = recovery_grant(record.id.clone(), session);
            grant.epoch = record.epoch;
            Ok(grant)
        }
    }

    /// Build a local candidate record for a native live root. The id derives
    /// from the name via `root_id_from_name`, and data_dir follows the same
    /// formula the catalog validates.
    fn live_record(name: &str, epoch: u64) -> LocalRootRecord {
        let name_os = OsStr::new(name);
        let id = root_id_from_name(name_os).unwrap();
        let data_dir = root_data_dir(name_os, epoch).unwrap();
        LocalRootRecord {
            id,
            name: name_os.to_os_string(),
            epoch,
            data_dir,
            local_prepare_id: format!("prepare-{epoch}:old-session"),
            adopted: false,
        }
    }

    /// Build a RootManager from an empty Meta snapshot. `reconcile_on_startup`
    /// returns normally with no active records, and the test then calls
    /// `recover_live_roots` directly to verify concurrency, failures and panics.
    fn open_manager_with(disk: &Arc<LocalFs>, meta: Arc<dyn RootMeta>) -> RootManager {
        let catalog = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        RootManager::open_with_catalog(
            "node-a".into(),
            "session-a".into(),
            meta,
            disk.clone(),
            catalog,
        )
        .unwrap()
    }

    /// Register the active location and prepare identity for a set of roots
    /// (epoch fixed at 1).
    fn seed_active_roots(meta: &StartupRecoverMeta, ids: &[RootId]) {
        let mut active = meta.active.lock().unwrap();
        let mut prepare = meta.prepare_ids.lock().unwrap();
        for id in ids {
            active.insert(
                id.clone(),
                RootLocation {
                    id: id.clone(),
                    epoch: 1,
                    home_node_id: "node-a".into(),
                    home_session_id: "old-session".into(),
                    quota_limit_bytes: None,
                },
            );
            prepare.insert(id.clone(), "prepare-1:old-session".into());
        }
    }

    /// Batch boundary: 9 roots span two batches of `8 + 1`, all recover and are
    /// cached, and peak concurrency never exceeds 8.
    #[test]
    fn recover_live_roots_spans_batches_and_caches_all() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(StartupRecoverMeta::default());
        // Open an observable concurrency window so the peak records overlap.
        *meta.delay.lock().unwrap() = Some(std::time::Duration::from_millis(5));
        let ids: Vec<RootId> = (0..9)
            .map(|i| seed_startup_root(&disk, &format!("ws{i}"), 1))
            .collect();
        seed_active_roots(&meta, &ids);
        let manager =
            RootManager::open("node-a".into(), "session-a".into(), meta.clone(), disk).unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 9);
        assert_eq!(
            meta.recover_calls.load(std::sync::atomic::Ordering::SeqCst),
            9
        );
        assert_eq!(meta.peak.load(std::sync::atomic::Ordering::SeqCst), 8);
    }

    /// Deterministic error: with several roots failing differently, the returned
    /// error is the first failure in RootId order, and repeated runs agree
    /// (no drift with concurrent scheduling).
    #[test]
    fn recover_live_roots_fails_on_first_error_in_sorted_order() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(StartupRecoverMeta::default());
        let manager = open_manager_with(&disk, meta.clone());
        let batch = vec![
            live_record("e", 1),
            live_record("d", 1),
            live_record("c", 1),
            live_record("b", 1),
            live_record("a", 1),
        ];
        // Fail b and d; sorted as a < b < c < d < e, the first failure is b.
        meta.fail_recover.lock().unwrap().insert(
            batch[3].id.clone(),
            afs_error::Error::coded(afs_error::NODE_OWNER_INVALID_GRANT, "injected b failure"),
        );
        meta.fail_recover.lock().unwrap().insert(
            batch[1].id.clone(),
            afs_error::Error::coded(afs_error::NODE_OWNER_INVALID_GRANT, "injected d failure"),
        );
        for _ in 0..5 {
            let err = manager.recover_live_roots(batch.clone()).unwrap_err();
            assert!(err.to_string().contains("injected b failure"), "got: {err}");
        }
    }

    /// No partial publish: when any recover fails, `RootManager::open` fails as
    /// a whole and publishes no workspace (`reconcile_on_startup` returns on the
    /// `Err` from `recover_live_roots`, so `cache_local_root` never runs).
    #[test]
    fn startup_recover_failure_publishes_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(StartupRecoverMeta::default());
        let ids: Vec<RootId> = (0..3)
            .map(|i| seed_startup_root(&disk, &format!("ws{i}"), 1))
            .collect();
        seed_active_roots(&meta, &ids);
        meta.fail_recover.lock().unwrap().insert(
            ids[1].clone(),
            afs_error::Error::coded(
                afs_error::NODE_OWNER_INVALID_GRANT,
                "injected recover failure",
            ),
        );
        let result = RootManager::open("node-a".into(), "session-a".into(), meta.clone(), disk);
        let err = result.err().expect("a failed recover must fail closed");
        assert!(err.to_string().contains("injected recover failure"));
    }

    /// Worker panic: when a root's recover panics, the whole call returns
    /// `CLIENT_WORKER_FAILED` instead of letting the panic unwind the process.
    #[test]
    fn recover_live_roots_reports_worker_panic() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(StartupRecoverMeta::default());
        let manager = open_manager_with(&disk, meta.clone());
        let batch = vec![live_record("a", 1), live_record("b", 1)];
        meta.panic_recover
            .lock()
            .unwrap()
            .insert(batch[0].id.clone());
        let err = manager.recover_live_roots(batch).unwrap_err();
        assert_eq!(err.code(), afs_error::CLIENT_WORKER_FAILED);
    }

    /// Fail-fast across batches: after the first batch (8 roots) fails, later
    /// batches issue no recover RPC (the 9th root is never called; the 8 roots
    /// in the failing batch all run because the scope joins every thread).
    #[test]
    fn recover_live_roots_stops_after_first_failed_batch() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(StartupRecoverMeta::default());
        let manager = open_manager_with(&disk, meta.clone());
        let batch: Vec<_> = (0..9).map(|i| live_record(&format!("ws{i}"), 1)).collect();
        let ids: Vec<RootId> = batch.iter().map(|record| record.id.clone()).collect();
        seed_active_roots(&meta, &ids);
        meta.fail_recover.lock().unwrap().insert(
            batch[0].id.clone(),
            afs_error::Error::coded(
                afs_error::NODE_OWNER_INVALID_GRANT,
                "injected first failure",
            ),
        );
        let err = manager.recover_live_roots(batch).unwrap_err();
        assert!(err.to_string().contains("injected first failure"));
        // All 8 in the first batch run (all-or-nothing within a batch); the 9th
        // in the second batch does not (fail-fast).
        assert_eq!(
            meta.recover_calls.load(std::sync::atomic::Ordering::SeqCst),
            8
        );
    }

    fn write_workspace_seed(source: &std::path::Path, asset: &str) {
        use std::fs;
        fs::create_dir_all(source.join("config")).unwrap();
        fs::write(source.join("config/agentos-user-template.yaml"), "user").unwrap();
        fs::write(source.join("config/agentos-user-template.env"), "user env").unwrap();
        fs::create_dir_all(source.join("agent/workspace")).unwrap();
        fs::write(source.join("agent/workspace/seed"), asset).unwrap();
    }

    fn workspace_init_manager(
        temp: &tempfile::TempDir,
        source: &std::path::Path,
        meta: Arc<RecoveryMeta>,
    ) -> (RootManager, RootCreateParams) {
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let mut manager = RootManager::new("node-a".into(), "old-session".into(), meta, disk);
        manager.jiuwenswarm_source = Some(source.to_owned());
        let owner = std::fs::metadata(temp.path()).unwrap();
        let params = RootCreateParams {
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
            quota_limit_bytes: None,
        };
        (manager, params)
    }

    #[test]
    fn workspace_init_is_atomic_before_activation_and_never_replays() {
        use std::fs;
        use std::os::unix::fs::{PermissionsExt, symlink};

        let temp = tempfile::tempdir().unwrap();
        let template = tempfile::tempdir().unwrap();
        let source = template.path().join(".jiuwenswarm");
        let meta = Arc::new(RecoveryMeta::default());
        let (manager, mut params) = workspace_init_manager(&temp, &source, meta.clone());
        params.mode = 0o750;
        let create = || {
            let reservation = manager.reserve_workspace(OsStr::new("job"))?;
            manager.prepare_owner_root("node-a", &reservation, &params)
        };
        let job = temp.path().join("job");
        let check_failed = || {
            let error = create().unwrap_err();
            assert_eq!(error.code(), afs_error::IO_OTHER);
            assert!(error.message().contains("workspace init"), "{error}");
            assert!(!job.exists());
            assert!(meta.0.lock().unwrap().pending.is_none());
            assert!(meta.0.lock().unwrap().active.is_none());
            assert!(manager.catalog.scan_roots().unwrap().is_empty());
            assert_eq!(
                fs::read_dir(temp.path().join(".ownerfs-init"))
                    .unwrap()
                    .count(),
                0
            );
        };
        check_failed();
        let config = source.join("config");
        let assets = source.join("agent/workspace");
        fs::create_dir_all(&config).unwrap();
        fs::create_dir_all(&assets).unwrap();
        fs::write(config.join("config.yaml"), "service").unwrap();
        fs::write(config.join(".env"), "service env").unwrap();
        check_failed();
        let env = config.join("agentos-user-template.env");
        fs::write(&env, b"user env").unwrap();
        check_failed();
        fs::remove_file(&env).unwrap();
        fs::write(config.join("agentos-user-template.yaml"), b"user").unwrap();
        check_failed();
        fs::create_dir(&env).unwrap();
        check_failed();
        fs::remove_dir(&env).unwrap();
        fs::write(&env, b"user env").unwrap();
        fs::remove_dir(&assets).unwrap();
        check_failed();
        fs::write(&assets, b"not a directory").unwrap();
        check_failed();
        fs::remove_file(&assets).unwrap();
        fs::create_dir(&assets).unwrap();
        fs::write(assets.join("seed"), "original").unwrap();
        fs::create_dir(assets.join("empty")).unwrap();
        fs::set_permissions(assets.join("seed"), fs::Permissions::from_mode(0o6751)).unwrap();
        fs::write(assets.join(".hidden"), b"test-default").unwrap();
        symlink(assets.join("seed"), assets.join("escape")).unwrap();
        check_failed();
        fs::remove_file(assets.join("escape")).unwrap();
        meta.0.lock().unwrap().fail_activate_capacity = true;
        assert_eq!(
            create().unwrap_err().code(),
            afs_error::META_OWNER_QUOTA_CAPACITY
        );
        assert!(!job.exists());
        meta.0.lock().unwrap().fail_activate_capacity = false;
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap();
        let copied = job.join(".jiuwenswarm/agent/workspace");
        assert!(copied.join("empty").is_dir());
        assert_eq!(fs::read(copied.join(".hidden")).unwrap(), b"test-default");
        let seed = copied.join("seed");
        assert_eq!(fs::read(&seed).unwrap(), b"original");
        let attrs = fs::metadata(&seed).unwrap();
        assert_eq!(attrs.mode() & 0o7777, 0o751);
        assert_eq!((attrs.uid(), attrs.gid()), (params.uid, params.gid));
        fs::write(&seed, b"user data").unwrap();
        assert_eq!(
            manager
                .prepare_owner_root("node-a", &reservation, &params)
                .unwrap_err()
                .code(),
            afs_error::IO_ALREADY_EXISTS
        );
        let disk = manager.disk.clone();
        drop(manager);
        let restarted = RootManager::new("node-a".into(), "new-session".into(), meta, disk);
        assert_eq!(restarted.cached_local_roots().unwrap().len(), 1);
        assert_eq!(fs::read(seed).unwrap(), b"user data");
    }

    #[test]
    fn workspace_init_copies_only_user_seeds_and_workspace_assets() {
        use std::fs;

        let temp = tempfile::tempdir().unwrap();
        let template = tempfile::tempdir().unwrap();
        let source = template.path().join(".jiuwenswarm");
        let config = source.join("config");
        fs::create_dir_all(&config).unwrap();
        fs::write(config.join("config.yaml"), b"service").unwrap();
        fs::write(config.join(".env"), b"service env").unwrap();
        fs::write(config.join("config.lock"), b"ignore").unwrap();
        fs::write(source.join("unrelated"), b"ignore").unwrap();
        let empty_dirs = [
            "agent/sessions",
            "agent/.checkpoint",
            "agent/.logs",
            ".agent_teams/agent_groups/built_in",
            ".agent_teams/agent_groups/local",
        ];
        for name in empty_dirs {
            fs::create_dir_all(source.join(name)).unwrap();
            fs::write(source.join(name).join("private"), b"ignore").unwrap();
        }
        write_workspace_seed(&source, "keep");
        let (manager, params) =
            workspace_init_manager(&temp, &source, Arc::new(RecoveryMeta::default()));
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap();

        let workspace = temp.path().join("job/.jiuwenswarm");
        let copied = workspace.join("config");
        assert_eq!(
            fs::read(workspace.join("agent/workspace/seed")).unwrap(),
            b"keep"
        );
        assert!(!workspace.join("unrelated").exists());
        assert_eq!(fs::read_dir(&copied).unwrap().count(), 2);
        for name in empty_dirs {
            let path = workspace.join(name);
            assert!(fs::read_dir(&path).unwrap().next().is_none());
            let attr = fs::metadata(path).unwrap();
            assert_eq!(attr.mode() & 0o777, 0o700);
            assert_eq!((attr.uid(), attr.gid()), (params.uid, params.gid));
        }
        for (suffix, target, user, service) in [
            ("yaml", "config.yaml", "user", "service"),
            ("env", ".env", "user env", "service env"),
        ] {
            let seed = format!("agentos-user-template.{suffix}");
            assert_eq!(fs::read_to_string(copied.join(target)).unwrap(), user);
            let attrs = fs::metadata(copied.join(target)).unwrap();
            assert_eq!(attrs.mode() & 0o777, 0o600);
            assert_eq!((attrs.uid(), attrs.gid()), (params.uid, params.gid));
            assert!(!copied.join(&seed).exists());
            assert_eq!(fs::read_to_string(config.join(seed)).unwrap(), user);
            assert_eq!(fs::read_to_string(config.join(target)).unwrap(), service);
        }
    }

    fn prepare_workspace_seed(
        temp: &tempfile::TempDir,
        source: &tempfile::TempDir,
        meta: Arc<RecoveryMeta>,
    ) -> (RootManager, PreparedRoot, RootCreateParams) {
        write_workspace_seed(source.path(), "old");
        let (manager, params) = workspace_init_manager(temp, source.path(), meta);
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let prepared = manager
            .prepare_local_root(&reservation, PrepareMode::Create(&params))
            .unwrap();
        (manager, prepared, params)
    }

    #[test]
    fn workspace_init_capacity_rollback_keeps_a_replacement_directory() {
        let temp = tempfile::tempdir().unwrap();
        let source = tempfile::tempdir().unwrap();
        let (manager, prepared, _) =
            prepare_workspace_seed(&temp, &source, Arc::new(RecoveryMeta::default()));
        let name = OsStr::new("job");
        let root = temp.path().join(name);
        std::fs::rename(&root, temp.path().join(".original")).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("existing"), "user data").unwrap();

        manager.compensate_activation_capacity_rejection(
            &prepared,
            name,
            &std::fs::metadata(&root).unwrap(),
        );

        assert_eq!(std::fs::read(root.join("existing")).unwrap(), b"user data");
    }

    #[test]
    fn workspace_init_capacity_rejection_on_same_reservation_reclaims_only_seeded_tree() {
        for reused in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let source = tempfile::tempdir().unwrap();
            let meta = Arc::new(RecoveryMeta::default());
            let root = temp.path().join("job");
            if reused {
                std::fs::create_dir(&root).unwrap();
            }
            let (manager, prepared, params) = prepare_workspace_seed(&temp, &source, meta.clone());
            let reservation = prepared.reservation();
            meta.0.lock().unwrap().fail_activate_capacity = true;
            let error = manager
                .prepare_owner_root("node-a", reservation, &params)
                .unwrap_err();
            assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
            assert_eq!(root.exists(), reused);
            assert!(manager.catalog.scan_roots().unwrap().is_empty());
            if !reused {
                let mut staging = std::fs::read_dir(temp.path().join(".ownerfs-init")).unwrap();
                assert!(staging.next().is_none());
            }

            meta.0.lock().unwrap().fail_activate_capacity = false;
            let retry = manager.reserve_workspace(OsStr::new("job")).unwrap();
            manager
                .prepare_owner_root("node-a", &retry, &params)
                .unwrap();
            assert_eq!(root.join(".jiuwenswarm").exists(), !reused);
        }
    }

    #[test]
    fn workspace_init_new_epoch_rebuilds_only_its_own_preparation() {
        use std::fs;

        for replaced in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let meta = Arc::new(RecoveryMeta::default());
            let source = tempfile::tempdir().unwrap();
            let (manager, prepared, mut params) =
                prepare_workspace_seed(&temp, &source, meta.clone());
            let old = prepared.reservation();
            meta.abort_root(old).unwrap();
            let name = OsStr::new("job");
            let root = temp.path().join(name);
            let owner = fs::metadata(temp.path()).unwrap();
            if replaced {
                fs::rename(&root, temp.path().join(".original")).unwrap();
                fs::create_dir(&root).unwrap();
                fs::write(root.join("existing"), "user data").unwrap();
            }
            fs::write(source.path().join("agent/workspace/seed"), "new").unwrap();
            let mut next = manager.reserve_workspace(name).unwrap();
            next.epoch = old.epoch + 1;
            meta.0.lock().unwrap().pending = Some(next.clone());
            if owner.uid() == 0 {
                params.uid = 10222;
                params.gid = 10222;
            }
            let result = manager.prepare_owner_root("node-a", &next, &params);
            if replaced {
                assert_eq!(
                    result.unwrap_err().code(),
                    afs_error::IO_DIRECTORY_NOT_EMPTY
                );
                assert_eq!(fs::read(root.join("existing")).unwrap(), b"user data");
                assert_eq!(fs::metadata(root).unwrap().uid(), owner.uid());
            } else {
                result.unwrap();
                let seed = root.join(".jiuwenswarm/agent/workspace/seed");
                assert_eq!(fs::read(&seed).unwrap(), b"new");
                let attrs = fs::metadata(seed).unwrap();
                assert_eq!((attrs.uid(), attrs.gid()), (params.uid, params.gid));
                assert_eq!(
                    fs::read_dir(temp.path().join(".ownerfs-init"))
                        .unwrap()
                        .count(),
                    0
                );
            }
        }
    }

    #[test]
    fn workspace_init_recovery_releases_only_confirmed_quota() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        for (stage, expected) in [("create-224", 1 << 20), ("charged-224", 0)] {
            let temp = tempfile::tempdir_in(&dir).unwrap();
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let parent = StoragePath::new(".ownerfs-init").unwrap();
            disk.mkdir(&parent, 0o700).unwrap();
            let path = parent.join_component(OsStr::new(stage)).unwrap();
            disk.mkdir(&path, 0o700).unwrap();
            let projid = quota::projid_from_epoch(224).unwrap();
            let _cleanup = GatedQuotaCleanup {
                volume: temp.path().into(),
                dir: temp.path().join(path.as_path()),
                projid,
            };
            if expected == 0 {
                quota::apply_project(&temp.path().join(path.as_path()), projid).unwrap();
            }
            quota::set_limit(temp.path(), projid, 1 << 20).unwrap();
            let _manager = RootManager::new(
                "node-a".into(),
                "old-session".into(),
                Arc::new(RecoveryMeta::default()),
                disk,
            );
            assert_eq!(
                quota::read_state(temp.path(), projid).unwrap().limit_bytes,
                expected,
                "{stage}"
            );
            assert!(!temp.path().join(path.as_path()).exists());
        }
    }

    #[test]
    fn workspace_init_restart_distinguishes_uncommitted_and_active_trees() {
        use std::fs;

        for cut in [
            "rename",
            "catalog",
            "cancelled",
            "replaced",
            "isolated",
            "remote-active",
            "remote-isolated",
            "lost-reply",
            "active-with-residue",
            "unknown-residue",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let source = tempfile::tempdir().unwrap();
            write_workspace_seed(source.path(), "seed");
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let meta = Arc::new(RecoveryMeta::default());
            let open = || {
                let mut manager = RootManager::new(
                    "node-a".into(),
                    "old-session".into(),
                    meta.clone(),
                    disk.clone(),
                );
                manager.jiuwenswarm_source = Some(source.path().to_owned());
                manager
            };
            let manager = open();
            let name = OsStr::new("my-job");
            let root = temp.path().join(name);
            let owner = fs::metadata(temp.path()).unwrap();
            let params = RootCreateParams {
                name: name.as_bytes().to_vec(),
                uid: owner.uid(),
                gid: owner.gid(),
                mode: 0o700,
                quota_limit_bytes: None,
            };
            let reservation = manager.reserve_workspace(name).unwrap();
            if matches!(cut, "lost-reply" | "active-with-residue") {
                meta.0.lock().unwrap().lose_activate_reply = true;
                manager
                    .prepare_owner_root("node-a", &reservation, &params)
                    .unwrap_err();
            } else if cut == "catalog" {
                manager
                    .prepare_local_root(&reservation, PrepareMode::Create(&params))
                    .unwrap();
            } else {
                let target = root_data_dir(name, reservation.epoch).unwrap();
                manager
                    .initialize_workspace(&reservation, &params, &target, None, source.path())
                    .unwrap();
                if cut == "cancelled" {
                    meta.abort_root(&reservation).unwrap();
                } else if matches!(cut, "isolated" | "remote-isolated") {
                    let marker = fs::read_dir(temp.path().join(".ownerfs-init"))
                        .unwrap()
                        .next()
                        .unwrap()
                        .unwrap()
                        .path();
                    fs::rename(&root, marker.join("tree")).unwrap();
                } else if cut == "replaced" {
                    fs::rename(&root, temp.path().join(".saved")).unwrap();
                    fs::create_dir(&root).unwrap();
                    fs::write(root.join("existing"), "user data").unwrap();
                }
            }
            if matches!(cut, "remote-active" | "remote-isolated") {
                meta.abort_root(&reservation).unwrap();
                meta.0.lock().unwrap().active = Some(RootLocation {
                    id: reservation.id.clone(),
                    epoch: reservation.epoch + 1,
                    home_node_id: "node-b".into(),
                    home_session_id: "session-b".into(),
                    quota_limit_bytes: None,
                });
            }
            if matches!(cut, "active-with-residue" | "unknown-residue") {
                let marker = fs::read_dir(temp.path().join(".ownerfs-init"))
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
                    .path();
                let held = marker.join("tree");
                fs::create_dir(&held).unwrap();
                fs::write(held.join("existing"), "keep").unwrap();
                drop(manager);
                let restarted = open();
                assert_eq!(
                    restarted.cached_local_roots().unwrap().len(),
                    usize::from(cut == "active-with-residue")
                );
                assert_eq!(fs::read(held.join("existing")).unwrap(), b"keep");
                assert!(root.join(".jiuwenswarm/agent/workspace/seed").exists());
                continue;
            }
            drop(manager);
            let restarted = open();
            assert_eq!(
                fs::read_dir(temp.path().join(".ownerfs-init"))
                    .unwrap()
                    .count(),
                0,
                "{cut}"
            );
            match cut {
                "lost-reply" => {
                    assert_eq!(restarted.cached_local_roots().unwrap().len(), 1);
                    assert!(root.join(".jiuwenswarm/agent/workspace/seed").exists());
                }
                "replaced" => assert_eq!(fs::read(root.join("existing")).unwrap(), b"user data"),
                _ => {
                    assert!(!root.exists(), "{cut}");
                    assert_eq!(restarted.adopt_pre_existing_roots().adopted, 0);
                    let remote = meta.0.lock().unwrap().active.take();
                    let mut retry = restarted.reserve_workspace(name).unwrap();
                    if cut.starts_with("remote-") {
                        let remote = remote.unwrap();
                        assert_eq!(remote.home_node_id, "node-b");
                        retry.epoch = remote.epoch + 1;
                        meta.0.lock().unwrap().pending = Some(retry.clone());
                    }
                    restarted
                        .prepare_owner_root("node-a", &retry, &params)
                        .unwrap();
                    assert!(root.join(".jiuwenswarm/agent/workspace/seed").exists());
                }
            }
        }
    }

    #[test]
    fn workspace_init_restart_discards_only_unpublished_staging() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let reservation = meta.reserve_root(&id, "old-intent", false).unwrap();
        let staging = StoragePath::new(".ownerfs-init").unwrap();
        disk.mkdir(&staging, 0o700).unwrap();
        let partial = staging
            .join_component(OsStr::new(&format!("create-{}", reservation.epoch)))
            .unwrap();
        let unknown = staging.join_component(OsStr::new("quota-224")).unwrap();
        disk.mkdir(&unknown, 0o700).unwrap();
        disk.mkdir(&partial, 0o700).unwrap();
        std::fs::write(
            temp.path().join(partial.as_path()).join("partial"),
            "partial",
        )
        .unwrap();
        std::fs::create_dir(temp.path().join("existing")).unwrap();
        let mut manager =
            RootManager::new("node-a".into(), "old-session".into(), meta, disk.clone());
        manager.jiuwenswarm_source = Some("/absent".into());
        assert!(disk.metadata(&partial).is_err());
        assert!(disk.metadata(&unknown).unwrap().is_dir());
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 1);
        assert!(!temp.path().join("job").exists());
        assert!(temp.path().join("existing").is_dir());
    }

    #[test]
    fn startup_cancels_each_pending_create_cut_without_exposing_a_root() {
        for cut in 0..4 {
            let temp = tempfile::tempdir().unwrap();
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let meta = Arc::new(RecoveryMeta::default());
            let name = OsStr::new("job");
            let id = root_id_from_name(name).unwrap();
            let reservation = meta.reserve_root(&id, "old-intent", false).unwrap();
            let data_dir = root_data_dir(name, reservation.epoch).unwrap();
            if cut >= 1 {
                disk.mkdir(&data_dir, 0o700).unwrap();
            }
            if cut >= 2 {
                disk.sync_root().unwrap();
            }
            if cut >= 3 {
                let catalog = LocalFsRootCatalog::new(disk.clone());
                let locked = catalog.lock_and_open().unwrap();
                locked
                    .persist_prepared_root(&LocalRootRecord {
                        id: id.clone(),
                        name: name.into(),
                        epoch: 1,
                        data_dir: data_dir.clone(),
                        local_prepare_id: "prepare-1:old-session".into(),
                        adopted: false,
                    })
                    .unwrap();
            }
            let manager = RootManager::open(
                "node-a".into(),
                "new-session".into(),
                meta.clone(),
                disk.clone(),
            )
            .unwrap();
            assert!(
                manager.cached_local_roots().unwrap().is_empty(),
                "cut={cut}"
            );
            assert!(meta.0.lock().unwrap().pending.is_none(), "cut={cut}");
            // 业务目录原地保留；只有从未 mkdir 的 cut 才没有目录。
            assert_eq!(disk.metadata(&data_dir).is_ok(), cut >= 1, "cut={cut}");
            drop(manager);
        }
    }

    /// 5.2 存量纳管 fail-closed：卷不支持 project quota 时 adoption 失败
    /// 关闭——不产生"无配额的纳管 workspace"，业务目录原地保留（环境就绪
    /// 后重启重试，apply_project 幂等收敛），Meta 预留被 abort。
    #[test]
    fn adopt_fails_closed_when_project_quota_is_unsupported() {
        let temp = tempfile::tempdir().unwrap();
        // M17：显式声明"本卷无 prjquota"前提。若宿主卷真支持配额
        // （如开启 prjquota 的 CI），"失败关闭"断言不成立，跳过——
        // 成功语义由 gated 用例 adopt_adopts_pre_existing_roots_on_a_quota_volume
        // 覆盖，不再反向断言失败。
        if quota::project_quota_supported(temp.path()) {
            eprintln!("skipping: the test volume supports project quota");
            return;
        }
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join("alice")).unwrap();
        std::fs::write(temp.path().join("alice/marker.txt"), b"old").unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 0);
        assert_eq!(summary.failed, 1);
        let id = root_id_from_name(OsStr::new("alice")).unwrap();
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert!(meta.0.lock().unwrap().pending.is_none());
        // 存量数据原地完整保留，纳管重试幂等。
        assert_eq!(
            std::fs::read(temp.path().join("alice/marker.txt")).unwrap(),
            b"old"
        );
    }

    /// gated 用例的配额清理守卫（m7）：断言失败 panic 也保证 zero+strip，
    /// 不在共享 prjquota 卷上残留账目。
    struct GatedQuotaCleanup {
        volume: std::path::PathBuf,
        dir: std::path::PathBuf,
        projid: u32,
    }

    impl Drop for GatedQuotaCleanup {
        fn drop(&mut self) {
            let _ = quota::zero_limit(&self.volume, self.projid);
            let _ = quota::strip_project(&self.dir);
        }
    }

    /// 5.2/UC12 存量纳管成功分支（gated 真机 prjquota 卷）：既有数据
    /// 目录被递归打标 + 设默认额度 + verify；纳管后 `used` 计入既有数据
    /// 的真实占用，存量内容完整。需要 `AFS_QUOTA_TEST_DIR`。
    #[test]
    fn adopt_adopts_pre_existing_roots_on_a_quota_volume() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.join("alice")).unwrap();
        std::fs::create_dir(temp.join("alice/sub")).unwrap();
        std::fs::write(temp.join("alice/marker.txt"), b"old").unwrap();
        // 既有数据：512 KiB 真实占用（纳管后账面必须计入）。
        std::fs::write(temp.join("alice/sub/blob"), vec![0u8; 512 * 1024]).unwrap();
        // panic 兜底清理（m7）：纳管预留 epoch 为 1。
        let _quota_cleanup = GatedQuotaCleanup {
            volume: temp.to_path_buf(),
            dir: temp.join("alice"),
            projid: quota::projid_from_epoch(1).unwrap(),
        };

        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1, "quota volume must adopt: {summary:?}");
        assert_eq!(summary.failed, 0, "quota volume must adopt: {summary:?}");

        let id = root_id_from_name(OsStr::new("alice")).unwrap();
        let location = meta
            .lookup_root(&id)
            .unwrap()
            .expect("adopted root is active");
        assert_eq!(location.quota_limit_bytes, Some(1 << 20));
        // UC12：纳管后用量 = 既有数据真实占用（含目录块），存量完整。
        let state = manager.workspace_quota(&location).unwrap().unwrap();
        assert_eq!(state.limit_bytes, 1 << 20);
        assert!(
            state.used_bytes >= 512 * 1024,
            "adopted usage must count existing data: {state:?}"
        );
        assert!(
            state.used_bytes < 1 << 20,
            "adopted usage must stay below the default limit: {state:?}"
        );
        assert_eq!(
            std::fs::read(temp.join("alice/marker.txt")).unwrap(),
            b"old"
        );
        // 清理：剥归属 + 清账（gated 共享卷不留残留）。
        let projid = crate::node::vfs::ownerfs::quota::projid_from_epoch(location.epoch).unwrap();
        crate::node::vfs::ownerfs::quota::zero_limit(temp, projid).unwrap();
        crate::node::vfs::ownerfs::quota::strip_project(&temp.join("alice")).unwrap();
    }

    /// Must-fix：Create 复用非空目录时必须整树打标。只给根目录换
    /// projid 会让既有子目录继续持有旧/0 账户，既有数据和新写入都不计入
    /// 新 workspace 的硬限。gated：需要 prjquota 卷验证真实账目。
    #[test]
    fn reused_nonempty_directory_tags_the_whole_tree_on_a_quota_volume() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let sub = temp.join(data_dir.as_path()).join("sub");
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("blob"), vec![0u8; 512 * 1024]).unwrap();
        let owner = std::fs::metadata(temp).unwrap();
        let projid = quota::projid_from_epoch(2).unwrap();
        let _cleanup = GatedQuotaCleanup {
            volume: temp.to_path_buf(),
            dir: temp.join(data_dir.as_path()),
            projid,
        };
        let manager = RootManager::open(
            "node-a".into(),
            "new-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        // 模拟上一个 Create preparation 留下的非空目录与 catalog 记录。
        manager
            .catalog
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        let reservation = RootReservation {
            id: id.clone(),
            epoch: 2,
            home_node_id: "node-a".into(),
            session_id: "new-session".into(),
            create_intent_id: format!("node-a:new-session:{}", id.0),
            prepare_token: "prepare-2".into(),
            requester_node_id: "node-a".into(),
            requester_session_id: "new-session".into(),
        };
        let params = RootCreateParams {
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
            quota_limit_bytes: None,
        };
        let prepared = manager
            .prepare_local_root(&reservation, PrepareMode::Create(&params))
            .unwrap();
        assert!(!prepared.created_now(), "the existing directory is reused");
        // 整树打标后，既有 512 KiB 子目录数据必须计入 epoch 2 的账面；
        // 只打根目录时 used 只有目录块，远小于 512 KiB。
        let state = quota::read_state(temp, projid).unwrap();
        assert_eq!(state.limit_bytes, 1 << 20);
        assert!(
            state.used_bytes >= 512 * 1024,
            "existing subtree must be charged to the new epoch: {state:?}"
        );
    }

    /// 5.4 删除回收：配额启用前创建的 workspace（目录未打标）在配额启用
    /// 后删除不受影响——未打标目录幂等跳过摘账，隔离照常完成。
    #[test]
    fn delete_of_unlabeled_workspace_skips_quota_release() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        assert!(!path.exists());
        let trash = temp
            .path()
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        assert_eq!(std::fs::read(trash.join("payload")).unwrap(), b"a");
        assert_eq!(meta.tombstones().len(), 1);
    }

    /// 5.3 重启配额 reconcile：Meta 持有权威 limit 而卷不支持 project
    /// quota（verify 失败且门禁重放也失败）时该 workspace degraded——从
    /// 授权缓存移除（读写均拒绝）；Meta active 保留，环境修复后重启
    /// 即恢复。
    #[test]
    fn startup_quota_reconcile_degrades_workspace_when_kernel_gate_fails() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());

        // workspace "job"：Meta 权威 limit 1 MiB。
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        std::fs::create_dir(temp.path().join("job")).unwrap();
        LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap()
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: OsString::from_vec(b"job".to_vec()),
                epoch: 1,
                data_dir: root_data_dir(OsStr::new("job"), 1).unwrap(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "old-session".into(),
                quota_limit_bytes: Some(1 << 20),
            });
            state.active_prepare_id = Some("prepare-1:old-session".into());
        }

        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        manager.reconcile_quota_on_startup().unwrap();

        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(
            meta.lookup_root(&id).unwrap().is_some(),
            "degraded workspace keeps its Meta record"
        );
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
        // degraded 不是一次性的封闭：任何重建缓存的路径（管理面查询就会
        // 走 `workspace_attributes` → `recover_local_root`）都必须先过门禁。
        // 环境仍坏着时重建同样失败，不能把 workspace 顺手放行成无配额可写。
        assert!(
            manager.recover_local_root(&id, 1).is_err(),
            "cache recovery must not bypass the quota gate"
        );
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
        // 两条删除路径对 degraded 必须给出一致结论：递归 DELETE（走
        // `isolate_and_deactivate`）与 FUSE rmdir（走非递归 `delete_root`）
        // 都能删掉一个不在缓存里的根，不能只让前者成功。
        manager.delete_root(&id, Some(1)).unwrap();
        assert!(
            !temp.path().join("job").exists(),
            "degraded root is deletable"
        );
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        assert!(meta.lookup_root(&id).unwrap().is_none());
    }

    /// 缓存重建的门禁重放不得把"配额未启用"的节点也一起封住：未启用配额
    /// （或该 workspace 无 limit 记录）时重建照常成功，行为与改动前一致。
    #[test]
    fn recover_local_root_skips_the_gate_when_quota_is_disabled() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        assert!(path.is_dir());
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        // 模拟缓存丢失后重建（删除、激活回复丢失等场景共用这条路径）。
        manager.roots.write().unwrap().clear();
        assert!(manager.enter_root(&id, RootRight::Read).is_err());

        manager.recover_local_root(&id, 1).unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
    }

    /// P3 回归：重启复核分两轮——首轮 `list_owner_roots` 的清单已经带上
    /// 各根的限额，第二轮逐根 `lookup_root` 可能失败。失败时若把这根当成
    /// “没有配额要求”放行，而卷同时失去配额能力，就会留下一个**无保护
    /// 可写**的根。这里让有额度的 job 查询失败、无额度的 plain 正常，断言
    /// 两者被区别对待。
    #[test]
    fn startup_quota_reconcile_degrades_a_limited_root_when_lookup_fails() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let job = seed_startup_root(&disk, "job", 1);
        let plain = seed_startup_root(&disk, "plain", 1);
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                quota_limit_bytes: Some(1 << 20),
                id: job.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "old-session".into(),
            });
            state.extra_active.push(RootLocation {
                quota_limit_bytes: None,
                id: plain.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "old-session".into(),
            });
            state.active_prepare_id = Some("prepare-1:old-session".into());
            state.fail_lookup = Some(job.clone());
        }
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 2);
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        manager.reconcile_quota_on_startup().unwrap();

        // 有额度 + 卷不能执行硬限：降级，读写都进不去。
        assert!(
            manager.enter_root(&job, RootRight::Read).is_err(),
            "a root the startup snapshot says is limited must not stay writable unverified"
        );
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        // 同节点普通根没有配额要求，照常服务。
        assert!(manager.enter_root(&plain, RootRight::Read).is_ok());
        // 降级不吞 Meta 记录：环境修好后重新准入仍有依据。
        meta.0.lock().unwrap().fail_lookup = None;
        assert!(meta.lookup_root(&job).unwrap().is_some());
        // 条件仍不满足时，重建缓存也不能把它放行成无配额可写。
        assert!(manager.recover_local_root(&job, 1).is_err());
    }

    /// P3（gated prjquota 卷）：同样的“第二轮查询失败”，但卷能真正执行
    /// 硬限、首轮快照里的限额也已在内核生效。此时必须保留根——一次 Meta
    /// 抖动不能把一批 workspace 从热路径上摘掉。
    #[test]
    fn startup_quota_reconcile_keeps_a_limited_root_when_lookup_fails_on_a_capable_volume() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(quota_dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let job = seed_startup_root(&disk, "job", 901);
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                quota_limit_bytes: Some(1 << 20),
                id: job.clone(),
                epoch: 901,
                home_node_id: "node-a".into(),
                home_session_id: "old-session".into(),
            });
            state.active_prepare_id = Some("prepare-901:old-session".into());
        }
        let path = temp.join(root_data_dir(OsStr::new("job"), 901).unwrap().as_path());
        let projid = quota::projid_from_epoch(901).unwrap();
        quota::apply_project(&path, projid).unwrap();
        quota::set_limit(temp, projid, 1 << 20).unwrap();

        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        meta.0.lock().unwrap().fail_lookup = Some(job.clone());
        manager.reconcile_quota_on_startup().unwrap();

        assert!(
            manager.enter_root(&job, RootRight::Read).is_ok(),
            "a verified limited root must stay available when only Meta's lookup failed"
        );
    }

    /// 容量线只增不减：删除/trash 回收后允许抬高，但运行期写入导致的
    /// `f_bavail` 收缩不能把线压回去。满盘重启后线为 0 时，删除一个
    /// workspace 必须能重新放行创建。
    #[test]
    fn capacity_line_only_grows_after_space_is_released() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open("node-a".into(), "session-a".into(), meta, disk).unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: 0,
        });
        // Other tests share the volume: statvfs can rise or fall between reads.
        // Feed exact observations through the same refresh path instead.
        for (available, expected) in [(0, 0), (4096, 4096), (0, 4096), (8192, 8192), (4096, 8192)] {
            manager.refresh_capacity_line_from(|| Ok(available));
            assert_eq!(
                manager.quota.read().unwrap().capacity_available_bytes,
                expected
            );
        }
    }

    /// B4：注入前自洽校验——默认额度超过卷容量推导上限时启动即失败
    /// （否则缺省 create 与存量 adopt 全部运行期 400）；未启用配额时
    /// 不校验数值。
    #[test]
    fn quota_settings_validate_rejects_default_above_max() {
        QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        }
        .validate()
        .unwrap();
        let err = QuotaSettings {
            enforced: true,
            default_limit_bytes: 3 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        }
        .validate()
        .unwrap_err();
        assert_eq!(err.code(), afs_error::CONFIG_INVALID);
        QuotaSettings {
            enforced: false,
            default_limit_bytes: 3 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        }
        .validate()
        .unwrap();
    }

    /// 卷**有** `quota,project` 特性、但挂载没带 `prjquota` 时，创建必须
    /// fail-closed。
    ///
    /// 与"卷连 quota 特性都没有"不同：那种卷在 `FS_IOC_FSSETXATTR` 上直接
    /// `EOPNOTSUPP`，门禁靠错误码就能发现。而这种卷上打标成功、
    /// `Q_SETQUOTA` 返回 0、`Q_GETQUOTA` 也能读回请求的限额——"set + 读回
    /// 自证"全通过，只有挂载选项能区分"值被存下来了"与"值会被执行"。
    /// 若放行，8 MiB 限额可以写进 32 MiB 且 `over_quota` 还报 true。
    ///
    /// 需要一个"有 quota 特性、但未挂 prjquota"的卷，通过
    /// `AFS_QUOTA_TEST_DIR_UNMOUNTED=<该卷挂载点>` 提供。
    #[test]
    fn create_fails_closed_when_the_volume_is_not_mounted_with_prjquota() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR_UNMOUNTED") else {
            return;
        };
        if quota::mounted_with_project_quota(std::path::Path::new(&dir)) {
            eprintln!("skipping: {dir} is mounted with prjquota, not the case under test");
            return;
        }
        let base = tempfile::tempdir_in(&dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 8 * 1024 * 1024,
            max_limit_bytes: 16 * 1024 * 1024,
            capacity_available_bytes: u64::MAX,
        });
        let owner = std::fs::metadata(temp).unwrap();
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let error = manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o700,
                    quota_limit_bytes: None,
                },
            )
            .unwrap_err();
        assert_eq!(
            error.code(),
            afs_error::IO_QUOTA_NOT_SUPPORTED,
            "a quota-capable volume without the prjquota mount option must fail closed, \
             otherwise the limit is stored but never enforced: {error}"
        );
        // 失败关闭必须伴随回滚：目录不残留、catalog 无记录、预留被撤销。
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let data_dir = root_data_dir(OsStr::new("job"), 1).unwrap();
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        assert!(
            disk.metadata(&data_dir).is_err(),
            "the created directory must be rolled back"
        );
        let state = meta.0.lock().unwrap();
        assert!(state.pending.is_none(), "the reservation must be aborted");
        assert!(state.active.is_none());
        drop(state);
        assert!(manager.enter_root(&id, RootRight::Write).is_err());
    }

    /// Must-fix：Meta 容量准入拒绝必须发生在内核 set 之前。否则 API 返回
    /// 503 时内核已经放行到被拒额度，容量线被绕过。
    #[test]
    fn capacity_rejection_does_not_change_the_kernel_limit_on_a_quota_volume() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        // 会话名必须与 `RecoveryMeta::reserve_root` 铸造的预留一致；该桩把
        // `session_id`/`requester_session_id` 固定为 `old-session`，用别的
        // 会话名会在 `reserve_workspace` 的身份校验上先失败。
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        let owner = std::fs::metadata(temp).unwrap();
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o700,
                    quota_limit_bytes: None,
                },
            )
            .unwrap();
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let data_dir = root_data_dir(OsStr::new("job"), 1).unwrap();
        let location = meta.lookup_root(&id).unwrap().expect("root active");
        let projid = quota::projid_from_epoch(location.epoch).unwrap();
        let _cleanup = GatedQuotaCleanup {
            volume: temp.to_path_buf(),
            dir: temp.join(data_dir.as_path()),
            projid,
        };
        let before = quota::read_state(temp, projid).unwrap();
        meta.0.lock().unwrap().fail_update_capacity = true;
        let error = manager
            .update_workspace_quota(&location, 2 << 20)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
        // Meta 未落账，内核限额也必须是旧值；workspace 仍可用。
        assert_eq!(
            meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
            Some(1 << 20)
        );
        let after = quota::read_state(temp, projid).unwrap();
        assert_eq!(after.limit_bytes, before.limit_bytes);
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
    }

    /// 5.5 动态调额 fail-closed：边界校验先行（0 / 超上限 / 未纳管均拒绝
    /// 且不触碰内核与 Meta）；无 prjquota 的环境（普通 tempdir）下内核
    /// `set_limit`/`verify` 失败，Meta 权威 limit 不变（内核失败先于持
    /// 久化）。设置 `AFS_QUOTA_TEST_DIR`（指向 prjquota 卷）时同一测试
    /// 走成功分支：先打标模拟已纳管，断言 set+verify+Meta 落账与幂等再调。
    #[test]
    fn update_workspace_quota_fails_closed_when_kernel_quota_is_unsupported() {
        // gated（真机 prjquota 卷）时 disk 根落在卷内；否则普通 tempdir。
        let base = match std::env::var("AFS_QUOTA_TEST_DIR") {
            Ok(dir) => tempfile::tempdir_in(dir).unwrap(),
            Err(_) => tempfile::tempdir().unwrap(),
        };
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());

        // workspace "job"：Meta 权威 limit 1 MiB（已纳管）。
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        std::fs::create_dir(temp.join("job")).unwrap();
        LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap()
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: OsString::from_vec(b"job".to_vec()),
                epoch: 1,
                data_dir: root_data_dir(OsStr::new("job"), 1).unwrap(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "old-session".into(),
                quota_limit_bytes: Some(1 << 20),
            });
            state.active_prepare_id = Some("prepare-1:old-session".into());
        }

        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        let location = meta.lookup_root(&id).unwrap().unwrap();

        // 0 限额：参数校验先行，不触碰内核与 Meta。
        assert_eq!(
            manager
                .update_workspace_quota(&location, 0)
                .unwrap_err()
                .code(),
            afs_error::CLIENT_ARGUMENT_INVALID
        );
        // 超过卷上限（含 statvfs 推导的 max；等于上限是合法值）。
        assert_eq!(
            manager
                .update_workspace_quota(&location, (2 << 20) + 1)
                .unwrap_err()
                .code(),
            afs_error::CLIENT_ARGUMENT_INVALID
        );
        // 未纳管（无配额）的 workspace 不能凭 update 补启用。
        let mut unmanaged = location.clone();
        unmanaged.quota_limit_bytes = None;
        assert_eq!(
            manager
                .update_workspace_quota(&unmanaged, 1 << 20)
                .unwrap_err()
                .code(),
            afs_error::NODE_VFS_NOT_FOUND
        );
        // 边界校验通过后走内核。gated（真机 prjquota 卷）时先打标模拟
        // 已纳管，断言 set+verify+Meta 落账的完整成功链与幂等再调；普通
        // tempdir 下（无 prjquota 或目录未打标）任一步失败，Meta 权威
        // limit 必须保持 1 MiB 不变（失败先于持久化）。
        let gated = std::env::var("AFS_QUOTA_TEST_DIR").is_ok();
        let projid = crate::node::vfs::ownerfs::quota::projid_from_epoch(1).unwrap();
        if gated {
            crate::node::vfs::ownerfs::quota::apply_project(&temp.join("job"), projid).unwrap();
        }
        let result = manager.update_workspace_quota(&location, 1536 * 1024);
        if gated {
            // 5.5 成功路径：内核生效 + 读回校验 + Meta 落账 + 新账面返回。
            let state = result.expect("gated quota update must succeed").unwrap();
            assert_eq!(state.limit_bytes, 1536 * 1024);
            assert!(
                state.used_bytes <= 8 * 1024,
                "fresh dir bookkeeping only: {state:?}"
            );
            assert_eq!(
                meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
                Some(1536 * 1024)
            );
            // 幂等再调（调回 1 MiB）：账面与 Meta 同步收敛。
            let state = manager
                .update_workspace_quota(&location, 1 << 20)
                .unwrap()
                .unwrap();
            assert_eq!(state.limit_bytes, 1 << 20);
            assert_eq!(
                meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
                Some(1 << 20)
            );
            // 清理共享卷上的账目与归属（不留 projid 100000 残留）。
            crate::node::vfs::ownerfs::quota::zero_limit(temp, projid).unwrap();
            crate::node::vfs::ownerfs::quota::strip_project(&temp.join("job")).unwrap();
        } else {
            match result {
                Err(error) => {
                    assert!(
                        matches!(
                            error.code(),
                            afs_error::IO_QUOTA_NOT_SUPPORTED | afs_error::IO_QUOTA_UPDATE_FAILED
                        ),
                        "unexpected quota update failure code {}",
                        error.code()
                    );
                    assert_eq!(
                        meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
                        Some(1 << 20),
                        "Meta limit must stay unchanged when the kernel rejects the update"
                    );
                    // 内核失败不得把 root 移出授权缓存：保持原状，重试/
                    // 重启 reconcile 收敛即可。
                    assert!(
                        manager.enter_root(&id, RootRight::Read).is_ok(),
                        "a failed quota update must keep the workspace active"
                    );
                }
                Ok(_) => {
                    // 打标成功但 verify 语义外的意外成功（不应发生）。
                    assert_eq!(
                        meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
                        Some(1536 * 1024)
                    );
                }
            }
        }
    }

    /// 提额落账成功、内核 `set_limit` 失败：必须把 Meta 回滚到旧值，否则
    /// 会出现"Meta 记着大额度、内核仍是小额度"的欠配——虽然写入仍受内核
    /// 保护，但 `GET /quota` 会长期报一个从未生效的额度。
    ///
    /// 不依赖 prjquota：`set_limit` 在普通 tempdir 上必然失败，正是要注入
    /// 的失败点。
    #[test]
    fn raise_rolls_back_meta_when_the_kernel_rejects_the_new_limit() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let data_dir = root_data_dir(OsStr::new("job"), 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap()
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: OsString::from_vec(b"job".to_vec()),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "old-session".into(),
            quota_limit_bytes: Some(1 << 20),
        });
        // 缓存重建要求本地 prepare 证据与 Meta 一致。
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:old-session".into());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        // 配额开启但内核不可用：set_limit 会以 NOT_SUPPORTED 失败。
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 2 << 20,
            capacity_available_bytes: u64::MAX,
        });
        if crate::node::vfs::ownerfs::quota::project_quota_supported(temp.path()) {
            // 本卷真能打标：这条失败分支由 gated 用例覆盖，跳过以免误判。
            return;
        }
        let location = meta.lookup_root(&id).unwrap().unwrap();
        let error = manager
            .update_workspace_quota(&location, 2 << 20)
            .expect_err("the kernel must reject the raise on a volume without prjquota");
        assert!(
            matches!(
                error.code(),
                afs_error::IO_QUOTA_NOT_SUPPORTED | afs_error::IO_QUOTA_UPDATE_FAILED
            ),
            "unexpected failure code {}",
            error.code()
        );
        // Meta 必须回到旧值：落账成功但内核失败的补偿路径。
        assert_eq!(
            meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
            Some(1 << 20),
            "a failed kernel raise must roll the Meta limit back to the old value"
        );
        // 回滚不得把 workspace 移出授权缓存。
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
    }

    /// 降额落账失败：内核已被降到新值、Meta 仍是旧值（内核更低，欠配是安全
    /// 方向），此时应把内核恢复成 Meta 的旧值，并在内核恢复不了时仍然保持
    /// workspace 可用而不是把它封闭。
    #[test]
    fn lower_restores_the_kernel_limit_when_meta_persistence_fails() {
        let Ok(dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            // 需要真实打标才能观察内核限额的前后变化。
            return;
        };
        let base = tempfile::tempdir_in(dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let data_dir = root_data_dir(OsStr::new("job"), 3).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap()
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: OsString::from_vec(b"job".to_vec()),
                epoch: 3,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-3:old-session".into(),
                adopted: false,
            })
            .unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            id: id.clone(),
            epoch: 3,
            home_node_id: "node-a".into(),
            home_session_id: "old-session".into(),
            quota_limit_bytes: Some(1 << 20),
        });
        // 缓存重建要求本地 prepare 证据与 Meta 一致。
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-3:old-session".into());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 4 << 20,
            capacity_available_bytes: u64::MAX,
        });
        let projid = quota::projid_from_epoch(3).unwrap();
        quota::apply_project(&temp.join(data_dir.as_path()), projid).unwrap();
        quota::set_limit(temp, projid, 1 << 20).unwrap();
        let _cleanup = GatedQuotaCleanup {
            volume: temp.to_path_buf(),
            dir: temp.join(data_dir.as_path()),
            projid,
        };
        meta.0.lock().unwrap().fail_update_meta = true;
        let location = meta.lookup_root(&id).unwrap().unwrap();
        manager
            .update_workspace_quota(&location, 512 << 10)
            .expect_err("injected Meta persistence failure must surface");
        // Meta 未落账（旧值），内核已被恢复成同一旧值，两者重新一致。
        assert_eq!(
            meta.lookup_root(&id).unwrap().unwrap().quota_limit_bytes,
            Some(1 << 20)
        );
        assert_eq!(
            quota::read_state(temp, projid).unwrap().limit_bytes,
            1 << 20,
            "a failed decrease must restore the kernel limit to the Meta value"
        );
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
    }

    fn prepared_job(manager: &RootManager, root: &std::path::Path) -> (RootId, std::path::PathBuf) {
        let owner = std::fs::metadata(root).unwrap();
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o700,
                },
            )
            .unwrap();
        let path = root.join(root_data_dir(OsStr::new("job"), 1).unwrap().as_path());
        std::fs::write(path.join("payload"), b"a").unwrap();
        (reservation.id, path)
    }

    #[test]
    fn isolated_epoch_is_not_reopened_and_finishes_after_restart() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        let trash_root = temp.path().join(TRASH_DIR);
        let trash = trash_root.join(trash_name(&id, 1).unwrap().as_path());
        meta.0.lock().unwrap().fail_deactivate = true;
        let error = manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap_err();
        assert_eq!(error.kind(), afs_error::ErrorKind::Unavailable);
        assert!(!path.exists());
        assert!(trash.join("payload").exists());
        assert_eq!(
            std::fs::metadata(&trash_root).unwrap().mode() & 0o777,
            0o700
        );
        assert!(meta.lookup_root(&id).unwrap().is_some());
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
        assert_eq!(
            manager.recover_local_root(&id, 1).unwrap_err().code(),
            afs_error::META_OWNER_ROOT_BUSY
        );
        assert_eq!(manager.collect_trash().unwrap(), 0);
        drop(manager);

        let manager =
            RootManager::open("node-a".into(), "new-session".into(), meta.clone(), disk).unwrap();
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert!(manager.recovered_roots().is_empty());
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(!trash.exists());
    }

    #[test]
    fn isolated_epoch_retry_finishes_without_restart() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let (id, _) = prepared_job(&manager, temp.path());
        let delete = || manager.delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()));
        meta.0.lock().unwrap().fail_deactivate = true;
        assert!(delete().is_err());
        delete().unwrap();
        assert!(meta.lookup_root(&id).unwrap().is_none());
        delete().unwrap();
        assert_eq!(manager.collect_trash().unwrap(), 1);

        let (id, _) = prepared_job(&manager, temp.path());
        meta.0.lock().unwrap().fail_deactivate = true;
        assert!(
            manager
                .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
                .is_err()
        );
        assert_eq!(
            manager.finish_isolated_roots(|_, _| Ok(())).unwrap(),
            vec![(id.clone(), 1)]
        );
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert_eq!(manager.collect_trash().unwrap(), 1);
    }

    #[test]
    fn failed_isolation_keeps_the_workspace_and_its_bind() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        // A dangling trash link keeps the workspace live but fails the isolation step.
        std::os::unix::fs::symlink(temp.path().join("missing"), temp.path().join(TRASH_DIR))
            .unwrap();
        let detached = std::sync::atomic::AtomicBool::new(false);
        assert!(
            manager
                .delete_root_with(
                    &id,
                    Some(1),
                    true,
                    || {
                        detached.store(true, Ordering::SeqCst);
                        Ok(())
                    },
                    || Ok(())
                )
                .is_err()
        );
        assert!(!detached.load(Ordering::SeqCst));
        assert!(path.join("payload").exists());
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
        assert!(meta.lookup_root(&id).unwrap().is_some());
    }

    #[test]
    fn permanent_trash_failure_is_recorded_once_and_cleared_on_success() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open("node-a".into(), "old-session".into(), meta, disk).unwrap();
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let entry = temp
            .path()
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        // Siblings of the too-deep branch are still reclaimed. Create them first
        // and in bulk, so directory order (newest first on tmpfs, hashed on ext4)
        // places some after the deep branch.
        let sibling = entry.join("sibling");
        std::fs::create_dir_all(sibling.join("nested")).unwrap();
        std::fs::write(sibling.join("nested/data"), b"x").unwrap();
        for index in 0..64 {
            std::fs::write(entry.join(format!("file-{index}")), b"x").unwrap();
        }
        let mut deep = entry.clone();
        for _ in 0..260 {
            deep.push("d");
        }
        std::fs::create_dir_all(&deep).unwrap();
        for _ in 0..2 {
            assert_eq!(manager.collect_trash().unwrap(), 0);
            assert_eq!(manager.trash_failures.lock().unwrap().len(), 1);
            assert!(!sibling.exists());
            assert_eq!(std::fs::read_dir(&entry).unwrap().count(), 1);
        }
        for _ in 0..10 {
            std::fs::remove_dir(&deep).unwrap();
            deep.pop();
        }
        assert_eq!(manager.collect_trash().unwrap(), 1);
        assert!(manager.trash_failures.lock().unwrap().is_empty());
        assert!(!entry.exists());
    }

    #[test]
    fn preflight_failure_keeps_workspace_accessible() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        meta.0
            .lock()
            .unwrap()
            .active
            .as_mut()
            .unwrap()
            .home_session_id = "other".into();
        let error = manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert!(path.join("payload").exists());
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
        assert!(meta.lookup_root(&id).unwrap().is_some());
    }

    #[test]
    fn missing_workspace_directories_still_release_the_name() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        let (id, path) = prepared_job(&manager, temp.path());
        std::fs::remove_dir_all(&path).unwrap();
        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
    }

    #[test]
    fn activate_reply_loss_recovers_original_epoch_without_restart() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        meta.0.lock().unwrap().lose_activate_reply = true;
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let owner = std::fs::metadata(temp.path()).unwrap();
        let params = RootCreateParams {
            quota_limit_bytes: None,
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
        };
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let error = manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap_err();
        assert_eq!(error.message(), "injected lost Activate reply");
        assert!(
            manager
                .enter_root(
                    &root_id_from_name(OsStr::new("job")).unwrap(),
                    RootRight::Read
                )
                .is_err()
        );
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        assert!(manager.recover_local_root(&id, 2).is_err());
        assert!(manager.cached_local_roots().unwrap().is_empty());
        manager.recover_local_root(&id, 1).unwrap();
        manager.recover_local_root(&id, 1).unwrap();
        let grant = manager.enter_root(&id, RootRight::Read).unwrap();
        assert_eq!(grant.grant().epoch, 1);
        assert_eq!(grant.grant().home_session_id, "old-session");
    }

    #[test]
    fn activate_reply_loss_keeps_catalog_for_recovery() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        meta.0.lock().unwrap().lose_activate_reply = true;
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let owner = std::fs::metadata(temp.path()).unwrap();
        let params = RootCreateParams {
            quota_limit_bytes: None,
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
        };
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let error = manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap_err();
        assert_eq!(error.message(), "injected lost Activate reply");
        assert!(
            manager
                .enter_root(
                    &root_id_from_name(OsStr::new("job")).unwrap(),
                    RootRight::Read
                )
                .is_err()
        );
        drop(manager);

        let recovered =
            RootManager::open("node-a".into(), "new-session".into(), meta, disk).unwrap();
        let root = recovered
            .enter_root(
                &root_id_from_name(OsStr::new("job")).unwrap(),
                RootRight::Read,
            )
            .unwrap();
        assert_eq!(root.grant().home_session_id, "new-session");
    }

    /// §5.6 兑现：存量纳管豁免容量准入。卷已无可留空间（Meta 注入容量拒绝）
    /// 时，纳管仍须成功——目录承载既有业务数据，拒绝只会让它直接不可用；
    /// Meta 侧以 adopted=true 跳过容量条件，仅记录超线观测日志。豁免不得
    /// 外溢到新建：同卷 create 仍返回容量错误，纳管根与存量数据不受影响。
    #[test]
    fn adopt_skips_capacity_admission_while_creation_stays_guarded() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.path().join("alice")).unwrap();
        std::fs::write(temp.path().join("alice/marker.txt"), b"old").unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        meta.0.lock().unwrap().fail_activate_capacity = true;

        // 纳管成功：预留被消费、Meta 有 active 根、catalog 有记录。
        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1);
        assert_eq!(summary.failed, 0);
        let id = root_id_from_name(OsStr::new("alice")).unwrap();
        {
            let state = meta.0.lock().unwrap();
            assert!(
                state.pending.is_none(),
                "successful adoption must consume the reservation"
            );
            assert!(
                state.active.as_ref().is_some_and(|active| active.id == id),
                "adopted root must be active in Meta"
            );
        }
        assert!(manager.catalog.lookup_root(&id).unwrap().is_some());
        // 存量数据原地完整保留。
        assert_eq!(
            std::fs::read(temp.path().join("alice/marker.txt")).unwrap(),
            b"old"
        );

        // 新建仍受容量线约束：纳管豁免不外溢到 create。
        let owner = std::fs::metadata(temp.path()).unwrap();
        let params = RootCreateParams {
            quota_limit_bytes: None,
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
        };
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let error = manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
        // 纳管根与存量数据不受后续新建拒绝影响。
        assert!(meta.lookup_root(&id).unwrap().is_some());
        assert_eq!(
            std::fs::read(temp.path().join("alice/marker.txt")).unwrap(),
            b"old"
        );
    }

    /// §5.6 兑现：Create 激活被容量准入确定性拒绝时，prepare 落下的半状态
    /// （自建目录、catalog 记录、悬挂预留）必须当场全部回收——空目录一并
    /// 移除，防止下次启动扫描把孤儿目录纳管成幽灵 workspace；腾出容量后
    /// 同会话重试创建成功。
    #[test]
    fn create_capacity_rejection_rolls_back_prepared_state_for_retry() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        meta.0.lock().unwrap().fail_activate_capacity = true;
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let owner = std::fs::metadata(temp.path()).unwrap();
        let params = RootCreateParams {
            quota_limit_bytes: None,
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
        };
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let data_dir = root_data_dir(OsStr::new("job"), reservation.epoch).unwrap();
        let error = manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
        {
            let state = meta.0.lock().unwrap();
            assert!(
                state.pending.is_none(),
                "capacity rejection must abort the reservation"
            );
            assert!(state.active.is_none());
        }
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        // 本次自建的空目录已移除：不留孤儿目录供启动扫描纳管成幽灵根。
        assert!(disk.metadata(&data_dir).is_err());

        // 容量回升（拒绝解除）后同会话重试：重新预留、重新准备、激活成功。
        meta.0.lock().unwrap().fail_activate_capacity = false;
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap();
        assert!(meta.lookup_root(&id).unwrap().is_some());
        assert!(manager.enter_root(&id, RootRight::Read).is_ok());
    }

    /// §5.6 兑现：容量拒绝的补偿只回收本次自建的目录。Create 复用的既有
    /// 空目录（`created_now == false`）与纳管目录一样承载现场，补偿只摘账、
    /// 撤销预留并清掉 prepared 记录，绝不 rmdir。
    #[test]
    fn create_capacity_rejection_keeps_a_reused_directory() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        meta.0.lock().unwrap().fail_activate_capacity = true;
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let owner = std::fs::metadata(temp.path()).unwrap();
        let params = RootCreateParams {
            quota_limit_bytes: None,
            name: b"job".to_vec(),
            uid: owner.uid(),
            gid: owner.gid(),
            mode: 0o700,
        };
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        let data_dir = root_data_dir(OsStr::new("job"), 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let error = manager
            .prepare_owner_root("node-a", &reservation, &params)
            .unwrap_err();
        assert_eq!(error.code(), afs_error::META_OWNER_QUOTA_CAPACITY);
        assert!(meta.0.lock().unwrap().pending.is_none());
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        // 复用目录不是本次自建：补偿绝不删除。
        assert!(disk.metadata(&data_dir).unwrap().is_dir());
    }

    #[test]
    fn startup_finishes_cleanup_after_abort_commit() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id,
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);
        let manager =
            RootManager::open("node-a".into(), "new-session".into(), meta, disk.clone()).unwrap();
        assert!(manager.cached_local_roots().unwrap().is_empty());
        // 业务目录原地保留（D-4），启动清理不得 rmdir。
        assert!(disk.metadata(&data_dir).is_ok());
    }

    /// Meta 已经忘记某个 root 时，启动 reconcile 只丢弃 catalog 记录，
    /// 绝不 rmdir 原生命名目录；目录因此能在同一次启动里被纳管扫描接管。
    #[test]
    fn startup_releases_catalog_entry_and_keeps_native_dir_for_adoption() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let payload = temp.path().join(data_dir.as_path()).join("payload");
        std::fs::write(&payload, b"business data").unwrap();

        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        // Meta 侧 active 为空：这条 catalog 记录已经是幽灵条目。
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert!(manager.cached_local_roots().unwrap().is_empty());
        // 目录与内容原地保留：启动清理不得 rmdir 原生命名目录。
        assert_eq!(std::fs::read(&payload).unwrap(), b"business data");

        // 记录被丢弃，这个名字不再被幽灵记录锁在纳管之外。
        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
        drop(locked);

        // 同一次启动的纳管扫描可以接管它，数据不被搬动。
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let summary = manager.adopt_pre_existing_roots();
        assert_eq!(summary.adopted, 1);
        assert_eq!(summary.failed, 0);
        assert_eq!(std::fs::read(&payload).unwrap(), b"business data");
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
    }

    #[test]
    fn fenced_nonempty_epoch_blocks_recreation_without_deleting_data() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let old_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&old_dir, 0o700).unwrap();
        let payload = temp.path().join(old_dir.as_path()).join("payload");
        std::fs::write(&payload, b"old data").unwrap();
        let mut deep = temp.path().join(old_dir.as_path());
        for _ in 0..260 {
            deep = deep.join("d");
            std::fs::create_dir(&deep).unwrap();
        }
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: old_dir.clone(),
                local_prepare_id: "prepare-1:old-session".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let mut reservation = manager.reserve_workspace(name).unwrap();
        reservation.epoch = 2;
        meta.0.lock().unwrap().pending = Some(reservation.clone());
        let owner = std::fs::metadata(temp.path()).unwrap();
        let error = manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o700,
                },
            )
            .unwrap_err();
        // 原生命名下旧代次目录仍占用 `<name>`：创建必须失败而不是清空，
        // 因为无法证明这些内容是「可丢弃的旧准备」（见设计文档 §14 已知残留）。
        assert_eq!(error.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);
        assert!(manager.enter_root(&id, RootRight::Read).is_err());
        assert_eq!(std::fs::read(&payload).unwrap(), b"old data");
        assert!(deep.is_dir());
        assert!(
            disk.metadata(&root_data_dir(name, 2).unwrap())
                .unwrap()
                .is_dir()
        );
    }

    /// 纳管中途取消后，catalog 里残留的准备记录 + 目录里的原有业务数据，不能被
    /// 同名新建「顺便接管」：旧记录只证明曾有一轮准备，不证明数据属于新
    /// workspace。创建必须 fail-closed，数据与目录权限原样保留。
    #[test]
    fn create_fails_closed_on_data_left_by_a_cancelled_adoption() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("alice");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o750).unwrap();
        let payload = temp.path().join(data_dir.as_path()).join("report");
        std::fs::write(&payload, b"alice data").unwrap();

        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        // 模拟「纳管中途取消」的现场：本地留着 epoch-1 的准备记录。
        manager
            .catalog
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "adopt-1:old-session".into(),
                adopted: true,
            })
            .unwrap();
        let mut reservation = manager.reserve_workspace(name).unwrap();
        reservation.epoch = 2;
        meta.0.lock().unwrap().pending = Some(reservation.clone());
        let owner = std::fs::metadata(temp.path()).unwrap();
        let error = manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"alice".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o777,
                },
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);
        assert_eq!(std::fs::read(&payload).unwrap(), b"alice data");
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::metadata(temp.path().join(data_dir.as_path()))
                .unwrap()
                .mode()
                & 0o7777,
            0o750,
            "a failed create must not loosen the directory's permissions"
        );
        // Meta 侧未激活，残留的旧记录被 retire，不留下新证据。
        assert!(meta.0.lock().unwrap().active.is_none());
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
    }

    /// 同 epoch 的纳管中断现场：纳管与 Create 的 intent 同格式，同会话重预留
    /// 拿回同一条预留（Meta 幂等），复用分支必须按来源拒绝——Create 不得接管
    /// adopted 记录，现场留给启动扫描闭环。
    #[test]
    fn create_fails_closed_on_a_same_epoch_adopted_preparation() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("alice");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o750).unwrap();
        let payload = temp.path().join(data_dir.as_path()).join("report");
        std::fs::write(&payload, b"alice data").unwrap();

        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let reservation = manager.reserve_workspace(name).unwrap();
        meta.0.lock().unwrap().pending = Some(reservation.clone());
        manager
            .catalog
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: reservation.epoch,
                data_dir: data_dir.clone(),
                local_prepare_id: format!("{}:{}", reservation.prepare_token, "old-session"),
                adopted: true,
            })
            .unwrap();
        let owner = std::fs::metadata(temp.path()).unwrap();
        let error = manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"alice".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o777,
                },
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_INVALID_GRANT);
        assert!(error.message().contains("adopted"), "{error}");
        assert_eq!(std::fs::read(&payload).unwrap(), b"alice data");
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::metadata(temp.path().join(data_dir.as_path()))
                .unwrap()
                .mode()
                & 0o7777,
            0o750,
            "a refused create must not loosen the directory's permissions"
        );
        // 复用分支不清现场：中断纳管的记录留给启动扫描闭环。
        let record = manager.catalog.lookup_root(&id).unwrap().unwrap();
        assert!(record.adopted);
        assert!(meta.0.lock().unwrap().active.is_none());
    }

    /// 启动扫描特意保留的原生空目录（例：D-4 启动清理不再 rmdir），同名新建必须
    /// 原地复用：不得删除重建——名字没变但 inode 已换。复用只承诺 inode；目录
    /// 身份（uid/gid/mode）与全新创建一样跟随请求参数重写，属性不同也照样通过。
    #[test]
    fn create_reuses_a_retained_empty_native_directory_in_place() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o751).unwrap();
        use std::os::unix::fs::MetadataExt;
        let before = std::fs::metadata(temp.path().join(data_dir.as_path())).unwrap();
        assert_ne!(
            before.mode() & 0o7777,
            0o750,
            "precondition: the retained attributes must differ from the request"
        );

        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let reservation = manager.reserve_workspace(name).unwrap();
        meta.0.lock().unwrap().pending = Some(reservation.clone());
        let owner = std::fs::metadata(temp.path()).unwrap();
        manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o750,
                },
            )
            .unwrap();

        let after = std::fs::metadata(temp.path().join(data_dir.as_path())).unwrap();
        assert_eq!(
            before.ino(),
            after.ino(),
            "creation must keep the retained directory instead of replacing it"
        );
        // 只承诺 inode：身份按请求参数重写，属性漂移由 create 请求解释。
        assert_eq!(after.mode() & 0o7777, 0o750);
    }

    #[test]
    fn active_meta_root_without_catalog_fails_closed() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: root_id_from_name(OsStr::new("job")).unwrap(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "old-session".into(),
        });
        assert!(RootManager::open("node-a".into(), "new-session".into(), meta, disk).is_err());
    }

    #[test]
    fn pending_root_with_unexpected_file_retains_data_and_starts() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let reservation = meta
            .reserve_root(&root_id_from_name(name).unwrap(), "old-intent", false)
            .unwrap();
        let dir = pending_data_dir(&reservation).unwrap();
        disk.mkdir(&dir, 0o700).unwrap();
        let file = dir.join_component(OsStr::new("unexpected.txt")).unwrap();
        std::fs::write(temp.path().join(file.as_path()), b"keep me").unwrap();
        // D-4：启动清理只 warn，不再 rmdir，也不再因非空目录导致启动失败。
        let manager = RootManager::open("node-a".into(), "new-session".into(), meta.clone(), disk)
            .expect("startup must not fail on unexpected pending data");
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(meta.0.lock().unwrap().pending.is_none());
        assert_eq!(
            std::fs::read(temp.path().join(file.as_path())).unwrap(),
            b"keep me"
        );
    }

    #[test]
    fn delete_root_removes_cache_meta_catalog_and_physical_dir() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        // 启动恢复后 root 进入缓存。
        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);

        // 校验时的 epoch 与锁内的 catalog 不一致（同名已重建）：不执行任何步骤，
        // 调用方的步骤（卸载 bind 等）也不执行。
        let err = manager
            .delete_root_with(
                &id,
                Some(2),
                false,
                || panic!("before must not run for a recreated root"),
                || panic!("after must not run for a recreated root"),
            )
            .unwrap_err();
        assert_eq!(err.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert!(manager.has_active_local_root(&id));
        assert!(meta.0.lock().unwrap().active.is_some());
        assert!(disk.metadata(&data_dir).is_ok());

        // 两个步骤都在 workspace 锁内执行：before 时 root 已封闭准入但仍待在缓存中，
        // after 时已全部删除。
        let steps = std::cell::RefCell::new(Vec::new());
        manager
            .delete_root_with(
                &id,
                Some(1),
                false,
                || {
                    assert!(manager.workspace_lock(&id).unwrap().try_lock().is_err());
                    assert!(!manager.has_active_local_root(&id));
                    assert!(manager.local_root_data_dir(&id).unwrap().is_some());
                    steps.borrow_mut().push("before");
                    Ok(())
                },
                || {
                    assert!(manager.workspace_lock(&id).unwrap().try_lock().is_err());
                    assert!(manager.cached_local_roots().unwrap().is_empty());
                    assert!(manager.local_root_data_dir(&id).unwrap().is_none());
                    assert!(meta.0.lock().unwrap().active.is_none());
                    steps.borrow_mut().push("after");
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(*steps.borrow(), ["before", "after"]);

        // 1. 缓存已移除。
        assert!(manager.cached_local_roots().unwrap().is_empty());
        // 2. Meta active 已清除。
        assert!(meta.0.lock().unwrap().active.is_none());
        // 3. 物理目录已删除。
        assert!(disk.metadata(&data_dir).is_err());

        // 4. 并发 rmdir 线性化：第二次调用返回 NOT_FOUND（FUSE 层映射为 ENOENT）。
        let err = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(err.code(), afs_error::NODE_VFS_NOT_FOUND);

        // 5. catalog 无记录（manager 持有独占锁，先释放再验证）。
        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
    }

    #[test]
    fn startup_cleans_zombie_root_with_missing_physical_dir() {
        for session in ["session-a", "session-b"] {
            let temp = tempfile::tempdir().unwrap();
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let meta = Arc::new(RecoveryMeta::default());
            let name = OsStr::new("job");
            let id = root_id_from_name(name).unwrap();
            let data_dir = root_data_dir(name, 1).unwrap();
            // catalog 持久化要求 data_dir 存在：先建目录，持久化后再删除，
            // 构造"目录已被删除但 catalog/Meta 仍记录"的 zombie root。
            disk.mkdir(&data_dir, 0o700).unwrap();
            disk.sync_root().unwrap();
            meta.0.lock().unwrap().active = Some(RootLocation {
                quota_limit_bytes: None,
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "session-a".into(),
            });
            meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
            let catalog = LocalFsRootCatalog::new(disk.clone());
            let locked = catalog.lock_and_open().unwrap();
            locked
                .persist_prepared_root(&LocalRootRecord {
                    id: id.clone(),
                    name: name.into(),
                    epoch: 1,
                    data_dir: data_dir.clone(),
                    local_prepare_id: "prepare-1:session-a".into(),
                    adopted: false,
                })
                .unwrap();
            drop(locked);
            disk.remove_dir(&data_dir).unwrap();

            // 启动不再失败：zombie 被 deactivate + 清 catalog。
            let manager =
                RootManager::open("node-a".into(), session.into(), meta.clone(), disk.clone())
                    .unwrap();
            assert!(manager.cached_local_roots().unwrap().is_empty());
            assert!(meta.0.lock().unwrap().active.is_none());
            // catalog 无记录（manager 持有独占锁，先释放再验证）。
            drop(manager);
            let locked = LocalFsRootCatalog::new(disk.clone())
                .lock_and_open()
                .unwrap();
            assert!(locked.scan_roots().unwrap().is_empty());
        }
    }

    /// 物理目录判空失败是 rmdir 的预期失败：不改变已有状态，Meta、catalog、
    /// 缓存和目录都保留，授权恢复可用，清空后重试可以删除。
    #[test]
    fn delete_root_rolls_back_when_physical_dir_not_empty() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);

        // 制造非空目录：删除必然 ENOTEMPTY。
        std::fs::write(temp.path().join(data_dir.as_path()).join("payload"), b"x").unwrap();

        // 失败发生在决策点：Meta 未下线、缓存未移除、授权恢复。
        let err = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(err.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);
        assert!(meta.0.lock().unwrap().active.is_some());
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        assert!(manager.enter_root(&id, RootRight::Lookup).is_ok());
        assert!(temp.path().join(data_dir.as_path()).exists());

        // catalog 记录同样保留。
        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert_eq!(locked.scan_roots().unwrap().len(), 1);
        drop(locked);

        // 写入方退出后重试，删除完成。
        std::fs::remove_file(temp.path().join(data_dir.as_path()).join("payload")).unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.delete_root(&id, None).unwrap();
        assert!(!temp.path().join(data_dir.as_path()).exists());
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(meta.0.lock().unwrap().active.is_none());

        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
    }

    /// B2 回归：摘账失败与 remove_dir 失败同等回滚——不留"卡在 Deleting、
    /// enter_root 被拒"的死 workspace。用 unix domain socket 顶替业务目录，
    /// open(2) 对 socket 返回 ENXIO，摘账第一步 fsxattr 读取必然失败。
    /// 修复前摘账错误直接上抛，相位停在 Deleting。
    #[test]
    fn delete_root_rolls_back_when_quota_release_fails() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: Some(1 << 20),
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);

        // 顶替业务目录：摘账必然失败，且失败点是 IO_OTHER 而非配额语义。
        std::fs::remove_dir(temp.path().join(data_dir.as_path())).unwrap();
        let socket =
            std::os::unix::net::UnixListener::bind(temp.path().join(data_dir.as_path())).unwrap();

        let err = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(err.code(), afs_error::IO_OTHER);
        // 回滚生效：Meta 未下线、缓存保留、授权恢复可用。
        assert!(meta.0.lock().unwrap().active.is_some());
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        assert!(manager.enter_root(&id, RootRight::Lookup).is_ok());

        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert_eq!(locked.scan_roots().unwrap().len(), 1);
        drop(locked);

        // 排除阻塞后重试，删除完成。重建业务目录：启动 reconcile 会把物理
        // 目录缺失的 root 当 zombie 清掉，这里保持目录在位以走真实删除路径
        // （无 projid → 不摘账，remove_dir 成功）。
        drop(socket);
        std::fs::remove_file(temp.path().join(data_dir.as_path())).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.delete_root(&id, None).unwrap();
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(meta.0.lock().unwrap().active.is_none());
    }

    /// N1 回归：remove_dir 失败且配额补偿失败（tempdir 无 prjquota，门禁
    /// 不可执行）时，准入必须先被封闭——修复前先 rollback_delete 再补偿，
    /// 补偿一失败就已经放行了无配额可写的 workspace。封闭后（相位置
    /// Invalid）enter_root 被拒；排除失败条件后重试删除仍收敛。
    #[test]
    fn delete_root_fences_admission_when_quota_restore_fails() {
        if quota::project_quota_supported(&std::env::temp_dir()) {
            // prjquota 宿主上门禁可执行、补偿会成功，该场景由 gated 的
            // delete_root_restores_quota_when_remove_dir_fails 覆盖。
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: Some(1 << 20),
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        std::fs::write(temp.path().join(data_dir.as_path()).join("payload"), b"x").unwrap();

        // remove_dir ENOTEMPTY → 补偿在 tempdir 上必然失败 → 上抛
        // IO_QUOTA_UPDATE_FAILED，且准入被封闭（不恢复 Active）。
        let err = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(err.code(), afs_error::IO_QUOTA_UPDATE_FAILED);
        assert!(manager.enter_root(&id, RootRight::Lookup).is_err());
        assert!(meta.0.lock().unwrap().active.is_some());
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);

        // 封闭不影响删除收敛：排除非空条件后重试删除照常完成。
        std::fs::remove_file(temp.path().join(data_dir.as_path()).join("payload")).unwrap();
        manager.delete_root(&id, None).unwrap();
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(meta.0.lock().unwrap().active.is_none());
        assert!(!temp.path().join(data_dir.as_path()).exists());
    }

    /// B1 回归（gated prjquota 卷）：已摘账后 remove_dir 失败（非空目录
    /// ENOTEMPTY）回滚时，必须重放门禁恢复刚摘除的配额——回滚后的
    /// workspace 仍然受限。需要 `AFS_QUOTA_TEST_DIR`（真机 prjquota 卷）。
    #[test]
    fn delete_root_restores_quota_when_remove_dir_fails_on_quota_volume() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            // 普通 tempdir 无法真实打标，交给 gated 环境验证。
            return;
        };
        let base = tempfile::tempdir_in(quota_dir).unwrap();
        let temp = base.path();
        let disk = Arc::new(LocalFs::open(temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        // epoch 2：projid 100001，与 adopt 纳管用例（epoch 1 → 100000）
        // 在共享 gated 卷上互不干扰（m7）。
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 2).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: Some(1 << 20),
            id: id.clone(),
            epoch: 2,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-2:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 2,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-2:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);

        // 手工打标 + 设额（模拟已纳管），确认门禁在账。
        let workspace_path = temp.join(data_dir.as_path());
        let projid = quota::projid_from_epoch(2).unwrap();
        quota::apply_project(&workspace_path, projid).unwrap();
        quota::set_limit(temp, projid, 1 << 20).unwrap();
        quota::verify(&workspace_path, projid, 1 << 20).unwrap();

        // 非空目录：remove_dir 必然 ENOTEMPTY，回滚必须补偿配额。
        std::fs::write(workspace_path.join("payload"), b"x").unwrap();
        let err = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(err.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);

        // 补偿生效：内核账面 limit 恢复，workspace 可用且仍然受限。
        let state = quota::read_state(temp, projid).unwrap();
        assert_eq!(state.limit_bytes, 1 << 20);
        assert!(manager.enter_root(&id, RootRight::Lookup).is_ok());

        // 清理打标与配额，交还干净的卷。
        quota::zero_limit(temp, projid).unwrap();
        quota::strip_project(&workspace_path).unwrap();
        std::fs::remove_file(workspace_path.join("payload")).unwrap();
    }

    /// 删除期间收到 Meta 撤销：回滚不能把已撤销的授权恢复成可用。
    #[test]
    fn delete_rollback_keeps_grant_revoked_during_delete_invalid() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);
        std::fs::write(temp.path().join(data_dir.as_path()).join("payload"), b"x").unwrap();

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        let revocation = HomeRootRevocation {
            command_id: "cmd-during-delete".into(),
            root_id: id.clone(),
            root_epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
            access_generation: 1,
        };
        let err = manager
            .delete_root_with(
                &id,
                None,
                false,
                || {
                    assert!(manager.revoke_matching_home(&revocation).unwrap());
                    Ok(())
                },
                || Ok(()),
            )
            .unwrap_err();
        assert_eq!(err.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);
        assert!(!manager.has_active_local_root(&id));
        let error = manager
            .enter_root(&id, RootRight::Lookup)
            .err()
            .expect("revoked grant must stay unusable");
        assert_eq!(error.code(), afs_error::NODE_OWNER_GRANT_UNAVAILABLE);
        assert!(meta.0.lock().unwrap().active.is_some());
        assert!(temp.path().join(data_dir.as_path()).exists());
    }

    fn write_legacy_record(disk: &LocalFs, name: &str) -> (RootId, StoragePath, String) {
        let id = root_id_from_name(OsStr::new(name)).unwrap();
        let path = trash_name(&id, 1).unwrap();
        let prepare_id = "prepare-1:session-a".to_owned();
        let catalog = disk.root_path().join(".ownerfs-roots");
        std::fs::create_dir_all(&catalog).unwrap();
        let record = serde_json::json!({
            "version": crate::format::version::OWNERFS_ROOT_RECORD,
            "root_id": id.0,
            "name_hex": &id.0["root-".len()..],
            "epoch": 1,
            "data_dir": path.as_path(),
            "local_prepare_id": prepare_id,
        });
        std::fs::write(catalog.join(format!("{}.json", id.0)), record.to_string()).unwrap();
        (id, path, prepare_id)
    }

    #[test]
    fn legacy_workspace_recursive_delete_uses_original_directory() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let (id, path, prepare_id) = write_legacy_record(&disk, "workspace");
        disk.mkdir(&path, 0o700).unwrap();
        let payload = temp.path().join(path.as_path()).join("payload");
        std::fs::write(&payload, b"old payload").unwrap();
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                quota_limit_bytes: None,
                id: id.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "session-a".into(),
            });
            state.active_prepare_id = Some(prepare_id);
        }
        let manager =
            RootManager::open("node-a".into(), "session-b".into(), meta.clone(), disk).unwrap();
        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        assert!(!payload.exists());
        assert_eq!(
            std::fs::read(manager.trash_path().join(path.as_path()).join("payload")).unwrap(),
            b"old payload"
        );
        assert!(meta.lookup_root(&id).unwrap().is_none());
        assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        let reservation = RootReservation {
            id: id.clone(),
            epoch: 2,
            home_node_id: "node-a".into(),
            session_id: "session-b".into(),
            create_intent_id: "new intent".into(),
            prepare_token: "prepare-2".into(),
            requester_node_id: "node-a".into(),
            requester_session_id: "session-b".into(),
        };
        let params = RootCreateParams {
            quota_limit_bytes: None,
            name: b"workspace".to_vec(),
            uid: std::fs::metadata(temp.path()).unwrap().uid(),
            gid: std::fs::metadata(temp.path()).unwrap().gid(),
            mode: 0o700,
        };
        let prepared = manager
            .prepare_local_root(&reservation, PrepareMode::Create(&params))
            .unwrap();
        assert_eq!(
            prepared.data_dir().as_path(),
            std::path::Path::new("workspace")
        );
        let error = manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
        assert!(temp.path().join("workspace").is_dir());
    }

    #[test]
    fn legacy_workspace_residue_does_not_block_healthy_home() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let (deleted, _, _) = write_legacy_record(&disk, "deleted");
        let (orphan, orphan_dir, _) = write_legacy_record(&disk, "orphan");
        disk.mkdir(&orphan_dir, 0o700).unwrap();
        let canary = temp.path().join(orphan_dir.as_path()).join("payload");
        std::fs::write(&canary, b"retain ambiguous data").unwrap();
        let (healthy, healthy_dir, prepare_id) = write_legacy_record(&disk, "healthy");
        disk.mkdir(&healthy_dir, 0o700).unwrap();
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                quota_limit_bytes: None,
                id: healthy.clone(),
                epoch: 1,
                home_node_id: "node-a".into(),
                home_session_id: "session-a".into(),
            });
            state.active_prepare_id = Some(prepare_id);
        }
        let manager = RootManager::open("node-a".into(), "session-b".into(), meta, disk).unwrap();
        assert!(manager.has_active_local_root(&healthy));
        assert_eq!(manager.outlet_root_layout(&healthy, 1).unwrap(), Some(true));
        assert!(manager.catalog.lookup_root(&deleted).unwrap().is_none());
        assert!(manager.catalog.lookup_root(&orphan).unwrap().is_some());
        assert!(manager.recover_local_root(&orphan, 1).is_err());
        assert_eq!(manager.outlet_root_layout(&orphan, 1).unwrap(), None);
        assert!(
            !manager
                .adopt_entry(
                    orphan_dir.as_path().as_os_str(),
                    std::fs::metadata(&canary).unwrap().dev()
                )
                .unwrap()
        );
        assert_eq!(std::fs::read(canary).unwrap(), b"retain ambiguous data");
    }

    #[test]
    fn legacy_startup_cleanup_retries_isolated_and_missing_roots() {
        for isolated in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
            let meta = Arc::new(RecoveryMeta::default());
            let (id, path, prepare_id) = write_legacy_record(&disk, "workspace");
            if isolated {
                std::fs::create_dir_all(temp.path().join(TRASH_DIR).join(path.as_path())).unwrap();
            }
            {
                let mut state = meta.0.lock().unwrap();
                state.active = Some(RootLocation {
                    quota_limit_bytes: None,
                    id: id.clone(),
                    epoch: 1,
                    home_node_id: "node-a".into(),
                    home_session_id: "session-a".into(),
                });
                state.active_prepare_id = Some(prepare_id);
                state.timeout_deactivate = true;
            }
            let manager =
                RootManager::open("node-a".into(), "session-b".into(), meta.clone(), disk).unwrap();

            assert!(meta.lookup_root(&id).unwrap().is_some());
            assert!(manager.catalog.lookup_root(&id).unwrap().is_some());
            assert_eq!(manager.outlet_root_layout(&id, 1).unwrap(), None);
            assert!(manager.recover_local_root(&id, 1).is_err());
            assert_eq!(
                manager.finish_isolated_roots(|_, _| Ok(())).unwrap(),
                vec![(id.clone(), 1)],
            );
            assert!(meta.lookup_root(&id).unwrap().is_none());
            assert!(manager.catalog.lookup_root(&id).unwrap().is_none());
        }
    }

    /// 物理目录删除成功、Meta 下线失败：数据已删，不回滚，保持 catalog 与缓存，
    /// 由启动 reconcile 的 zombie 检测完成下线。
    #[test]
    fn delete_root_waits_for_startup_reconcile_when_meta_deactivate_fails() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        meta.0.lock().unwrap().fail_deactivate = true;

        let err = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(err.code(), afs_error::NODE_OWNER_INVALID_GRANT);
        // 数据已删：不再回滚，缓存保留但拒绝新准入。
        assert!(!temp.path().join(data_dir.as_path()).exists());
        assert!(meta.0.lock().unwrap().active.is_some());
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
        assert!(!manager.has_active_local_root(&id));

        // catalog 记录保留，作为启动 reconcile 的输入。
        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert_eq!(locked.scan_roots().unwrap().len(), 1);
        drop(locked);

        // 重启后 zombie 检测补完下线。
        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(meta.0.lock().unwrap().active.is_none());

        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
    }

    /// Meta 已提交下线但回包丢失：lookup 确认记录已不在，删除按成功收敛。
    #[test]
    fn delete_root_treats_lost_deactivate_reply_as_deactivated() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        meta.0.lock().unwrap().lose_deactivate_reply = true;

        manager.delete_root(&id, None).unwrap();
        assert!(!temp.path().join(data_dir.as_path()).exists());
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(meta.0.lock().unwrap().active.is_none());

        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
    }

    /// Meta 上的名字已被新代次取代：epoch 1 的下线失败于 identity mismatch，
    /// lookup 看到更新的 epoch 后按已下线处理，不触碰新代次。
    #[test]
    fn delete_root_treats_newer_meta_epoch_as_deactivated() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 2,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });

        manager.delete_root(&id, None).unwrap();
        assert!(!temp.path().join(data_dir.as_path()).exists());
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert_eq!(
            meta.0
                .lock()
                .unwrap()
                .active
                .as_ref()
                .map(|location| location.epoch),
            Some(2)
        );

        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
    }

    /// H19：物理删除成功后，catalog 条目应与目录一同消失，不残留待回收项。
    #[test]
    fn delete_root_drains_catalog_when_dir_removed() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("clean");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        drop(locked);

        let manager = RootManager::open(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        manager.delete_root(&id, None).unwrap();
        assert!(!temp.path().join(data_dir.as_path()).exists());
        assert!(meta.0.lock().unwrap().active.is_none());

        drop(manager);
        let locked = LocalFsRootCatalog::new(disk.clone())
            .lock_and_open()
            .unwrap();
        assert!(locked.scan_roots().unwrap().is_empty());
    }

    /// 复现 `LocalFsRootCatalog::remove_prepared_root` 的失败形状：记录文件已经
    /// 删掉，紧随其后的目录 fsync 返回错误。
    struct RemoveThenFailCatalog {
        inner: Box<dyn LockedLocalRootCatalog>,
    }

    impl LockedLocalRootCatalog for RemoveThenFailCatalog {
        fn persist_prepared_root(&self, record: &LocalRootRecord) -> Result<()> {
            self.inner.persist_prepared_root(record)
        }

        fn remove_prepared_root(&self, record: &LocalRootRecord) -> Result<()> {
            self.inner.remove_prepared_root(record)?;
            Err(Error::from(std::io::Error::other(
                "injected catalog fsync failure",
            )))
        }

        fn scan_roots(&self) -> Result<Vec<LocalRootRecord>> {
            self.inner.scan_roots()
        }

        fn lookup_root(&self, id: &RootId) -> Result<Option<LocalRootRecord>> {
            self.inner.lookup_root(id)
        }
    }

    /// Meta 下线即删除达成：catalog 清理失败不能把缓存条目留下，否则重试删除
    /// 永远停在 catalog 查找、同名重建又被 "root is already cached" 挡住，只能重启。
    #[test]
    fn delete_root_succeeds_when_catalog_cleanup_fails() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, 1).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: None,
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some("prepare-1:session-a".into());
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch: 1,
                data_dir: data_dir.clone(),
                local_prepare_id: "prepare-1:session-a".into(),
                adopted: false,
            })
            .unwrap();
        let manager = RootManager::open_with_catalog(
            "node-a".into(),
            "session-a".into(),
            meta.clone(),
            disk.clone(),
            Box::new(RemoveThenFailCatalog { inner: locked }),
        )
        .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);

        // 删除达成：目录与 Meta 记录都已消失，catalog 清理失败只告警。
        manager.delete_root(&id, None).unwrap();
        assert!(!temp.path().join(data_dir.as_path()).exists());
        assert!(meta.0.lock().unwrap().active.is_none());
        assert!(manager.cached_local_roots().unwrap().is_empty());
        assert!(manager.local_root_data_dir(&id).unwrap().is_none());

        // 名字不再被缓存挡住：同一 root_id 的新一代可以重新进入缓存。
        let next_dir = root_data_dir(name, 2).unwrap();
        disk.mkdir(&next_dir, 0o700).unwrap();
        manager
            .cache_local_root(
                &LocalRootRecord {
                    id: id.clone(),
                    name: name.into(),
                    epoch: 2,
                    data_dir: next_dir,
                    local_prepare_id: "prepare-2:session-a".into(),
                    adopted: false,
                },
                RootGrant {
                    id: id.clone(),
                    epoch: 2,
                    home_node_id: "node-a".into(),
                    home_session_id: "session-a".into(),
                    holder_node_id: "node-a".into(),
                    session_id: "session-a".into(),
                    access_generation: 1,
                    rights: vec![RootRight::Lookup],
                    fencing_token: "token".into(),
                },
            )
            .unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 1);
    }

    /// 摘账归属只认持久记录：Meta 该代次有 `quota_limit_bytes` 才算“我们的”；
    /// 查不到（记录已注销或暂时不可达）时退回派生值判定，绝不因为一次 RPC
    /// 失败就把目录当成外部项目号，也绝不因此阻塞删除。
    #[test]
    fn release_claim_only_trusts_the_recorded_generation() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager =
            RootManager::open("node-a".into(), "session-a".into(), meta.clone(), disk).unwrap();
        let id = root_id_from_name(OsStr::new("job")).unwrap();
        assert_eq!(manager.release_claim(&id, 1), quota::ReleaseClaim::Maybe);
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: Some(1 << 20),
            id: id.clone(),
            epoch: 1,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        assert_eq!(manager.release_claim(&id, 1), quota::ReleaseClaim::Ours);
        // 记录属于另一代：不能拿来给这一代背书。
        assert_eq!(manager.release_claim(&id, 2), quota::ReleaseClaim::Maybe);
        meta.0.lock().unwrap().fail_lookup = Some(id.clone());
        assert_eq!(manager.release_claim(&id, 1), quota::ReleaseClaim::Maybe);
    }

    /// P1 回归（gated 真实 project 文件系统）：配额关闭的默认部署下，
    /// workspace 从父目录继承了外部 project 号。删除不得校验、剥离或
    /// 清零它——目录非空让 remove_dir 失败回滚，才能断言 xattr 原样；
    /// 清空后删除必须成功。
    #[test]
    fn delete_keeps_a_foreign_project_id_intact() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            // 普通 tempdir 没有 project 特性，构造不出外部项目号。
            return;
        };
        let (manager, id, path, temp) = foreign_project_workspace(&quota_dir, None, 1);
        let foreign = 197_431u32;
        quota::apply_project(&path, foreign).unwrap();
        assert_eq!(quota::project_identity(&path).unwrap(), (foreign, true));
        std::fs::write(path.join("payload"), b"x").unwrap();

        let error = manager.delete_root(&id, None).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_DIRECTORY_NOT_EMPTY);
        assert_eq!(
            quota::project_identity(&path).unwrap(),
            (foreign, true),
            "a failed delete must not strip or renumber an external project id"
        );

        std::fs::remove_file(path.join("payload")).unwrap();
        manager.delete_root(&id, None).unwrap();
        assert!(!path.exists());
        assert!(manager.cached_local_roots().unwrap().is_empty());
        drop(temp);
    }

    /// P1 回归（gated）：递归删除（隔离 rename）同样不得改动外部项目号，
    /// 数据原样进 trash。
    #[test]
    fn recursive_delete_removes_a_workspace_with_a_foreign_project_id() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let (manager, id, path, temp) = foreign_project_workspace(&quota_dir, None, 1);
        let foreign = 197_431u32;
        quota::apply_project(&path, foreign).unwrap();
        std::fs::write(path.join("payload"), b"x").unwrap();

        manager
            .delete_root_with(&id, Some(1), true, || Ok(()), || Ok(()))
            .unwrap();
        assert!(!path.exists());
        let trash = temp
            .path()
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        assert_eq!(std::fs::read(trash.join("payload")).unwrap(), b"x");
        assert_eq!(
            quota::project_identity(&trash).unwrap(),
            (foreign, true),
            "moving to trash must not rewrite the inherited project id"
        );
        drop(temp);
    }

    /// P1 回归（gated）：tombstone 回收（Meta 记录已注销，只剩本地 catalog
    /// 证据）也不得剥外部项目号，更不能让启动失败。
    #[test]
    fn tombstone_reclaim_keeps_a_foreign_project_id() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(quota_dir).unwrap();
        let temp = base.path().to_path_buf();
        let disk = Arc::new(LocalFs::open(&temp).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        std::fs::create_dir(temp.join("alice")).unwrap();
        std::fs::write(temp.join("alice/marker.txt"), b"old").unwrap();
        let foreign = 197_431u32;
        quota::apply_project(&temp.join("alice"), foreign).unwrap();
        let manager = RootManager::open(
            "node-a".into(),
            "old-session".into(),
            meta.clone(),
            disk.clone(),
        )
        .unwrap();
        assert_eq!(manager.adopt_pre_existing_roots().adopted, 1);
        let id = root_id_from_name(OsStr::new("alice")).unwrap();
        drop(manager);

        meta.force_delete(&id);
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        assert_eq!(manager.cached_local_roots().unwrap().len(), 0);
        let trash = temp
            .join(TRASH_DIR)
            .join(trash_name(&id, 1).unwrap().as_path());
        assert_eq!(std::fs::read(trash.join("marker.txt")).unwrap(), b"old");
        assert_eq!(
            quota::project_identity(&trash).unwrap(),
            (foreign, true),
            "tombstone isolation must not strip an external project id"
        );
        drop(base);
    }

    /// 一个 workspace 目录 + 已激活的 Meta 记录（无配额），供外部项目号
    /// 用例复用。
    fn foreign_project_workspace(
        quota_dir: &str,
        quota_limit: Option<u64>,
        epoch: u64,
    ) -> (
        Arc<RootManager>,
        RootId,
        std::path::PathBuf,
        tempfile::TempDir,
    ) {
        let base = tempfile::tempdir_in(quota_dir).unwrap();
        let disk = Arc::new(LocalFs::open(base.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, epoch).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        meta.0.lock().unwrap().active = Some(RootLocation {
            quota_limit_bytes: quota_limit,
            id: id.clone(),
            epoch,
            home_node_id: "node-a".into(),
            home_session_id: "session-a".into(),
        });
        meta.0.lock().unwrap().active_prepare_id = Some(format!("prepare-{epoch}:session-a"));
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch,
                data_dir: data_dir.clone(),
                local_prepare_id: format!("prepare-{epoch}:session-a"),
                adopted: false,
            })
            .unwrap();
        drop(locked);
        let manager =
            RootManager::open("node-a".into(), "session-a".into(), meta, disk.clone()).unwrap();
        let path = base.path().join(data_dir.as_path());
        (Arc::new(manager), id, path, base)
    }

    /// P1 回归（gated prjquota 卷）：这一代在配额开启时由 AFS 打过标，
    /// 之后开关被关掉（默认部署的回退方式）。删除仍必须按 Meta 记录认定
    /// 归属并真正回收账目，而不是因为开关关闭就漏掉。
    #[test]
    fn delete_reclaims_a_generation_tagged_before_quota_was_disabled() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let (manager, id, path, temp) = foreign_project_workspace(&quota_dir, Some(1 << 20), 900);
        let projid = quota::projid_from_epoch(900).unwrap();
        // 模拟“开启期间创建”：目录打标本代次派生值 + 内核设额。
        quota::apply_project(&path, projid).unwrap();
        quota::set_limit(temp.path(), projid, 1 << 20).unwrap();
        quota::verify(&path, projid, 1 << 20).unwrap();

        manager.delete_root(&id, None).unwrap();
        assert!(!path.exists());
        assert_eq!(
            quota::read_state(temp.path(), projid).unwrap().limit_bytes,
            0,
            "a generation that AFS tagged must still be reclaimed after the switch is off"
        );
        drop(temp);
    }

    /// P2：显式请求硬限而 Home 不执行配额时必须明确报错，不能静默降成
    /// 无限额；普通创建（不带额度）继续成功。
    #[test]
    fn explicit_quota_is_rejected_when_the_home_does_not_enforce_it() {
        let temp = tempfile::tempdir().unwrap();
        let disk = Arc::new(LocalFs::open(temp.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open("node-a".into(), "session-a".into(), meta, disk).unwrap();
        assert_eq!(manager.resolve_quota_limit(None).unwrap(), None);
        let error = manager.resolve_quota_limit(Some(1 << 20)).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_QUOTA_NOT_SUPPORTED);
        assert!(
            error.message().contains("ownerfs_quota_enforced=false"),
            "{}",
            error.message()
        );
    }

    /// P2（gated 无 prjquota 的 ext4）：能力检查必须发生在 mkdir / 打标
    /// 之前——创建直接失败，目录、catalog 记录都不留。
    #[test]
    fn create_fails_before_touching_the_directory_without_prjquota() {
        let Ok(negative) = std::env::var("AFS_QUOTA_NEGATIVE_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(&negative).unwrap();
        let disk = Arc::new(LocalFs::open(base.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let manager = RootManager::open("node-a".into(), "old-session".into(), meta, disk).unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 1 << 20,
            max_limit_bytes: 1 << 30,
            capacity_available_bytes: u64::MAX,
        });
        let owner = std::fs::metadata(base.path()).unwrap();
        let reservation = manager.reserve_workspace(OsStr::new("job")).unwrap();
        let error = manager
            .prepare_owner_root(
                "node-a",
                &reservation,
                &RootCreateParams {
                    quota_limit_bytes: None,
                    name: b"job".to_vec(),
                    uid: owner.uid(),
                    gid: owner.gid(),
                    mode: 0o700,
                },
            )
            .unwrap_err();
        assert_eq!(error.code(), afs_error::IO_QUOTA_NOT_SUPPORTED);
        let path = base
            .path()
            .join(root_data_dir(OsStr::new("job"), 1).unwrap().as_path());
        assert!(
            !path.exists(),
            "the volume capability must be checked before the workspace directory is created"
        );
        assert!(
            manager
                .catalog
                .lookup_root(&reservation.id)
                .unwrap()
                .is_none(),
            "a rejected create must not leave a catalog record"
        );
    }

    /// 为一个启动前就已激活的 workspace 造出目录与 catalog 记录（epoch 1）。
    fn seed_startup_root(disk: &Arc<LocalFs>, name: &str, epoch: u64) -> RootId {
        let name = OsStr::new(name);
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, epoch).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch,
                data_dir,
                local_prepare_id: format!("prepare-{epoch}:old-session"),
                adopted: false,
            })
            .unwrap();
        drop(locked);
        id
    }

    /// P4：调额失败的分类必须把“可能已提交”的错误算进来，否则会据此把
    /// 内核放宽回旧额度。
    #[test]
    fn quota_update_outcome_classification() {
        assert!(!RootManager::quota_update_outcome_unknown(&Error::coded(
            afs_error::META_OWNER_QUOTA_CAPACITY,
            "capacity"
        )));
        assert!(!RootManager::quota_update_outcome_unknown(&Error::coded(
            afs_error::CLIENT_ARGUMENT_INVALID,
            "argument"
        )));
        assert!(RootManager::quota_update_outcome_unknown(&Error::coded(
            afs_error::CLIENT_DEADLINE_EXCEEDED,
            "timeout"
        )));
        assert!(RootManager::quota_update_outcome_unknown(&Error::coded(
            afs_error::CLIENT_CONNECTION_UNAVAILABLE,
            "transport"
        )));
    }

    /// P4 回归（gated）：8 MiB → 4 MiB 降额，Meta 在**提交前**失败。内核必须
    /// 回到 8 MiB，Meta 与内核都保持原值。
    #[test]
    fn decrease_restores_the_kernel_limit_when_meta_rejects_before_commit() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let (manager, location, _path, base, meta) = seeded_quota_update_workspace(&quota_dir, 902);
        meta.0.lock().unwrap().fail_update_meta = true;
        let error = manager
            .update_workspace_quota(&location, 4 << 20)
            .unwrap_err();
        assert_eq!(error.kind(), afs_error::ErrorKind::FailedPrecondition);
        let projid = quota::projid_from_epoch(902).unwrap();
        assert_eq!(
            quota::read_state(base.path(), projid).unwrap().limit_bytes,
            8 << 20,
            "a definite pre-commit rejection must leave the kernel limit untouched"
        );
        assert_eq!(
            meta.lookup_root(&location.id)
                .unwrap()
                .unwrap()
                .quota_limit_bytes,
            Some(8 << 20)
        );
        drop(base);
    }

    /// P4 回归（gated）：8 MiB → 4 MiB 降额，Meta **已提交 4 MiB 但回复
    /// 丢失**。内核必须保留较严的 4 MiB，不能让实际可写超过 Meta 的承诺；
    /// 只有查到 Meta 也停在新值，才按生效返回。
    #[test]
    fn decrease_keeps_the_stricter_kernel_limit_when_the_reply_is_lost() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let (manager, location, _path, base, meta) = seeded_quota_update_workspace(&quota_dir, 903);
        meta.0.lock().unwrap().lose_update_reply = true;
        // 回复丢失但提交成功：收敛后按生效返回，而不是报错。
        let state = manager
            .update_workspace_quota(&location, 4 << 20)
            .expect("a committed decrease must converge instead of failing");
        assert_eq!(state.unwrap().limit_bytes, 4 << 20);
        let projid = quota::projid_from_epoch(903).unwrap();
        assert_eq!(
            quota::read_state(base.path(), projid).unwrap().limit_bytes,
            4 << 20,
            "the kernel must keep the stricter limit when Meta's reply was lost"
        );
        assert_eq!(
            meta.lookup_root(&location.id)
                .unwrap()
                .unwrap()
                .quota_limit_bytes,
            Some(4 << 20)
        );
        drop(base);
    }

    /// 已纳管（目录打标 + 内核 8 MiB）且 Meta 记录一致的 workspace。
    fn seeded_quota_update_workspace(
        quota_dir: &str,
        epoch: u64,
    ) -> (
        Arc<RootManager>,
        RootLocation,
        std::path::PathBuf,
        tempfile::TempDir,
        Arc<RecoveryMeta>,
    ) {
        let base = tempfile::tempdir_in(quota_dir).unwrap();
        let disk = Arc::new(LocalFs::open(base.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, epoch).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let prepare_id = format!("prepare-{epoch}:old-session");
        let location = RootLocation {
            id: id.clone(),
            epoch,
            home_node_id: "node-a".into(),
            home_session_id: "old-session".into(),
            quota_limit_bytes: Some(8 << 20),
        };
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(location.clone());
            state.active_prepare_id = Some(prepare_id.clone());
        }
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch,
                data_dir: data_dir.clone(),
                local_prepare_id: prepare_id,
                adopted: false,
            })
            .unwrap();
        drop(locked);
        let path = base.path().join(data_dir.as_path());
        let projid = quota::projid_from_epoch(epoch).unwrap();
        quota::apply_project(&path, projid).unwrap();
        quota::set_limit(base.path(), projid, 8 << 20).unwrap();
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();
        manager.set_quota_settings(QuotaSettings {
            enforced: true,
            default_limit_bytes: 4 << 20,
            max_limit_bytes: 64 << 20,
            capacity_available_bytes: u64::MAX,
        });
        (Arc::new(manager), location, path, base, meta)
    }

    /// 评审场景（gated）：外部业务在这块卷上用某个 project id 记账并设了
    /// 48 MiB 限额；AFS 配额关闭时创建的 workspace 从父目录继承了这个号，
    /// 而它恰好等于 AFS 为本代次派生的值。删除 workspace 不得清掉这条共享
    /// 账户的限额——配额账目按号共享，不按目录，清零等于取消别人的限制。
    #[test]
    fn delete_does_not_clear_a_foreign_account_sharing_the_derived_projid() {
        let Ok(quota_dir) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let base = tempfile::tempdir_in(quota_dir).unwrap();
        let epoch = 904u64;
        let projid = quota::projid_from_epoch(epoch).unwrap();
        // 外部业务：父目录打标 + 48 MiB 硬限（AFS 完全不知情）。
        quota::apply_project(base.path(), projid).unwrap();
        quota::set_limit(base.path(), projid, 48 << 20).unwrap();

        let disk = Arc::new(LocalFs::open(base.path()).unwrap());
        let meta = Arc::new(RecoveryMeta::default());
        let name = OsStr::new("job");
        let id = root_id_from_name(name).unwrap();
        let data_dir = root_data_dir(name, epoch).unwrap();
        disk.mkdir(&data_dir, 0o700).unwrap();
        disk.sync_root().unwrap();
        let path = base.path().join(data_dir.as_path());
        // workspace 目录继承外部号；AFS 配额关闭，从未给它设过额。
        assert_eq!(quota::project_identity(&path).unwrap(), (projid, true));
        {
            let mut state = meta.0.lock().unwrap();
            state.active = Some(RootLocation {
                quota_limit_bytes: None,
                id: id.clone(),
                epoch,
                home_node_id: "node-a".into(),
                home_session_id: "old-session".into(),
            });
            state.active_prepare_id = Some(format!("prepare-{epoch}:old-session"));
        }
        let catalog = LocalFsRootCatalog::new(disk.clone());
        let locked = catalog.lock_and_open().unwrap();
        locked
            .persist_prepared_root(&LocalRootRecord {
                id: id.clone(),
                name: name.into(),
                epoch,
                data_dir: data_dir.clone(),
                local_prepare_id: format!("prepare-{epoch}:old-session"),
                adopted: false,
            })
            .unwrap();
        drop(locked);
        let manager =
            RootManager::open("node-a".into(), "old-session".into(), meta.clone(), disk).unwrap();

        manager.delete_root(&id, None).unwrap();
        assert!(!path.exists());
        assert_eq!(
            quota::read_state(base.path(), projid).unwrap().limit_bytes,
            48 << 20,
            "deleting a quota-less workspace must not clear an account it never set"
        );
        drop(base);
    }
}

#[cfg(test)]
#[path = "root/creation_tests.rs"]
mod creation_tests;
