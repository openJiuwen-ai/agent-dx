//! Transaction conditions, mutations, operations and outcomes.

use super::*;
use crate::dfs::ChunkId;
use std::collections::BTreeSet;

/// Condition checked inside a single durable transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TxnCondition {
    /// Compare the allocation floor in the same writer turn as reserving an epoch.
    RootEpochWatermarkEquals(u64),
    StoreRevisionEquals(StoreRevision),
    Missing(MetaKey),
    RevisionEquals {
        key: MetaKey,
        revision: StoreRevision,
    },
    /// Requires the current durable value at `entity_key(entity)` to exactly
    /// match `entity`.
    ///
    /// This is used for reservation transitions where revision numbers alone
    /// are not enough: a root can be reserved, aborted, and reserved again under
    /// RootId, so stale activate/abort calls must compare the complete
    /// reservation identity rather than just "some reservation exists".
    EntityEquals(MetaEntity),
    NodeSessionCurrent {
        node_id: String,
        session_id: String,
    },
    /// Requires the stored write lease to equal this one and to be unexpired
    /// by the clock of the writer deciding the transaction. A renewal that
    /// keeps the lease epoch needs both: an expired lease still compares equal
    /// to the copy its owner read before the expiry. Like
    /// `NodeSessionCurrent`, it is decided once; replay applies the decided
    /// facts and never evaluates it again.
    DfsWriteLeaseLive(crate::dfs::WriteLease),
    /// Requires that the supplied process session is no longer current and
    /// live. This lets a new reserve replace a stale caller atomically.
    NodeSessionExpired {
        node_id: String,
        session_id: String,
    },
    NodeSessionUnavailable {
        node_id: String,
    },
    RootEpochEquals {
        root_id: String,
        root_epoch: u64,
    },
    /// 容量准入（不超卖）：`home_node_id` 上全部活跃根的 quota_limit_bytes
    /// 之和（不含 `root_id` 自身——activate 时它尚不存在，update 时旧值
    /// 被新值替换）加上 `new_limit_bytes`，不得超过 `capacity_available_bytes`
    /// （Home 随请求上报的 statvfs 当前可用字节）。在提交事务的同一把
    /// 状态锁内评估，闭合"预检查与提交之间并发激活"的超卖窗口。
    RootQuotaCapacity {
        home_node_id: String,
        root_id: String,
        new_limit_bytes: u64,
        capacity_available_bytes: u64,
    },
    RootCommandAcked {
        command_id: String,
        node_id: String,
        session_id: String,
    },
    RootCommandMatches {
        command_id: String,
        home_node_id: String,
        home_session_id: String,
        root_id: String,
        root_epoch: u64,
        old_access_generation: u64,
        command_type: RootCommandType,
    },
    RootCommandAckedExact {
        command_id: String,
        node_id: String,
        session_id: String,
        root_id: String,
        root_epoch: u64,
        access_generation: u64,
        command_type: RootCommandType,
    },
    RequestAbsent(RequestKey),
    DfsDirectoryEmpty {
        namespace_id: NamespaceId,
        parent_inode_id: InodeId,
    },
    DfsNotDescendant {
        namespace_id: NamespaceId,
        ancestor_inode_id: InodeId,
        child_inode_id: InodeId,
    },
    /// No change since the plan's snapshot can make anything in it alive again.
    DfsGcPlanStillValid(Arc<GcPlanGuard>),
}

/// What a GC plan computed at `since` depends on; see
/// `conditions::dfs_gc_plan_still_valid`.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct GcPlanGuard {
    pub since: StoreRevision,
    /// Every key the transaction writes: its deletions and its Puts.
    pub written_keys: BTreeSet<MetaKey>,
    /// Inodes this commit deletes and the owners of every version its plan
    /// deletes, in this commit or another one.
    pub protected_by_reference: BTreeSet<InodeId>,
    /// Inodes being deleted.
    pub dead_inodes: BTreeSet<InodeId>,
    pub dead_layouts: BTreeSet<LayoutRootId>,
    pub chunks: BTreeSet<ChunkId>,
    /// Write generations of `chunks`: a live `write:` reference protects them.
    pub generations: BTreeSet<String>,
    /// `(node, session)` of the live sessions the plan saw.
    pub live_sessions: BTreeSet<(String, String)>,
    /// In-memory reader registrations (round 2 C-1) the plan must not miss.
    pub readers: Option<ReaderGuard>,
}

/// In-memory reader registrations a GC commit rechecks: any made after the
/// plan read the table (`since`) on an inode of the whole plan invalidates it.
pub trait ReaderProbe: Send + Sync + std::fmt::Debug {
    fn registered_since(&self, since: u64, inodes: &BTreeSet<InodeId>) -> bool;
}

/// See `ReaderProbe`. Compared by identity of the table and the plan inputs.
#[derive(Clone, Debug)]
pub struct ReaderGuard {
    pub table: Arc<dyn ReaderProbe>,
    pub since: u64,
    /// The whole plan's deleted inodes and owners of deleted versions, not
    /// only this batch's.
    pub inodes: BTreeSet<InodeId>,
}
impl PartialEq for ReaderGuard {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.table, &other.table)
            && self.since == other.since
            && self.inodes == other.inodes
    }
}
impl Eq for ReaderGuard {}
impl GcPlanGuard {
    pub(super) fn heap_bytes(&self) -> usize {
        fn text(value: &str) -> usize {
            value.len() + 32
        }
        self.written_keys.len() * 128
            + self
                .protected_by_reference
                .iter()
                .map(|id| text(&id.0))
                .sum::<usize>()
            + self.dead_inodes.iter().map(|id| text(&id.0)).sum::<usize>()
            + self
                .dead_layouts
                .iter()
                .map(|id| text(&id.0))
                .sum::<usize>()
            + self.chunks.iter().map(|id| text(&id.0)).sum::<usize>()
            + self.generations.iter().map(|id| text(id)).sum::<usize>()
            + self
                .live_sessions
                .iter()
                .map(|(node, session)| text(node) + text(session))
                .sum::<usize>()
    }
}

/// Mutation written inside a single durable transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum TxnMutation {
    Put(MetaEntity),
    Delete(MetaKey),
    RecordRequestOutcome(RequestOutcome),
}

/// Idempotent result stored in the same transaction as the authority mutation.
///
/// The payload is intentionally domain-shaped rather than raw protobuf bytes so
/// future RPC adapters can evolve wire format without changing store semantics.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RequestOutcome {
    pub request: RequestKey,
    pub operation: StoreOperation,
    pub result: OperationResult,
}

/// Store operation identity used to reject accidental request-id reuse.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum StoreOperation {
    RegisterNode,
    ReserveRoot,
    AbortRoot,
    DeactivateRoot,
    ActivateRoot,
    AcquireRoot,
    RecoverRoot,
    BeginRootRevocation,
    CommitRootRevocation,
    AckRootCommand,
    DfsCreate,
    DfsMkdir,
    DfsMknod,
    DfsInitializeNamespace,
    DfsUnlink,
    DfsRmdir,
    DfsRename,
    DfsLink,
    DfsSymlink,
    DfsSetInodeAttributes,
    DfsSetXattr,
    DfsRemoveXattr,
    DfsAcquireWriteLease,
    DfsRenewWriteLease,
    DfsSyncInodeMetadata,
    DfsCommitFileVersion,
    DfsInitializeReplicationConfig,
    DfsInitializeDurabilityPolicy,
    DfsClaimReplicationTask,
    DfsReportReplicationTask,
    DfsReportChunkCorruption,
    CleanupRootGrants,
    CleanupRootCommands,
    DfsUpdateReference,
    DfsCollectGarbage,
    /// Appended last: earlier variant indexes are on disk.
    DfsInitializeReplicaFailureConfig,
    DfsBindLazySource,
    DfsRestoreFileChunk,
    DfsPublishReadCache,
    DfsRetireReadCache,
    DfsEnsureReplicaPlacement,
    /// Appended last: earlier variant indexes are on disk.
    ClearRootTombstones,
    /// Appended last: earlier variant indexes are on disk.
    MarkRootTombstonesIsolated,
    /// Appended last: earlier variant indexes are on disk.
    UpdateRootQuota,
}

impl StoreOperation {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::CleanupRootGrants => "cleanup_root_grants",
            Self::CleanupRootCommands => "cleanup_root_commands",
            Self::RegisterNode => "register_node",
            Self::ReserveRoot => "reserve_root",
            Self::AbortRoot => "abort_root",
            Self::DeactivateRoot => "deactivate_root",
            Self::ActivateRoot => "activate_root",
            Self::AcquireRoot => "acquire_root",
            Self::RecoverRoot => "recover_root",
            Self::BeginRootRevocation => "begin_root_revocation",
            Self::CommitRootRevocation => "commit_root_revocation",
            Self::AckRootCommand => "ack_root_command",
            Self::DfsCreate => "dfs_create",
            Self::DfsMkdir => "dfs_mkdir",
            Self::DfsMknod => "dfs_mknod",
            Self::DfsInitializeNamespace => "dfs_initialize_namespace",
            Self::DfsUnlink => "dfs_unlink",
            Self::DfsRmdir => "dfs_rmdir",
            Self::DfsRename => "dfs_rename",
            Self::DfsLink => "dfs_link",
            Self::DfsSymlink => "dfs_symlink",
            Self::DfsSetInodeAttributes => "dfs_set_inode_attributes",
            Self::DfsBindLazySource => "dfs_bind_lazy_source",
            Self::DfsRestoreFileChunk => "dfs_restore_file_chunk",
            Self::DfsPublishReadCache => "dfs_publish_read_cache",
            Self::DfsRetireReadCache => "dfs_retire_read_cache",
            Self::DfsEnsureReplicaPlacement => "dfs_ensure_replica_placement",
            Self::ClearRootTombstones => "clear_root_tombstones",
            Self::MarkRootTombstonesIsolated => "mark_root_tombstones_isolated",
            Self::UpdateRootQuota => "update_root_quota",
            Self::DfsSetXattr => "dfs_set_xattr",
            Self::DfsRemoveXattr => "dfs_remove_xattr",
            Self::DfsAcquireWriteLease => "dfs_acquire_write_lease",
            Self::DfsRenewWriteLease => "dfs_renew_write_lease",
            Self::DfsSyncInodeMetadata => "dfs_sync_inode_metadata",
            Self::DfsCommitFileVersion => "dfs_commit_file_version",
            Self::DfsUpdateReference => "dfs_update_reference",
            Self::DfsCollectGarbage => "dfs_collect_garbage",
            Self::DfsInitializeReplicationConfig => "dfs_initialize_replication_config",
            Self::DfsInitializeDurabilityPolicy => "dfs_initialize_durability_policy",
            Self::DfsInitializeReplicaFailureConfig => "dfs_initialize_replica_failure_config",
            Self::DfsClaimReplicationTask => "dfs_claim_replication_task",
            Self::DfsReportReplicationTask => "dfs_report_replication_task",
            Self::DfsReportChunkCorruption => "dfs_report_chunk_corruption",
        }
    }
}

/// Operation result that can be replayed to idempotent callers.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[allow(clippy::large_enum_variant)]
pub enum OperationResult {
    /// Namespace retries must bind the complete original request, including
    /// caller credentials; a reused ID cannot authorize a different mutation.
    DfsNamespace {
        request_digest: [u8; 32],
        result: Box<OperationResult>,
    },
    NodeSession(NodeSession),
    RootReservation(RootReservationRecord),
    RootRecord(RootRecord),
    RootGrant(RootAccessGrant),
    RootCommand(RootCommandRecord),
    RootCommandAck(RootCommandAck),
    DfsInode(InodeRecord),
    DfsInodeWithLease {
        inode: InodeRecord,
        lease: WriteLease,
    },
    DfsWriteLease(WriteLease),
    DfsReplicationClaim {
        request_digest: [u8; 32],
        claim: Option<ReplicationClaim>,
    },
    DfsReplicationTask(ReplicationTask),
    DfsRename(RenameOutcome),
    Empty,
}

/// Conditional transaction plus the idempotent outcome that must be recorded
/// atomically with it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MetaTxn {
    pub request: RequestKey,
    pub operation: StoreOperation,
    pub conditions: Vec<TxnCondition>,
    pub mutations: Vec<TxnMutation>,
}

impl MetaTxn {
    pub fn new(request: RequestKey, operation: StoreOperation) -> Self {
        Self {
            request,
            operation,
            conditions: Vec::new(),
            mutations: Vec::new(),
        }
    }

    /// Rejects contract-breaking transactions before they reach a backend.
    ///
    /// A valid transaction must check idempotency and record the outcome in the
    /// same commit. Without that rule, a crash between authority mutation and
    /// reply recording could make retries advance epochs/generations twice.
    pub fn validate(&self) -> Result<()> {
        if !self.request.is_valid() {
            return Err(invalid_contract(
                "request key must include caller_id and request_id",
            ));
        }
        if self.conditions.is_empty() {
            return Err(invalid_contract("transaction must include conditions"));
        }
        if self.mutations.is_empty() {
            return Err(invalid_contract("transaction must include mutations"));
        }
        for mutation in &self.mutations {
            match mutation {
                TxnMutation::Delete(MetaKey::RootEpochWatermark) => {
                    return Err(invalid_contract("root epoch watermark cannot be deleted"));
                }
                TxnMutation::Put(MetaEntity::RootEpochWatermark(value)) => {
                    let allocated = self.conditions.iter().any(|condition| {
                        matches!(condition,
                        TxnCondition::RootEpochWatermarkEquals(previous) if value > previous)
                    });
                    let reserved = self.mutations.iter().any(|mutation| matches!(mutation,
                        TxnMutation::Put(MetaEntity::RootReservation(root)) if root.root_epoch == *value));
                    let bootstrap = self.operation == StoreOperation::CleanupRootGrants
                        && self.conditions.iter().any(|condition| {
                            matches!(condition, TxnCondition::Missing(MetaKey::RootEpochWatermark))
                        })
                        && self.conditions.iter().any(|condition| {
                            matches!(condition, TxnCondition::RootEpochWatermarkEquals(previous) if value == previous)
                        });
                    if !bootstrap
                        && (self.operation != StoreOperation::ReserveRoot
                            || !allocated
                            || !reserved)
                    {
                        return Err(invalid_contract(
                            "root epoch watermark requires an atomic reservation or initial capture",
                        ));
                    }
                }
                _ => {}
            }
        }
        let checks_request = self.conditions.iter().any(|condition| {
            matches!(
                condition,
                TxnCondition::RequestAbsent(key) if key == &self.request
            )
        });
        if !checks_request {
            return Err(invalid_contract(
                "transaction must condition on absent request outcome",
            ));
        }
        let records_matching_outcome = self.mutations.iter().any(|mutation| {
            matches!(
                mutation,
                TxnMutation::RecordRequestOutcome(outcome)
                    if outcome.request == self.request && outcome.operation == self.operation
            )
        });
        if !records_matching_outcome {
            return Err(invalid_contract(
                "transaction must record matching request outcome",
            ));
        }
        Ok(())
    }
}

/// Result of a conditional transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TxnOutcome {
    Committed {
        revision: StoreRevision,
        outcome: RequestOutcome,
    },
    ConditionFailed {
        revision: StoreRevision,
        existing_outcome: Option<RequestOutcome>,
    },
}
