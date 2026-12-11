use super::*;
use crate::dfs::{
    DfsReadValidation, DfsVersionHoldersRequest, Extent, LayoutRootId, StorageDeviceDescriptor,
    ValidateDfsReadGrants,
};
use crate::meta::store::{NodeSessionLease, Store, journal::MemoryLog};
use crate::node::chunk::{ChunkSink, LocalChunkStore, StagedChunk};

struct Fixture {
    service: DfsService,
    store: Arc<Store>,
    temp: tempfile::TempDir,
    local: LocalChunkStore,
    request: DfsChunkSourcesRequest,
    copy: CopyRecord,
}

impl Fixture {
    async fn sources(&self) -> Vec<SourceCandidate> {
        self.service
            .chunk_sources(self.request.clone())
            .await
            .unwrap()
            .chunks
            .remove(0)
            .sources
    }

    async fn validate(&self, source: &SourceCandidate, epoch: u64) -> Result<()> {
        self.service
            .validate_read_grants(ValidateDfsReadGrants {
                receiver_node_id: "receiver".into(),
                receiver_node_epoch: epoch,
                peer_node_id: "reader".into(),
                validations: vec![DfsReadValidation {
                    grant: source.grant.copy().unwrap().clone(),
                    chunk_id: source.chunk_id.clone(),
                    copy_id: source.copy_id.clone(),
                    chunk_offset: 0,
                    length: 4,
                }],
            })
            .await
            .map(|_| ())
    }

    async fn restart(&self, device: StorageDeviceDescriptor) -> NodeSession {
        register(&self.store, "receiver", "restarted", vec![device]).await;
        match self
            .store
            .read(MetaRead::CurrentNodeSession {
                node_id: "receiver".into(),
            })
            .await
            .unwrap()
            .entity
        {
            Some(MetaEntity::NodeSession(session)) => session,
            _ => panic!("replacement session is missing"),
        }
    }
}

async fn register(
    store: &Store,
    id: &str,
    session: &str,
    devices: Vec<StorageDeviceDescriptor>,
) -> TxnOutcome {
    store
        .register_node_session(
            RequestKey::new(id, format!("register-{session}")),
            NodeSessionLease {
                node_id: id.into(),
                session_id: session.into(),
                grpc_addr: "http://127.0.0.1:1".into(),
                data_addr: "http://127.0.0.1:2".into(),
                rest_addr: "http://127.0.0.1:3".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: devices,
                lease_ttl: std::time::Duration::from_secs(30),
            },
        )
        .await
        .unwrap()
}

async fn legacy_direct_commit_fixture() -> (
    DfsService,
    Arc<Store>,
    InodeRecord,
    FileVersion,
    LayoutRoot,
    RequestKey,
) {
    let store = Arc::new(
        Store::open_log(Arc::new(MemoryLog::new(Default::default()).unwrap()))
            .await
            .unwrap(),
    );
    let service = DfsService::new(store.clone());
    let mut inode = root_inode(NamespaceId::new("default"));
    inode.inode_id = InodeId::new("legacy-file");
    inode.kind = InodeKind::Regular;
    inode.head_version = Some(FileVersionId::new("legacy-version"));
    inode.revision = 2;
    let version = FileVersion {
        id: FileVersionId::new("legacy-version"),
        inode_id: inode.inode_id.clone(),
        parent_version: None,
        length: 0,
        layout_root: LayoutRootId::new("legacy-layout"),
        created_at_unix_ms: 1,
    };
    let layout = LayoutRoot {
        id: LayoutRootId::new("legacy-layout"),
        file_length: 0,
        inline_extents: Vec::new(),
    };
    let key = RequestKey::new("legacy-node", "legacy-commit");
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations.extend([
        TxnMutation::Put(MetaEntity::DfsInode(inode.clone())),
        TxnMutation::Put(MetaEntity::DfsFileVersion(version.clone())),
        TxnMutation::Put(MetaEntity::DfsLayoutRoot(layout.clone().into())),
        TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key.clone(),
            operation: StoreOperation::DfsCommitFileVersion,
            result: OperationResult::DfsInode(inode.clone()),
        }),
    ]);
    store.compare_and_commit(txn).await.unwrap();
    (service, store, inode, version, layout, key)
}

fn commit_for_stored_version(
    operation_id: OperationId,
    inode: &InodeRecord,
    version: FileVersion,
    layout: LayoutRoot,
) -> CommitFileVersion {
    CommitFileVersion {
        gc_fence: None,
        operation_id,
        inode_id: inode.inode_id.clone(),
        write_lease: WriteLease {
            inode_id: inode.inode_id.clone(),
            owner_node_id: "legacy-node".into(),
            owner_session_id: "legacy-session".into(),
            lease_epoch: 1,
            expires_at_unix_ms: 1,
        },
        expected_inode_revision: inode.revision,
        expected_head_version: None,
        file_version: version,
        layout_root: layout,
        chunk_receipts: Vec::new(),
        clone_source: None,
        metadata_delta: crate::dfs::CommitMetadataDelta {
            mode: CommitMetadataMode::DataOnly,
            mtime_unix_ms: None,
            ctime_unix_ms: None,
            kill_suidgid: false,
        },
    }
}

async fn fixture() -> Fixture {
    fixture_with_bytes(b"data").await
}

async fn fixture_with_bytes(bytes: &[u8]) -> Fixture {
    fixture_with_chunk(StagedChunk::new(
        OperationId::new("durable-r1"),
        bytes.to_vec(),
    ))
    .await
}

async fn fixture_with_chunk(staged: StagedChunk) -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let local = LocalChunkStore::open(temp.path(), "receiver").unwrap();
    let store = Arc::new(
        Store::open_log(Arc::new(MemoryLog::new(Default::default()).unwrap()))
            .await
            .unwrap(),
    );
    // Registration precedes writes: the live descriptor retains floor 0.
    register(&store, "reader", "reader-original", Vec::new()).await;
    register(
        &store,
        "receiver",
        "receiver-original",
        vec![local.device_descriptor().unwrap()],
    )
    .await;
    let receipt = local.put(staged.clone()).unwrap();
    let ack = &receipt.durable_acks[0];
    let copy = CopyRecord {
        id: CopyId::new("copy"),
        chunk_id: staged.chunk.id.clone(),
        role: CopyRole::DurableReplica,
        state: CopyState::Ready,
        location: CopyLocation::Node {
            node_id: ack.node_id.clone(),
            node_epoch: ack.node_epoch,
            device_id: ack.device_id.clone(),
            device_epoch: ack.device_epoch,
            catalog_revision: ack.catalog_revision,
        },
        persisted_bytes: ack.persisted_bytes,
        verified_digest: ack.verified_digest.clone(),
    };
    let service = DfsService::new(store.clone());
    let mut inode = root_inode(NamespaceId::new("default"));
    inode.inode_id = InodeId::new("file");
    inode.kind = InodeKind::Regular;
    inode.head_version = Some(FileVersionId::new("version"));
    let layout = LayoutRoot {
        id: LayoutRootId::new("layout"),
        file_length: staged.chunk.length,
        inline_extents: vec![Extent {
            file_offset: 0,
            length: staged.chunk.length,
            chunk_id: staged.chunk.id.clone(),
            chunk_offset: 0,
        }],
    };
    let key = RequestKey::new("fixture", "commit");
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations = vec![
        TxnMutation::Put(MetaEntity::DfsInode(inode)),
        TxnMutation::Put(MetaEntity::DfsFileVersion(FileVersion {
            id: FileVersionId::new("version"),
            inode_id: InodeId::new("file"),
            parent_version: None,
            length: staged.chunk.length,
            layout_root: layout.id.clone(),
            created_at_unix_ms: 1,
        })),
        TxnMutation::Put(MetaEntity::DfsLayoutRoot(layout.into())),
        TxnMutation::Put(MetaEntity::DfsChunk(staged.chunk.clone())),
        TxnMutation::Put(MetaEntity::DfsCopy(copy.clone())),
        TxnMutation::Put(MetaEntity::DfsPlacement(PlacementRecord {
            chunk_id: staged.chunk.id.clone(),
            replica_group_id: ReplicaGroupId::new("r1"),
            placement_epoch: 1,
            desired_copies: 1,
            copies: vec![copy.id.clone()],
            health: PlacementHealth::Satisfied,
        })),
        TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCommitFileVersion,
            result: OperationResult::Empty,
        }),
    ];
    store.compare_and_commit(txn).await.unwrap();
    Fixture {
        service,
        store,
        temp,
        local,
        request: DfsChunkSourcesRequest {
            caller_id: "reader".into(),
            namespace_id: NamespaceId::new("default"),
            file_version_id: FileVersionId::new("version"),
            layout_root_id: LayoutRootId::new("layout"),
            chunk_ids: vec![staged.chunk.id],
        },
        copy,
    }
}

/// A committed layout and two reported readers opened through Meta. Return
/// the holder's registration epoch independently of the later grant lookup.
pub(crate) async fn open_partial_readers(
    staged: StagedChunk,
) -> (DfsService, u64, DfsVersionHoldersRequest) {
    let f = fixture_with_chunk(staged).await;
    register(&f.store, "holder", "holder-old", Vec::new()).await;
    let registration = register(&f.store, "holder", "holder-current", Vec::new()).await;
    let TxnOutcome::Committed { outcome, .. } = registration else {
        panic!("holder session was not registered");
    };
    let OperationResult::NodeSession(holder) = outcome.result else {
        panic!("registration did not return a node session");
    };
    for (node_id, session_id, share_read_cache) in [
        ("holder", holder.session_id.as_str(), true),
        ("reader", "reader-original", false),
    ] {
        f.service
            .report_readers(node_id, session_id, f.store.writer_term(), 0, Vec::new())
            .await
            .unwrap();
        let opened = f
            .service
            .open_file_read(OpenFileRead {
                node_id: node_id.into(),
                session_id: session_id.into(),
                reader: 1,
                inode_id: InodeId::new("file"),
                name: None,
                share_read_cache,
            })
            .await
            .unwrap();
        assert!(opened.registered);
        assert_eq!(
            opened.inode.unwrap().head_version.as_ref(),
            Some(&f.request.file_version_id)
        );
    }
    let request = DfsVersionHoldersRequest {
        caller_id: f.request.caller_id,
        namespace_id: f.request.namespace_id,
        file_version_id: f.request.file_version_id,
        layout_root_id: f.request.layout_root_id,
    };
    (f.service, holder.lease_epoch, request)
}

async fn replace_source_layout(f: &Fixture, extents: Vec<Extent>) {
    let key = RequestKey::new("fixture", "source-range-layout");
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations.extend([
        TxnMutation::Put(MetaEntity::DfsLayoutRoot(
            LayoutRoot {
                id: f.request.layout_root_id.clone(),
                file_length: f.copy.persisted_bytes,
                inline_extents: extents,
            }
            .into(),
        )),
        TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCommitFileVersion,
            result: OperationResult::Empty,
        }),
    ]);
    f.store.compare_and_commit(txn).await.unwrap();
}

#[tokio::test]
async fn chunk_sources_publish_only_committed_grant_ranges() {
    let f = fixture().await;
    replace_source_layout(
        &f,
        vec![Extent {
            file_offset: 1,
            chunk_offset: 1,
            length: 2,
            chunk_id: f.copy.chunk_id.clone(),
        }],
    )
    .await;
    let set = f
        .service
        .chunk_sources(f.request.clone())
        .await
        .unwrap()
        .chunks
        .remove(0);
    assert_eq!(set.allowed_ranges, vec![(1, 2)]);
    let mut request = ValidateDfsReadGrants {
        receiver_node_id: "receiver".into(),
        receiver_node_epoch: 1,
        peer_node_id: "reader".into(),
        validations: vec![DfsReadValidation {
            grant: set.sources[0].grant.copy().unwrap().clone(),
            chunk_id: set.chunk_id,
            copy_id: set.sources[0].copy_id.clone(),
            chunk_offset: 1,
            length: 2,
        }],
    };
    let authorized = f
        .service
        .validate_read_grants(request.clone())
        .await
        .unwrap();
    assert_eq!(authorized[0].allowed_ranges, set.allowed_ranges);
    request.validations[0].chunk_offset = 0;
    request.validations[0].length = 4;
    assert!(f.service.validate_read_grants(request).await.is_err());
}

#[tokio::test]
async fn chunk_sources_fragmented_ranges_keep_grants_but_omit_cache_hint() {
    let f = fixture_with_bytes(&[b'x'; 259]).await;
    replace_source_layout(
        &f,
        (0..129)
            .map(|index| Extent {
                file_offset: index * 2,
                chunk_offset: index * 2,
                length: 1,
                chunk_id: f.copy.chunk_id.clone(),
            })
            .collect(),
    )
    .await;
    let set = f
        .service
        .chunk_sources(f.request.clone())
        .await
        .unwrap()
        .chunks
        .remove(0);
    assert!(set.allowed_ranges.is_empty());
    assert_eq!(set.sources.len(), 1);
    let mut request = ValidateDfsReadGrants {
        receiver_node_id: "receiver".into(),
        receiver_node_epoch: 1,
        peer_node_id: "reader".into(),
        validations: vec![DfsReadValidation {
            grant: set.sources[0].grant.copy().unwrap().clone(),
            chunk_id: set.chunk_id,
            copy_id: set.sources[0].copy_id.clone(),
            chunk_offset: 0,
            length: 1,
        }],
    };
    let authorized = f
        .service
        .validate_read_grants(request.clone())
        .await
        .unwrap();
    assert_eq!(authorized[0].allowed_ranges, vec![(0, 1)]);
    request.validations[0].length = 2;
    assert!(f.service.validate_read_grants(request).await.is_err());
}

#[tokio::test]
async fn legacy_direct_commit_outcome_rejects_replay_but_keeps_state_readable() {
    let (service, _store, inode, version, layout, key) = legacy_direct_commit_fixture().await;

    assert_eq!(
        service.get_inode(inode.inode_id.clone()).await.unwrap(),
        inode
    );
    assert_eq!(
        service.get_file_version(version.id.clone()).await.unwrap(),
        (version.clone(), layout.clone())
    );

    let err = service
        .commit_file_version(
            key.caller_id.clone(),
            commit_for_stored_version(
                OperationId::new(key.request_id.clone()),
                &inode,
                version,
                layout,
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), afs_error::META_CATALOG_INVALID_REQUEST);
    assert!(err.message().contains("lacks its identity proof"));
}

#[tokio::test]
async fn namespace_outcome_validates_condition_failed_existing_digest() {
    let (_service, store, inode, _version, _layout, _key) = legacy_direct_commit_fixture().await;
    let key = RequestKey::new("digest-node", "digest-commit");
    let digest = [7; 32];
    let outcome = RequestOutcome {
        request: key.clone(),
        operation: StoreOperation::DfsCommitFileVersion,
        result: namespace_result(digest, OperationResult::DfsInode(inode.clone())),
    };
    let mut seed = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    seed.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    seed.mutations
        .push(TxnMutation::RecordRequestOutcome(outcome.clone()));
    store.compare_and_commit(seed).await.unwrap();

    let mut replay = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    replay.conditions.push(TxnCondition::RequestAbsent(key));
    replay
        .mutations
        .push(TxnMutation::RecordRequestOutcome(outcome));
    let raced = store.compare_and_commit(replay).await.unwrap();
    assert!(matches!(
        raced,
        TxnOutcome::ConditionFailed {
            existing_outcome: Some(_),
            ..
        }
    ));
    let validated = validate_namespace_outcome(raced.clone(), digest).unwrap();
    assert_eq!(
        inode_outcome(validated, StoreOperation::DfsCommitFileVersion).unwrap(),
        inode
    );

    let mismatched = validate_namespace_outcome(raced, [8; 32]).unwrap_err();
    assert_eq!(mismatched.code(), afs_error::META_CATALOG_INVALID_REQUEST);
    assert!(
        mismatched
            .message()
            .contains("differs from the recorded request")
    );
}

#[tokio::test]
async fn recovered_r1_copy_serves_new_epoch_without_mutating_durable_evidence() {
    let fixture = fixture().await;
    let old = fixture.sources().await.remove(0);
    fixture.validate(&old, 1).await.unwrap();
    let placement = fixture
        .store
        .read(MetaRead::DfsPlacement(old.chunk_id.clone()))
        .await
        .unwrap();
    let recovered = LocalChunkStore::open(fixture.temp.path(), "receiver").unwrap();
    let session = fixture
        .restart(recovered.device_descriptor().unwrap())
        .await;
    assert_eq!(session.lease_epoch, 2);
    let fresh = fixture.sources().await.remove(0);
    assert!(matches!(
        fresh.location,
        CopyLocation::Node { node_epoch: 2, .. }
    ));
    fixture.validate(&fresh, 2).await.unwrap();
    // The old token is unexpired and caller is unchanged: its receiver MAC
    // must nevertheless fail after serving authority changes.
    assert!(fixture.validate(&old, 2).await.is_err());
    assert!(fixture.validate(&fresh, 1).await.is_err());
    let mut bytes = [0; 4];
    assert_eq!(
        recovered.read_at(&fresh.chunk_id, 0, &mut bytes).unwrap(),
        4
    );
    assert_eq!(&bytes, b"data");
    assert!(matches!(
        fixture.store.read(MetaRead::DfsCopy(fixture.copy.id.clone())).await.unwrap().entity,
        Some(MetaEntity::DfsCopy(copy)) if copy == fixture.copy
    ));
    let after = fixture
        .store
        .read(MetaRead::DfsPlacement(old.chunk_id))
        .await
        .unwrap();
    assert_eq!(after.revision, placement.revision);
    assert!(
        matches!(after.entity, Some(MetaEntity::DfsPlacement(value)) if value.copies == vec![fixture.copy.id])
    );
}

#[tokio::test]
async fn recovered_read_copy_rejects_changed_device_and_insufficient_catalog() {
    for case in 0..3 {
        let fixture = fixture().await;
        let old = fixture.sources().await.remove(0);
        let mut device = fixture.local.device_descriptor().unwrap();
        match case {
            0 => device.device_id = "replacement-device".into(),
            1 => device.device_epoch = device.device_epoch.wrapping_add(1),
            _ => device.catalog_revision = 0,
        }
        fixture.restart(device).await;
        assert!(fixture.sources().await.is_empty());
        assert!(fixture.validate(&old, 2).await.is_err());
    }
}

#[tokio::test]
async fn live_read_copy_allows_new_writes_above_startup_catalog_floor() {
    let fixture = fixture().await;
    let device = fixture.local.device_descriptor().unwrap();
    assert!(device.catalog_revision > 0);
    let source = fixture.sources().await.remove(0);
    fixture.validate(&source, 1).await.unwrap();
    let session = match fixture
        .store
        .read(MetaRead::CurrentNodeSession {
            node_id: "receiver".into(),
        })
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::NodeSession(session)) => session,
        _ => panic!("original session is missing"),
    };
    assert_eq!(session.storage_devices[0].catalog_revision, 0);
    assert!(serving_read_copy(&fixture.copy, &session, now_unix_ms()).is_some());
}

#[tokio::test]
async fn verified_cache_has_read_grant_only_in_its_published_session() {
    let fixture = fixture().await;
    let mut cache = fixture.copy.clone();
    cache.role = CopyRole::VerifiedCache;
    assert!(!cache.is_ready_durable());
    overwrite_copy(&fixture.store, cache, "verified-cache-read").await;

    let sources = fixture.sources().await;
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].role, CopyRole::VerifiedCache);
    fixture.validate(&sources[0], 1).await.unwrap();

    let replacement = fixture
        .restart(fixture.local.device_descriptor().unwrap())
        .await;
    assert!(fixture.sources().await.is_empty());
    assert!(
        fixture
            .validate(&sources[0], replacement.lease_epoch)
            .await
            .is_err()
    );
}

fn repair_replication() -> ReplicationConfig {
    ReplicationConfig {
        desired_copies: 2,
        sync_required_copies: 2,
        min_distinct_nodes: 1,
        min_distinct_failure_domains: 1,
        local_copy: LocalCopyPolicy::Required,
    }
}

async fn underreplicated_fixture() -> Fixture {
    let fixture = fixture().await;
    register(
        &fixture.store,
        "target",
        "target-original",
        vec![StorageDeviceDescriptor {
            device_id: "target-device".into(),
            device_epoch: 1,
            catalog_revision: 0,
            failure_domain: "target-fd".into(),
        }],
    )
    .await;
    let service = DfsService::with_replication_config(fixture.store.clone(), repair_replication());
    service.initialize_replication_config().await.unwrap();
    let key = RequestKey::new("fixture", "mark-underreplicated");
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations.extend([
        TxnMutation::Put(MetaEntity::DfsPlacement(PlacementRecord {
            chunk_id: fixture.copy.chunk_id.clone(),
            replica_group_id: ReplicaGroupId::new("repair-r2"),
            placement_epoch: 2,
            desired_copies: 2,
            copies: vec![fixture.copy.id.clone()],
            health: PlacementHealth::UnderReplicated,
        })),
        TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCommitFileVersion,
            result: OperationResult::Empty,
        }),
    ]);
    fixture.store.compare_and_commit(txn).await.unwrap();
    Fixture { service, ..fixture }
}

fn claim_request(operation_id: &str) -> ClaimReplicationTask {
    ClaimReplicationTask {
        caller_id: "receiver".into(),
        caller_session_id: "receiver-original".into(),
        caller_node_epoch: 1,
        operation_id: OperationId::new(operation_id),
        lease_seconds: 30,
    }
}

fn repair_acks(claim: &ReplicationClaim) -> Vec<ReplicaAck> {
    claim
        .replica_group
        .targets
        .iter()
        .take(usize::from(claim.replication.desired_copies))
        .map(|target| ReplicaAck {
            operation_id: claim.operation_id.clone(),
            chunk_id: claim.chunk.id.clone(),
            placement_revision: claim.placement_revision,
            placement_epoch: claim.replica_group.placement_epoch,
            node_id: target.node_id.clone(),
            node_epoch: target.node_epoch,
            device_id: target.device.device_id.clone(),
            device_epoch: target.device.device_epoch,
            catalog_revision: target.device.catalog_revision,
            persisted_bytes: claim.chunk.length,
            verified_digest: claim.chunk.content_digest.clone(),
        })
        .collect()
}

async fn overwrite_task(store: &Store, task: ReplicationTask, operation_id: &str) {
    let key = RequestKey::new("fixture", operation_id);
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations.extend([
        TxnMutation::Put(MetaEntity::DfsReplicationTask(task)),
        TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCommitFileVersion,
            result: OperationResult::Empty,
        }),
    ]);
    store.compare_and_commit(txn).await.unwrap();
}

async fn overwrite_copy(store: &Store, copy: CopyRecord, operation_id: &str) {
    let key = RequestKey::new("fixture", operation_id);
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations.extend([
        TxnMutation::Put(MetaEntity::DfsCopy(copy)),
        TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCommitFileVersion,
            result: OperationResult::Empty,
        }),
    ]);
    store.compare_and_commit(txn).await.unwrap();
}

async fn stored_copy(fixture: &Fixture, copy_id: &CopyId) -> CopyRecord {
    match fixture
        .store
        .read(MetaRead::DfsCopy(copy_id.clone()))
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::DfsCopy(copy)) => copy,
        _ => panic!("copy missing"),
    }
}

async fn stored_placement(fixture: &Fixture) -> PlacementRecord {
    match fixture
        .store
        .read(MetaRead::DfsPlacement(fixture.copy.chunk_id.clone()))
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::DfsPlacement(placement)) => placement,
        _ => panic!("placement missing"),
    }
}

async fn stored_repair_task(fixture: &Fixture) -> ReplicationTask {
    match fixture
        .store
        .read(MetaRead::DfsReplicationTask(repair_task_id(
            &fixture.copy.chunk_id,
        )))
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::DfsReplicationTask(task)) => task,
        _ => panic!("repair task missing"),
    }
}

fn node_catalog_revision(copy: &CopyRecord) -> u64 {
    match &copy.location {
        CopyLocation::Node {
            catalog_revision, ..
        } => *catalog_revision,
        CopyLocation::External { .. } => panic!("expected node copy"),
    }
}

fn corruption_report(
    operation_id: &str,
    copy: &CopyRecord,
    catalog_revision: u64,
) -> ReportChunkCorruption {
    let CopyLocation::Node {
        node_id,
        node_epoch,
        device_id,
        device_epoch,
        ..
    } = &copy.location
    else {
        panic!("expected node copy");
    };
    ReportChunkCorruption {
        caller_id: node_id.clone(),
        caller_session_id: format!("{node_id}-original"),
        caller_node_epoch: *node_epoch,
        operation_id: OperationId::new(operation_id),
        chunk_id: copy.chunk_id.clone(),
        device_id: device_id.clone(),
        device_epoch: *device_epoch,
        catalog_revision,
    }
}

async fn task_record(fixture: &Fixture, claim: &ReplicationClaim) -> ReplicationTask {
    match fixture
        .store
        .read(MetaRead::DfsReplicationTask(claim.task_id.clone()))
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::DfsReplicationTask(task)) => task,
        _ => panic!("replication task missing"),
    }
}

#[tokio::test]
async fn replication_claim_is_idempotent_and_digest_bound() {
    let fixture = underreplicated_fixture().await;
    let request = claim_request("claim-repair");
    let claim = fixture
        .service
        .claim_replication_task(request.clone())
        .await
        .unwrap()
        .expect("underreplicated chunk should be claimable by its source");
    assert_eq!(claim.task_id, repair_task_id(&fixture.copy.chunk_id));
    assert_eq!(claim.source_copy_id, fixture.copy.id);
    assert_eq!(claim.replication.desired_copies, 2);
    assert_eq!(claim.replication.sync_required_copies, 2);
    assert_eq!(claim.replication.local_copy, LocalCopyPolicy::Required);
    assert_eq!(
        fixture
            .service
            .claim_replication_task(request.clone())
            .await
            .unwrap(),
        Some(claim.clone())
    );
    let mut changed = request;
    changed.lease_seconds = 31;
    assert!(
        fixture
            .service
            .claim_replication_task(changed)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn restored_source_device_can_claim_repair_with_new_epoch() {
    let fixture = underreplicated_fixture().await;
    let session = fixture
        .restart(fixture.local.device_descriptor().unwrap())
        .await;
    let claim = fixture
        .service
        .claim_replication_task(ClaimReplicationTask {
            caller_id: "receiver".into(),
            caller_session_id: session.session_id.clone(),
            caller_node_epoch: session.lease_epoch,
            operation_id: OperationId::new("claim-after-restart"),
            lease_seconds: 30,
        })
        .await
        .unwrap()
        .expect("recovered source device should remain repair-readable");
    assert_eq!(claim.source_copy_id, fixture.copy.id);
    assert_eq!(claim.worker_node_epoch, session.lease_epoch);
}

#[tokio::test]
async fn restarted_worker_reclaims_unexpired_repair_without_waiting_for_task_lease() {
    let fixture = underreplicated_fixture().await;
    let first = fixture
        .service
        .claim_replication_task(claim_request("claim-before-worker-restart"))
        .await
        .unwrap()
        .unwrap();
    assert!(first.expires_at_unix_ms > now_unix_ms());
    // A live matching worker keeps ownership even when another poll arrives.
    assert!(
        fixture
            .service
            .claim_replication_task(claim_request("claim-live-worker-again"))
            .await
            .unwrap()
            .is_none()
    );
    let session = fixture
        .restart(fixture.local.device_descriptor().unwrap())
        .await;
    let replacement = fixture
        .service
        .claim_replication_task(ClaimReplicationTask {
            caller_id: "receiver".into(),
            caller_session_id: session.session_id.clone(),
            caller_node_epoch: session.lease_epoch,
            operation_id: OperationId::new("claim-restarted-unexpired"),
            lease_seconds: 30,
        })
        .await
        .unwrap()
        .expect("a retired process cannot retain a repair lease on its recovered device");
    assert_ne!(replacement.operation_id, first.operation_id);
    assert_eq!(replacement.worker_node_epoch, session.lease_epoch);
    assert_eq!(replacement.source_copy_id, fixture.copy.id);
    assert!(first.expires_at_unix_ms > now_unix_ms());
    let stale = fixture
        .service
        .report_replication_task(ReportReplicationTask {
            caller_id: first.worker_node_id.clone(),
            caller_session_id: first.worker_session_id.clone(),
            caller_node_epoch: first.worker_node_epoch,
            operation_id: OperationId::new("report-retired-worker"),
            durable_acks: repair_acks(&first),
            error: None,
            source_invalid: false,
            claim: first,
        })
        .await;
    assert!(
        stale.is_err(),
        "the retired process must not promote its old report"
    );
}

#[tokio::test]
async fn expired_worker_blocks_without_source_before_repair_lease_expires() {
    let fixture = underreplicated_fixture().await;
    let claim = fixture
        .service
        .claim_replication_task(claim_request("claim-before-worker-expiry"))
        .await
        .unwrap()
        .unwrap();
    // Expire the worker through the real registration/lease path. Keep the
    // CurrentNodeSession pointer present, as happens after process death.
    fixture
        .store
        .register_node_session(
            RequestKey::new("receiver", "shorten-worker-lease"),
            NodeSessionLease {
                node_id: "receiver".into(),
                session_id: "receiver-original".into(),
                grpc_addr: "http://127.0.0.1:1".into(),
                data_addr: "http://127.0.0.1:2".into(),
                rest_addr: "http://127.0.0.1:3".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: vec![fixture.local.device_descriptor().unwrap()],
                lease_ttl: std::time::Duration::from_millis(50),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(75)).await;
    assert!(claim.expires_at_unix_ms > now_unix_ms());
    let result = fixture
        .service
        .claim_replication_task(ClaimReplicationTask {
            caller_id: "target".into(),
            caller_session_id: "target-original".into(),
            caller_node_epoch: 1,
            operation_id: OperationId::new("observe-expired-worker"),
            lease_seconds: 30,
        })
        .await
        .unwrap();
    assert!(result.is_none());
    let task = task_record(&fixture, &claim).await;
    assert_eq!(task.state, ReplicationTaskState::BlockedNoSource);
    assert!(task.claim.is_none());
}

#[tokio::test]
async fn lost_target_persists_repair_debt_before_replacement_is_available() {
    for missing_task in [false, true] {
        let fixture = underreplicated_fixture().await;
        let claim = fixture
            .service
            .claim_replication_task(claim_request("claim-full-copy-set"))
            .await
            .unwrap()
            .unwrap();
        fixture
            .service
            .report_replication_task(ReportReplicationTask {
                caller_id: claim.worker_node_id.clone(),
                caller_session_id: claim.worker_session_id.clone(),
                caller_node_epoch: claim.worker_node_epoch,
                operation_id: OperationId::new("report-full-copy-set"),
                durable_acks: repair_acks(&claim),
                error: None,
                source_invalid: false,
                claim: claim.clone(),
            })
            .await
            .unwrap();
        if missing_task {
            let key = RequestKey::new("fixture", "remove-completed-task");
            let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
            txn.conditions
                .push(TxnCondition::RequestAbsent(key.clone()));
            txn.mutations.extend([
                TxnMutation::Delete(MetaKey::DfsReplicationTask(claim.task_id.clone())),
                TxnMutation::RecordRequestOutcome(RequestOutcome {
                    request: key,
                    operation: StoreOperation::DfsCommitFileVersion,
                    result: OperationResult::Empty,
                }),
            ]);
            fixture.store.compare_and_commit(txn).await.unwrap();
        }
        fixture
            .store
            .register_node_session(
                RequestKey::new("target", "expire-target"),
                NodeSessionLease {
                    node_id: "target".into(),
                    session_id: "target-original".into(),
                    grpc_addr: "http://127.0.0.1:1".into(),
                    data_addr: "http://127.0.0.1:2".into(),
                    rest_addr: "http://127.0.0.1:3".into(),
                    nfs_addr: String::new(),
                    ownerfs_enabled: false,
                    storage_devices: vec![StorageDeviceDescriptor {
                        device_id: "target-device".into(),
                        device_epoch: 1,
                        catalog_revision: 0,
                        failure_domain: "target-fd".into(),
                    }],
                    lease_ttl: std::time::Duration::from_millis(50),
                },
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(75)).await;
        let request = claim_request("observe-lost-target");
        assert!(
            fixture
                .service
                .claim_replication_task(request.clone())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .service
                .claim_replication_task(request)
                .await
                .unwrap()
                .is_none()
        );
        let task = task_record(&fixture, &claim).await;
        assert_eq!(task.state, ReplicationTaskState::Pending);
        assert!(task.claim.is_none());
        assert!(matches!(
            fixture
                .store
                .read(MetaRead::DfsPlacement(fixture.copy.chunk_id.clone()))
                .await
                .unwrap()
                .entity,
            Some(MetaEntity::DfsPlacement(PlacementRecord {
                health: PlacementHealth::UnderReplicated,
                ..
            }))
        ));
        register(
            &fixture.store,
            "target",
            "target-restored",
            vec![StorageDeviceDescriptor {
                device_id: "target-device".into(),
                device_epoch: 1,
                catalog_revision: 0,
                failure_domain: "target-fd".into(),
            }],
        )
        .await;
        assert!(
            fixture
                .service
                .claim_replication_task(claim_request("claim-after-target-restored"))
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn repair_report_requires_full_desired_receipts() {
    let fixture = underreplicated_fixture().await;
    let claim = fixture
        .service
        .claim_replication_task(claim_request("claim-short-report"))
        .await
        .unwrap()
        .unwrap();
    let err = fixture
        .service
        .report_replication_task(ReportReplicationTask {
            caller_id: "receiver".into(),
            caller_session_id: "receiver-original".into(),
            caller_node_epoch: 1,
            operation_id: OperationId::new("report-short"),
            claim,
            durable_acks: Vec::new(),
            error: None,
            source_invalid: false,
        })
        .await
        .unwrap_err();
    assert!(err.to_string().contains("fewer ACKs"));
}

#[tokio::test]
async fn source_invalid_marks_only_proven_source_and_blocks_without_live_source() {
    let fixture = underreplicated_fixture().await;
    let claim = fixture
        .service
        .claim_replication_task(claim_request("claim-bad-source"))
        .await
        .unwrap()
        .unwrap();
    let task = fixture
        .service
        .report_replication_task(ReportReplicationTask {
            caller_id: "receiver".into(),
            caller_session_id: "receiver-original".into(),
            caller_node_epoch: 1,
            operation_id: OperationId::new("report-bad-source"),
            claim: claim.clone(),
            durable_acks: Vec::new(),
            error: None,
            source_invalid: true,
        })
        .await
        .unwrap();
    assert_eq!(task.state, ReplicationTaskState::BlockedNoSource);
    assert!(task.claim.is_none());
    assert!(matches!(
        fixture
            .store
            .read(MetaRead::DfsCopy(claim.source_copy_id.clone()))
            .await
            .unwrap()
            .entity,
        Some(MetaEntity::DfsCopy(CopyRecord {
            state: CopyState::Corrupt,
            ..
        }))
    ));
    assert!(matches!(
        fixture
            .store
            .read(MetaRead::DfsPlacement(fixture.copy.chunk_id.clone()))
            .await
            .unwrap()
            .entity,
        Some(MetaEntity::DfsPlacement(PlacementRecord {
            health: PlacementHealth::BlockedNoSource,
            ..
        }))
    ));
}

#[tokio::test]
async fn corruption_report_excludes_bad_own_copy_and_persists_repair_debt() {
    let fixture = underreplicated_fixture().await;
    let claim = fixture
        .service
        .claim_replication_task(claim_request("claim-before-corruption-report"))
        .await
        .unwrap()
        .unwrap();
    fixture
        .service
        .report_replication_task(ReportReplicationTask {
            caller_id: claim.worker_node_id.clone(),
            caller_session_id: claim.worker_session_id.clone(),
            caller_node_epoch: claim.worker_node_epoch,
            operation_id: OperationId::new("complete-before-corruption-report"),
            durable_acks: repair_acks(&claim),
            error: None,
            source_invalid: false,
            claim,
        })
        .await
        .unwrap();
    let pre_report_placement = stored_placement(&fixture).await;
    let report = corruption_report(
        "report-own-corruption",
        &fixture.copy,
        node_catalog_revision(&fixture.copy).saturating_add(1),
    );
    fixture
        .service
        .report_chunk_corruption(report.clone())
        .await
        .unwrap();

    let copy = stored_copy(&fixture, &fixture.copy.id).await;
    assert_eq!(copy.state, CopyState::Corrupt);
    let placement = stored_placement(&fixture).await;
    assert_eq!(placement.health, PlacementHealth::UnderReplicated);
    assert_eq!(placement.copies, pre_report_placement.copies);
    let mut observed_copies = Vec::new();
    for copy_id in &placement.copies {
        observed_copies.push(stored_copy(&fixture, copy_id).await);
    }
    let mut excluded = std::collections::HashSet::new();
    excluded.insert(fixture.copy.id.clone());
    assert_eq!(
        live_sources_among(&observed_copies, &excluded, &fixture.service, now_unix_ms(),)
            .await
            .unwrap()
            .count,
        1
    );
    let task = stored_repair_task(&fixture).await;
    assert_eq!(task.state, ReplicationTaskState::Pending);
    assert!(task.claim.is_none());
    assert_eq!(task.existing_copies, placement.copies);
    assert_eq!(
        fixture
            .service
            .report_chunk_corruption(report)
            .await
            .unwrap(),
        ()
    );
}

#[tokio::test]
async fn corruption_report_rejects_forged_identity_device_revision_and_session() {
    let fixture = underreplicated_fixture().await;
    let mut other_node = corruption_report(
        "report-forged-node",
        &fixture.copy,
        node_catalog_revision(&fixture.copy).saturating_add(1),
    );
    other_node.caller_id = "target".into();
    other_node.caller_session_id = "target-original".into();
    assert!(
        fixture
            .service
            .report_chunk_corruption(other_node)
            .await
            .is_err()
    );

    let mut other_device = corruption_report(
        "report-forged-device",
        &fixture.copy,
        node_catalog_revision(&fixture.copy).saturating_add(1),
    );
    other_device.device_id = "other-device".into();
    assert!(
        fixture
            .service
            .report_chunk_corruption(other_device)
            .await
            .is_err()
    );

    let mut zero_revision = corruption_report("report-zero-revision", &fixture.copy, 0);
    assert!(
        fixture
            .service
            .report_chunk_corruption(zero_revision.clone())
            .await
            .is_err()
    );

    zero_revision.operation_id = OperationId::new("report-forged-session");
    zero_revision.catalog_revision = node_catalog_revision(&fixture.copy).saturating_add(1);
    zero_revision.caller_session_id = "stale-session".into();
    assert!(
        fixture
            .service
            .report_chunk_corruption(zero_revision)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn corruption_report_exact_replay_does_not_remark_newer_repaired_copy() {
    let fixture = fixture().await;
    fixture
        .service
        .initialize_replication_config()
        .await
        .unwrap();
    let report_revision = node_catalog_revision(&fixture.copy).saturating_add(1);
    let report = corruption_report("report-replay-corruption", &fixture.copy, report_revision);
    fixture
        .service
        .report_chunk_corruption(report.clone())
        .await
        .unwrap();

    let mut repaired = fixture.copy.clone();
    repaired.state = CopyState::Ready;
    if let CopyLocation::Node {
        catalog_revision, ..
    } = &mut repaired.location
    {
        *catalog_revision = report_revision.saturating_add(1);
    }
    overwrite_copy(
        &fixture.store,
        repaired.clone(),
        "overwrite-newer-repaired-copy",
    )
    .await;
    fixture
        .service
        .report_chunk_corruption(report)
        .await
        .unwrap();
    assert_eq!(stored_copy(&fixture, &fixture.copy.id).await, repaired);
}

#[tokio::test]
async fn corruption_report_fresh_stale_quarantine_ack_preserves_newer_repair() {
    let fixture = fixture().await;
    fixture
        .service
        .initialize_replication_config()
        .await
        .unwrap();
    let report_revision = node_catalog_revision(&fixture.copy).saturating_add(1);
    let report = corruption_report("report-before-fresh-stale", &fixture.copy, report_revision);
    fixture
        .service
        .report_chunk_corruption(report)
        .await
        .unwrap();

    let mut repaired = fixture.copy.clone();
    repaired.state = CopyState::Ready;
    if let CopyLocation::Node {
        catalog_revision, ..
    } = &mut repaired.location
    {
        *catalog_revision = report_revision.saturating_add(1);
    }
    overwrite_copy(
        &fixture.store,
        repaired.clone(),
        "overwrite-newer-repaired-copy-before-fresh-stale",
    )
    .await;

    let mut stale = corruption_report(
        "report-fresh-stale-quarantine",
        &fixture.copy,
        report_revision,
    );
    fixture
        .service
        .report_chunk_corruption(stale.clone())
        .await
        .unwrap();
    assert_eq!(stored_copy(&fixture, &fixture.copy.id).await, repaired);

    fixture
        .service
        .report_chunk_corruption(stale.clone())
        .await
        .unwrap();
    stale.catalog_revision = node_catalog_revision(&repaired).saturating_add(1);
    assert!(
        fixture
            .service
            .report_chunk_corruption(stale)
            .await
            .is_err()
    );
    assert_eq!(stored_copy(&fixture, &fixture.copy.id).await, repaired);
}

#[tokio::test]
async fn corruption_report_rejects_modified_request_reusing_same_operation() {
    let fixture = fixture().await;
    fixture
        .service
        .initialize_replication_config()
        .await
        .unwrap();
    let mut report = corruption_report(
        "report-digest-bound",
        &fixture.copy,
        node_catalog_revision(&fixture.copy).saturating_add(1),
    );
    fixture
        .service
        .report_chunk_corruption(report.clone())
        .await
        .unwrap();
    report.catalog_revision = report.catalog_revision.saturating_add(1);
    assert!(
        fixture
            .service
            .report_chunk_corruption(report)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn corruption_report_blocks_when_all_sources_are_bad() {
    let fixture = fixture().await;
    fixture
        .service
        .initialize_replication_config()
        .await
        .unwrap();
    let report = corruption_report(
        "report-only-source-corruption",
        &fixture.copy,
        node_catalog_revision(&fixture.copy).saturating_add(1),
    );
    fixture
        .service
        .report_chunk_corruption(report)
        .await
        .unwrap();
    assert_eq!(
        stored_copy(&fixture, &fixture.copy.id).await.state,
        CopyState::Corrupt
    );
    assert_eq!(
        stored_placement(&fixture).await.health,
        PlacementHealth::BlockedNoSource
    );
    assert_eq!(
        stored_repair_task(&fixture).await.state,
        ReplicationTaskState::BlockedNoSource
    );
}

#[tokio::test]
async fn late_exact_report_with_full_receipts_completes_and_replays() {
    let fixture = underreplicated_fixture().await;
    let mut claim = fixture
        .service
        .claim_replication_task(claim_request("claim-late-report"))
        .await
        .unwrap()
        .unwrap();
    let mut task = task_record(&fixture, &claim).await;
    claim.expires_at_unix_ms = 1;
    task.claim = Some(Box::new(claim.clone()));
    task.next_retry_unix_ms = 1;
    overwrite_task(&fixture.store, task, "expire-running-claim").await;

    let report = ReportReplicationTask {
        caller_id: "receiver".into(),
        caller_session_id: "receiver-original".into(),
        caller_node_epoch: 1,
        operation_id: OperationId::new("report-late-success"),
        durable_acks: repair_acks(&claim),
        error: None,
        source_invalid: false,
        claim: claim.clone(),
    };
    let task = fixture
        .service
        .report_replication_task(report.clone())
        .await
        .unwrap();
    assert_eq!(task.state, ReplicationTaskState::Completed);
    assert_eq!(task.placement_epoch, claim.replica_group.placement_epoch);
    assert_eq!(task.desired_copies, claim.replication.desired_copies);
    assert_eq!(
        fixture
            .service
            .report_replication_task(report)
            .await
            .unwrap(),
        task
    );
}

#[tokio::test]
async fn stale_reassigned_report_returns_superseded_code() {
    let fixture = underreplicated_fixture().await;
    let mut old_claim = fixture
        .service
        .claim_replication_task(claim_request("claim-old"))
        .await
        .unwrap()
        .unwrap();
    let mut task = task_record(&fixture, &old_claim).await;
    old_claim.expires_at_unix_ms = 1;
    task.claim = Some(Box::new(old_claim.clone()));
    task.next_retry_unix_ms = 1;
    overwrite_task(&fixture.store, task, "expire-old-claim").await;
    let new_claim = fixture
        .service
        .claim_replication_task(claim_request("claim-new"))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(new_claim.operation_id, old_claim.operation_id);

    let err = fixture
        .service
        .report_replication_task(ReportReplicationTask {
            caller_id: "receiver".into(),
            caller_session_id: "receiver-original".into(),
            caller_node_epoch: 1,
            operation_id: OperationId::new("report-stale"),
            durable_acks: repair_acks(&old_claim),
            error: None,
            source_invalid: false,
            claim: old_claim,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), afs_error::META_DFS_REPAIR_SUPERSEDED);
}

#[tokio::test]
async fn mismatched_source_copy_is_not_claimable() {
    let fixture = underreplicated_fixture().await;
    let mut bad = fixture.copy.clone();
    bad.persisted_bytes = bad.persisted_bytes.saturating_add(1);
    overwrite_copy(&fixture.store, bad, "mismatch-source-copy").await;
    let claim = fixture
        .service
        .claim_replication_task(claim_request("claim-mismatch-source"))
        .await
        .unwrap();
    assert!(claim.is_none());
}

#[tokio::test]
async fn recovered_read_copy_rejects_regressed_missing_expired_or_wrong_authority() {
    let fixture = fixture().await;
    let session = fixture
        .restart(fixture.local.device_descriptor().unwrap())
        .await;
    let now = now_unix_ms();
    let mut future_copy = fixture.copy.clone();
    if let CopyLocation::Node { node_epoch, .. } = &mut future_copy.location {
        *node_epoch = session.lease_epoch + 1;
    }
    assert!(serving_read_copy(&future_copy, &session, now).is_none());
    let mut bad = session.clone();
    bad.storage_devices.clear();
    assert!(serving_read_copy(&fixture.copy, &bad, now).is_none());
    bad = session.clone();
    bad.node_id = "other-node".into();
    assert!(serving_read_copy(&fixture.copy, &bad, now).is_none());
    bad = session.clone();
    bad.expires_at_unix_ms = now;
    assert!(serving_read_copy(&fixture.copy, &bad, now).is_none());
    let mut corrupt = fixture.copy.clone();
    corrupt.state = CopyState::Corrupt;
    assert!(serving_read_copy(&corrupt, &session, now).is_none());
    let mut zero_epoch = fixture.copy.clone();
    if let CopyLocation::Node { node_epoch, .. } = &mut zero_epoch.location {
        *node_epoch = 0;
    }
    assert!(serving_read_copy(&zero_epoch, &session, now).is_none());
}

async fn seed_chunk(fixture: &Fixture) -> ChunkObject {
    match fixture
        .store
        .read(MetaRead::DfsChunk(fixture.copy.chunk_id.clone()))
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::DfsChunk(chunk)) => chunk,
        _ => panic!("fixture chunk is missing"),
    }
}

/// Adds `count` Satisfied placements with one live copy each on `receiver`, whose
/// device is the fixture's.
async fn seed_satisfied_placements(fixture: &Fixture, count: usize) {
    let chunk = seed_chunk(fixture).await;
    for batch in 0..count.div_ceil(256) {
        let key = RequestKey::new("fixture", format!("seed-placements-{batch}"));
        let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
        txn.conditions
            .push(TxnCondition::RequestAbsent(key.clone()));
        for index in (batch * 256)..((batch + 1) * 256).min(count) {
            let chunk_id = crate::dfs::ChunkId::new(format!("seed-chunk-{index:08}"));
            let mut copy = fixture.copy.clone();
            copy.id = CopyId::new(format!("seed-copy-{index:08}"));
            copy.chunk_id = chunk_id.clone();
            txn.mutations.extend([
                TxnMutation::Put(MetaEntity::DfsChunk(ChunkObject {
                    id: chunk_id.clone(),
                    ..chunk.clone()
                })),
                TxnMutation::Put(MetaEntity::DfsCopy(copy.clone())),
                TxnMutation::Put(MetaEntity::DfsPlacement(PlacementRecord {
                    chunk_id,
                    replica_group_id: ReplicaGroupId::new("seed"),
                    placement_epoch: 1,
                    desired_copies: 1,
                    copies: vec![copy.id],
                    health: PlacementHealth::Satisfied,
                })),
            ]);
        }
        txn.mutations
            .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
                request: key,
                operation: StoreOperation::DfsCommitFileVersion,
                result: OperationResult::Empty,
            }));
        fixture.store.compare_and_commit(txn).await.unwrap();
    }
}

#[tokio::test]
async fn an_idle_claim_does_not_look_at_placements_once_the_patrol_finished() {
    let fixture = fixture().await;
    seed_satisfied_placements(&fixture, PATROL_PAGE * 2 + PATROL_PAGE / 2).await;
    let checked = || fixture.service.gc_metrics().repair_placements_checked.get();
    let mut pages = 0;
    for call in 0.. {
        let before = checked();
        fixture
            .service
            .claim_replication_task(claim_request(&format!("idle-claim-{call}")))
            .await
            .unwrap();
        let looked_at = checked() - before;
        assert!(
            looked_at <= PATROL_PAGE as u64 + 1,
            "one patrol page per claim"
        );
        if looked_at == 0 {
            break;
        }
        pages += 1;
        assert!(pages <= 3, "two and a half pages of placements take three");
    }
    let before = checked();
    for call in 0..5 {
        fixture
            .service
            .claim_replication_task(claim_request(&format!("after-claim-{call}")))
            .await
            .unwrap();
    }
    assert_eq!(checked(), before, "idle claims read no placement");
}

#[tokio::test]
async fn a_session_change_restarts_the_patrol_and_finds_lost_replicas_in_bounded_claims() {
    let fixture = fixture().await;
    register(
        &fixture.store,
        "target",
        "target-original",
        vec![StorageDeviceDescriptor {
            device_id: "target-device".into(),
            device_epoch: 1,
            catalog_revision: 0,
            failure_domain: "target-fd".into(),
        }],
    )
    .await;
    let target_epoch = match fixture
        .store
        .read(MetaRead::CurrentNodeSession {
            node_id: "target".into(),
        })
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::NodeSession(session)) => session.lease_epoch,
        _ => panic!("target session is missing"),
    };
    // A satisfied placement beyond the first page that loses its only source.
    seed_satisfied_placements(&fixture, PATROL_PAGE + PATROL_PAGE / 2).await;
    let lost = {
        let key = RequestKey::new("fixture", "lost-placement");
        let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
        txn.conditions
            .push(TxnCondition::RequestAbsent(key.clone()));
        let chunk_id = crate::dfs::ChunkId::new("zz-lost-chunk");
        let chunk = seed_chunk(&fixture).await;
        let mut copy = fixture.copy.clone();
        copy.id = CopyId::new("zz-lost-copy");
        copy.chunk_id = chunk_id.clone();
        copy.location = CopyLocation::Node {
            node_id: "target".into(),
            node_epoch: target_epoch,
            device_id: "target-device".into(),
            device_epoch: 1,
            catalog_revision: 0,
        };
        txn.mutations.extend([
            TxnMutation::Put(MetaEntity::DfsChunk(ChunkObject {
                id: chunk_id.clone(),
                ..chunk
            })),
            TxnMutation::Put(MetaEntity::DfsCopy(copy.clone())),
            TxnMutation::Put(MetaEntity::DfsPlacement(PlacementRecord {
                chunk_id: chunk_id.clone(),
                replica_group_id: ReplicaGroupId::new("seed"),
                placement_epoch: 1,
                desired_copies: 1,
                copies: vec![copy.id],
                health: PlacementHealth::Satisfied,
            })),
            TxnMutation::RecordRequestOutcome(RequestOutcome {
                request: key,
                operation: StoreOperation::DfsCommitFileVersion,
                result: OperationResult::Empty,
            }),
        ]);
        fixture.store.compare_and_commit(txn).await.unwrap();
        chunk_id
    };
    let debt_for_lost = |entities: Vec<MetaEntity>| {
        entities.iter().any(|entity| {
            matches!(entity, MetaEntity::DfsReplicationTask(task) if task.chunk_id == lost)
        })
    };
    // Before the node is lost: the patrol ends and the placement stays Satisfied.
    let mut call = 0;
    loop {
        call += 1;
        let before = fixture.service.gc_metrics().repair_placements_checked.get();
        fixture
            .service
            .claim_replication_task(claim_request(&format!("before-loss-{call}")))
            .await
            .unwrap();
        if fixture.service.gc_metrics().repair_placements_checked.get() == before {
            break;
        }
    }
    let tasks = fixture
        .store
        .read(MetaRead::DfsReplicationTasks)
        .await
        .unwrap();
    assert!(!debt_for_lost(tasks.entities));
    // The node holding the copy is replaced: the patrol starts over and reaches it.
    register(
        &fixture.store,
        "target",
        "target-replaced",
        vec![StorageDeviceDescriptor {
            device_id: "target-device-2".into(),
            device_epoch: 2,
            catalog_revision: 0,
            failure_domain: "target-fd".into(),
        }],
    )
    .await;
    for call in 0..4 {
        fixture
            .service
            .claim_replication_task(claim_request(&format!("after-loss-{call}")))
            .await
            .unwrap();
        let tasks = fixture
            .store
            .read(MetaRead::DfsReplicationTasks)
            .await
            .unwrap();
        if debt_for_lost(tasks.entities) {
            return;
        }
    }
    panic!("the patrol must reach the lost placement within pages of all placements");
}

#[tokio::test]
async fn every_lost_replica_a_patrol_finds_gets_its_debt_recorded() {
    let fixture = fixture().await;
    register(
        &fixture.store,
        "target",
        "target-original",
        vec![StorageDeviceDescriptor {
            device_id: "target-device".into(),
            device_epoch: 1,
            catalog_revision: 0,
            failure_domain: "target-fd".into(),
        }],
    )
    .await;
    let target_epoch = match fixture
        .store
        .read(MetaRead::CurrentNodeSession {
            node_id: "target".into(),
        })
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::NodeSession(session)) => session.lease_epoch,
        _ => panic!("target session is missing"),
    };
    let chunk = seed_chunk(&fixture).await;
    let lost = (0..5)
        .map(|index| crate::dfs::ChunkId::new(format!("lost-chunk-{index}")))
        .collect::<Vec<_>>();
    for chunk_id in &lost {
        let key = RequestKey::new("fixture", format!("seed-{}", chunk_id.0));
        let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
        txn.conditions
            .push(TxnCondition::RequestAbsent(key.clone()));
        let mut copy = fixture.copy.clone();
        copy.id = CopyId::new(format!("copy-of-{}", chunk_id.0));
        copy.chunk_id = chunk_id.clone();
        copy.location = CopyLocation::Node {
            node_id: "target".into(),
            node_epoch: target_epoch,
            device_id: "target-device".into(),
            device_epoch: 1,
            catalog_revision: 0,
        };
        txn.mutations.extend([
            TxnMutation::Put(MetaEntity::DfsChunk(ChunkObject {
                id: chunk_id.clone(),
                ..chunk.clone()
            })),
            TxnMutation::Put(MetaEntity::DfsCopy(copy.clone())),
            TxnMutation::Put(MetaEntity::DfsPlacement(PlacementRecord {
                chunk_id: chunk_id.clone(),
                replica_group_id: ReplicaGroupId::new("seed"),
                placement_epoch: 1,
                desired_copies: 1,
                copies: vec![copy.id],
                health: PlacementHealth::Satisfied,
            })),
            TxnMutation::RecordRequestOutcome(RequestOutcome {
                request: key,
                operation: StoreOperation::DfsCommitFileVersion,
                result: OperationResult::Empty,
            }),
        ]);
        fixture.store.compare_and_commit(txn).await.unwrap();
    }
    let claim = |id: String| {
        let service = fixture.service.clone();
        async move {
            service
                .claim_replication_task(claim_request(&id))
                .await
                .unwrap()
        }
    };
    // The patrol finishes with every placement healthy.
    claim("before".into()).await;
    claim("before-2".into()).await;
    // The node is replaced: one page finds all five, one claim can take only one.
    register(
        &fixture.store,
        "target",
        "target-replaced",
        vec![StorageDeviceDescriptor {
            device_id: "target-device-2".into(),
            device_epoch: 2,
            catalog_revision: 0,
            failure_domain: "target-fd".into(),
        }],
    )
    .await;
    for call in 0..lost.len() + 1 {
        claim(format!("after-{call}")).await;
    }
    let tasks = fixture
        .store
        .read(MetaRead::DfsReplicationTasks)
        .await
        .unwrap()
        .entities;
    for chunk_id in &lost {
        assert!(
            tasks.iter().any(|entity| matches!(entity,
                MetaEntity::DfsReplicationTask(task) if task.chunk_id == *chunk_id)),
            "{chunk_id:?} lost its debt once the patrol moved past it"
        );
    }
}

/// Seeds `count` Satisfied placements whose one copy lives on `target`, with chunk
/// ids that sort after everything else, and returns those ids.
async fn seed_placements_on_target(
    fixture: &Fixture,
    prefix: &str,
    count: usize,
) -> Vec<crate::dfs::ChunkId> {
    let target_epoch = match fixture
        .store
        .read(MetaRead::CurrentNodeSession {
            node_id: "target".into(),
        })
        .await
        .unwrap()
        .entity
    {
        Some(MetaEntity::NodeSession(session)) => session.lease_epoch,
        _ => panic!("target session is missing"),
    };
    let chunk = seed_chunk(fixture).await;
    let mut ids = Vec::new();
    for index in 0..count {
        let chunk_id = crate::dfs::ChunkId::new(format!("{prefix}-{index:06}"));
        let key = RequestKey::new("fixture", format!("seed-{}", chunk_id.0));
        let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCommitFileVersion);
        txn.conditions
            .push(TxnCondition::RequestAbsent(key.clone()));
        let mut copy = fixture.copy.clone();
        copy.id = CopyId::new(format!("copy-of-{}", chunk_id.0));
        copy.chunk_id = chunk_id.clone();
        copy.location = CopyLocation::Node {
            node_id: "target".into(),
            node_epoch: target_epoch,
            device_id: "target-device".into(),
            device_epoch: 1,
            catalog_revision: 0,
        };
        txn.mutations.extend([
            TxnMutation::Put(MetaEntity::DfsChunk(ChunkObject {
                id: chunk_id.clone(),
                ..chunk.clone()
            })),
            TxnMutation::Put(MetaEntity::DfsCopy(copy.clone())),
            TxnMutation::Put(MetaEntity::DfsPlacement(PlacementRecord {
                chunk_id: chunk_id.clone(),
                replica_group_id: ReplicaGroupId::new("seed"),
                placement_epoch: 1,
                desired_copies: 1,
                copies: vec![copy.id],
                health: PlacementHealth::Satisfied,
            })),
            TxnMutation::RecordRequestOutcome(RequestOutcome {
                request: key,
                operation: StoreOperation::DfsCommitFileVersion,
                result: OperationResult::Empty,
            }),
        ]);
        fixture.store.compare_and_commit(txn).await.unwrap();
        ids.push(chunk_id);
    }
    ids
}

async fn register_target(fixture: &Fixture, session: &str, device: &str) {
    register(
        &fixture.store,
        "target",
        session,
        vec![StorageDeviceDescriptor {
            device_id: device.into(),
            device_epoch: 1,
            catalog_revision: 0,
            failure_domain: "target-fd".into(),
        }],
    )
    .await;
}

async fn chunks_with_debt(fixture: &Fixture) -> std::collections::BTreeSet<crate::dfs::ChunkId> {
    fixture
        .store
        .read(MetaRead::DfsReplicationTasks)
        .await
        .unwrap()
        .entities
        .into_iter()
        .filter_map(|entity| match entity {
            MetaEntity::DfsReplicationTask(task) => Some(task.chunk_id),
            _ => None,
        })
        .collect()
}

/// Q08: a session change while the patrol's finds still wait in the list
/// restarts the patrol over the same placements. One claim then sees each
/// waiting chunk twice (from the list, then from the page); the second sighting
/// must not drop it from the list, because only one of them gets recorded.
#[tokio::test]
async fn a_restarted_patrol_keeps_every_unrecorded_find_in_the_waiting_list() {
    let fixture = fixture().await;
    register_target(&fixture, "target-original", "target-device").await;
    let lost = seed_placements_on_target(&fixture, "lost", 5).await;
    for call in 0..2 {
        fixture
            .service
            .claim_replication_task(claim_request(&format!("healthy-{call}")))
            .await
            .unwrap();
    }
    assert!(chunks_with_debt(&fixture).await.is_empty());
    // The node restarts with an empty disk: one claim finds all five lost and
    // records one.
    register_target(&fixture, "target-wiped", "target-device-2").await;
    fixture
        .service
        .claim_replication_task(claim_request("found"))
        .await
        .unwrap();
    assert_eq!(chunks_with_debt(&fixture).await.len(), 1);
    // It restarts again before the others are recorded: a new lap.
    register_target(&fixture, "target-restarted", "target-device-3").await;
    for call in 0..lost.len() + 1 {
        fixture
            .service
            .claim_replication_task(claim_request(&format!("record-{call}")))
            .await
            .unwrap();
    }
    let with_debt = chunks_with_debt(&fixture).await;
    let patrol = fixture.service.repair_patrol.lock().unwrap();
    for chunk_id in &lost {
        assert!(
            with_debt.contains(chunk_id) || patrol.has_suspect(chunk_id),
            "{chunk_id:?} left the waiting list without its debt being recorded"
        );
    }
}

#[tokio::test]
async fn more_lost_placements_than_the_waiting_list_holds_all_get_their_debt() {
    let fixture = fixture().await;
    register_target(&fixture, "target-original", "target-device").await;
    // More than the list holds, and over several patrol pages.
    let lost_count = PATROL_SUSPECTS_MAX * 5 + 3;
    let lost = seed_placements_on_target(&fixture, "lost", lost_count).await;
    // Let the first patrol find them all healthy.
    for call in 0..4 {
        fixture
            .service
            .claim_replication_task(claim_request(&format!("healthy-{call}")))
            .await
            .unwrap();
    }
    assert!(chunks_with_debt(&fixture).await.is_empty());
    register_target(&fixture, "target-replaced", "target-device-2").await;
    for call in 0.. {
        assert!(
            call <= lost_count * 2,
            "the patrol must resume after the waiting list drains"
        );
        fixture
            .service
            .claim_replication_task(claim_request(&format!("drain-{call}")))
            .await
            .unwrap();
        let with_debt = chunks_with_debt(&fixture).await;
        if lost.iter().all(|chunk| with_debt.contains(chunk)) {
            return;
        }
    }
}

#[tokio::test]
async fn a_session_changing_during_every_claim_cannot_keep_the_patrol_from_far_placements() {
    let fixture = fixture().await;
    register_target(&fixture, "target-original", "target-device").await;
    // Healthy placements on a node that stays: several pages before the far one.
    seed_satisfied_placements(&fixture, PATROL_PAGE * 3).await;
    let far = seed_placements_on_target(&fixture, "z-far", 1).await;
    for call in 0..5 {
        fixture
            .service
            .claim_replication_task(claim_request(&format!("healthy-{call}")))
            .await
            .unwrap();
    }
    // The far placement's only copy goes first, then another node flaps every
    // claim: each flap is a change of the live sessions.
    register_target(&fixture, "target-replaced", "target-device-2").await;
    let mut found = false;
    for call in 0..5_usize {
        register(
            &fixture.store,
            "flapping",
            &format!("flap-{call}"),
            vec![StorageDeviceDescriptor {
                device_id: format!("flap-device-{call}"),
                device_epoch: 1,
                catalog_revision: 0,
                failure_domain: "flap-fd".into(),
            }],
        )
        .await;
        fixture
            .service
            .claim_replication_task(claim_request(&format!("flap-claim-{call}")))
            .await
            .unwrap();
        if chunks_with_debt(&fixture).await.contains(&far[0])
            || fixture
                .service
                .repair_patrol
                .lock()
                .unwrap()
                .has_suspect(&far[0])
        {
            found = true;
            break;
        }
    }
    assert!(found, "a change must not send the patrol back to the start");
}

/// H2 step 2: version holders and holder grants (plan/15 §1.2, §2.2.1–§2.2.2).
mod holder_grants {
    use super::*;
    use crate::dfs::{
        DfsHolderGrant, DfsVersionHoldersRequest, HOLDER_GRANT_TOKEN_LEN, ValidateDfsHolderGrant,
    };

    async fn session(f: &Fixture, node: &str) -> NodeSession {
        match f
            .store
            .read(MetaRead::CurrentNodeSession {
                node_id: node.into(),
            })
            .await
            .unwrap()
            .entity
        {
            Some(MetaEntity::NodeSession(session)) => session,
            _ => panic!("session {node} is missing"),
        }
    }

    /// `node` opens the fixture's version, shared or not.
    async fn open(f: &Fixture, node: &str, reader: u64, shared: bool) {
        let session = session(f, node).await;
        f.service.readers.insert(
            node,
            &session.session_id,
            reader,
            &InodeId::new("file"),
            Some(&FileVersionId::new("version")),
            shared,
        );
    }

    fn holders_request(caller: &str) -> DfsVersionHoldersRequest {
        DfsVersionHoldersRequest {
            caller_id: caller.into(),
            namespace_id: NamespaceId::new("default"),
            file_version_id: FileVersionId::new("version"),
            layout_root_id: LayoutRootId::new("layout"),
        }
    }

    /// "reader" reads the version and gets "receiver" (a sharing reader) as holder.
    async fn holder_grant(f: &Fixture) -> DfsHolderGrant {
        open(f, "receiver", 7, true).await;
        open(f, "reader", 1, false).await;
        let holders = f
            .service
            .version_holders(holders_request("reader"))
            .await
            .unwrap();
        assert_eq!(holders.len(), 1);
        assert_eq!(holders[0].node_id, "receiver");
        holders[0].grant.clone()
    }

    async fn validate(f: &Fixture, grant: &DfsHolderGrant) -> Result<u64> {
        let receiver = session(f, "receiver").await;
        f.service
            .validate_holder_grant(ValidateDfsHolderGrant {
                receiver_node_id: "receiver".into(),
                receiver_node_epoch: receiver.lease_epoch,
                peer_node_id: "reader".into(),
                grant: grant.clone(),
            })
            .await
            .map(|authorized| authorized.expires_at_unix_ms)
    }

    #[tokio::test]
    async fn h2_holder_grant_is_signed_for_the_caller_and_validated_by_the_holder() {
        let f = fixture().await;
        let grant = holder_grant(&f).await;
        assert!(grant.token.starts_with("dfs-read-holder-v1:"));
        assert_eq!(grant.token.len(), HOLDER_GRANT_TOKEN_LEN);
        assert_eq!(grant.caller_node_id, "reader");
        assert_eq!(grant.holder_node_id, "receiver");
        let expires = validate(&f, &grant).await.unwrap();
        // The holder may keep it at most 2 s (plan/15 §2.2.4).
        assert!(expires <= now_unix_ms() + 2_000);
    }

    /// T17 (N1): only a reader of the version learns its holders; a holder
    /// never lists itself, and an unshared reader is not a holder.
    #[tokio::test]
    async fn h2_t17_holders_are_listed_only_to_readers_of_the_version() {
        let f = fixture().await;
        open(&f, "receiver", 7, true).await;
        assert!(
            f.service
                .version_holders(holders_request("reader"))
                .await
                .unwrap()
                .is_empty(),
            "a Node that does not read the version learns nothing"
        );
        assert!(
            f.service
                .version_holders(holders_request("receiver"))
                .await
                .unwrap()
                .is_empty(),
            "a holder is never offered to itself"
        );
        open(&f, "reader", 1, false).await;
        let holders = f
            .service
            .version_holders(holders_request("reader"))
            .await
            .unwrap();
        assert_eq!(holders.len(), 1);
        f.service
            .readers
            .release("receiver", &session(&f, "receiver").await.session_id, &[7]);
        open(&f, "receiver", 8, false).await;
        assert!(
            f.service
                .version_holders(holders_request("reader"))
                .await
                .unwrap()
                .is_empty(),
            "an unshared reader is not a holder"
        );
    }

    /// T18: replays and forgeries are all refused.
    #[tokio::test]
    async fn h2_t18_holder_grant_replays_and_forgeries_are_denied() {
        let f = fixture().await;
        let grant = holder_grant(&f).await;
        let denied = |result: Result<u64>| {
            assert_eq!(
                result.unwrap_err().kind(),
                afs_error::ErrorKind::PermissionDenied
            );
        };
        // Any field changed without a new MAC, the deadline above all.
        let mut later = grant.clone();
        later.expires_at_unix_ms += 60_000;
        denied(validate(&f, &later).await);
        let mut other_version = grant.clone();
        other_version.layout_root_id = LayoutRootId::new("other");
        denied(validate(&f, &other_version).await);
        let mut other_caller = grant.clone();
        other_caller.caller_node_epoch += 1;
        denied(validate(&f, &other_caller).await);
        // Sent to another holder, or to the holder in another epoch.
        let mut other_holder = grant.clone();
        other_holder.holder_node_id = "reader".into();
        denied(validate(&f, &other_holder).await);
        let receiver = session(&f, "receiver").await;
        denied(
            f.service
                .validate_holder_grant(ValidateDfsHolderGrant {
                    receiver_node_id: "receiver".into(),
                    receiver_node_epoch: receiver.lease_epoch + 1,
                    peer_node_id: "reader".into(),
                    grant: grant.clone(),
                })
                .await
                .map(|value| value.expires_at_unix_ms),
        );
        // Presented by a peer other than the caller.
        denied(
            f.service
                .validate_holder_grant(ValidateDfsHolderGrant {
                    receiver_node_id: "receiver".into(),
                    receiver_node_epoch: receiver.lease_epoch,
                    peer_node_id: "receiver".into(),
                    grant: grant.clone(),
                })
                .await
                .map(|value| value.expires_at_unix_ms),
        );
        // A per-copy token, or a MAC of the per-copy domain, in a holder grant.
        let mut per_copy = grant.clone();
        per_copy.token = format!(
            "dfs-read-v1:{}",
            &grant.token["dfs-read-holder-v1:".len()..]
        );
        denied(validate(&f, &per_copy).await);
        let mut wrong_domain = grant.clone();
        let key = f.service.read_grant_key.as_ref().unwrap();
        let mut unsigned = grant.clone();
        unsigned.token.clear();
        let canonical = serde_json::to_vec(&("afs-dfs-read-v1", unsigned)).unwrap();
        wrong_domain.token = format!(
            "dfs-read-holder-v1:{}",
            blake3::keyed_hash(&key, &canonical).to_hex()
        );
        denied(validate(&f, &wrong_domain).await);
        // The genuine grant still validates.
        validate(&f, &grant).await.unwrap();
    }

    /// T18 (genuine MAC): the caller's session changed (a new epoch), or the
    /// holder restarted, after the grant was signed: refused by the session
    /// checks even though the MAC and the presented receiver epoch match.
    #[tokio::test]
    async fn h2_t18_genuine_grant_of_a_replaced_session_is_denied() {
        let f = fixture().await;
        let grant = holder_grant(&f).await;
        let old_receiver = session(&f, "receiver").await;
        validate(&f, &grant).await.unwrap();
        register(&f.store, "reader", "reader-restarted", Vec::new()).await;
        assert_eq!(
            validate(&f, &grant).await.unwrap_err().kind(),
            afs_error::ErrorKind::PermissionDenied,
            "the caller's session was replaced"
        );

        let f = fixture().await;
        let grant = holder_grant(&f).await;
        validate(&f, &grant).await.unwrap();
        register(&f.store, "receiver", "receiver-restarted", Vec::new()).await;
        assert_ne!(
            session(&f, "receiver").await.lease_epoch,
            old_receiver.lease_epoch
        );
        let result = f
            .service
            .validate_holder_grant(ValidateDfsHolderGrant {
                receiver_node_id: "receiver".into(),
                // The epoch the grant names, presented as is.
                receiver_node_epoch: grant.holder_node_epoch,
                peer_node_id: "reader".into(),
                grant: grant.clone(),
            })
            .await;
        assert_eq!(
            result.unwrap_err().kind(),
            afs_error::ErrorKind::PermissionDenied,
            "the holder restarted"
        );
    }

    /// N1 (code review): on an external backend Meta neither lists holders
    /// nor accepts a holder grant, even a genuine one.
    #[tokio::test]
    async fn h2_n1_external_backend_refuses_holder_grants() {
        let mut f = fixture().await;
        let grant = holder_grant(&f).await;
        validate(&f, &grant).await.unwrap();
        f.service.durability_policy = crate::dfs::DfsDurabilityPolicy::ExternalBackend {
            store_id: "seaweed-test".into(),
            generation: "generation-1".into(),
        };
        assert_eq!(
            validate(&f, &grant).await.unwrap_err().kind(),
            afs_error::ErrorKind::PermissionDenied
        );
        assert!(
            f.service
                .version_holders(holders_request("reader"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    async fn holder_grant_at(f: &Fixture, now: u64) -> DfsHolderGrant {
        let holders = f
            .service
            .version_holders_with_clock(holders_request("reader"), || now)
            .await
            .unwrap();
        assert_eq!(holders.len(), 1);
        assert_eq!(holders[0].node_id, "receiver");
        holders[0].grant.clone()
    }

    /// S2 (code review): refreshing the holder list within one window gives
    /// the same grant, token included, so holders keep hitting their
    /// authorization cache; the deadline stays at least 30 s ahead.
    #[tokio::test]
    async fn h2_s2_holder_grant_is_stable_within_a_window() {
        let f = fixture().await;
        open(&f, "receiver", 7, true).await;
        open(&f, "reader", 1, false).await;
        for start in [0, 10_000, 1_700_000_010_000] {
            let first = holder_grant_at(&f, start).await;
            assert_eq!(first.expires_at_unix_ms, start + 40_000);
            for offset in [1, 5_000, 9_999] {
                let refreshed = holder_grant_at(&f, start + offset).await;
                assert_eq!(refreshed, first, "window start {start}, offset {offset}");
                assert!(refreshed.expires_at_unix_ms >= start + offset + 30_000);
            }
        }
    }

    /// Crossing the grid boundary renews the deadline and its signed token.
    /// Further refreshes cannot return the preceding window's grant.
    #[tokio::test]
    async fn h2_s2_holder_grant_changes_at_the_window_boundary() {
        let f = fixture().await;
        open(&f, "receiver", 7, true).await;
        open(&f, "reader", 1, false).await;
        let first = holder_grant_at(&f, 19_999).await;
        assert_eq!(first.expires_at_unix_ms, 50_000);
        for now in [20_000, 20_004, 20_009, 20_014, 29_999] {
            let refreshed = holder_grant_at(&f, now).await;
            assert_eq!(refreshed.expires_at_unix_ms, 60_000, "{now}");
            assert_ne!(refreshed.token, first.token, "{now}");
        }
    }

    /// T13 (S4): once the holder stops sharing the version (close, or a
    /// report without the flag after a Meta restart), its grants are refused.
    #[tokio::test]
    async fn h2_t13_holder_that_stopped_sharing_is_refused() {
        let f = fixture().await;
        let grant = holder_grant(&f).await;
        validate(&f, &grant).await.unwrap();
        let receiver = session(&f, "receiver").await;
        f.service
            .readers
            .release("receiver", &receiver.session_id, &[7]);
        assert_eq!(
            validate(&f, &grant).await.unwrap_err().kind(),
            afs_error::ErrorKind::PermissionDenied
        );
        // T21 ②: a report without the flag rebuilds an unshared entry.
        f.service.readers.report(
            "receiver",
            &receiver.session_id,
            7,
            &[ReaderEntry {
                reader: 7,
                inode_id: InodeId::new("file"),
                version_id: Some(FileVersionId::new("version")),
                share_read_cache: false,
            }],
            true,
        );
        assert!(validate(&f, &grant).await.is_err());
        // T21 ①: a report with the flag restores the holder.
        f.service.readers.report(
            "receiver",
            &receiver.session_id,
            7,
            &[ReaderEntry {
                reader: 7,
                inode_id: InodeId::new("file"),
                version_id: Some(FileVersionId::new("version")),
                share_read_cache: true,
            }],
            true,
        );
        validate(&f, &grant).await.unwrap();
    }

    /// A per-copy grant is never accepted as a holder grant, nor the reverse
    /// (T12, Meta side).
    #[tokio::test]
    async fn h2_t12_per_copy_and_holder_grants_do_not_cross() {
        let f = fixture().await;
        let grant = holder_grant(&f).await;
        let receiver = session(&f, "receiver").await;
        let as_copy = DfsReadGrant {
            namespace_id: grant.namespace_id.clone(),
            file_version_id: grant.file_version_id.clone(),
            layout_root_id: grant.layout_root_id.clone(),
            caller_node_id: grant.caller_node_id.clone(),
            caller_node_epoch: grant.caller_node_epoch,
            expires_at_unix_ms: grant.expires_at_unix_ms,
            fence: 0,
            token: grant.token.clone(),
        };
        let result = f
            .service
            .validate_read_grants(ValidateDfsReadGrants {
                receiver_node_id: "receiver".into(),
                receiver_node_epoch: receiver.lease_epoch,
                peer_node_id: "reader".into(),
                validations: vec![DfsReadValidation {
                    grant: as_copy,
                    chunk_id: f.request.chunk_ids[0].clone(),
                    copy_id: f.copy.id.clone(),
                    chunk_offset: 0,
                    length: 4,
                }],
            })
            .await;
        assert_eq!(
            result.unwrap_err().kind(),
            afs_error::ErrorKind::PermissionDenied
        );
        let source = f.sources().await.remove(0);
        let mut as_holder = grant.clone();
        as_holder.token = source.grant.copy().unwrap().token.clone();
        assert!(validate(&f, &as_holder).await.is_err());
    }
}
