use super::*;
use crate::dfs::{ChunkEncoding, ChunkId, ContentDigest, DigestAlgorithm, Extent};
use std::collections::BTreeMap;
fn inode(id: &str, nlink: u32, head: &str) -> MetaEntity {
    MetaEntity::DfsInode(InodeRecord {
        namespace_id: NamespaceId::new("ns"),
        inode_id: InodeId::new(id),
        kind: InodeKind::Regular,
        attributes: InodeAttributes {
            mode: 0o600,
            uid: 0,
            gid: 0,
            nlink,
            atime_unix_ms: 0,
            mtime_unix_ms: 0,
            ctime_unix_ms: 0,
        },
        head_version: Some(FileVersionId::new(head)),
        symlink_target: None,
        xattrs: BTreeMap::new(),
        revision: 1,
    })
}
fn version(id: &str, owner: &str, chunk: &str) -> Vec<MetaEntity> {
    vec![
        MetaEntity::DfsFileVersion(FileVersion {
            id: FileVersionId::new(id),
            inode_id: InodeId::new(owner),
            parent_version: None,
            length: 4,
            layout_root: LayoutRootId::new(id),
            created_at_unix_ms: 0,
        }),
        MetaEntity::DfsLayoutRoot(
            LayoutRoot {
                id: LayoutRootId::new(id),
                file_length: 4,
                inline_extents: vec![Extent {
                    file_offset: 0,
                    length: 4,
                    chunk_id: ChunkId::new(chunk),
                    chunk_offset: 0,
                }],
            }
            .into(),
        ),
    ]
}
fn chunk(id: &str) -> MetaEntity {
    MetaEntity::DfsChunk(ChunkObject {
        id: ChunkId::new(id),
        length: 4,
        encoding: ChunkEncoding::Raw,
        content_digest: ContentDigest {
            algorithm: DigestAlgorithm::Blake3,
            bytes: [0; 32],
        },
    })
}
fn pin(id: &str) -> GcReference {
    GcReference {
        open_read: None,

        node_id: "reader".into(),
        session_id: "session".into(),
        reference_id: "open".into(),
        inode_id: Some(InodeId::new(id)),
        publication: false,
        chunks: vec![],
        retired_at_unix_ms: None,
        pinned_version: None,
    }
}
#[test]
fn cow_clone_retains_shared_chunks_after_source_is_unlinked() {
    let mut entities = vec![
        inode("source", 0, "v1"),
        inode("clone", 1, "v2"),
        chunk("shared"),
        chunk("garbage"),
    ];
    entities.extend(version("v1", "source", "shared"));
    entities.extend(version("v2", "clone", "shared"));
    let plan = plan_collection(&entities, &[], 100, 10);
    assert!(
        plan.keys
            .contains(&MetaKey::DfsFileVersion(FileVersionId::new("v1")))
    );
    assert!(
        !plan
            .keys
            .contains(&MetaKey::DfsFileVersion(FileVersionId::new("v2")))
    );
    assert_eq!(plan.chunks, vec![ChunkId::new("garbage")]);
}
/// A reader that opened v1 keeps v1 (and the head) until it closes and the
/// grace passes. Before R81 F2 any reference kept every version; now the
/// reference names the version it keeps.
#[test]
fn open_inode_retains_old_versions_until_last_reference_and_grace_are_gone() {
    let mut entities = vec![inode("mapped", 0, "v2"), chunk("old"), chunk("new")];
    entities.extend(version("v1", "mapped", "old"));
    entities.extend(version("v2", "mapped", "new"));
    let mut reference = pin("mapped");
    reference.pinned_version = Some(FileVersionId::new("v1"));
    assert!(
        plan_collection(&entities, &[reference.clone()], 100, 10)
            .chunks
            .is_empty()
    );
    reference.retired_at_unix_ms = Some(95);
    assert!(
        plan_collection(&entities, &[reference.clone()], 100, 10)
            .chunks
            .is_empty()
    );
    let plan = plan_collection(&entities, &[reference], 106, 10);
    assert_eq!(
        plan.chunks.len(),
        2,
        "both versions become unreachable only after close and grace"
    );
}

/// R81 F2: an open file no longer keeps every version it ever had. Versions
/// nobody pinned are collected while the file stays open; the head, the
/// versions references name and the chunks they share stay.
#[test]
fn an_open_file_keeps_its_head_and_pinned_versions_only() {
    let mut entities = vec![inode("busy", 1, "v5"), chunk("shared")];
    for (id, chunk_id) in [("v1", "c1"), ("v2", "c2"), ("v3", "shared"), ("v4", "c4")] {
        entities.extend(version(id, "busy", chunk_id));
        entities.push(chunk(chunk_id));
    }
    entities.extend(version("v5", "busy", "shared"));
    entities.push(MetaEntity::DfsWriteLease(WriteLease {
        inode_id: InodeId::new("busy"),
        owner_node_id: "writer".into(),
        owner_session_id: "session".into(),
        lease_epoch: 1,
        expires_at_unix_ms: u64::MAX,
    }));
    let created = pin("busy");
    let mut reader = pin("busy");
    reader.reference_id = "open:reader".into();
    reader.pinned_version = Some(FileVersionId::new("v2"));
    let plan = plan_collection(&entities, &[created, reader], 100, 10);
    let dead = |id: &str| {
        plan.keys
            .contains(&MetaKey::DfsFileVersion(FileVersionId::new(id)))
    };
    assert!(dead("v1") && dead("v3") && dead("v4"), "{:?}", plan.keys);
    assert!(!dead("v2") && !dead("v5"));
    let mut chunks = plan.chunks.clone();
    chunks.sort();
    assert_eq!(chunks, vec![ChunkId::new("c1"), ChunkId::new("c4")]);
}

fn retired_reference(id: &str, retired_at: u64) -> (MetaEntity, GcReference) {
    let mut reference = pin("mapped");
    reference.reference_id = id.into();
    reference.retired_at_unix_ms = Some(retired_at);
    (MetaEntity::DfsReference(reference.clone()), reference)
}

#[test]
fn retired_write_reference_record_outlives_grace_until_admission_window_closes() {
    let (entity, reference) = retired_reference("write:generation-op", 100);
    let entities = vec![entity];
    assert!(
        plan_collection(&entities, std::slice::from_ref(&reference), 110, 10)
            .keys
            .is_empty(),
        "data grace has passed but the record stays as a tombstone fencing late admissions"
    );
    assert!(
        plan_collection(
            &entities,
            std::slice::from_ref(&reference),
            100 + ADMISSION_HORIZON_MS,
            10
        )
        .keys
        .is_empty(),
        "the admission horizon alone is not enough while node clocks can skew"
    );
    assert_eq!(
        plan_collection(
            &entities,
            &[reference],
            100 + REFERENCE_RECORD_RETENTION_MS,
            10
        )
        .keys
        .len(),
        1,
        "record reclaims only after horizon + skew, when the deadline gate alone provably rejects every replay"
    );
}

#[test]
fn long_data_grace_extends_reference_record_life_beyond_retention() {
    let (entity, reference) = retired_reference("open:reader-1", 100);
    let entities = vec![entity];
    let long_grace = 300_000_u64;
    assert!(
        plan_collection(
            &entities,
            std::slice::from_ref(&reference),
            100 + REFERENCE_RECORD_RETENTION_MS,
            long_grace
        )
        .keys
        .is_empty(),
        "tombstone retention has elapsed but the record still protects data under the long grace"
    );
    assert_eq!(
        plan_collection(&entities, &[reference], 100 + long_grace, long_grace)
            .keys
            .len(),
        1,
        "record converges only when the configured data grace also expires"
    );
}

#[tokio::test]
async fn record_past_retention_but_still_protecting_data_survives_consecutive_collections() {
    // Discriminating window: retirement happened 150s ago, so the 120s
    // tombstone retention has already elapsed, but the configured 200s
    // data grace has not. A record deleted at the fixed retention would
    // leave the second collection blind to the still-protected data.
    let entities_ref = vec![inode("i", 1, "v2"), chunk("old"), chunk("new")];
    let mut entities = entities_ref;
    entities.extend(version("v1", "i", "old"));
    entities.extend(version("v2", "i", "new"));
    let mut reference = pin("i");
    reference.pinned_version = Some(FileVersionId::new("v1"));
    reference.retired_at_unix_ms = Some(now_unix_ms().saturating_sub(150_000));
    entities.push(MetaEntity::DfsReference(reference));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(200_000);
    for _ in 0..2 {
        let gc = service
            .collect_garbage("n".into(), "s".into(), 0, vec![])
            .await
            .unwrap();
        assert!(
            gc.chunks.is_empty(),
            "data under the unexpired 200s grace must not reclaim"
        );
        let (_, snapshot) = store.read_view().await.unwrap().snapshot().unwrap();
        assert!(
            snapshot
                .iter()
                .any(|entity| matches!(entity, MetaEntity::DfsReference(value)
                if value.retired_at_unix_ms.is_some_and(|retired| {
                    retired.saturating_add(200_000) > now_unix_ms()
                }))),
            "past tombstone retention but inside the data grace, the record must survive every collection round"
        );
    }
}

#[tokio::test]
async fn expired_replay_after_real_tombstone_deletion_is_rejected() {
    let mut tombstone = pending_reference("late-open");
    let aged = now_unix_ms().saturating_sub(1_000_000);
    let MetaEntity::DfsReference(value) = &mut tombstone else {
        unreachable!("pending_reference builds a DfsReference");
    };
    value.retired_at_unix_ms = Some(aged);
    let (store, _) = seeded_store(vec![inode("i", 1, "v"), tombstone]).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    let (_, snapshot) = store.read_view().await.unwrap().snapshot().unwrap();
    assert!(
        !snapshot
            .iter()
            .any(|entity| matches!(entity, MetaEntity::DfsReference(_))),
        "the aged tombstone must be genuinely deleted before the replay"
    );
    let mut late = update("late-open");
    late.admission_deadline_unix_ms = now_unix_ms().saturating_sub(1);
    assert_eq!(
        service.update_gc_reference(late).await.unwrap_err().code(),
        afs_error::META_DFS_REFERENCE_ADMISSION_EXPIRED,
        "with the record gone the deadline gate alone must reject the replay"
    );
}

#[test]
fn write_and_read_reference_records_die_together_after_retirement() {
    let (write_entity, write_reference) = retired_reference("write:generation-op", 100);
    let (read_entity, read_reference) = retired_reference("open:reader-1", 100);
    let entities = vec![write_entity, read_entity];
    let references = vec![write_reference, read_reference];
    assert!(
        plan_collection(
            &entities,
            &references,
            100 + REFERENCE_RECORD_RETENTION_MS - 1,
            10
        )
        .keys
        .is_empty()
    );
    assert_eq!(
        plan_collection(
            &entities,
            &references,
            100 + REFERENCE_RECORD_RETENTION_MS,
            10
        )
        .keys
        .len(),
        2,
        "write and read references retired together must be reclaimed together on the derived bound"
    );
}

fn generation_chunk(operation: &str, suffix: char) -> MetaEntity {
    let generation = blake3::hash(operation.as_bytes()).to_hex()[..32].to_string();
    let mut staged = crate::node::chunk::StagedChunk::new_crc32c(
        OperationId::new(operation),
        b"uncommitted inventory".to_vec(),
    )
    .unwrap();
    staged.chunk.id = ChunkId::new(format!(
        "crc32c-v2-{generation}-{}",
        suffix.to_string().repeat(32)
    ));
    MetaEntity::DfsChunk(staged.chunk)
}

/// The persisted id of an admitted write generation (see `update_gc_reference`).
fn write_reference(operation: &str) -> String {
    format!(
        "write:{}",
        ChunkObject::generation_id(&OperationId::new(operation))
    )
}

#[test]
fn generation_reference_protects_unregistered_inventory_on_all_replicas() {
    let mut reference = pin("writer");
    reference.publication = true;
    reference.reference_id = write_reference("generation-A");
    let entities = vec![
        generation_chunk("generation-A", 'a'),
        generation_chunk("generation-A", 'b'),
    ];
    let plan = plan_collection(&entities, &[reference], 100, 10);
    assert!(
        plan.chunks.is_empty(),
        "one generation admission must protect new replica inventories without per-chunk registration"
    );
}

#[test]
fn generation_reference_does_not_protect_another_write() {
    let mut reference = pin("writer");
    reference.publication = true;
    reference.reference_id = write_reference("generation-A");
    let a = generation_chunk("generation-A", 'a');
    let b = generation_chunk("generation-B", 'b');
    let MetaEntity::DfsChunk(expected) = &b else {
        unreachable!()
    };
    let plan = plan_collection(&[a, b.clone()], &[reference], 100, 10);
    assert_eq!(
        plan.chunks,
        vec![expected.id.clone()],
        "unrelated orphan still must be reclaimable"
    );
}

#[tokio::test]
async fn crc_orphan_inventory_protects_live_write_then_retires_files() {
    use crate::node::chunk::{LocalChunkStore, StagedChunk};
    use std::{fs, io::Write};

    let root = tempfile::tempdir().unwrap();
    let local = LocalChunkStore::open(root.path(), "n").unwrap();
    let chunks = root.path().join("chunks");
    let mut orphans = Vec::new();
    for operation in ["live", "live", "unreferenced"] {
        let item =
            StagedChunk::new_crc32c(OperationId::new(operation), b"payload".to_vec()).unwrap();
        let staged = root.path().join("staging/pending");
        let mut body = fs::File::create(&staged).unwrap();
        body.write_all(item.bytes()).unwrap();
        body.sync_all().unwrap();
        let path = chunks.join(&item.chunk.id.0);
        fs::hard_link(&staged, &path).unwrap();
        fs::remove_file(staged).unwrap();
        orphans.push((item.chunk, path));
    }
    fs::File::open(&chunks).unwrap().sync_all().unwrap();
    drop(local);
    let local = LocalChunkStore::open(root.path(), "n").unwrap();
    assert_eq!(local.recover().unwrap().orphan_files, 3);
    let inventory = local.gc_inventory().unwrap();
    assert_eq!(inventory.len(), 3);
    for (chunk, _) in &orphans {
        assert!(inventory.contains(chunk));
    }

    let reference = write_reference("live");
    let (store, _) = seeded_store(vec![MetaEntity::DfsReference(GcReference {
        open_read: None,
        node_id: "n".into(),
        session_id: "s".into(),
        reference_id: reference.clone(),
        inode_id: Some(InodeId::new("i")),
        publication: true,
        chunks: vec![],
        retired_at_unix_ms: None,
        pinned_version: None,
    })])
    .await;
    let service = gc_service(store);
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, inventory)
        .await
        .unwrap();
    assert_eq!(ticket.chunks, vec![orphans[2].0.id.clone()]);
    assert_eq!(ticket.waiting_nodes, vec!["n".to_owned()]);
    assert_eq!(
        local
            .lifecycle()
            .retire_generation(ticket.generation, &ticket.chunks)
            .unwrap(),
        1
    );
    assert!(orphans[0].1.exists() && orphans[1].1.exists());
    assert!(!orphans[2].1.exists());
    service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();

    service
        .release_gc_references("n".into(), "s".into(), vec!["write:live".into()])
        .await
        .unwrap();
    let next = service
        .collect_garbage(
            "n".into(),
            "s".into(),
            ticket.generation,
            local.gc_inventory().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(next.chunks.len(), 2);
    assert_eq!(
        local
            .lifecycle()
            .retire_generation(next.generation, &next.chunks)
            .unwrap(),
        2
    );
    assert!(orphans.iter().all(|(_, path)| !path.exists()));
    assert!(local.gc_inventory().unwrap().is_empty());
}

fn storage_device(node: &str) -> crate::dfs::StorageDeviceDescriptor {
    crate::dfs::StorageDeviceDescriptor {
        device_id: format!("{node}-device"),
        device_epoch: 1,
        catalog_revision: 1,
        failure_domain: format!("{node}-domain"),
    }
}

async fn seeded_store(
    entities: Vec<MetaEntity>,
) -> (
    Arc<crate::meta::store::Store>,
    Arc<crate::meta::store::journal::MemoryLog>,
) {
    use crate::meta::store::{NodeSessionLease, Store, journal::MemoryLog};
    let backend = Arc::new(MemoryLog::new(Default::default()).unwrap());
    let store = Arc::new(Store::open_log(backend.clone()).await.unwrap());
    store
        .register_node_session(
            RequestKey::new("n", "session"),
            NodeSessionLease {
                node_id: "n".into(),
                session_id: "s".into(),
                grpc_addr: "http://n:1".into(),
                data_addr: "http://n:2".into(),
                rest_addr: "http://n:3".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: vec![storage_device("n")],
                lease_ttl: std::time::Duration::from_secs(30),
            },
        )
        .await
        .unwrap();
    let key = RequestKey::new("seed", "entities");
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCreate);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations = entities.into_iter().map(TxnMutation::Put).collect();
    txn.mutations
        .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCreate,
            result: OperationResult::Empty,
        }));
    store.compare_and_commit(txn).await.unwrap();
    (store, backend)
}
fn canonical_chunk() -> ChunkObject {
    ChunkObject::from_content_addressed_id(&ChunkId::new(format!(
        "blake3-{}-4",
        blake3::hash(b"data").to_hex()
    )))
    .unwrap()
}
fn update(id: &str) -> UpdateGcReference {
    UpdateGcReference {
        node_id: "n".into(),
        session_id: "s".into(),
        reference_id: id.into(),
        inode_id: Some(InodeId::new("i")),
        version_id: None,
        publication: true,
        admission_deadline_unix_ms: now_unix_ms().saturating_add(30_000),
    }
}
#[tokio::test]
async fn a_plan_survives_unrelated_commits_and_fails_on_each_relevant_change() {
    use crate::dfs::{FileVersionId, GcReference, ReplicationTask, ReplicationTaskId};
    use crate::meta::store::{GcPlanGuard, entity_key};
    let dead_chunk =
        ChunkId::new("crc32c-v2-00000000000000000000000000000001-00000000000000000000000000000002");
    let plan = |since| {
        Arc::new(GcPlanGuard {
            since,
            written_keys: [
                MetaKey::DfsInode(InodeId::new("dead")),
                MetaKey::DfsChunk(dead_chunk.clone()),
            ]
            .into(),
            protected_by_reference: [InodeId::new("dead"), InodeId::new("owner")].into(),
            dead_inodes: [InodeId::new("dead")].into(),
            dead_layouts: [LayoutRootId::new("dead-layout")].into(),
            chunks: [dead_chunk.clone()].into(),
            generations: ["00000000000000000000000000000001".to_owned()].into(),
            live_sessions: [("n".to_owned(), "s".to_owned())].into(),
            readers: None,
        })
    };
    let reference = |id: &str, inode: &str, publication: bool, retired: Option<u64>| {
        MetaEntity::DfsReference(GcReference {
            open_read: None,
            node_id: "n".into(),
            session_id: "s".into(),
            reference_id: id.into(),
            inode_id: Some(InodeId::new(inode)),
            publication,
            chunks: vec![],
            retired_at_unix_ms: retired,
            pinned_version: None,
        })
    };
    let version_on = |inode: &str, layout: &str| {
        MetaEntity::DfsFileVersion(FileVersion {
            id: FileVersionId::new("new-version"),
            inode_id: InodeId::new(inode),
            parent_version: None,
            length: 4,
            layout_root: LayoutRootId::new(layout),
            created_at_unix_ms: 0,
        })
    };
    let mut layout_using_chunk = version("new-layout", "live", dead_chunk.0.as_str());
    let layout_using_chunk = layout_using_chunk.remove(1);
    let lease_on = |inode: &str| {
        MetaEntity::DfsWriteLease(WriteLease {
            inode_id: InodeId::new(inode),
            owner_node_id: "n".into(),
            owner_session_id: "s".into(),
            lease_epoch: 1,
            expires_at_unix_ms: u64::MAX,
        })
    };
    let task = MetaEntity::DfsReplicationTask(ReplicationTask {
        id: ReplicationTaskId::new("task"),
        chunk_id: dead_chunk.clone(),
        placement_epoch: 1,
        desired_copies: 1,
        existing_copies: vec![],
        state: ReplicationTaskState::Pending,
        attempt: 0,
        next_retry_unix_ms: 0,
        last_error: None,
        claim: None,
    });
    let relevant = vec![
        (
            "new reference on the dead inode",
            reference("open:a", "dead", false, None),
        ),
        (
            "new reference on a version owner",
            reference("open:b", "owner", false, None),
        ),
        (
            "new write generation of a removed chunk",
            reference(
                "write:00000000000000000000000000000001",
                "other",
                true,
                None,
            ),
        ),
        ("lease on the dead inode", lease_on("dead")),
        ("lease on a version owner", lease_on("owner")),
        ("version on the dead inode", version_on("dead", "fresh")),
        (
            "version on a removed layout",
            version_on("live", "dead-layout"),
        ),
        ("layout using a removed chunk", layout_using_chunk),
        ("task of a removed chunk", task),
        ("key the plan writes", inode("dead", 1, "v")),
    ];
    let unrelated = vec![
        (
            "reference on another inode",
            reference("open:c", "live", false, None),
        ),
        (
            "retiring a reference on the dead inode",
            reference("open:d", "dead", false, Some(1)),
        ),
        (
            "write generation of another chunk",
            reference("write:ff", "live", true, None),
        ),
        ("lease on another inode", lease_on("live")),
        ("version on another inode", version_on("live", "fresh")),
        (
            "new head of the version owner",
            inode("owner", 1, "new-head"),
        ),
    ];
    for (expected, cases) in [(false, relevant), (true, unrelated)] {
        for (name, entity) in cases {
            let (store, _) =
                seeded_store(vec![inode("dead", 0, "v"), inode("owner", 1, "h")]).await;
            let service = DfsService::new(store.clone());
            let since = store.read_view().await.unwrap().snapshot().unwrap().0;
            let condition = TxnCondition::DfsGcPlanStillValid(plan(since));
            assert!(
                service
                    .gc_commit_checked(
                        vec![],
                        StoreOperation::DfsUpdateReference,
                        vec![TxnMutation::Put(entity)]
                    )
                    .await
                    .unwrap()
            );
            assert_eq!(
                service
                    .gc_commit_checked(
                        vec![condition],
                        StoreOperation::DfsCollectGarbage,
                        vec![TxnMutation::Delete(entity_key(&inode("dead", 0, "v")))]
                    )
                    .await
                    .unwrap(),
                expected,
                "{name}"
            );
        }
    }
    // A change in the live sessions invalidates; a lease renewal does not.
    let (store, _) = seeded_store(vec![inode("dead", 0, "v")]).await;
    let service = DfsService::new(store.clone());
    let since = store.read_view().await.unwrap().snapshot().unwrap().0;
    let condition = TxnCondition::DfsGcPlanStillValid(plan(since));
    register(
        &store,
        "other",
        "o1",
        SHORT_LEASE,
        vec![storage_device("other")],
    )
    .await;
    assert!(
        !service
            .gc_commit_checked(
                vec![condition],
                StoreOperation::DfsCollectGarbage,
                vec![TxnMutation::Delete(entity_key(&inode("dead", 0, "v")))]
            )
            .await
            .unwrap(),
        "a new live session changes the waiting set"
    );
}

/// Whatever a commit keeps valid must still be dead when re-planned at commit
/// time: the check may refuse too much, never too little.
#[tokio::test]
async fn a_valid_plan_is_still_correct_when_replanned_at_commit_time() {
    // Seeded xorshift: a failure reproduces.
    let mut seed = 0x0005_DEEC_E66D_u64;
    let mut random = move |limit: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % limit as u64) as usize
    };
    let (mut kept, mut refused) = (0, 0);
    for _round in 0..300 {
        let now = 1_000_000_u64;
        let grace = 10;
        let mut entities = Vec::new();
        for index in 0..6 {
            let id = format!("i{index}");
            let nlink = u32::from(random(2) == 0);
            entities.push(inode(&id, nlink, &format!("v{index}-{}", random(2))));
            for generation in 0..2 {
                let version_id = format!("v{index}-{generation}");
                let chunk_id = format!("c{index}-{generation}");
                entities.extend(version(&version_id, &id, &chunk_id));
                entities.push(chunk(&chunk_id));
            }
        }
        let mut references = Vec::new();
        for index in 0..random(4) {
            let mut value = pin(&format!("open:r{index}"));
            value.inode_id = Some(InodeId::new(format!("i{}", random(6))));
            references.push(value.clone());
            entities.push(MetaEntity::DfsReference(value));
        }
        let (store, _) = seeded_store(entities.clone()).await;
        let service = DfsService::new(store.clone());
        let (since, snapshot) = store.read_view().await.unwrap().snapshot().unwrap();
        let plan = plan_collection(&snapshot, &references, now, grace);
        let mutations = plan
            .keys
            .iter()
            .cloned()
            .map(TxnMutation::Delete)
            .collect::<Vec<_>>();
        let guard = plan_guard(since, &snapshot, now, &plan, &plan.keys, &mutations);
        // Foreground commits racing the plan: any of the changes a real writer
        // makes, aimed at random inodes, versions and chunks.
        for change in 0..random(4) {
            let target = random(6);
            let mutation = match random(5) {
                0 => {
                    let mut value = pin(&format!("open:late{change}"));
                    value.inode_id = Some(InodeId::new(format!("i{target}")));
                    MetaEntity::DfsReference(value)
                }
                1 => MetaEntity::DfsWriteLease(WriteLease {
                    inode_id: InodeId::new(format!("i{target}")),
                    owner_node_id: "n".into(),
                    owner_session_id: "s".into(),
                    lease_epoch: 1,
                    expires_at_unix_ms: u64::MAX,
                }),
                2 => {
                    // A commit: a fresh head version with a fresh layout.
                    let fresh = format!("fresh{change}");
                    for entity in version(&fresh, &format!("i{target}"), &format!("c{fresh}")) {
                        service
                            .gc_commit_checked(
                                vec![],
                                StoreOperation::DfsUpdateReference,
                                vec![TxnMutation::Put(entity)],
                            )
                            .await
                            .unwrap();
                    }
                    inode(&format!("i{target}"), 1, &fresh)
                }
                3 => {
                    // COW: a layout that references an existing chunk.
                    version(
                        &format!("clone{change}"),
                        &format!("i{target}"),
                        &format!("c{target}-{}", random(2)),
                    )
                    .remove(1)
                }
                _ => chunk(&format!("c{target}-{}", random(2))),
            };
            service
                .gc_commit_checked(
                    vec![],
                    StoreOperation::DfsUpdateReference,
                    vec![TxnMutation::Put(mutation)],
                )
                .await
                .unwrap();
        }
        let (_, at_commit) = store.read_view().await.unwrap().snapshot().unwrap();
        let references_now = at_commit
            .iter()
            .filter_map(|entity| match entity {
                MetaEntity::DfsReference(value) => Some(value.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let replanned = plan_collection(&at_commit, &references_now, now, grace);
        let still_dead = plan.keys.iter().all(|key| replanned.keys.contains(key))
            && plan
                .chunks
                .iter()
                .all(|chunk| replanned.chunks.contains(chunk));
        let valid = service
            .gc_commit_checked(
                vec![TxnCondition::DfsGcPlanStillValid(Arc::new(guard))],
                StoreOperation::DfsCollectGarbage,
                mutations,
            )
            .await
            .unwrap();
        if valid {
            kept += 1;
            assert!(
                still_dead,
                "a kept plan deletes something a fresh plan would keep: {:?} vs {:?}",
                plan.keys, replanned.keys
            );
        } else {
            refused += 1;
        }
    }
    assert!(
        kept > 30 && refused > 30,
        "the check must be exercised both ways: kept {kept}, refused {refused}"
    );
}

/// Everything reachable from a live root, at every step of a batched collection.
fn assert_live_files_intact(entities: &[MetaEntity], expected_live_files: usize) {
    let mut live = 0;
    for entity in entities {
        let MetaEntity::DfsInode(inode) = entity else {
            continue;
        };
        if inode.attributes.nlink == 0 {
            continue;
        }
        live += 1;
        let head = inode.head_version.as_ref().unwrap();
        let version = entities
            .iter()
            .find_map(|value| match value {
                MetaEntity::DfsFileVersion(version) if &version.id == head => Some(version),
                _ => None,
            })
            .unwrap_or_else(|| panic!("live inode lost its head version {head:?}"));
        let layout = entities
            .iter()
            .find_map(|value| match value {
                MetaEntity::DfsLayoutRoot(layout) if layout.id == version.layout_root => {
                    Some(layout)
                }
                _ => None,
            })
            .expect("a live version keeps its layout");
        for extent in &layout.inline_extents {
            assert!(
                entities.iter().any(|value| matches!(value,
                    MetaEntity::DfsChunk(chunk) if chunk.id == extent.chunk_id)),
                "a live layout keeps its chunks"
            );
        }
    }
    assert_eq!(live, expected_live_files);
}

fn bulk_delete_fixture(dead_files: usize, live_files: usize) -> Vec<MetaEntity> {
    let mut entities = Vec::new();
    for index in 0..dead_files + live_files {
        let nlink = u32::from(index >= dead_files);
        let (id, head, chunk_id) = (
            format!("i{index:06}"),
            format!("v{index:06}"),
            format!("c{index:06}"),
        );
        entities.push(inode(&id, nlink, &head));
        entities.extend(version(&head, &id, &chunk_id));
        entities.push(chunk(&chunk_id));
        entities.push(MetaEntity::DfsPlacement(crate::dfs::PlacementRecord {
            chunk_id: ChunkId::new(&chunk_id),
            replica_group_id: crate::dfs::ReplicaGroupId::new("g"),
            placement_epoch: 1,
            desired_copies: 1,
            copies: Vec::new(),
            health: PlacementHealth::Satisfied,
        }));
    }
    entities
}

/// Drives passes as a Node would until nothing is dead, reopening the store from
/// its log after each one when `restart` is set: a crash between any two batches.
async fn collect_until_clean(
    entities: Vec<MetaEntity>,
    live_files: usize,
    restart: bool,
) -> (usize, Arc<crate::meta::store::Store>, DfsService) {
    use crate::meta::store::Store;
    let (mut store, backend) = seeded_store(entities).await;
    let mut service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let mut passes = 0;
    let mut completed = 0;
    loop {
        passes += 1;
        assert!(passes < 1000, "collection must converge");
        let gc = service
            .collect_garbage("n".into(), "s".into(), completed, vec![])
            .await
            .unwrap();
        // The Node retires the chunks and acknowledges.
        if gc.waiting_nodes.iter().any(|node| node == "n") {
            service
                .collect_garbage("n".into(), "s".into(), gc.generation, vec![])
                .await
                .unwrap();
        }
        completed = gc.generation;
        let (_, now) = store.read_view().await.unwrap().snapshot().unwrap();
        assert_live_files_intact(&now, live_files);
        let references = Vec::new();
        let plan = plan_collection(&now, &references, now_unix_ms(), 0);
        if plan.keys.is_empty() {
            return (passes, store, service);
        }
        if restart {
            drop(service);
            drop(store);
            store = Arc::new(Store::open_log(backend.clone()).await.unwrap());
            service = DfsService::new(store.clone()).with_gc_grace_ms(0);
            // The session lease survives the reopen; the fixture is unchanged.
            // The Node reports its (no) readers to the new term (C-1 gate).
            report_no_readers(&service).await;
        }
    }
}

#[tokio::test]
async fn a_bulk_delete_converges_in_batches_and_leaves_live_files_intact() {
    let (passes, store, _) = collect_until_clean(bulk_delete_fixture(600, 25), 25, false).await;
    assert!(
        passes > 1,
        "chunk batches split a bulk delete across passes"
    );
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    assert_eq!(
        entities
            .iter()
            .filter(|entity| matches!(entity, MetaEntity::DfsInode(_)))
            .count(),
        25,
        "only live inodes remain"
    );
    assert_eq!(
        entities
            .iter()
            .filter(|entity| matches!(entity, MetaEntity::DfsChunk(_)))
            .count(),
        25,
        "only live chunks remain"
    );
    assert!(
        !entities.iter().any(|entity| matches!(entity,
            MetaEntity::DfsPlacement(placement)
                if !entities.iter().any(|chunk| matches!(chunk,
                    MetaEntity::DfsChunk(value) if value.id == placement.chunk_id)))),
        "a chunk's records leave together"
    );
}

#[tokio::test]
async fn a_restart_between_batches_resumes_and_finishes_the_same_collection() {
    let (_, store, _) = collect_until_clean(bulk_delete_fixture(300, 10), 10, true).await;
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    assert_eq!(
        entities
            .iter()
            .filter(|entity| matches!(entity, MetaEntity::DfsInode(_)))
            .count(),
        10
    );
}

#[test]
fn any_subset_of_a_plan_leaves_the_rest_dead_and_chunk_records_stay_together() {
    let entities = bulk_delete_fixture(20, 5);
    let plan = plan_bounded(&entities, &[], now_unix_ms(), 0, 8);
    assert_eq!(plan.chunks.len(), 8);
    // First the chunk records: 8 chunks and their placements.
    assert_eq!(plan.chunk_keys, 16);
    assert!(
        plan.keys[..plan.chunk_keys]
            .iter()
            .all(|key| matches!(key, MetaKey::DfsChunk(_) | MetaKey::DfsPlacement(_)))
    );
    let rest = plan.keys[plan.chunk_keys..].to_vec();
    // Delete a shrinking subset each time: what stays planned does not change.
    for keep in [rest.len() / 2, rest.len() / 3, 1] {
        let deleted = rest[keep..]
            .iter()
            .chain(plan.keys[..plan.chunk_keys].iter())
            .collect::<BTreeSet<_>>();
        let remaining = entities
            .iter()
            .filter(|entity| !deleted.contains(&crate::meta::store::entity_key(entity)))
            .cloned()
            .collect::<Vec<_>>();
        assert_live_files_intact(&remaining, 5);
        let again = plan_bounded(&remaining, &[], now_unix_ms(), 0, 1024);
        for key in &rest[..keep] {
            assert!(again.keys.contains(key), "{key:?} became reachable");
        }
    }
}

/// A plan larger than one batch: the reader's old version `zz-old` waits in a
/// later batch while its only chunk leaves with the first one, and the first
/// batch names no version of the reader's inode.
async fn plan_whose_first_batch_deletes_a_later_batch_versions_chunk() -> (
    Arc<crate::meta::store::Store>,
    crate::meta::store::StoreRevision,
    Vec<MetaEntity>,
    u64,
    GcPlan,
) {
    let mut seeded = vec![inode("owner", 1, "zz-head"), chunk("live-chunk")];
    seeded.extend(version("zz-head", "owner", "live-chunk"));
    // Dead versions of another inode, sorted before "zz-old", share the live
    // chunk: they add only version and layout keys.
    for index in 0..MAX_BATCH_KEYS {
        seeded.extend(version(
            &format!("aa-dead-{index:05}"),
            "filler",
            "live-chunk",
        ));
    }
    seeded.extend(version("zz-old", "owner", "old-chunk"));
    seeded.push(chunk("old-chunk"));
    let (store, _) = seeded_store(seeded).await;
    let (since, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    let now = now_unix_ms();
    let plan = plan_bounded(&entities, &[], now, 0, MAX_CHUNKS.min(MAX_BATCH_KEYS / 8));
    assert!(plan.chunks.contains(&ChunkId::new("old-chunk")));
    (store, since, entities, now, plan)
}

/// A reader admitted after planning pins `zz-old` (it still exists, so
/// admission succeeds; Meta does not require it to be the head).
async fn pin_old_version_after_planning(service: &DfsService) {
    service
        .update_gc_reference(UpdateGcReference {
            node_id: "n".into(),
            session_id: "s".into(),
            reference_id: "open:late-reader".into(),
            inode_id: Some(InodeId::new("owner")),
            version_id: Some(FileVersionId::new("zz-old")),
            publication: false,
            admission_deadline_unix_ms: now_unix_ms().saturating_add(30_000),
        })
        .await
        .unwrap();
}

/// The chunk records leave with the first batch of a plan. A reader admitted
/// after planning that pins an old version whose own key waits in a later
/// batch must still invalidate the first batch: it deletes that version's
/// only chunk, and the reader would read EIO.
#[tokio::test]
async fn a_reader_admitted_after_planning_protects_a_chunk_of_a_later_batch_version() {
    let (store, since, entities, now, plan) =
        plan_whose_first_batch_deletes_a_later_batch_versions_chunk().await;
    let service = DfsService::new(store.clone());
    let first = plan.keys.len().min(plan.chunk_keys.max(MAX_BATCH_KEYS));
    let (batch, rest) = plan.keys.split_at(first);
    assert!(
        batch.contains(&MetaKey::DfsChunk(ChunkId::new("old-chunk"))),
        "precondition: the first batch deletes the old version's chunk"
    );
    assert!(
        rest.contains(&MetaKey::DfsFileVersion(FileVersionId::new("zz-old"))),
        "precondition: the old version itself waits for a later batch"
    );
    assert!(
        !batch
            .iter()
            .any(|key| matches!(key, MetaKey::DfsFileVersion(id)
            if plan.version_owners.get(id) == Some(&InodeId::new("owner")))),
        "precondition: no version of the reader's inode is in the first batch"
    );
    let mutations = batch
        .iter()
        .cloned()
        .map(TxnMutation::Delete)
        .collect::<Vec<_>>();
    let guard = plan_guard(since, &entities, now, &plan, batch, &mutations);
    pin_old_version_after_planning(&service).await;
    let committed = service
        .gc_commit_checked(
            vec![TxnCondition::DfsGcPlanStillValid(Arc::new(guard))],
            StoreOperation::DfsCollectGarbage,
            mutations,
        )
        .await
        .unwrap();
    assert!(
        !committed,
        "the first batch deleted the only chunk of a version a reader pinned after planning"
    );
    let (_, after) = store.read_view().await.unwrap().snapshot().unwrap();
    assert!(
        after.iter().any(
            |entity| matches!(entity, MetaEntity::DfsChunk(chunk) if chunk.id.0 == "old-chunk")
        ),
        "the pinned version's chunk must survive the refused batch"
    );
}

/// Every batch of a plan is rechecked against the whole plan, not only its own
/// keys: a later batch that names no version of the reader's inode is refused
/// too once a reader pins a version the plan still deletes. What is left is
/// planned again with the reader among its inputs.
#[tokio::test]
async fn a_later_batch_is_rechecked_against_the_whole_plan() {
    let (store, since, entities, now, plan) =
        plan_whose_first_batch_deletes_a_later_batch_versions_chunk().await;
    let service = DfsService::new(store.clone());
    let first = plan.keys.len().min(plan.chunk_keys.max(MAX_BATCH_KEYS));
    let rest = &plan.keys[first..];
    // A later batch, built as `commit_remaining_keys` builds it, that deletes
    // nothing of the reader's inode.
    let batch = rest
        .iter()
        .filter(|key| match key {
            MetaKey::DfsFileVersion(id) => {
                plan.version_owners.get(id) != Some(&InodeId::new("owner"))
            }
            MetaKey::DfsLayoutRoot(id) => id.0 != "zz-old",
            _ => false,
        })
        .take(8)
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(batch.len(), 8, "precondition: the plan has a later batch");
    let mutations = batch
        .iter()
        .cloned()
        .map(TxnMutation::Delete)
        .collect::<Vec<_>>();
    let chunkless = GcPlan {
        version_owners: plan.version_owners.clone(),
        ..GcPlan::default()
    };
    let guard = plan_guard(since, &entities, now, &chunkless, &batch, &mutations);
    assert!(
        guard
            .protected_by_reference
            .contains(&InodeId::new("owner")),
        "a later batch must be rechecked for readers of every version the plan deletes"
    );
    pin_old_version_after_planning(&service).await;
    let committed = service
        .gc_commit_checked(
            vec![TxnCondition::DfsGcPlanStillValid(Arc::new(guard))],
            StoreOperation::DfsCollectGarbage,
            mutations,
        )
        .await
        .unwrap();
    assert!(
        !committed,
        "a batch of a plan a late reader invalidated must not commit"
    );
}

#[tokio::test]
async fn a_commit_refused_for_size_halves_the_batch_and_is_counted() {
    use crate::meta::store::{Store, journal::MemoryLog};
    // History at its limit in single-event revisions: a commit can only free the
    // oldest `cleanup_items` of them, so only a small batch can fit.
    let backend = Arc::new(MemoryLog::new(Default::default()).unwrap());
    let history = crate::meta::store::HistoryLimits {
        event_count: 1000,
        cleanup_items: 128,
        ..Default::default()
    };
    let store = Arc::new(
        Store::open_log_with_history(backend, history)
            .await
            .unwrap(),
    );
    store
        .register_node_session(
            RequestKey::new("n", "session"),
            crate::meta::store::NodeSessionLease {
                node_id: "n".into(),
                session_id: "s".into(),
                grpc_addr: "http://n:1".into(),
                data_addr: "http://n:2".into(),
                rest_addr: "http://n:3".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: vec![storage_device("n")],
                lease_ttl: std::time::Duration::from_secs(30),
            },
        )
        .await
        .unwrap();
    for (index, entity) in bulk_delete_fixture(200, 0).into_iter().enumerate() {
        let key = RequestKey::new("seed", format!("entity-{index}"));
        let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCollectGarbage);
        txn.conditions
            .push(TxnCondition::RequestAbsent(key.clone()));
        txn.mutations.push(TxnMutation::Put(entity));
        txn.mutations
            .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
                request: key,
                operation: StoreOperation::DfsCollectGarbage,
                result: OperationResult::Empty,
            }));
        store.compare_and_commit(txn).await.unwrap();
    }
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let gc = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(gc.generation > 0, "a smaller batch got through");
    assert!(service.gc_metrics().rejected_batches.get() > 0);
}

#[tokio::test]
async fn stalled_collection_is_visible_while_dead_keys_wait() {
    let (store, _) = seeded_store(bulk_delete_fixture(3, 0)).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    service.gc_metrics().observe_stall();
    service.gc_metrics().dead_keys.set(10);
    *service.gc_metrics().last_collected.lock().unwrap() =
        Some(std::time::Instant::now() - std::time::Duration::from_secs(90));
    service.gc_metrics().observe_stall();
    assert!(service.gc_metrics().stalled_seconds.get() >= 90);
    // A pass that collects clears it.
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert_eq!(service.gc_metrics().stalled_seconds.get(), 0);
}

#[tokio::test]
async fn create_admits_its_handle_reference_atomically_and_a_replay_keeps_one() {
    use crate::dfs::created_handle_reference_id;
    use crate::meta::dfs::CreateFileRequest as Create;
    let (store, _) = seeded_store(vec![MetaEntity::DfsInode(InodeRecord {
        kind: InodeKind::Directory,
        ..match inode("parent", 2, "v") {
            MetaEntity::DfsInode(value) => value,
            _ => unreachable!(),
        }
    })])
    .await;
    let service = DfsService::new(store.clone());
    let operation = OperationId::new("create-1");
    let request = Create {
        caller_id: "n".into(),
        owner_session_id: "s".into(),
        operation_id: operation.clone(),
        namespace_id: NamespaceId::new("ns"),
        parent_inode_id: InodeId::new("parent"),
        name: b"file".to_vec(),
        attributes: InodeAttributes {
            mode: 0o600,
            uid: 0,
            gid: 0,
            nlink: 1,
            atime_unix_ms: 0,
            mtime_unix_ms: 0,
            ctime_unix_ms: 0,
        },
        lease_seconds: 30,
        first_generation: None,
        caller: crate::dfs::CallerContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
        },
    };
    let (created, _) = service.create(request.clone()).await.unwrap();
    let key = ref_key("n", "s", &created_handle_reference_id(&operation));
    let stored = |entities: &[MetaEntity]| {
        entities
            .iter()
            .filter(|entity| crate::meta::store::entity_key(entity) == key)
            .count()
    };
    let (revision, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    assert_eq!(stored(&entities), 1, "the reference is in the create txn");
    let reference = entities
        .iter()
        .find_map(|entity| match entity {
            MetaEntity::DfsReference(value) if crate::meta::store::entity_key(entity) == key => {
                Some(value.clone())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(reference.inode_id, Some(created.inode_id.clone()));
    assert!(reference.retired_at_unix_ms.is_none());
    // A lost-reply retry replays the outcome and writes nothing.
    service.create(request).await.unwrap();
    assert_eq!(
        store.read_view().await.unwrap().snapshot().unwrap().0,
        revision
    );
    // Until it is released GC treats the new inode like any opened one.
    let plan = plan_collection(
        &entities,
        std::slice::from_ref(&reference),
        now_unix_ms(),
        0,
    );
    assert!(!plan.keys.iter().any(|key| matches!(key,
        MetaKey::DfsInode(id) if *id == created.inode_id)));
    service
        .release_gc_references(
            "n".into(),
            "s".into(),
            vec![created_handle_reference_id(&operation)],
        )
        .await
        .unwrap();
}

/// Round 2 B1: Create admits the creator's first write generation in the same
/// transaction. It protects the generation's chunks like an `UpdateGcReference`
/// admission, survives a replay once, and a generation outside its admission
/// window is refused with the whole Create.
#[tokio::test]
async fn create_admits_the_first_write_generation_in_its_transaction() {
    use crate::meta::dfs::CreateFileRequest as Create;
    let (store, _) = seeded_store(vec![MetaEntity::DfsInode(InodeRecord {
        kind: InodeKind::Directory,
        ..match inode("parent", 2, "v") {
            MetaEntity::DfsInode(value) => value,
            _ => unreachable!(),
        }
    })])
    .await;
    let service = DfsService::new(store.clone());
    let generation = OperationId::new(format!("afs1-{}-s-native-generation-1", now_unix_ms()));
    let request = |operation: &str, name: &[u8], generation: OperationId| Create {
        caller_id: "n".into(),
        owner_session_id: "s".into(),
        operation_id: OperationId::new(operation),
        namespace_id: NamespaceId::new("ns"),
        parent_inode_id: InodeId::new("parent"),
        name: name.to_vec(),
        attributes: InodeAttributes {
            mode: 0o600,
            uid: 0,
            gid: 0,
            nlink: 1,
            atime_unix_ms: 0,
            mtime_unix_ms: 0,
            ctime_unix_ms: 0,
        },
        lease_seconds: 30,
        first_generation: Some(generation),
        caller: crate::dfs::CallerContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
        },
    };
    let create = request("create-gen", b"file", generation.clone());
    let (created, _) = service.create(create.clone()).await.unwrap();
    let wire_id = format!("write:{}", generation.0);
    let key = ref_key("n", "s", &stored_reference_id(&wire_id));
    let (revision, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    let reference = entities
        .iter()
        .find_map(|entity| match entity {
            MetaEntity::DfsReference(value) if crate::meta::store::entity_key(entity) == key => {
                Some(value.clone())
            }
            _ => None,
        })
        .expect("the generation reference is in the create txn");
    assert!(reference.publication);
    assert_eq!(reference.inode_id, Some(created.inode_id.clone()));
    assert_eq!(reference.pinned_version, None);
    // It protects an inventoried chunk of the generation, as an admission does.
    let generation_chunk = generation_chunk(&generation.0, 'a');
    let mut with_chunk = entities.clone();
    with_chunk.push(generation_chunk.clone());
    let plan = plan_collection(
        &with_chunk,
        std::slice::from_ref(&reference),
        now_unix_ms(),
        0,
    );
    assert!(
        plan.chunks.is_empty(),
        "the admitted generation is protected"
    );
    // A lost-reply retry replays the outcome and writes nothing.
    service.create(create).await.unwrap();
    assert_eq!(
        store.read_view().await.unwrap().snapshot().unwrap().0,
        revision
    );
    // A generation outside its admission window refuses the Create itself.
    let stale = OperationId::new(format!(
        "afs1-{}-s-native-generation-2",
        now_unix_ms().saturating_sub(ADMISSION_HORIZON_MS + 1_000)
    ));
    let error = service
        .create(request("create-stale", b"stale", stale))
        .await
        .expect_err("a stale generation is refused");
    assert_eq!(
        error.code(),
        afs_error::META_DFS_REFERENCE_ADMISSION_EXPIRED
    );
    assert!(
        service
            .lookup(
                NamespaceId::new("ns"),
                InodeId::new("parent"),
                b"stale".to_vec()
            )
            .await
            .unwrap()
            .is_none(),
        "nothing of the refused Create is visible"
    );
    service
        .release_gc_references("n".into(), "s".into(), vec![wire_id])
        .await
        .unwrap();
}

#[tokio::test]
async fn one_release_call_retires_a_batch_in_one_transaction() {
    let (store, _) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store.clone());
    for id in ["a", "b"] {
        service.update_gc_reference(update(id)).await.unwrap();
    }
    let before = store.read_view().await.unwrap().snapshot().unwrap().0;
    service
        .release_gc_references(
            "n".into(),
            "s".into(),
            vec!["a".into(), "b".into(), "never-admitted".into()],
        )
        .await
        .unwrap();
    let (after, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    assert_eq!(after.0, before.0 + 1, "one transaction for the whole batch");
    let retired = entities
        .iter()
        .filter_map(|entity| match entity {
            MetaEntity::DfsReference(reference) => Some(reference),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(retired.len(), 3);
    assert!(retired.iter().all(|r| r.retired_at_unix_ms.is_some()));
    // A retried batch changes nothing; the tombstone fences a late admission.
    service
        .release_gc_references(
            "n".into(),
            "s".into(),
            vec!["a".into(), "b".into(), "never-admitted".into()],
        )
        .await
        .unwrap();
    assert_eq!(
        store.read_view().await.unwrap().snapshot().unwrap().0,
        after,
        "a retry writes nothing"
    );
    assert!(
        service
            .update_gc_reference(update("never-admitted"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_release_batch_stays_bounded_and_needs_the_current_session() {
    let (store, _) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store.clone());
    let too_many = (0..=MAX_RELEASE_BATCH)
        .map(|i| format!("open:{i}"))
        .collect();
    assert!(
        service
            .release_gc_references("n".into(), "s".into(), too_many)
            .await
            .is_err()
    );
    assert!(
        service
            .release_gc_references("n".into(), "stale".into(), vec!["a".into()])
            .await
            .is_err(),
        "a replaced session releases nothing; its references retire with the session"
    );
}

fn pending_reference(id: &str) -> MetaEntity {
    MetaEntity::DfsReference(GcReference {
        open_read: None,

        node_id: "n".into(),
        session_id: "s".into(),
        reference_id: id.into(),
        inode_id: Some(InodeId::new("i")),
        publication: true,
        chunks: vec![],
        retired_at_unix_ms: None,
        pinned_version: None,
    })
}
fn admission_conditions(view: &crate::meta::store::MetaReadView, id: &str) -> Vec<TxnCondition> {
    let mut conditions = vec![TxnCondition::NodeSessionCurrent {
        node_id: "n".into(),
        session_id: "s".into(),
    }];
    for key in [
        ref_key("n", "s", id),
        MetaKey::DfsInode(InodeId::new("i")),
        MetaKey::DfsGc,
    ] {
        reference_entity(view, key, &mut conditions).unwrap();
    }
    conditions
}
/// The commit condition of a plan that deletes inode `i`, made at `since`.
fn plan_of_dead_inode(since: crate::meta::store::StoreRevision) -> TxnCondition {
    TxnCondition::DfsGcPlanStillValid(Arc::new(crate::meta::store::GcPlanGuard {
        since,
        written_keys: [MetaKey::DfsInode(InodeId::new("i"))].into(),
        protected_by_reference: [InodeId::new("i")].into(),
        dead_inodes: [InodeId::new("i")].into(),
        live_sessions: [("n".to_owned(), "s".to_owned())].into(),
        ..Default::default()
    }))
}
#[tokio::test]
async fn reference_conditions_ignore_unrelated_commits_but_invalidate_stale_collection() {
    let (store, _) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store.clone());
    let view = store.read_view().await.unwrap();
    let conditions = admission_conditions(&view, "reader");
    service
        .update_gc_reference(update("unrelated-reference"))
        .await
        .unwrap();
    let collection_revision = store.read_view().await.unwrap().snapshot().unwrap().0;
    assert!(
        service
            .gc_commit_checked(
                conditions,
                StoreOperation::DfsUpdateReference,
                vec![TxnMutation::Put(pending_reference("reader"))]
            )
            .await
            .unwrap()
    );
    assert!(
        !service
            .gc_commit_checked(
                vec![plan_of_dead_inode(collection_revision)],
                StoreOperation::DfsCollectGarbage,
                vec![TxnMutation::Delete(MetaKey::DfsInode(InodeId::new("i")))]
            )
            .await
            .unwrap(),
        "a collector prepared before admission must retry its reachability scan"
    );
    assert!(
        store
            .read(MetaRead::DfsInode(InodeId::new("i")))
            .await
            .unwrap()
            .entity
            .is_some()
    );
}
#[tokio::test]
async fn reference_conditions_reject_release_collection_and_session_fences() {
    for fence in ["release", "collection", "session"] {
        let (store, _) = seeded_store(vec![inode("i", 0, "v")]).await;
        let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
        let view = store.read_view().await.unwrap();
        let conditions = admission_conditions(&view, "late-reader");
        match fence {
            "release" => {
                service
                    .release_gc_references("n".into(), "s".into(), vec!["late-reader".into()])
                    .await
                    .unwrap();
            }
            "collection" => {
                service
                    .collect_garbage("n".into(), "s".into(), 0, vec![])
                    .await
                    .unwrap();
            }
            _ => {
                store
                    .register_node_session(
                        RequestKey::new("n", "replace"),
                        crate::meta::store::NodeSessionLease {
                            node_id: "n".into(),
                            session_id: "new-session".into(),
                            grpc_addr: "http://n:1".into(),
                            data_addr: "http://n:2".into(),
                            rest_addr: "http://n:3".into(),
                            nfs_addr: String::new(),
                            ownerfs_enabled: false,
                            storage_devices: vec![],
                            lease_ttl: std::time::Duration::from_secs(30),
                        },
                    )
                    .await
                    .unwrap();
            }
        }
        assert!(
            !service
                .gc_commit_checked(
                    conditions,
                    StoreOperation::DfsUpdateReference,
                    vec![TxnMutation::Put(pending_reference("late-reader"))]
                )
                .await
                .unwrap(),
            "{fence}"
        );
    }
}
#[tokio::test]
async fn reference_admission_requires_its_inode_version_and_current_session() {
    let mut entities = vec![inode("i", 1, "v")];
    entities.extend(version("v", "another-inode", "chunk"));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone());
    let mut missing = update("missing-inode");
    missing.inode_id = Some(InodeId::new("collected"));
    assert!(service.update_gc_reference(missing).await.is_err());
    let mut wrong_version = update("wrong-version");
    wrong_version.version_id = Some(FileVersionId::new("v"));
    assert!(service.update_gc_reference(wrong_version).await.is_err());
    service
        .update_gc_reference(update("valid-inode"))
        .await
        .unwrap();
    store
        .register_node_session(
            RequestKey::new("n", "replace-session"),
            crate::meta::store::NodeSessionLease {
                node_id: "n".into(),
                session_id: "s2".into(),
                grpc_addr: "http://n:1".into(),
                data_addr: "http://n:2".into(),
                rest_addr: "http://n:3".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: vec![],
                lease_ttl: std::time::Duration::from_secs(30),
            },
        )
        .await
        .unwrap();
    assert!(
        service
            .update_gc_reference(update("stale-session"))
            .await
            .is_err()
    );
    let mut current = update("current-session");
    current.session_id = "s2".into();
    service.update_gc_reference(current).await.unwrap();
    let view = store.read_view().await.unwrap();
    for id in ["missing-inode", "wrong-version", "stale-session"] {
        assert!(
            view.lookup(&ref_key("n", "s", id))
                .unwrap()
                .entity
                .is_none()
        );
    }
}
#[tokio::test]
async fn lost_gc_ack_is_fenced_across_meta_reopen() {
    use crate::meta::store::Store;
    let chunk = canonical_chunk();
    let (store, backend) = seeded_store(vec![
        inode("i", 1, "v"),
        MetaEntity::DfsChunk(chunk.clone()),
    ])
    .await;
    let service =
        DfsService::with_replication_config(store.clone(), ReplicationConfig::local_single_copy())
            .with_gc_grace_ms(0);
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![chunk.clone()])
        .await
        .unwrap();
    assert_eq!(ticket.chunks, vec![chunk.id.clone()]);
    drop(service);
    drop(store);
    // The backend image includes pending deletion and reference records.
    let reopened = Arc::new(Store::open_log(backend).await.unwrap());
    let service =
        DfsService::with_replication_config(reopened, ReplicationConfig::local_single_copy())
            .with_gc_grace_ms(0);
    let repeated = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert_eq!(repeated, ticket);
    let acknowledged = service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert!(acknowledged.chunks.is_empty());
    service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
}
#[tokio::test]
async fn session_replacement_retires_only_fenced_refs_after_the_old_authority_deadline() {
    let chunk = canonical_chunk();
    let mut reference = pin("i");
    reference.node_id = "n".into();
    reference.session_id = "old".into();
    let deadline = now_unix_ms() + 30_000;
    let old = MetaEntity::NodeSession(NodeSession {
        node_id: "n".into(),
        session_id: "old".into(),
        grpc_addr: "http://n:1".into(),
        data_addr: "http://n:2".into(),
        rest_addr: "http://n:3".into(),
        nfs_addr: String::new(),
        ownerfs_enabled: false,
        storage_devices: vec![],
        lease_epoch: 0,
        expires_at_unix_ms: deadline,
    });
    let mut entities = vec![
        inode("i", 0, "v"),
        MetaEntity::DfsChunk(chunk.clone()),
        MetaEntity::DfsReference(reference),
        old,
    ];
    // The reference protects the unlinked inode, its head and that chunk.
    entities.extend(version("v", "i", &chunk.id.0));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone());
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(ticket.chunks.is_empty());
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    let retired = entities
        .iter()
        .find_map(|entity| match entity {
            MetaEntity::DfsReference(reference) => Some(reference),
            _ => None,
        })
        .unwrap();
    assert!(retired.retired_at_unix_ms.unwrap() >= deadline);
    assert!(
        plan_collection(
            &entities,
            std::slice::from_ref(retired),
            deadline + 59_999,
            60_000
        )
        .chunks
        .is_empty()
    );
    assert_eq!(
        plan_collection(
            &entities,
            std::slice::from_ref(retired),
            deadline + 60_001,
            60_000
        )
        .chunks,
        vec![chunk.id]
    );
    let mut wrong = update("open:stale");
    wrong.session_id = "old".into();
    assert!(service.update_gc_reference(wrong).await.is_err());
}
#[test]
fn an_unretired_reference_protects_its_inode_at_any_time() {
    let reference = pin("i");
    let mut entities = vec![inode("i", 0, "v"), chunk("live")];
    entities.extend(version("v", "i", "live"));
    assert!(
        plan_collection(&entities, &[reference], u64::MAX - 60_000, 60_000)
            .chunks
            .is_empty()
    );
}
#[tokio::test]
async fn release_before_delayed_admission_is_a_durable_rejection() {
    use crate::meta::store::Store;
    let (store, backend) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store.clone());
    service
        .release_gc_references("n".into(), "s".into(), vec!["late-open".into()])
        .await
        .unwrap();
    drop(service);
    drop(store);
    let service = DfsService::new(Arc::new(Store::open_log(backend).await.unwrap()));
    assert!(
        service
            .update_gc_reference(update("late-open"))
            .await
            .is_err(),
        "a delayed lost-reply admission cannot resurrect an already released reference"
    );
}

#[tokio::test]
async fn expired_delayed_admission_cannot_reappear_after_tombstone_collection() {
    let (store, _) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    service
        .release_gc_references("n".into(), "s".into(), vec!["late-open".into()])
        .await
        .unwrap();
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    let (_, entities) = store.read_view().await.unwrap().snapshot().unwrap();
    assert!(
        entities
            .iter()
            .any(|entity| matches!(entity, MetaEntity::DfsReference(value)
            if value.retired_at_unix_ms.is_some_and(|retired| {
                retired.saturating_add(REFERENCE_RECORD_RETENTION_MS) > now_unix_ms()
            }))),
        "retired tombstones must outlive the admission window instead of converging at data grace"
    );
    let mut late = update("late-open");
    late.admission_deadline_unix_ms = now_unix_ms().saturating_sub(1);
    assert!(
        service.update_gc_reference(late).await.is_err(),
        "an expired replay must stay rejected while the tombstone is retained"
    );
}
#[tokio::test]
async fn active_publication_outlives_admission_but_cannot_change_identity() {
    let (store, _) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store);
    let mut invalid = update("too-far");
    invalid.admission_deadline_unix_ms = now_unix_ms() + 120_000;
    assert!(service.update_gc_reference(invalid).await.is_err());
    service.update_gc_reference(update("writer")).await.unwrap();
    let mut refresh = update("writer");
    refresh.inode_id = None;
    refresh.admission_deadline_unix_ms = 0;
    service.update_gc_reference(refresh).await.unwrap();
    let mut reused = update("writer");
    reused.inode_id = Some(InodeId::new("different"));
    assert!(service.update_gc_reference(reused).await.is_err());
}

async fn register(
    store: &crate::meta::store::Store,
    node: &str,
    session: &str,
    ttl: std::time::Duration,
    devices: Vec<crate::dfs::StorageDeviceDescriptor>,
) {
    store
        .register_node_session(
            RequestKey::new(node, session),
            crate::meta::store::NodeSessionLease {
                node_id: node.into(),
                session_id: session.into(),
                grpc_addr: "http://x:1".into(),
                data_addr: "http://x:2".into(),
                rest_addr: "http://x:3".into(),
                nfs_addr: String::new(),
                ownerfs_enabled: false,
                storage_devices: devices,
                lease_ttl: ttl,
            },
        )
        .await
        .unwrap();
}

fn distinct_chunk(body: &[u8]) -> ChunkObject {
    ChunkObject::from_content_addressed_id(&ChunkId::new(format!(
        "blake3-{}-{}",
        blake3::hash(body).to_hex(),
        body.len()
    )))
    .unwrap()
}

fn gc_service(store: Arc<crate::meta::store::Store>) -> DfsService {
    DfsService::with_replication_config(store, ReplicationConfig::local_single_copy())
        .with_gc_grace_ms(0)
}

#[tokio::test]
async fn r110_gc_reclaims_expired_write_lease_only_after_inode_deletion() {
    async fn expire(
        store: &crate::meta::store::Store,
        label: &str,
        mut lease: WriteLease,
    ) -> MetaEntity {
        // Backdate only the expiration of a lease issued by open_write.
        lease.expires_at_unix_ms = 0;
        let entity = MetaEntity::DfsWriteLease(lease);
        put_entities(store, label, vec![entity.clone()]).await;
        entity
    }

    let namespace_id = NamespaceId::new("ns");
    let parent_inode_id = InodeId::new("1");
    let inode_id = InodeId::new("i");
    let dentry = Dentry {
        key: DentryKey {
            namespace_id: namespace_id.clone(),
            parent_inode_id: parent_inode_id.clone(),
            name: b"f".to_vec(),
        },
        inode_id: inode_id.clone(),
    };
    let MetaEntity::DfsInode(mut empty) = inode("i", 1, "v") else {
        unreachable!("inode builds a DfsInode");
    };
    empty.head_version = None;
    let (store, _) = seeded_store(vec![
        MetaEntity::DfsInode(root_inode(namespace_id.clone())),
        MetaEntity::DfsInode(empty),
        MetaEntity::DfsDentry(dentry),
    ])
    .await;
    let service = gc_service(store.clone());
    report_no_readers(&service).await;
    let open = |operation: &str| {
        service.open_write(
            "n".into(),
            "s".into(),
            OperationId::new(operation),
            inode_id.clone(),
            60,
        )
    };
    let read_lease = || store.read(MetaRead::DfsWriteLease(inode_id.clone()));
    let collect = |completed| service.collect_garbage("n".into(), "s".into(), completed, vec![]);

    let (linked, first) = open("open-first").await.unwrap();
    assert_eq!(first.lease_epoch, 1);
    expire(&store, "expire-first", first).await;
    let (_, before_gc) = open("open-before-gc").await.unwrap();
    assert_eq!(before_gc.lease_epoch, 2);
    let expired = expire(&store, "expire-second", before_gc).await;
    let linked_gc = collect(0).await.unwrap();
    assert_eq!(
        read_lease().await.unwrap().entity,
        Some(expired),
        "the expired lease still carries the epoch of the linked inode"
    );
    assert_eq!(
        service
            .lookup(namespace_id.clone(), parent_inode_id.clone(), b"f".to_vec())
            .await
            .unwrap(),
        Some(linked)
    );

    let (_, after_gc) = open("open-after-gc").await.unwrap();
    assert_eq!(after_gc.lease_epoch, 3);
    assert_eq!(after_gc.owner_node_id, "n");
    assert_eq!(after_gc.owner_session_id, "s");
    let unlinked = service
        .unlink(UnlinkRequest {
            caller_id: "n".into(),
            operation_id: OperationId::new("unlink"),
            namespace_id,
            parent_inode_id,
            name: b"f".to_vec(),
            caller: CallerContext {
                uid: 0,
                gid: 0,
                supplementary_gids: Vec::new(),
            },
        })
        .await
        .unwrap();
    assert_eq!(unlinked.attributes.nlink, 0);
    let expired = expire(&store, "expire-third", after_gc).await;

    let inode_gc = collect(linked_gc.generation).await.unwrap();
    assert_eq!(inode_gc.generation, linked_gc.generation + 1);
    assert!(inode_gc.waiting_nodes.is_empty());
    assert!(!exists(&store, MetaKey::DfsInode(inode_id.clone())).await);
    assert_eq!(
        read_lease().await.unwrap().entity,
        Some(expired),
        "the pass that reclaims the inode keeps its lease row"
    );

    assert!(open("open-between-gc-passes").await.is_err());
    assert!(
        matches!(
            read_lease().await.unwrap().entity,
            Some(MetaEntity::DfsWriteLease(lease)) if lease.expires_at_unix_ms == 0
        ),
        "reopening a collected inode must not reactivate the orphan lease"
    );

    let lease_gc = collect(inode_gc.generation).await.unwrap();
    assert_eq!(lease_gc.generation, inode_gc.generation + 1);
    assert!(read_lease().await.unwrap().entity.is_none());
    eprintln!(
        "R110 Meta: epochs=1/2/3, linked_lease_retained=true, inode_removed_generation={}, orphan_lease_removed_generation={}",
        inode_gc.generation, lease_gc.generation,
    );
}

const SHORT_LEASE: std::time::Duration = std::time::Duration::from_millis(150);
const PAST_SHORT_LEASE: std::time::Duration = std::time::Duration::from_millis(200);

/// R55（S0 Q02）：开代后一个等待节点失联，存活节点的下一次调用把它剔除，这一代结束；
/// 之后的代只等存活节点。修复前这一代永远结束不了，之后的删除永不回收。
#[tokio::test]
async fn an_expired_waiter_no_longer_stalls_gc() {
    let first = distinct_chunk(b"first");
    let second = distinct_chunk(b"second");
    let (store, _) = seeded_store(vec![]).await;
    register(&store, "m", "m1", SHORT_LEASE, vec![storage_device("m")]).await;
    let service = gc_service(store.clone());
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![first.clone()])
        .await
        .unwrap();
    assert_eq!(ticket.waiting_nodes, vec!["m".to_owned(), "n".to_owned()]);
    assert_eq!(ticket.chunks, vec![first.id.clone()]);

    tokio::time::sleep(PAST_SHORT_LEASE).await;
    let acked = service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert!(acked.waiting_nodes.is_empty(), "{acked:?}");
    assert!(acked.chunks.is_empty(), "the deletion barrier is lifted");

    let next = service
        .collect_garbage(
            "n".into(),
            "s".into(),
            ticket.generation,
            vec![second.clone()],
        )
        .await
        .unwrap();
    assert_eq!(next.generation, ticket.generation + 1);
    assert_eq!(next.waiting_nodes, vec!["n".to_owned()]);
    assert_eq!(next.chunks, vec![second.id]);
}

/// 只有持有存储设备的存活节点才进等待集合：OwnerFs-only 节点不运行 Collector，等它就是永久停摆。
#[tokio::test]
async fn nodes_without_storage_devices_are_not_waited_for() {
    let chunk = canonical_chunk();
    let (store, _) = seeded_store(vec![]).await;
    register(
        &store,
        "ownerfs",
        "o1",
        std::time::Duration::from_secs(30),
        vec![],
    )
    .await;
    let service = gc_service(store.clone());
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![chunk])
        .await
        .unwrap();
    assert_eq!(ticket.waiting_nodes, vec!["n".to_owned()]);
}

/// R55：失联节点持有的引用按会话过期退休（任何存活节点的调用都能做），它保护的已 unlink
/// inode 在宽限后回收。修复前只有该节点自己的新会话能退休，永不回来就永不回收。
#[tokio::test]
async fn references_of_an_expired_session_retire_and_release_their_inode() {
    let chunk = canonical_chunk();
    let mut reference = pin("i");
    reference.node_id = "m".into();
    reference.session_id = "m1".into();
    let mut entities = vec![
        inode("i", 0, "v"),
        MetaEntity::DfsChunk(chunk.clone()),
        MetaEntity::DfsReference(reference),
    ];
    entities.extend(version("v", "i", &chunk.id.0));
    let (store, _) = seeded_store(entities).await;
    register(&store, "m", "m1", SHORT_LEASE, vec![storage_device("m")]).await;
    let service = gc_service(store.clone());
    let live = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(
        live.chunks.is_empty(),
        "a live session's reference protects"
    );

    tokio::time::sleep(PAST_SHORT_LEASE).await;
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let reclaimed = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert_eq!(reclaimed.chunks, vec![chunk.id]);
    assert_eq!(reclaimed.waiting_nodes, vec!["n".to_owned()]);
}

/// 节点缺席若干代后以新会话回来：它盘上的块 Meta 已不认识，经 inventory 重新登记并回收，
/// 它落后的 generation 不妨碍参与新一代。
#[tokio::test]
async fn a_node_absent_for_generations_catches_up_through_inventory() {
    let orphan = distinct_chunk(b"left on the absent node");
    let (store, _) = seeded_store(vec![]).await;
    register(&store, "m", "m1", SHORT_LEASE, vec![storage_device("m")]).await;
    let service = gc_service(store.clone());
    tokio::time::sleep(PAST_SHORT_LEASE).await;
    let mut completed = 0;
    for body in [b"one".as_slice(), b"two".as_slice()] {
        let ticket = service
            .collect_garbage(
                "n".into(),
                "s".into(),
                completed,
                vec![distinct_chunk(body)],
            )
            .await
            .unwrap();
        assert_eq!(ticket.waiting_nodes, vec!["n".to_owned()]);
        completed = ticket.generation;
        service
            .collect_garbage("n".into(), "s".into(), completed, vec![])
            .await
            .unwrap();
    }

    register(
        &store,
        "m",
        "m2",
        std::time::Duration::from_secs(30),
        vec![storage_device("m")],
    )
    .await;
    let ticket = service
        .collect_garbage("m".into(), "m2".into(), 0, vec![orphan.clone()])
        .await
        .unwrap();
    assert_eq!(ticket.generation, completed + 1);
    assert_eq!(ticket.chunks, vec![orphan.id]);
    assert_eq!(ticket.waiting_nodes, vec!["m".to_owned(), "n".to_owned()]);
    let acked = service
        .collect_garbage("m".into(), "m2".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert_eq!(acked.waiting_nodes, vec!["n".to_owned()]);
}

/// 指标能看见停滞：一代等一个活着但不确认的节点时，等待数非零、代龄增长；失联节点被剔除时
/// 计数增加。
#[tokio::test]
async fn gc_stall_metrics_track_the_waiting_generation() {
    let chunk = canonical_chunk();
    let (store, _) = seeded_store(vec![]).await;
    register(
        &store,
        "stuck",
        "st1",
        std::time::Duration::from_secs(30),
        vec![storage_device("stuck")],
    )
    .await;
    register(
        &store,
        "gone",
        "g1",
        SHORT_LEASE,
        vec![storage_device("gone")],
    )
    .await;
    let service = gc_service(store.clone());
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![chunk])
        .await
        .unwrap();
    assert_eq!(
        service.gc_metrics().generation.get(),
        ticket.generation as i64
    );
    assert_eq!(service.gc_metrics().waiting_nodes.get(), 3);
    assert_eq!(service.gc_metrics().pending_chunks.get(), 1);
    assert_eq!(service.gc_metrics().dropped_nodes.get(), 0);
    assert_eq!(service.gc_metrics().passes.get(), 1);
    assert_eq!(service.gc_metrics().attempts.get(), 1);
    assert_eq!(service.gc_metrics().conflicts.get(), 0);
    assert_eq!(service.gc_metrics().exhausted_passes.get(), 0);
    assert_eq!(service.gc_metrics().pass_duration.get_sample_count(), 1);

    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert_eq!(
        service.gc_metrics().waiting_nodes.get(),
        1,
        "only the stuck node"
    );
    assert_eq!(
        service.gc_metrics().dropped_nodes.get(),
        1,
        "gone was dropped"
    );
    assert!(service.gc_metrics().generation_age_seconds.get() >= 1);

    // The generation ends: nothing stalls any more.
    service
        .collect_garbage("stuck".into(), "st1".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert_eq!(service.gc_metrics().waiting_nodes.get(), 0);
    assert_eq!(service.gc_metrics().generation_age_seconds.get(), 0);
    assert_eq!(
        service.gc_metrics().generation_duration.get_sample_count(),
        1,
        "one closed generation"
    );
}

fn external_gc_service(store: Arc<crate::meta::store::Store>) -> DfsService {
    DfsService::with_durability_policy(
        store,
        ReplicationConfig::local_single_copy(),
        crate::dfs::DfsDurabilityPolicy::ExternalBackend {
            store_id: "s".into(),
            generation: "g".into(),
        },
    )
    .with_gc_grace_ms(0)
}

fn generational_chunk(operation: &str, body: &[u8]) -> ChunkObject {
    crate::node::chunk::StagedChunk::new_generational(OperationId::new(operation), body.to_vec())
        .chunk
}

/// R05：S3 一份对象只删一次：一代只等一个执行者（存活存储节点中 node_id 最小的），它同时负责列举。
#[tokio::test]
async fn external_collection_waits_for_one_deleter_that_also_lists() {
    let orphan = generational_chunk("crashed", b"orphan");
    let (store, _) = seeded_store(vec![]).await;
    register(
        &store,
        "a",
        "a1",
        std::time::Duration::from_secs(30),
        vec![storage_device("a")],
    )
    .await;
    let service = external_gc_service(store.clone());
    assert!(service.lists_external_inventory("a").await.unwrap());
    assert!(!service.lists_external_inventory("n").await.unwrap());
    let ticket = service
        .collect_garbage("a".into(), "a1".into(), 0, vec![orphan.clone()])
        .await
        .unwrap();
    assert_eq!(ticket.chunks, vec![orphan.id]);
    assert_eq!(ticket.waiting_nodes, vec!["a".to_owned()]);
}

/// S4-9: an external deleter that stays registered but never finishes (its
/// object store hangs) would hold every later generation. Past the handoff
/// deadline another live participant takes the deletion over; before it, the
/// deleter keeps it, and its late acknowledgement changes nothing.
#[tokio::test]
async fn an_overdue_external_deleter_hands_its_generation_to_another_live_node() {
    let orphan = generational_chunk("crashed", b"orphan");
    let (store, _) = seeded_store(vec![]).await;
    register(
        &store,
        "a",
        "a1",
        std::time::Duration::from_secs(30),
        vec![storage_device("a")],
    )
    .await;
    let service = external_gc_service(store.clone())
        .with_gc_deleter_handoff(std::time::Duration::from_millis(200));
    let ticket = service
        .collect_garbage("a".into(), "a1".into(), 0, vec![orphan.clone()])
        .await
        .unwrap();
    assert_eq!(ticket.waiting_nodes, vec!["a".to_owned()]);
    let early = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert_eq!(early.waiting_nodes, vec!["a".to_owned()], "not overdue yet");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let late = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert_eq!(late.generation, ticket.generation);
    assert_eq!(late.waiting_nodes, vec!["n".to_owned()]);
    assert_eq!(late.chunks, vec![orphan.id.clone()]);
    let done = service
        .collect_garbage("n".into(), "s".into(), late.generation, vec![])
        .await
        .unwrap();
    assert!(done.waiting_nodes.is_empty(), "{done:?}");
    // While a is overdue, the next generation and the listing pass it over.
    assert!(service.lists_external_inventory("n").await.unwrap());
    let second = generational_chunk("crashed-again", b"second");
    let next = service
        .collect_garbage("n".into(), "s".into(), late.generation, vec![second])
        .await
        .unwrap();
    assert_eq!(next.waiting_nodes, vec!["n".to_owned()]);
    // a reports the generation it lost: it is deleting again.
    service
        .collect_garbage("a".into(), "a1".into(), late.generation, vec![])
        .await
        .unwrap();
    assert!(service.lists_external_inventory("a").await.unwrap());
}

/// Native copies live on each Node's own disk: nobody can delete another
/// Node's copy, so a native generation never changes hands.
#[tokio::test]
async fn a_native_generation_never_hands_its_deletion_to_another_node() {
    let (store, _) = seeded_store(vec![]).await;
    register(
        &store,
        "a",
        "a1",
        std::time::Duration::from_secs(30),
        vec![storage_device("a")],
    )
    .await;
    let orphan = generational_chunk("native-orphan", b"orphan");
    let service = DfsService::new(store.clone())
        .with_gc_grace_ms(0)
        .with_gc_deleter_handoff(std::time::Duration::ZERO);
    let ticket = service
        .collect_garbage("a".into(), "a1".into(), 0, vec![orphan])
        .await
        .unwrap();
    assert_eq!(ticket.waiting_nodes, vec!["a".to_owned(), "n".to_owned()]);
    let n_done = service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert_eq!(n_done.waiting_nodes, vec!["a".to_owned()]);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let later = service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert_eq!(later.waiting_nodes, vec!["a".to_owned()]);
}

/// R05：等待期间上报的列举页也登记，下一代回收；不因为碰上一代未结束而丢页。
#[tokio::test]
async fn external_inventory_reported_while_waiting_is_collected_next() {
    let first = generational_chunk("crashed-1", b"one");
    let second = generational_chunk("crashed-2", b"two");
    let (store, _) = seeded_store(vec![]).await;
    let service = external_gc_service(store.clone());
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![first])
        .await
        .unwrap();
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![second.clone()])
        .await
        .unwrap();
    service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    let next = service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert_eq!(next.chunks, vec![second.id]);
}

/// R05：活着的写代引用保护它上传而未提交的对象，即使 Meta 从未登记过它（列举得来）。
#[tokio::test]
async fn a_live_write_generation_protects_its_listed_objects() {
    let operation = "upload-in-flight";
    let uploaded = generational_chunk(operation, b"pending");
    let (store, _) = seeded_store(vec![MetaEntity::DfsReference(GcReference {
        open_read: None,
        node_id: "n".into(),
        session_id: "s".into(),
        reference_id: format!(
            "write:{}",
            ChunkObject::generation_id(&OperationId::new(operation))
        ),
        inode_id: Some(InodeId::new("i")),
        publication: true,
        chunks: vec![],
        retired_at_unix_ms: None,
        pinned_version: None,
    })])
    .await;
    let service = external_gc_service(store.clone());
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![uploaded])
        .await
        .unwrap();
    assert!(ticket.chunks.is_empty(), "{ticket:?}");
}

/// R81 F2 guard: what a reader pinned at open survives every later commit and
/// collection until it closes. Under the old rule any reference protected
/// every version of its inode; under the version rule the reference names the
/// opened version. Both keep it.
#[tokio::test]
async fn a_readers_pinned_version_survives_later_commits_and_collection() {
    let mut entities = vec![inode("f", 1, "v4")];
    for (version_id, chunk_id) in [("v1", "c1"), ("v2", "c2"), ("v3", "c3"), ("v4", "c4")] {
        entities.extend(version(version_id, "f", chunk_id));
        entities.push(chunk(chunk_id));
    }
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let mut reader = update("open:reader-of-v1");
    reader.inode_id = Some(InodeId::new("f"));
    reader.version_id = Some(FileVersionId::new("v1"));
    reader.publication = false;
    service.update_gc_reference(reader).await.unwrap();
    collect_with_acks(&service).await;
    let view = store.read_view().await.unwrap();
    for key in [
        MetaKey::DfsFileVersion(FileVersionId::new("v1")),
        MetaKey::DfsLayoutRoot(LayoutRootId::new("v1")),
        MetaKey::DfsChunk(ChunkId::new("c1")),
        MetaKey::DfsFileVersion(FileVersionId::new("v4")),
        MetaKey::DfsChunk(ChunkId::new("c4")),
    ] {
        assert!(
            view.lookup(&key).unwrap().entity.is_some(),
            "{key:?} was collected"
        );
    }
}

/// R81 F2 guard: an in-flight write generation keeps the version it started
/// from, even once a later commit moved the head past it.
#[tokio::test]
async fn an_inflight_writes_base_version_survives_collection() {
    let mut entities = vec![inode("f", 1, "v2")];
    for (version_id, chunk_id) in [("v1", "c1"), ("v2", "c2")] {
        entities.extend(version(version_id, "f", chunk_id));
        entities.push(chunk(chunk_id));
    }
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let operation = crate::dfs::OperationId::new(crate::clock::timed_request_id("base-writer"));
    let mut writer = update(&format!("write:{}", operation.0));
    writer.inode_id = Some(InodeId::new("f"));
    writer.version_id = Some(FileVersionId::new("v1"));
    service.update_gc_reference(writer).await.unwrap();
    collect_with_acks(&service).await;
    let view = store.read_view().await.unwrap();
    for key in [
        MetaKey::DfsFileVersion(FileVersionId::new("v1")),
        MetaKey::DfsLayoutRoot(LayoutRootId::new("v1")),
        MetaKey::DfsChunk(ChunkId::new("c1")),
    ] {
        assert!(
            view.lookup(&key).unwrap().entity.is_some(),
            "{key:?} was collected"
        );
    }
}

/// Runs collection as the one storage Node `n` until nothing more is planned.
async fn collect_with_acks(service: &DfsService) {
    let mut completed = 0;
    for _ in 0..50 {
        let gc = service
            .collect_garbage("n".into(), "s".into(), completed, vec![])
            .await
            .unwrap();
        if gc.waiting_nodes.iter().any(|node| node == "n") {
            service
                .collect_garbage("n".into(), "s".into(), gc.generation, vec![])
                .await
                .unwrap();
        }
        if gc.generation == completed {
            return;
        }
        completed = gc.generation;
    }
}

// ---- Round 2 C-1: in-memory reader registrations ----

async fn report_no_readers(service: &DfsService) {
    let term = service.store.writer_term();
    assert_eq!(
        service
            .report_readers("n", "s", term, 0, Vec::new())
            .await
            .unwrap(),
        term
    );
}

async fn put_entities(store: &crate::meta::store::Store, label: &str, entities: Vec<MetaEntity>) {
    let key = RequestKey::new("fixture", label);
    let mut txn = MetaTxn::new(key.clone(), StoreOperation::DfsCreate);
    txn.conditions
        .push(TxnCondition::RequestAbsent(key.clone()));
    txn.mutations = entities.into_iter().map(TxnMutation::Put).collect();
    txn.mutations
        .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: key,
            operation: StoreOperation::DfsCreate,
            result: OperationResult::Empty,
        }));
    assert!(matches!(
        store.compare_and_commit(txn).await.unwrap(),
        TxnOutcome::Committed { .. }
    ));
}

async fn exists(store: &crate::meta::store::Store, key: MetaKey) -> bool {
    store
        .read_view()
        .await
        .unwrap()
        .lookup(&key)
        .unwrap()
        .entity
        .is_some()
}

/// L1/U1: the registration is in the table before Meta takes the view it
/// validates against. A writer moves the head and a GC pass runs exactly in
/// between: the pass sees the registration and keeps the old version; the
/// validation then sees the new head and refuses (the Node pins durably).
#[tokio::test]
async fn a_reader_registered_before_its_view_keeps_a_version_a_racing_gc_would_delete() {
    let mut entities = vec![inode("i", 1, "v1"), chunk("old")];
    entities.extend(version("v1", "i", "old"));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    report_no_readers(&service).await;
    let racing = (store.clone(), service.clone());
    service.set_reader_hook(Some(Arc::new(move || {
        let (store, service) = racing.clone();
        Box::pin(async move {
            let mut moved = vec![inode("i", 1, "v2"), chunk("new")];
            moved.extend(version("v2", "i", "new"));
            put_entities(&store, "rewrite", moved).await;
            service
                .collect_garbage("n".into(), "s".into(), 0, vec![])
                .await
                .unwrap();
            assert!(
                exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await,
                "the registration made before the view protects the version"
            );
        })
    })));
    let error = service
        .retain_reader(
            "n",
            "s",
            1,
            &InodeId::new("i"),
            Some(&FileVersionId::new("v1")),
        )
        .await
        .expect_err("the version is no longer the head in the validation view");
    assert_eq!(error.code(), afs_error::META_DFS_READER_NOT_HEAD);
    assert_eq!(service.readers.len(), 0, "a refused registration leaves");
    service.set_reader_hook(None);
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(!exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);
}

/// A registration pins only the linked head of the validation view (L7):
/// an older version, an unlinked inode (`/proc/self/fd` reopen) and an
/// unknown session are refused, and the replying term is the writer's.
#[tokio::test]
async fn a_reader_registration_pins_only_the_linked_head() {
    let mut entities = vec![inode("i", 1, "v2"), inode("gone", 0, "g"), chunk("c")];
    entities.extend(version("v2", "i", "c"));
    entities.extend(version("v1", "i", "c"));
    entities.extend(version("g", "gone", "c"));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let unreported = service
        .retain_reader(
            "n",
            "s",
            1,
            &InodeId::new("i"),
            Some(&FileVersionId::new("v2")),
        )
        .await
        .unwrap_err();
    assert_eq!(unreported.code(), afs_error::META_DFS_SESSION_NOT_REPORTED);
    report_no_readers(&service).await;
    assert_eq!(
        service
            .retain_reader(
                "n",
                "s",
                1,
                &InodeId::new("i"),
                Some(&FileVersionId::new("v2"))
            )
            .await
            .unwrap(),
        store.writer_term()
    );
    for (inode_id, version_id) in [("i", "v1"), ("gone", "g")] {
        let error = service
            .retain_reader(
                "n",
                "s",
                2,
                &InodeId::new(inode_id),
                Some(&FileVersionId::new(version_id)),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            afs_error::META_DFS_READER_NOT_HEAD,
            "{inode_id}"
        );
    }
    let stranger = service
        .retain_reader(
            "other",
            "s",
            3,
            &InodeId::new("i"),
            Some(&FileVersionId::new("v2")),
        )
        .await
        .unwrap_err();
    assert_eq!(stranger.code(), afs_error::META_DFS_SESSION_NOT_REPORTED);
    assert_eq!(service.readers.len(), 1, "only the head registration stays");
    service.release_readers("n", "s", &[1]).unwrap();
    assert_eq!(service.readers.len(), 0);
}

/// U2: a GC commit is refused when a registration on one of the plan's
/// inodes arrived after the plan read the table, and only then.
#[tokio::test]
async fn a_registration_after_the_plan_invalidates_a_commit_on_its_inode() {
    let (store, _) = seeded_store(vec![inode("i", 1, "v")]).await;
    let service = DfsService::new(store.clone());
    report_no_readers(&service).await;
    let revision = store.read_view().await.unwrap().snapshot().unwrap().0;
    service
        .retain_reader(
            "n",
            "s",
            1,
            &InodeId::new("i"),
            Some(&FileVersionId::new("v")),
        )
        .await
        .unwrap();
    let guard = |inodes: &[&str]| {
        TxnCondition::DfsGcPlanStillValid(Arc::new(crate::meta::store::GcPlanGuard {
            since: revision,
            written_keys: [MetaKey::DfsInode(InodeId::new("i"))].into(),
            live_sessions: [("n".to_owned(), "s".to_owned())].into(),
            readers: Some(crate::meta::store::ReaderGuard {
                table: service.readers.clone(),
                since: 0,
                inodes: inodes.iter().map(|inode| InodeId::new(*inode)).collect(),
            }),
            ..Default::default()
        }))
    };
    let delete = || vec![TxnMutation::Delete(MetaKey::DfsInode(InodeId::new("i")))];
    assert!(
        !service
            .gc_commit_checked(
                vec![guard(&["i"])],
                StoreOperation::DfsCollectGarbage,
                delete()
            )
            .await
            .unwrap(),
        "a reader registered after the plan on its inode voids it"
    );
    assert!(
        service
            .gc_commit_checked(
                vec![guard(&["other"])],
                StoreOperation::DfsCollectGarbage,
                delete()
            )
            .await
            .unwrap(),
        "a registration elsewhere does not"
    );
}

/// The recheck covers the whole plan (C-F19): the owner of a version that
/// only a later batch deletes is protected while the first batch deletes
/// its chunks.
#[test]
fn the_reader_recheck_covers_every_inode_of_the_plan() {
    let mut plan = GcPlan {
        keys: vec![
            MetaKey::DfsChunk(ChunkId::new("c")),
            MetaKey::DfsInode(InodeId::new("dead")),
            MetaKey::DfsFileVersion(FileVersionId::new("old")),
        ],
        chunk_keys: 1,
        ..GcPlan::default()
    };
    plan.version_owners
        .insert(FileVersionId::new("old"), InodeId::new("owner"));
    assert_eq!(
        plan_reader_inodes(&plan),
        [InodeId::new("dead"), InodeId::new("owner")].into()
    );
}

/// U5: after a Meta restart (a later writer term) GC deletes no inode and no
/// version until the live session reports to the new term; orphan chunks
/// no version reaches are still collected. Then the usual plan applies.
#[tokio::test]
async fn after_a_restart_gc_keeps_every_inode_and_version_until_sessions_report() {
    use crate::meta::store::Store;
    let mut entities = vec![
        inode("i", 1, "v2"),
        inode("dead", 0, "d"),
        chunk("old"),
        chunk("new"),
        chunk("dead-chunk"),
        chunk("orphan"),
    ];
    entities.extend(version("v1", "i", "old"));
    entities.extend(version("v2", "i", "new"));
    entities.extend(version("d", "dead", "dead-chunk"));
    let (store, backend) = seeded_store(entities).await;
    drop(store);
    // A restarted Meta process is a new writer of the same log.
    let store = Arc::new(Store::open_log(Arc::new(backend.reopen())).await.unwrap());
    assert_eq!(store.writer_term(), 2);
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let ticket = service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert_eq!(ticket.chunks, vec![ChunkId::new("orphan")]);
    for key in [
        MetaKey::DfsFileVersion(FileVersionId::new("v1")),
        MetaKey::DfsInode(InodeId::new("dead")),
        MetaKey::DfsFileVersion(FileVersionId::new("d")),
    ] {
        assert!(
            exists(&store, key.clone()).await,
            "{key:?} kept by the gate"
        );
    }
    service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    report_no_readers(&service).await;
    let next = service
        .collect_garbage("n".into(), "s".into(), ticket.generation, vec![])
        .await
        .unwrap();
    assert!(next.chunks.contains(&ChunkId::new("old")));
    assert!(next.chunks.contains(&ChunkId::new("dead-chunk")));
    assert!(!exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);
    assert!(!exists(&store, MetaKey::DfsInode(InodeId::new("dead"))).await);
}

fn open_read(reader: u64, inode_id: &str, name: Option<&str>) -> crate::meta::dfs::OpenFileRead {
    crate::meta::dfs::OpenFileRead {
        node_id: "n".into(),
        session_id: "s".into(),
        reader,
        inode_id: InodeId::new(inode_id),
        share_read_cache: false,
        name: name.map(|name| {
            (
                NamespaceId::new("ns"),
                InodeId::new("1"),
                name.as_bytes().to_vec(),
            )
        }),
    }
}

const RW_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

fn rw_versioned(head: &str) -> Vec<MetaEntity> {
    let mut entities = vec![inode("i", 1, head), chunk(head)];
    entities.extend(version(head, "i", head));
    entities
}

fn rw_lease(owner: &str) -> MetaEntity {
    MetaEntity::DfsWriteLease(WriteLease {
        inode_id: InodeId::new("i"),
        owner_node_id: owner.into(),
        owner_session_id: format!("{owner}-session"),
        lease_epoch: 17,
        expires_at_unix_ms: now_unix_ms() + 30_000,
    })
}

fn rw_name(target: &str) -> MetaEntity {
    MetaEntity::DfsDentry(crate::dfs::Dentry {
        key: crate::dfs::DentryKey {
            namespace_id: NamespaceId::new("ns"),
            parent_inode_id: InodeId::new("1"),
            name: b"file".to_vec(),
        },
        inode_id: InodeId::new(target),
    })
}

async fn rw_named_open(
    service: &DfsService,
    attempt: &str,
) -> Result<Option<(crate::meta::dfs::OpenedForRead, WriteLease)>> {
    service
        .resolve_write_with_reader(
            open_read(7, "i", Some("file")),
            attempt,
            OperationId::new(format!("resolve-{attempt}")),
            30,
            &NamespaceId::new("ns"),
        )
        .await
}

async fn rw_assert_protected(service: &DfsService, version: &str) {
    let snap = service.readers.snapshot(
        &[("n".into(), "s".into())].into(),
        &BTreeMap::new(),
        now_unix_ms(),
        0,
    );
    assert!(
        snap.references
            .iter()
            .any(|r| r.inode_id == Some(InodeId::new("i"))
                && r.pinned_version == Some(FileVersionId::new(version))),
        "the delivered reader must pin its exact version {version}"
    );
    let mut entities = rw_versioned("later");
    entities.push(chunk(version));
    entities.extend(self::version(version, "i", version));
    let plan = plan_collection(&entities, &snap.references, now_unix_ms(), 0);
    assert!(
        !plan
            .keys
            .contains(&MetaKey::DfsFileVersion(FileVersionId::new(version))),
        "collection would remove the handle's version {version}"
    );
}

#[tokio::test]
async fn rw_contract_gc_committed_before_registration_cannot_return_a_collected_inode() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("v1");
        entities[0] = inode("i", 0, "v1");
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
        report_no_readers(&service).await;
        let (committed, after_commit) = tokio::sync::oneshot::channel();
        let gc = async {
            service
                .collect_garbage("n".into(), "s".into(), 0, vec![])
                .await
                .unwrap();
            assert!(!exists(&store, MetaKey::DfsInode(InodeId::new("i"))).await);
            assert!(!exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);
            committed.send(()).unwrap();
        };
        let open = async {
            after_commit.await.unwrap();
            let result = service
                .resolve_write_with_reader(
                    open_read(7, "i", None),
                    "late",
                    OperationId::new("resolve-late"),
                    30,
                    &NamespaceId::new("ns"),
                )
                .await;
            assert!(
                !matches!(result, Ok(Some(_))),
                "collected inode was handed out"
            );
            assert!(!exists(&store, MetaKey::DfsWriteLease(InodeId::new("i"))).await);
        };
        tokio::join!(gc, open);
    })
    .await
    .expect("GC-before-open deadline");
}

#[tokio::test]
async fn rw_contract_registration_after_gc_plan_rejects_its_commit() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("head");
        entities.extend(version("older", "i", "old-chunk"));
        entities.push(chunk("old-chunk"));
        entities.push(rw_name("i"));
        entities.push(rw_lease("owner"));
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
        report_no_readers(&service).await;
        let (planned, after_plan) = tokio::sync::oneshot::channel();
        let (registered, after_open) = tokio::sync::oneshot::channel();
        let gc = async {
            let (since, captured) = store.read_view().await.unwrap().snapshot().unwrap();
            let readers = service.readers.snapshot(
                &[("n".into(), "s".into())].into(),
                &BTreeMap::new(),
                now_unix_ms(),
                0,
            );
            let plan = plan_bounded(&captured, &readers.references, now_unix_ms(), 0, 64);
            let old = MetaKey::DfsFileVersion(FileVersionId::new("older"));
            assert!(plan.keys.contains(&old));
            let mutations = vec![TxnMutation::Delete(old.clone())];
            let mut guard = plan_guard(
                since,
                &captured,
                now_unix_ms(),
                &plan,
                std::slice::from_ref(&old),
                &mutations,
            );
            guard.readers = Some(crate::meta::store::ReaderGuard {
                table: service.readers.clone(),
                since: readers.since,
                inodes: plan_reader_inodes(&plan),
            });
            planned.send(()).unwrap();
            after_open.await.unwrap();
            let accepted = service
                .gc_commit_checked(
                    vec![TxnCondition::DfsGcPlanStillValid(Arc::new(guard))],
                    StoreOperation::DfsCollectGarbage,
                    mutations,
                )
                .await
                .unwrap();
            assert!(
                !accepted,
                "new registration on the planned inode must invalidate the GC batch"
            );
            assert!(exists(&store, old).await);
        };
        let open = async {
            after_plan.await.unwrap();
            let (result, lease) = rw_named_open(&service, "after-plan")
                .await
                .unwrap()
                .unwrap();
            assert!(result.registered);
            assert_eq!(lease.owner_node_id, "owner");
            rw_assert_protected(&service, "head").await;
            registered.send(()).unwrap();
        };
        tokio::join!(gc, open);
    })
    .await
    .expect("plan/register/commit deadline");
}

#[tokio::test]
async fn rw_contract_registration_rechecks_both_head_and_live_writer() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("v1");
        entities.extend([rw_name("i"), rw_lease("previous")]);
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
        report_no_readers(&service).await;
        let move_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        service.set_reader_hook(Some(Arc::new({
            let store = store.clone();
            move || {
                let store = store.clone();
                let change = move_once.swap(false, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    if change {
                        let mut moved = rw_versioned("v2");
                        moved.push(rw_lease("current"));
                        put_entities(&store, "move-head-and-writer", moved).await;
                    }
                })
            }
        })));
        let (result, lease) = rw_named_open(&service, "moving").await.unwrap().unwrap();
        assert_eq!(
            result.inode.unwrap().head_version,
            Some(FileVersionId::new("v2"))
        );
        assert!(result.registered);
        assert_eq!(lease.owner_node_id, "current");
        rw_assert_protected(&service, "v2").await;
    })
    .await
    .expect("post-insert validation deadline");
}

#[tokio::test]
async fn rw_contract_acquire_losing_its_registered_head_restarts_before_grant() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("v1");
        entities.push(rw_name("i"));
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone());
        report_no_readers(&service).await;
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        service.set_rw_acquire_hook(Some(Arc::new({
            let store = store.clone();
            move || {
                let store = store.clone();
                let move_head = first.swap(false, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    if move_head {
                        put_entities(&store, "move-before-lease-cas", rw_versioned("v2")).await;
                    }
                })
            }
        })));
        let (result, lease) = rw_named_open(&service, "cas").await.unwrap().unwrap();
        assert_eq!(
            result.inode.unwrap().head_version,
            Some(FileVersionId::new("v2")),
            "grant was based on an obsolete registered head"
        );
        assert!(result.registered);
        assert_eq!(lease.owner_node_id, "n");
        rw_assert_protected(&service, "v2").await;
    })
    .await
    .expect("acquire transaction deadline");
}

fn rw_local_lease(node: &str, session: &str, expires_at_unix_ms: u64) -> WriteLease {
    WriteLease {
        inode_id: InodeId::new("i"),
        owner_node_id: node.into(),
        owner_session_id: session.into(),
        lease_epoch: 17,
        expires_at_unix_ms,
    }
}

#[tokio::test]
async fn rw_contract_renewal_refreshes_only_the_near_expiry_local_owner() {
    // A successful test finishes before even the shortest seeded lease expires.
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        for (node, session, remaining_ms, extend) in [
            ("peer", "peer-session", 4_500, false),
            ("n", "different-session", 4_500, false),
            ("n", "s", 60_000, false),
            ("n", "s", 4_500, true),
        ] {
            let now = now_unix_ms();
            let previous = rw_local_lease(node, session, now + remaining_ms);
            let mut entities = rw_versioned("v1");
            entities.extend([rw_name("i"), MetaEntity::DfsWriteLease(previous.clone())]);
            let (store, _) = seeded_store(entities).await;
            let service = DfsService::new(store.clone());
            report_no_readers(&service).await;
            let (opened, lease) = rw_named_open(&service, "refresh").await.unwrap().unwrap();
            assert!(opened.registered);
            assert_eq!(lease.lease_epoch, previous.lease_epoch);
            assert_eq!(lease.owner_node_id, node);
            assert_eq!(lease.owner_session_id, session);
            if extend {
                assert!(
                    lease.expires_at_unix_ms >= now + 30_000,
                    "combined open must return a fresh local lease without another OpenWrite"
                );
            } else {
                assert_eq!(
                    lease, previous,
                    "leave foreign or sufficiently fresh leases alone"
                );
            }
            let stored = store
                .read(MetaRead::DfsWriteLease(InodeId::new("i")))
                .await
                .unwrap()
                .entity;
            assert_eq!(stored, Some(MetaEntity::DfsWriteLease(lease.clone())));
            let (_, replay) = rw_named_open(&service, "refresh").await.unwrap().unwrap();
            assert_eq!(replay, lease, "retry must not extend a second time");
            rw_assert_protected(&service, "v1").await;
        }
    })
    .await
    .expect("same-owner renewal deadline");
}

#[tokio::test]
async fn rw_contract_renewal_losing_head_and_owner_cannot_extend_an_obsolete_lease() {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let previous = rw_local_lease("n", "s", now_unix_ms() + 4_500);
        let mut entities = rw_versioned("v1");
        entities.extend([rw_name("i"), MetaEntity::DfsWriteLease(previous)]);
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone());
        report_no_readers(&service).await;
        let replacement = rw_local_lease("peer", "peer-session", now_unix_ms() + 60_000);
        service.set_rw_acquire_hook(Some(Arc::new({
            let replacement = replacement.clone();
            let store = store.clone();
            move || {
                let store = store.clone();
                let lease = replacement.clone();
                Box::pin(async move {
                    let mut moved = rw_versioned("v2");
                    moved.push(MetaEntity::DfsWriteLease(lease));
                    put_entities(&store, "replace-before-renewal", moved).await;
                })
            }
        })));
        let (opened, lease) = rw_named_open(&service, "renew-race")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            lease, replacement,
            "losing renewal must return the new owner"
        );
        assert_eq!(
            opened.inode.unwrap().head_version,
            Some(FileVersionId::new("v2"))
        );
        rw_assert_protected(&service, "v2").await;
    })
    .await
    .expect("replacement during conditional renewal deadline");
}

#[tokio::test]
async fn rw_contract_replayed_resolve_cannot_remove_the_delivered_pin() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("v1");
        entities.extend([rw_name("i"), rw_lease("owner")]);
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone());
        report_no_readers(&service).await;
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        service.set_reader_hook(Some(Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move || {
                let pause = first.swap(false, std::sync::atomic::Ordering::SeqCst);
                let (entered, release) = (entered.clone(), release.clone());
                Box::pin(async move {
                    if pause {
                        entered.notify_one();
                        release.notified().await;
                    }
                })
            }
        })));
        let delayed = rw_named_open(&service, "delayed");
        let winning = async {
            entered.notified().await;
            let (result, _) = rw_named_open(&service, "winner").await.unwrap().unwrap();
            assert!(result.registered);
            rw_assert_protected(&service, "v1").await;
            let mut moved = rw_versioned("v2");
            moved.push(rw_name("another-inode"));
            put_entities(&store, "rename-after-delivery", moved).await;
            release.notify_one();
        };
        let (lost, ()) = tokio::join!(delayed, winning);
        assert!(
            !matches!(lost, Ok(Some(_))),
            "obsolete name received a write authority"
        );
        rw_assert_protected(&service, "v1").await;
    })
    .await
    .expect("replayed combined open deadline");
}

#[tokio::test]
async fn rw_contract_sealed_and_special_inodes_never_acquire_a_write_lease() {
    tokio::time::timeout(RW_LIMIT, async {
        for special in [false, true] {
            let mut entities = rw_versioned("v1");
            entities.push(rw_name("i"));
            let MetaEntity::DfsInode(inode) = &mut entities[0] else {
                unreachable!()
            };
            if special {
                inode.kind = InodeKind::Special(crate::dfs::SpecialNodeKind::Fifo);
            } else {
                inode.xattrs.insert(
                    crate::dfs::LAZY_FILE_DESCRIPTOR_XATTR.to_vec(),
                    b"{}".to_vec(),
                );
            }
            let (store, _) = seeded_store(entities).await;
            let service = DfsService::new(store.clone());
            report_no_readers(&service).await;
            let answer = rw_named_open(&service, "type-check").await;
            assert!(
                answer.is_err(),
                "ordinary writable open was allowed for special={special}"
            );
            assert!(!exists(&store, MetaKey::DfsWriteLease(InodeId::new("i"))).await);
            assert_eq!(service.readers.len(), 0);
        }
    })
    .await
    .expect("write preflight deadline");
}

/// B2 with L1: an open registers the head before its validation view; a
/// head that moves in between is registered again, so the open answers the
/// new head registered and the old one unprotected by it.
#[tokio::test]
async fn an_open_whose_head_moves_registers_the_new_head() {
    let mut entities = vec![inode("i", 1, "v1"), chunk("old")];
    entities.extend(version("v1", "i", "old"));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    report_no_readers(&service).await;
    let moved = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let racing = (store.clone(), moved.clone());
    service.set_reader_hook(Some(Arc::new(move || {
        let (store, moved) = racing.clone();
        Box::pin(async move {
            if !moved.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let mut rewrite = vec![inode("i", 1, "v2"), chunk("new")];
                rewrite.extend(version("v2", "i", "new"));
                put_entities(&store, "rewrite", rewrite).await;
            }
        })
    })));
    let opened = service
        .open_file_read(open_read(1, "i", None))
        .await
        .unwrap();
    assert!(opened.registered);
    assert_eq!(
        opened.inode.unwrap().head_version,
        Some(FileVersionId::new("v2"))
    );
    assert_eq!(opened.meta_term, store.writer_term());
    let references = service
        .readers
        .snapshot(&[("n".into(), "s".into())].into(), &BTreeMap::new(), 0, 0)
        .references;
    assert_eq!(references.len(), 1);
    assert_eq!(references[0].pinned_version, Some(FileVersionId::new("v2")));
}

/// B2 edges: a name that no longer names the inode answers no inode; an
/// unlinked inode answers unregistered (the Node pins durably); a live
/// write lease of another session is reported (D-R3-2 ③), one's own is not.
#[tokio::test]
async fn an_open_checks_the_name_and_reports_a_writer_elsewhere() {
    let mut entities = vec![
        inode("i", 1, "v"),
        inode("gone", 0, "g"),
        chunk("c"),
        MetaEntity::DfsDentry(crate::dfs::Dentry {
            key: crate::dfs::DentryKey {
                namespace_id: NamespaceId::new("ns"),
                parent_inode_id: InodeId::new("1"),
                name: b"f".to_vec(),
            },
            inode_id: InodeId::new("i"),
        }),
    ];
    entities.extend(version("v", "i", "c"));
    entities.extend(version("g", "gone", "c"));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let unreported = service
        .open_file_read(open_read(1, "i", None))
        .await
        .unwrap_err();
    assert_eq!(unreported.code(), afs_error::META_DFS_SESSION_NOT_REPORTED);
    report_no_readers(&service).await;
    let named = service
        .open_file_read(open_read(1, "i", Some("f")))
        .await
        .unwrap();
    assert!(named.registered && !named.writer_elsewhere);
    let renamed = service
        .open_file_read(open_read(2, "i", Some("other")))
        .await
        .unwrap();
    assert_eq!(renamed.inode, None);
    assert!(!renamed.registered);
    let unlinked = service
        .open_file_read(open_read(3, "gone", None))
        .await
        .unwrap();
    assert!(unlinked.inode.is_some() && !unlinked.registered);
    assert_eq!(
        service.readers.len(),
        1,
        "only the linked head registration stays"
    );
    for (owner, elsewhere) in [("s", false), ("other-session", true)] {
        put_entities(
            &store,
            &format!("lease-{owner}"),
            vec![MetaEntity::DfsWriteLease(crate::dfs::WriteLease {
                inode_id: InodeId::new("i"),
                owner_node_id: "n".into(),
                owner_session_id: owner.into(),
                lease_epoch: 1,
                expires_at_unix_ms: now_unix_ms() + 30_000,
            })],
        )
        .await;
        let opened = service
            .open_file_read(open_read(4, "i", None))
            .await
            .unwrap();
        assert_eq!(opened.writer_elsewhere, elsewhere, "{owner}");
    }
}

/// A head that moves before every validation (a log or counter rewritten
/// all the time): after its bounded re-registrations the open still
/// succeeds, answering the newest inode unregistered, and leaves nothing in
/// the table; the Node then pins what it opens (durably, if the head moved
/// again).
#[tokio::test]
async fn an_open_whose_head_never_settles_answers_unregistered() {
    let mut entities = vec![inode("i", 1, "v0"), chunk("c")];
    entities.extend(version("v0", "i", "c"));
    let (store, _) = seeded_store(entities).await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    report_no_readers(&service).await;
    let moves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let racing = (store.clone(), moves.clone());
    service.set_reader_hook(Some(Arc::new(move || {
        let (store, moves) = racing.clone();
        Box::pin(async move {
            let n = moves.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            let head = format!("v{n}");
            let mut rewrite = vec![inode("i", 1, &head)];
            rewrite.extend(version(&head, "i", "c"));
            put_entities(&store, &format!("rewrite-{n}"), rewrite).await;
        })
    })));
    let opened = service
        .open_file_read(open_read(1, "i", None))
        .await
        .expect("a head that keeps moving never fails the open");
    assert!(!opened.registered);
    let moved = moves.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(moved, super::super::readers::OPEN_REGISTER_ATTEMPTS);
    assert_eq!(
        opened.inode.unwrap().head_version,
        Some(FileVersionId::new(format!("v{moved}"))),
        "the newest head is answered"
    );
    assert_eq!(service.readers.len(), 0);
    // The Node's own pin of that head moves on too: Meta refuses the soft
    // registration, and the Node's durable reference is admitted.
    let refused = service
        .retain_reader(
            "n",
            "s",
            2,
            &InodeId::new("i"),
            Some(&FileVersionId::new("v1")),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code(), afs_error::META_DFS_READER_NOT_HEAD);
}

/// A dentry or caller session can move without changing either the inode or the
/// old lease. These are independent conditions of the writer transaction.
#[tokio::test]
async fn rw_contract_acquire_losing_name_or_session_has_no_lease_effect() {
    tokio::time::timeout(RW_LIMIT, async {
        for change_session in [false, true] {
            let mut entities = rw_versioned("v1");
            entities.push(rw_name("i"));
            let (store, _) = seeded_store(entities).await;
            let service = DfsService::new(store.clone());
            report_no_readers(&service).await;
            let once = Arc::new(std::sync::atomic::AtomicBool::new(true));
            service.set_rw_acquire_hook(Some(Arc::new({
                let store = store.clone();
                move || {
                    let store = store.clone();
                    let change = once.swap(false,std::sync::atomic::Ordering::SeqCst);
                    Box::pin(async move {
                        if change {
                            if change_session {
                                register(&store, "n", "new-session", std::time::Duration::from_secs(30), vec![]).await;
                            } else {
                                put_entities(&store, "moved-dentry", vec![rw_name("other")]).await;
                            }
                        }
                    })
                }
            })));
            let reply = rw_named_open(&service,"stale-conditions").await;
            assert!(!matches!(reply, Ok(Some(_))), "a stale name or session acquired write authority");
            assert!(!exists(&store, MetaKey::DfsWriteLease(InodeId::new("i"))).await,
                "a losing conditional transaction left a lease behind, session race={change_session}");
            assert_eq!(service.readers.len(),0);
        }
    }).await.expect("lease name and session condition deadline");
}

#[tokio::test]
async fn rw_contract_replayed_lease_never_certifies_a_lost_reader() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("v1");
        entities.push(rw_name("i"));
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone());
        report_no_readers(&service).await;
        let operation = OperationId::new("potential-lost-reply");
        let (first, first_lease) = service
            .resolve_write_with_reader(
                open_read(7, "i", Some("file")),
                "first",
                operation.clone(),
                30,
                &NamespaceId::new("ns"),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(first.registered);
        assert_eq!(first_lease.owner_node_id, "n");
        service.release_readers("n", "s", &[7]).unwrap();
        assert_eq!(service.readers.len(), 0);
        let mut next = rw_versioned("v2");
        next.push(rw_lease("replacement"));
        put_entities(&store, "new-head-and-owner", next).await;
        if let Ok(Some((reply, lease))) = service
            .resolve_write_with_reader(
                open_read(7, "i", Some("file")),
                "replay",
                operation,
                30,
                &NamespaceId::new("ns"),
            )
            .await
        {
            assert!(reply.registered);
            assert_eq!(
                reply.inode.unwrap().head_version,
                Some(FileVersionId::new("v2"))
            );
            assert_eq!(lease.owner_node_id, "replacement");
            rw_assert_protected(&service, "v2").await;
        }
    })
    .await
    .expect("lease outcome replay deadline");
}

#[tokio::test]
async fn rw_contract_unlinked_open_defers_to_a_real_durable_pin() {
    tokio::time::timeout(RW_LIMIT, async {
        let mut entities = rw_versioned("v1");
        entities[0] = inode("i", 0, "v1");
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
        report_no_readers(&service).await;
        let reply = service
            .resolve_write_with_reader(
                open_read(7, "i", None),
                "unlinked",
                OperationId::new("unlinked-open"),
                30,
                &NamespaceId::new("ns"),
            )
            .await
            .unwrap();
        assert!(
            reply.is_none(),
            "an unlinked head cannot support a soft read/write grant"
        );
        assert_eq!(service.readers.len(), 0);
        assert!(!exists(&store, MetaKey::DfsWriteLease(InodeId::new("i"))).await);
        let mut reference = update("open:durable-rw");
        reference.publication = false;
        reference.version_id = Some(FileVersionId::new("v1"));
        service.update_gc_reference(reference).await.unwrap();
        service
            .collect_garbage("n".into(), "s".into(), 0, vec![])
            .await
            .unwrap();
        assert!(exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);
    })
    .await
    .expect("unlinked durable reference deadline");
}

/// R107: Create registers its handle as an in-memory reader of the new
/// inode instead of writing a durable `open:create-` reference. The entry
/// protects the inode once unlinked, until the reader is released; a replay
/// registers again; an unreported session is refused.
#[tokio::test]
async fn create_registers_its_handle_in_memory_and_writes_no_reference() {
    use crate::dfs::created_handle_reference_id;
    let (store, _) = seeded_store(vec![MetaEntity::DfsInode(root_inode(NamespaceId::new(
        "ns",
    )))])
    .await;
    let service = DfsService::new(store.clone()).with_gc_grace_ms(0);
    let request = || CreateFileRequest {
        caller_id: "n".into(),
        owner_session_id: "s".into(),
        operation_id: OperationId::new("create-r107"),
        namespace_id: NamespaceId::new("ns"),
        parent_inode_id: InodeId::new("1"),
        name: b"f".to_vec(),
        attributes: InodeAttributes {
            mode: 0o100644,
            uid: 0,
            gid: 0,
            nlink: 1,
            atime_unix_ms: 1,
            mtime_unix_ms: 1,
            ctime_unix_ms: 1,
        },
        // Short: the creator's write lease protects the inode too.
        lease_seconds: 1,
        first_generation: None,
        caller: crate::dfs::CallerContext {
            uid: 0,
            gid: 0,
            supplementary_gids: Vec::new(),
        },
    };
    let refused = service
        .create_registered(request(), Some(7))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), afs_error::META_DFS_SESSION_NOT_REPORTED);
    report_no_readers(&service).await;
    let (inode, _, term) = service.create_registered(request(), Some(7)).await.unwrap();
    assert_eq!(term, Some(store.writer_term()));
    let operation = OperationId::new("create-r107");
    assert!(
        !exists(
            &store,
            ref_key("n", "s", &created_handle_reference_id(&operation))
        )
        .await,
        "no durable handle reference"
    );
    assert_eq!(service.readers.len(), 1);
    let (_, _, replayed) = service.create_registered(request(), Some(7)).await.unwrap();
    assert_eq!(replayed, Some(store.writer_term()));
    assert_eq!(
        service.readers.len(),
        1,
        "the replay re-registers the same reader"
    );
    // Unlinked while open: the registration keeps the inode.
    let mut unlinked = inode.clone();
    unlinked.attributes.nlink = 0;
    put_entities(&store, "unlink", vec![MetaEntity::DfsInode(unlinked)]).await;
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(exists(&store, MetaKey::DfsInode(inode.inode_id.clone())).await);
    service.release_readers("n", "s", &[7]).unwrap();
    service
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(!exists(&store, MetaKey::DfsInode(inode.inode_id.clone())).await);
}

/// Cross the actual Node reporting path with a reopened Meta store. A transport
/// delay keeps one low-numbered open reply in flight while a second is delivered.
#[cfg(feature = "dfs")]
#[tokio::test]
async fn a_restart_preserves_a_live_reader_above_the_report_watermark() {
    use crate::node::gc::{GcControl, GcReferences, SoftReader};

    struct ReportToMeta {
        runtime: tokio::runtime::Handle,
        meta: std::sync::Mutex<DfsService>,
    }
    impl GcControl for ReportToMeta {
        fn retain(&self, _: &str, _: &InodeId, _: Option<&FileVersionId>) -> Result<()> {
            unreachable!("this test uses real soft opens")
        }

        fn release(&self, _: &[String]) -> Result<()> {
            Ok(())
        }

        fn collect(&self, _: u64, _: Vec<ChunkObject>) -> Result<GcState> {
            unreachable!("the test collects from Meta directly")
        }

        fn report_readers(&self, term: u64, low: u64, entries: &[SoftReader]) -> Result<u64> {
            let entries = entries
                .iter()
                .map(|entry| crate::meta::dfs::ReaderEntry {
                    reader: entry.reader,
                    inode_id: entry.inode.clone(),
                    version_id: entry.version.clone(),
                    share_read_cache: entry.shared,
                })
                .collect();
            let meta = self.meta.lock().unwrap().clone();
            self.runtime
                .block_on(meta.report_readers("n", "s", term, low, entries))
        }
    }

    let mut first = vec![inode("i", 1, "v1"), chunk("old")];
    first.extend(version("v1", "i", "old"));
    let (store, log) = seeded_store(first).await;
    let meta = DfsService::new(store.clone());
    report_no_readers(&meta).await;

    let control = Arc::new(ReportToMeta {
        runtime: tokio::runtime::Handle::current(),
        meta: std::sync::Mutex::new(meta.clone()),
    });
    let references = GcReferences::new(control.clone());
    let delayed = references.begin_reader().unwrap().unwrap();
    let _delayed_reply = meta
        .open_file_read(open_read(delayed, "i", None))
        .await
        .unwrap();
    let delivered = references.begin_reader().unwrap().unwrap();
    let reply = meta
        .open_file_read(open_read(delivered, "i", None))
        .await
        .unwrap();
    assert!(reply.registered);
    let opened = reply.inode.unwrap();
    let handle_pin = references
        .finish_reader(
            delivered,
            Some((
                reply.meta_term,
                &opened.inode_id,
                opened.head_version.as_ref(),
            )),
        )
        .unwrap()
        .expect("Node has accepted the second open");

    let mut moved = vec![inode("i", 1, "v2"), chunk("new")];
    moved.extend(version("v2", "i", "new"));
    put_entities(&store, "restart-regression-new-head", moved).await;
    let store = Arc::new(
        crate::meta::store::Store::open_log(Arc::new(log.reopen()))
            .await
            .unwrap(),
    );
    let new_meta = DfsService::new(store.clone());
    assert!(store.writer_term() > reply.meta_term);
    *control.meta.lock().unwrap() = new_meta.clone();
    drop(meta);
    let before = new_meta
        .collect_garbage("n".into(), "s".into(), 0, vec![])
        .await
        .unwrap();
    assert!(!before.chunks.contains(&ChunkId::new("old")));
    assert!(exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);

    let reporting = references.clone();
    tokio::task::spawn_blocking(move || reporting.report_readers())
        .await
        .unwrap()
        .unwrap();
    assert!(new_meta.readers.is_reported("n", "s"));
    assert_eq!(
        new_meta.readers.len(),
        1,
        "the delivered reader must be restored"
    );
    let after = new_meta
        .collect_garbage("n".into(), "s".into(), before.generation, vec![])
        .await
        .unwrap();
    assert!(!after.chunks.contains(&ChunkId::new("old")));
    assert!(exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);
    assert!(exists(&store, MetaKey::DfsChunk(ChunkId::new("old"))).await);
    drop(handle_pin);
    references.finish_reader(delayed, None).unwrap();
    let reporting = references.clone();
    tokio::task::spawn_blocking(move || reporting.report_readers())
        .await
        .unwrap()
        .unwrap();
    let closed = new_meta
        .collect_garbage("n".into(), "s".into(), after.generation, vec![])
        .await
        .unwrap();
    assert!(closed.chunks.contains(&ChunkId::new("old")));
    assert!(!exists(&store, MetaKey::DfsFileVersion(FileVersionId::new("v1"))).await);
}

#[tokio::test]
async fn rw_c1_delayed_named_open_preserves_the_successful_readers_gc_reference() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let key = crate::dfs::DentryKey {
            namespace_id: NamespaceId::new("ns"),
            parent_inode_id: InodeId::new("1"),
            name: b"f".to_vec(),
        };
        let dentry = |id: &str| {
            MetaEntity::DfsDentry(crate::dfs::Dentry {
                key: key.clone(),
                inode_id: InodeId::new(id),
            })
        };
        let mut initial = vec![inode("i", 1, "v1"), chunk("old"), dentry("i")];
        initial.extend(version("v1", "i", "old"));
        let (store, _) = seeded_store(initial).await;
        let service = DfsService::new(store.clone());
        report_no_readers(&service).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
        service.set_reader_hook(Some(Arc::new({
            let (entered, release) = (entered.clone(), release.clone());
            move || {
                let pause = first.swap(false, std::sync::atomic::Ordering::SeqCst);
                let (entered, release) = (entered.clone(), release.clone());
                Box::pin(async move {
                    if pause {
                        entered.notify_one();
                        release.notified().await;
                    }
                })
            }
        })));
        let delayed = service.open_file_read(open_read(7, "i", Some("f")));
        let success = async {
            entered.notified().await;
            let accepted = service
                .open_file_read(open_read(7, "i", Some("f")))
                .await
                .unwrap();
            assert!(accepted.registered);
            let mut moved = vec![inode("i", 1, "v2"), chunk("new"), dentry("other")];
            moved.extend(version("v2", "i", "new"));
            put_entities(&store, "moved-name", moved).await;
            release.notify_one();
        };
        let (late, ()) = tokio::join!(delayed, success);
        assert!(late.unwrap().inode.is_none());
        let refs = service
            .readers
            .snapshot(&[("n".into(), "s".into())].into(), &BTreeMap::new(), 0, 0)
            .references;
        let mut entities = vec![inode("i", 1, "v2"), chunk("old"), chunk("new")];
        entities.extend(version("v1", "i", "old"));
        entities.extend(version("v2", "i", "new"));
        let plan = plan_collection(&entities, &refs, 100, 0);
        assert!(
            !plan
                .keys
                .contains(&MetaKey::DfsFileVersion(FileVersionId::new("v1"))),
            "the winning open must keep v1 out of the GC deletion plan"
        );
    })
    .await
    .expect("reader test deadline");
}

/// Holds the next write-lease transaction inside `compare_and_commit`, after
/// the service has built it and before the store decides its conditions, until
/// the wall clock passes `until_unix_ms`. Nothing else changes meanwhile.
struct LeaseClockGate {
    inner: Arc<crate::meta::store::Store>,
    until_unix_ms: std::sync::Mutex<Option<u64>>,
    held: std::sync::atomic::AtomicUsize,
}

impl LeaseClockGate {
    fn new(inner: Arc<crate::meta::store::Store>, until_unix_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            inner,
            until_unix_ms: std::sync::Mutex::new(Some(until_unix_ms)),
            held: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl MetaStore for LeaseClockGate {
    fn health(&self) -> crate::meta::store::MetaFuture<'_, ()> {
        self.inner.health()
    }
    fn backend_readiness(
        &self,
    ) -> crate::meta::store::MetaFuture<'_, crate::meta::store::BackendReadiness> {
        self.inner.backend_readiness()
    }
    fn read_view(&self) -> crate::meta::store::MetaFuture<'_, MetaReadView> {
        self.inner.read_view()
    }
    fn read(
        &self,
        read: MetaRead,
    ) -> crate::meta::store::MetaFuture<'_, crate::meta::store::MetaSnapshot> {
        self.inner.read(read)
    }
    fn compare_and_commit(&self, txn: MetaTxn) -> crate::meta::store::MetaFuture<'_, TxnOutcome> {
        let lease_txn = matches!(
            txn.operation,
            StoreOperation::DfsAcquireWriteLease | StoreOperation::DfsRenewWriteLease
        );
        let until = lease_txn
            .then(|| self.until_unix_ms.lock().unwrap().take())
            .flatten();
        Box::pin(async move {
            if let Some(until) = until {
                self.held.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Bounded by the caller's test deadline.
                while now_unix_ms() <= until {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            }
            self.inner.compare_and_commit(txn).await
        })
    }
    fn watch(
        &self,
        after_revision: crate::meta::store::StoreRevision,
        limit: usize,
    ) -> crate::meta::store::MetaFuture<'_, crate::meta::store::WatchBatch> {
        self.inner.watch(after_revision, limit)
    }
    fn register_node_session(
        &self,
        request: RequestKey,
        lease: crate::meta::store::NodeSessionLease,
    ) -> crate::meta::store::MetaFuture<'_, TxnOutcome> {
        self.inner.register_node_session(request, lease)
    }
    fn scan_roots_for_recovery<'a>(
        &'a self,
        home_node_id: &'a str,
    ) -> crate::meta::store::MetaFuture<'a, crate::meta::store::RecoveryScan> {
        self.inner.scan_roots_for_recovery(home_node_id)
    }
    fn scan_owner_roots_for_recovery<'a>(
        &'a self,
        home_node_id: &'a str,
    ) -> crate::meta::store::MetaFuture<'a, crate::meta::store::OwnerRootScan> {
        self.inner.scan_owner_roots_for_recovery(home_node_id)
    }
}

/// The local lease is inside the 5 s renewal window and expires 300 ms from
/// now; the gate holds the renewal past that point. Inode, head, dentry,
/// Node session and lease record all stay unchanged.
/// The raw store, the gate in front of it, a service over the gate and the
/// expiring lease.
type ExpiringLease = (
    Arc<crate::meta::store::Store>,
    Arc<LeaseClockGate>,
    DfsService,
    WriteLease,
);

async fn expiring_local_lease() -> ExpiringLease {
    let previous = rw_local_lease("n", "s", now_unix_ms() + 300);
    let mut entities = rw_versioned("v1");
    entities.extend([rw_name("i"), MetaEntity::DfsWriteLease(previous.clone())]);
    let (store, _) = seeded_store(entities).await;
    let gate = LeaseClockGate::new(store.clone(), previous.expires_at_unix_ms + 20);
    let service = DfsService::new(gate.clone());
    report_no_readers(&service).await;
    (store, gate, service, previous)
}

async fn assert_old_epoch_is_dead(
    store: &crate::meta::store::Store,
    service: &DfsService,
    previous: &WriteLease,
    granted: &WriteLease,
) {
    assert!(
        granted.lease_epoch > previous.lease_epoch,
        "an expired epoch {} was extended to {}",
        previous.lease_epoch,
        granted.expires_at_unix_ms
    );
    assert_eq!(
        (
            granted.owner_node_id.as_str(),
            granted.owner_session_id.as_str()
        ),
        ("n", "s")
    );
    let stored = store
        .read(MetaRead::DfsWriteLease(InodeId::new("i")))
        .await
        .unwrap()
        .entity;
    assert_eq!(stored, Some(MetaEntity::DfsWriteLease(granted.clone())));
    // A write still carrying the old epoch is refused.
    assert!(
        service
            .validate_write_lease("n", &InodeId::new("i"), previous)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn p1_combined_open_renewal_crossing_expiry_takes_a_new_epoch() {
    tokio::time::timeout(RW_LIMIT, async {
        let (store, gate, service, previous) = expiring_local_lease().await;
        let (opened, lease) = rw_named_open(&service, "cross-expiry")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(gate.held.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(opened.registered);
        assert_old_epoch_is_dead(&store, &service, &previous, &lease).await;
        rw_assert_protected(&service, "v1").await;
        let (_, replay) = rw_named_open(&service, "cross-expiry")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replay, lease, "a replay must not extend again");
    })
    .await
    .expect("renewal crossing expiry deadline");
}

#[tokio::test]
async fn p1_legacy_open_write_crossing_expiry_takes_a_new_epoch() {
    tokio::time::timeout(RW_LIMIT, async {
        let (store, gate, service, previous) = expiring_local_lease().await;
        let (_, lease) = service
            .open_write(
                "n".into(),
                "s".into(),
                OperationId::new("legacy-cross-expiry"),
                InodeId::new("i"),
                30,
            )
            .await
            .unwrap();
        assert_eq!(gate.held.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_old_epoch_is_dead(&store, &service, &previous, &lease).await;
    })
    .await
    .expect("legacy acquire crossing expiry deadline");
}

#[tokio::test]
async fn p1_renew_write_lease_crossing_expiry_is_refused() {
    tokio::time::timeout(RW_LIMIT, async {
        let (store, gate, service, previous) = expiring_local_lease().await;
        let renewed = service
            .renew_write_lease(
                "n".into(),
                "s".into(),
                OperationId::new("renew-cross-expiry"),
                previous.clone(),
                30,
            )
            .await;
        assert_eq!(gate.held.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(
            renewed.is_err(),
            "an expired epoch was renewed: {renewed:?}"
        );
        let stored = store
            .read(MetaRead::DfsWriteLease(InodeId::new("i")))
            .await
            .unwrap()
            .entity;
        assert_eq!(stored, Some(MetaEntity::DfsWriteLease(previous)));
    })
    .await
    .expect("renewal crossing expiry deadline");
}

/// Owner changes, head does not: the lease condition alone stops the renewal.
#[tokio::test]
async fn p1_renewal_losing_only_the_owner_returns_the_new_owner() {
    tokio::time::timeout(RW_LIMIT, async {
        let previous = rw_local_lease("n", "s", now_unix_ms() + 4_500);
        let mut entities = rw_versioned("v1");
        entities.extend([rw_name("i"), MetaEntity::DfsWriteLease(previous)]);
        let (store, _) = seeded_store(entities).await;
        let service = DfsService::new(store.clone());
        report_no_readers(&service).await;
        let replacement = rw_local_lease("peer", "peer-session", now_unix_ms() + 60_000);
        service.set_rw_acquire_hook(Some(Arc::new({
            let replacement = replacement.clone();
            let store = store.clone();
            move || {
                let store = store.clone();
                let lease = replacement.clone();
                Box::pin(async move {
                    put_entities(
                        &store,
                        "replace-owner-only",
                        vec![MetaEntity::DfsWriteLease(lease)],
                    )
                    .await;
                })
            }
        })));
        let (opened, lease) = rw_named_open(&service, "owner-race")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            lease, replacement,
            "losing renewal must return the new owner"
        );
        assert!(opened.writer_elsewhere);
        assert_eq!(
            opened.inode.unwrap().head_version,
            Some(FileVersionId::new("v1"))
        );
        rw_assert_protected(&service, "v1").await;
    })
    .await
    .expect("owner-only replacement deadline");
}
