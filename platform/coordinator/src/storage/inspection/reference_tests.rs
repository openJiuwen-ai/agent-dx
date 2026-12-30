use super::references::*;
use adx_core::CheckpointArtifact;

fn artifact(id: usize) -> CheckpointArtifact {
    CheckpointArtifact {
        storage: "shared".into(),
        scope: String::new(),
        location: format!("point-{id}"),
        size_bytes: 1,
    }
}

#[test]
fn hundred_thousand_references_reuse_versions_and_apply_bounded_changes() {
    let mut index = References::default();
    index.replace([], (0..100_000).map(artifact));
    let first = index.view();
    assert_eq!(first.artifacts.len(), 100_000);
    assert!(std::sync::Arc::ptr_eq(&first, &index.view()));
    index.replace([artifact(0)], [artifact(100_000)]);
    let delta = index.changes_since(first.version).unwrap();
    assert_eq!(delta.len(), 2);
    assert_eq!(
        first.artifacts.len(),
        100_000,
        "fixed view changed during sync"
    );
    assert!(first.artifacts.contains_key(&identity(&artifact(0))));
}

#[test]
fn cross_node_and_hold_references_never_produce_a_false_zero() {
    let mut index = References::default();
    let a = artifact(1);
    index.replace([], [a.clone()]); // environment on node A
    let version = index.view().version;
    index.replace([], [a.clone()]); // environment on node B or execution hold
    assert_eq!(
        index.view().version,
        version,
        "reference multiplicity does not change the wire view"
    );
    index.replace([a.clone()], []);
    assert!(index.referenced(&a));
    index.replace([a.clone()], []);
    assert!(!index.referenced(&a));
}

#[test]
fn reference_metadata_follows_the_remaining_live_owners() {
    let mut index = References::default();
    let mut small = artifact(1);
    small.size_bytes = 10;
    small.scope = "remaining".into();
    let mut large = small.clone();
    large.size_bytes = 20;
    large.scope = "departing".into();
    index.replace([], [small.clone(), large.clone(), large.clone()]);
    let initial = index.view();
    index.replace([large.clone()], []);
    assert!(std::sync::Arc::ptr_eq(&initial, &index.view()));
    index.replace([large], []);
    let current = index.view();
    assert_eq!(current.artifacts[&identity(&small)].as_ref(), &small);
    assert_eq!(index.count(&small), 1);
    assert_eq!(
        index.changes_since(initial.version).unwrap(),
        vec![identity(&small)]
    );
    assert_eq!(
        initial.artifacts[&identity(&small)].size_bytes,
        20,
        "captured view changed"
    );
}

#[test]
fn reference_metadata_does_not_keep_a_retired_scope_at_the_same_size() {
    let mut index = References::default();
    let mut a = artifact(1);
    a.scope = "a".into();
    let mut b = a.clone();
    b.scope = "b".into();
    index.replace([], [a.clone(), b.clone()]);
    let chosen = index.view().artifacts[&identity(&a)].as_ref().clone();
    let remaining = if chosen.scope == "a" { b } else { a };
    index.replace([chosen], []);
    assert_eq!(
        index.view().artifacts[&identity(&remaining)].as_ref(),
        &remaining
    );
}

#[test]
fn ownerfs_references_keep_real_aliases_and_distinguish_store_incarnations() {
    let mut index = References::default();
    let mut first = artifact(1);
    first.storage = "checkpoints".into();
    first.scope =
        "afs-ownerfs:v1:aaaaaaaa-2222-4222-8222-aaaaaaaaaaaa:aaaaaaaa-3333-4333-8333-aaaaaaaaaaaa"
            .into();
    let mut renamed = first.clone();
    renamed.storage = "renamed-checkpoints".into();
    let mut other_store = first.clone();
    other_store.scope =
        "afs-ownerfs:v1:aaaaaaaa-2222-4222-8222-aaaaaaaaaaaa:aaaaaaaa-4444-4444-8444-aaaaaaaaaaaa"
            .into();

    index.replace([], [first.clone(), other_store.clone()]);
    let initial = index.view();
    assert_eq!(initial.artifacts[&identity(&first)].as_ref(), &first);
    assert_eq!(
        initial.artifacts[&identity(&other_store)].as_ref(),
        &other_store
    );
    index.replace([], [renamed.clone()]);
    assert_eq!(index.count(&first), 2);
    assert_eq!(index.count(&other_store), 1);
    assert!(std::sync::Arc::ptr_eq(&initial, &index.view()));
    index.replace([first], []);
    assert_eq!(
        index.view().artifacts[&identity(&renamed)].as_ref(),
        &renamed
    );
    assert_eq!(
        index.changes_since(initial.version).unwrap(),
        vec![identity(&renamed)]
    );
}

#[test]
fn local_references_protect_deletion_without_entering_the_global_wire_view() {
    let mut index = References::default();
    let mut local = artifact(1);
    local.storage = "local".into();
    let before = index.view();
    index.replace([], [local.clone()]);
    assert_eq!(index.count(&local), 1);
    assert!(std::sync::Arc::ptr_eq(&before, &index.view()));
    assert!(!index.view().artifacts.contains_key(&identity(&local)));
    index.replace([local.clone()], []);
    assert_eq!(index.count(&local), 0);
}

fn snapshot_and_hold() -> (super::Snapshot, super::artifacts::ExecutionHold) {
    use super::*;
    let spec = serde_json::from_value(serde_json::json!({
        "id":"source", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
        "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap();
    let snapshot = Snapshot::new(
        "snapshot".into(),
        vec![],
        spec,
        "node".into(),
        "source-1".into(),
        artifact(1),
    )
    .unwrap();
    let hold = artifacts::ExecutionHold {
        assignment: Assignment {
            node_id: "node".into(),
            environment_id: "source".into(),
            generation: 1,
            shard_id: 0,
            devices: vec![],
        },
        artifacts: vec![artifact(1), artifact(1)],
    };
    (snapshot, hold)
}

#[test]
fn duplicate_committed_snapshot_and_hold_events_keep_counts_balanced() {
    let (mut snapshot, hold) = snapshot_and_hold();
    let mut inventory = super::InspectionInventory::default();
    drop(inventory.put_snapshot(snapshot.clone()));
    drop(inventory.put_snapshot(snapshot.clone()));
    assert_eq!(inventory.references.count(&artifact(1)), 1);
    snapshot.state = adx_core::snapshots::SnapshotState::Deleted;
    snapshot.revision += 1;
    drop(inventory.put_snapshot(snapshot.clone()));
    drop(inventory.put_snapshot(snapshot));
    assert!(inventory.snapshots.is_empty());
    assert!(inventory.snapshot_owners.is_empty());
    assert!(inventory.by_source.is_empty());
    assert_eq!(inventory.references.count(&artifact(1)), 0);
    drop(inventory.put_hold("hold".into(), hold.clone()));
    drop(inventory.put_hold("hold".into(), hold));
    assert_eq!(inventory.references.count(&artifact(1)), 2);
    drop(inventory.release_holds("node"));
    drop(inventory.release_holds("node"));
    assert_eq!(inventory.references.count(&artifact(1)), 0);
}

#[test]
fn history_gap_requires_full_sync_and_aliases_keep_existing_identity() {
    let mut index = References::default();
    let a = artifact(1);
    let mut alias = a.clone();
    alias.scope = "configured-scope".into();
    index.replace([], [a.clone(), alias.clone()]);
    assert_eq!(index.view().artifacts.len(), 1);
    index.replace([a], []);
    assert!(index.referenced(&alias));
    let before = index.view().version;
    for id in 0..5000 {
        index.replace([], [artifact(id + 10)]);
    }
    assert!(index.changes_since(before).is_none());
}

#[test]
fn hundred_thousand_snapshots_and_holds_read_only_the_source_node() {
    use super::*;
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"source", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
        "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap();
    let mut inventory = InspectionInventory::default();
    for id in 0..100_000 {
        let snapshot = Snapshot::new(
            format!("snapshot-{id}"),
            vec![],
            spec.clone(),
            format!("node-{}", id % 1000),
            "source-1".into(),
            artifact(id),
        )
        .unwrap();
        drop(inventory.put_snapshot(snapshot));
        drop(inventory.put_hold(
            format!("hold-{id}"),
            artifacts::ExecutionHold {
                assignment: Assignment {
                    node_id: format!("node-{}", id % 1000),
                    environment_id: format!("source-{id}"),
                    generation: 1,
                    shard_id: 0,
                    devices: vec![],
                },
                artifacts: vec![artifact(id)],
            },
        ));
    }
    let before = inventory.references.view();
    let baseline_start = std::time::Instant::now();
    let baseline_snapshots: Vec<_> = inventory
        .snapshots
        .values()
        .filter(|s| s.source_node_id == "node-0")
        .map(|s| s.as_ref().clone())
        .collect();
    let baseline_holds: Vec<_> = inventory
        .holds
        .values()
        .map(|h| h.as_ref().clone())
        .collect();
    let baseline_us = baseline_start.elapsed().as_micros();
    let baseline_hold_bytes: usize = baseline_holds
        .iter()
        .map(|h| {
            std::mem::size_of_val(h)
                + h.assignment.node_id.capacity()
                + h.assignment.environment_id.capacity()
                + h.artifacts
                    .iter()
                    .map(|a| {
                        std::mem::size_of_val(a)
                            + a.storage.capacity()
                            + a.scope.capacity()
                            + a.location.capacity()
                    })
                    .sum::<usize>()
        })
        .sum();
    assert_eq!(baseline_snapshots.len(), 100);
    assert_eq!(baseline_holds.len(), 100_000);
    let index_payload_bytes: usize = before
        .artifacts
        .iter()
        .map(|(key, a)| {
            let (namespace, location) = key.text();
            std::mem::size_of_val(a.as_ref())
                + std::mem::size_of::<Identity>()
                + namespace.capacity()
                + location.capacity()
                + a.storage.capacity()
                + a.scope.capacity()
                + a.location.capacity()
        })
        .sum();
    eprintln!("same-fixture old algorithm: snapshot_visits=100000 hold_copies=100000 elapsed_us={baseline_us} hold_clone_logical_bytes={baseline_hold_bytes}; reference_wire_index_logical_bytes={index_payload_bytes} (excludes tree/allocator overhead and count/source indexes)");
    drop((baseline_snapshots, baseline_holds));
    let start = std::time::Instant::now();
    let snapshots = inventory.node_snapshots("node-0");
    let elapsed = start.elapsed();
    assert_eq!(snapshots.len(), 100);
    assert!(snapshots
        .iter()
        .all(|s| std::sync::Arc::ptr_eq(s, &inventory.snapshots[&s.id])));
    assert!(std::sync::Arc::ptr_eq(
        &before,
        &inventory.references.view()
    ));
    assert_eq!(before.artifacts.len(), 100_000);
    let own_version = inventory.source_versions["node-0"];
    let mut unrelated = inventory.snapshots["snapshot-1"].as_ref().clone();
    unrelated.revision += 1;
    drop(inventory.put_snapshot(unrelated));
    assert_eq!(inventory.source_versions["node-0"], own_version);
    assert!(
        std::sync::Arc::ptr_eq(&before, &inventory.references.view()),
        "Snapshot metadata does not change shared artifact identity"
    );
    eprintln!("snapshot/hold scale: snapshots=100000 holds=100000 nodes=1000 returned=100 snapshot_payload_copies=0 hold_copies=0 query_us={} references={}", elapsed.as_micros(), before.artifacts.len());
    let retired = inventory.release_holds("node-0");
    assert_eq!(retired.len(), 100);
    assert_eq!(inventory.holds.len(), 99_900);
    assert_eq!(
        inventory.references.view().version,
        before.version,
        "snapshots still retain every held artifact"
    );
    for snapshot in snapshots {
        let mut deleted = snapshot.as_ref().clone();
        deleted.state = adx_core::snapshots::SnapshotState::Deleted;
        deleted.revision += 1;
        drop(inventory.put_snapshot(deleted));
    }
    assert_eq!(inventory.references.view().artifacts.len(), 99_900);
}

#[tokio::test]
async fn independent_writes_and_reads_do_not_wait_for_a_slow_snapshot_transaction() {
    use super::*;
    let cache = InspectionCache::default();
    cache
        .publish(InspectionInventory::default(), 0, cache.invalidate())
        .await
        .unwrap();
    let mut slow = cache.begin("snapshot:slow".into()).await;
    slow.begin_write();
    let other = cache.begin("snapshot:other".into()).await;
    other.finish(true, |_| {}).await;
    assert!(cache.read(|_| Ok(())).await.is_ok());
    assert!(cache.is_ready());
    drop(slow); // cancelled after an ambiguous durable write
    assert!(!cache.is_ready());
    assert!(
        cache.read(|_| Ok(())).await.is_err(),
        "unknown is never zero references"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; author maintenance acceptance"]
async fn maintenance_reference_checks_do_not_rebuild_100k_snapshots_and_holds() {
    use super::*;
    let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"source","tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap();
    let mut inventory = InspectionInventory::default();
    for id in 0..100_000 {
        let mut snapshot = Snapshot::new(
            format!("snapshot-{id:06}"),
            vec![],
            spec.clone(),
            format!("node-{}", id % 1000),
            "source-1".into(),
            artifact(id),
        )
        .unwrap();
        if id < 32 {
            snapshot.state = adx_core::snapshots::SnapshotState::Deleting;
        }
        drop(inventory.put_snapshot(snapshot));
        drop(inventory.put_hold(
            format!("hold-{id:06}"),
            artifacts::ExecutionHold {
                assignment: Assignment {
                    environment_id: format!("env-{id}"),
                    node_id: format!("node-{}", id % 1000),
                    generation: 1,
                    shard_id: 0,
                    devices: vec![],
                },
                artifacts: vec![artifact(id)],
            },
        ));
    }
    session
        .inspection
        .publish(
            inventory,
            session.transport_generation(),
            session.inspection.invalidate(),
        )
        .await
        .unwrap();
    let before = session
        .inspection
        .read(|v| Ok(v.references.view()))
        .await
        .unwrap();
    let start = std::time::Instant::now();
    for id in 0..16 {
        let cleanup = adx_core::CheckpointCleanup {
            batch: 0,
            assignment: Assignment {
                environment_id: format!("retired-{id}"),
                node_id: "node".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
            revision: 2,
            artifacts: vec![artifact(id)],
        };
        assert!(!session
            .checkpoint_cleanup_indexed_unreferenced(&cleanup, None)
            .await
            .unwrap());
        assert!(
            session
                .artifact_reference_status(&artifact(id), Some(&format!("snapshot-{id:06}")))
                .await
                .unwrap()
                .referenced
        );
    }
    let after = session
        .inspection
        .read(|v| Ok(v.references.view()))
        .await
        .unwrap();
    assert!(
        Arc::ptr_eq(&before, &after),
        "candidate checks rebuilt the reference view"
    );
    let page = session.snapshot_gc_page().await.unwrap();
    assert_eq!(page.len(), 16);
    let next = session.snapshot_gc_page().await.unwrap();
    assert_eq!(next.len(), 16);
    assert!(page.last().unwrap().id < next[0].id);
    println!("maintenance_reference_scale snapshots=100000 holds=100000 candidates=16 indexed_checks=32 global_rebuilds=0 redis_inventory_reads=0 elapsed_us={}",start.elapsed().as_micros());
    session.inspection.invalidate();
    assert!(matches!(
        session.snapshot_gc_page().await,
        Err(Error::Unavailable(_))
    ));
    assert!(matches!(
        session
            .claim_maintenance_artifact_deletion(&artifact(100_001), None)
            .await,
        Err(Error::Unavailable(_))
    ));
}

#[test]
fn snapshot_retirement_scan_deduplicates_owners_and_rejects_corruption() {
    use super::*;
    let (mut snapshot, hold) = snapshot_and_hold();
    let mut view = InspectionInventory::default();
    let row = |s: &Snapshot| (s.id.clone(), encode(s).unwrap());
    view.merge_page(true, vec![row(&snapshot)]).unwrap();
    view.merge_page(true, vec![]).unwrap();
    view.merge_page(true, vec![row(&snapshot)]).unwrap();
    let held = (
        artifacts::hold_key(&hold.assignment),
        encode(&hold).unwrap(),
    );
    view.merge_page(false, vec![held.clone(), held]).unwrap();
    assert_eq!(
        view.references.count(&artifact(1)),
        1 + hold.artifacts.len()
    );
    let wrong = ("wrong".into(), encode(&hold).unwrap());
    assert!(view.merge_page(false, vec![wrong]).is_err());

    snapshot.delete("tenant").unwrap();
    assert!(view.merge_page(true, vec![row(&snapshot)]).is_err());
    snapshot.deleted(snapshot.revision).unwrap();
    snapshot.id = "old".into();
    view.merge_page(true, vec![row(&snapshot)]).unwrap();
    assert_eq!(view.snapshots.len(), 1);
    assert!(view.historical.is_some());
    let wrong = ("other".into(), encode(&snapshot).unwrap());
    assert!(view.merge_page(true, vec![wrong]).is_err());
}
