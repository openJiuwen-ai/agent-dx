//! Real-Redis regressions for independent checkpoint metadata transactions.
use super::*;
use adx_core::{snapshots::Snapshot, CheckpointArtifact};

fn spec(id: &str) -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id": id, "tenant_id": "tenant", "image": "image",
        "runtime_class": "runsc", "priority": 0,
        "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
    }))
    .unwrap()
}

fn artifact(id: &str) -> CheckpointArtifact {
    CheckpointArtifact {
        storage: "shared".into(),
        scope: String::new(),
        location: id.into(),
        size_bytes: 1,
    }
}

async fn running(session: &Session, id: &str) -> EnvironmentRecord {
    let spec = spec(id);
    let assignment = Assignment {
        environment_id: id.into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec.clone(), assignment.clone())
        .await
        .unwrap();
    let record = EnvironmentRecord {
        spec,
        assignment,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: format!("{id}-1"),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        state: EnvironmentState::Running,
        revision: 2,
        resources_held: true,
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        checkpoint: None,
        last_operation: None,
    };
    session.commit(record.clone()).await.unwrap();
    record
}

async fn register(session: &Session) {
    session
        .register(
            Node {
                id: "node".into(),
                runtime_classes: vec!["runsc".into()],
                capacity: spec("x").resources,
                available: true,
                labels: Default::default(),
                devices: vec![],
            },
            "127.0.0.1:9000".into(),
            "127.0.0.1:9001".into(),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real Redis"]
async fn independent_artifact_attachments_accept_the_same_header() {
    const COUNT: usize = 128;
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    register(&session).await;
    for index in 0..COUNT {
        running(&session, &format!("source-{index}")).await;
    }
    // Freeze the read point, not the scheduling: unrelated commits must succeed
    // even when all callers read the header before any of them writes.
    let [raw_header] = store.fields([HEADER.into()]).await.unwrap();
    let header = session.header(&raw_header).unwrap();
    let mut pending = Vec::new();
    for index in 0..COUNT {
        let field = format!("environment:source-{index}");
        let [old] = store.fields([field.clone()]).await.unwrap();
        let mut next: StoredEnvironment = decode(old.as_deref().unwrap()).unwrap();
        let result = next.result.as_mut().unwrap();
        result
            .execution_artifacts
            .push(artifact(&format!("capture-{index}")));
        result.revision += 1;
        next.validate().unwrap();
        let counters = CounterUpdate::load(&store, field.clone()).await.unwrap();
        pending.push((field, old, encode(&next).unwrap(), counters));
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (field, old, next, counters) in pending {
        let store = store.clone();
        let header = header.clone();
        tasks.spawn(async move {
            store
                .object_cas_with_counters(
                    &header,
                    Some((&field, old.as_deref(), next)),
                    Some(&counters),
                )
                .await
                .unwrap()
        });
    }
    let mut applied = 0;
    while let Some(result) = tasks.join_next().await {
        applied += usize::from(result.unwrap());
    }
    assert_eq!(
        applied, COUNT,
        "unrelated artifact attachments invalidated each other's header"
    );
    assert_eq!(store.fields([HEADER.into()]).await.unwrap(), [raw_header]);
    assert_eq!(session.shared_artifacts().await.unwrap().len(), COUNT);
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn checked_artifact_publication_preserves_upgrade_and_header_fences() {
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    register(&session).await;
    running(&session, "source").await;
    let field = "environment:source";
    let [raw_header, old] = store.fields([HEADER.into(), field.into()]).await.unwrap();
    let header = session.header(&raw_header).unwrap();
    let mut next: StoredEnvironment = decode(old.as_deref().unwrap()).unwrap();
    next.result
        .as_mut()
        .unwrap()
        .execution_artifacts
        .push(artifact("capture"));
    next.result.as_mut().unwrap().revision += 1;
    let bytes = encode(&next).unwrap();
    assert!(store
        .object_cas_checked(
            &header,
            Some((field, old.as_deref(), bytes.clone())),
            None,
            &[(UPGRADE.into(), None)],
        )
        .await
        .unwrap());
    assert_eq!(store.fields([HEADER.into()]).await.unwrap()[0], raw_header);

    // Task-owned control explicitly advances the header even though ordinary
    // checkpoint publication above does not participate in that contention.
    let task = UpgradeTask {
        protocol_version: 3,
        task_id: "upgrade".into(),
        epoch: 1,
        namespace: "test".into(),
        daemonset_uid: "daemonset".into(),
        target_image: format!("node@sha256:{}", "a".repeat(64)),
        phase: "Active".into(),
        nodes: [(
            "node".into(),
            UpgradeNode {
                node_id: "node".into(),
                pod_uid: "pod".into(),
                node_session_id: "session".into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    session.save_upgrade(task, None).await.unwrap();
    let [current_header, upgrade] = store.fields([HEADER.into(), UPGRADE.into()]).await.unwrap();
    assert_ne!(current_header, raw_header);
    next.result
        .as_mut()
        .unwrap()
        .execution_artifacts
        .push(artifact("later"));
    next.result.as_mut().unwrap().revision += 1;
    let later = encode(&next).unwrap();
    for checks in [
        vec![(UPGRADE.into(), None)],
        vec![(HEADER.into(), raw_header)],
    ] {
        assert!(
            !store
                .object_cas_checked(
                    &header,
                    Some((field, Some(&bytes), later.clone())),
                    None,
                    &checks,
                )
                .await
                .unwrap(),
            "stale upgrade or explicit header checks must reject publication"
        );
    }
    assert!(store
        .object_cas_checked(
            &header,
            Some((field, Some(&bytes), later)),
            None,
            &[(UPGRADE.into(), upgrade)],
        )
        .await
        .unwrap());
    assert_eq!(
        store.fields([HEADER.into()]).await.unwrap(),
        [current_header]
    );
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn snapshot_publication_does_not_advance_unrelated_control_header() {
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    session.refresh_inspection_inventory().await.unwrap();
    let before = store.fields([HEADER.into()]).await.unwrap();
    let snapshot = Snapshot::new(
        "saved".into(),
        vec![],
        spec("source"),
        "node".into(),
        "source-1".into(),
        artifact("saved"),
    )
    .unwrap();
    session.publish_snapshot(snapshot.clone()).await.unwrap();
    assert_eq!(
        store.fields([HEADER.into()]).await.unwrap(),
        before,
        "a no-volume snapshot must not invalidate independent environment commits"
    );
    assert_eq!(
        session.inspection_inventory().await.unwrap().0,
        vec![snapshot.clone()]
    );
    assert!(matches!(
        session
            .claim_artifact_deletion(&snapshot.artifact, None)
            .await,
        Err(Error::Conflict)
    ));
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn local_artifact_registration_obeys_deletion_guard() {
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    register(&session).await;
    let mut record = running(&session, "source").await;
    let mut local = artifact("/checkpoint/local");
    local.storage = "local".into();
    let deletion = session.claim_artifact_deletion(&local, None).await.unwrap();
    record.execution_artifacts.push(local);
    record.revision += 1;
    assert!(
        matches!(session.commit(record.clone()).await, Err(Error::Conflict)),
        "local references must also exclude in-flight cleanup"
    );
    drop(deletion);
    session.commit(record).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn artifact_attachment_retains_object_counter_and_epoch_fences() {
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    register(&session).await;
    let mut record = running(&session, "source").await;
    let field = "environment:source";
    let [raw_header, old] = store.fields([HEADER.into(), field.into()]).await.unwrap();
    let header = session.header(&raw_header).unwrap();
    let counters = CounterUpdate::load(&store, field.into()).await.unwrap();
    let mut next: StoredEnvironment = decode(old.as_deref().unwrap()).unwrap();
    next.result
        .as_mut()
        .unwrap()
        .execution_artifacts
        .push(artifact("candidate"));
    next.result.as_mut().unwrap().revision += 1;
    let bytes = encode(&next).unwrap();
    // A changed fact rejects the write even when the environment itself is unchanged.
    let mut command = redis::cmd("HSET");
    command
        .arg(format!("{}:business", store.key))
        .arg(field)
        .arg("changed");
    store.query::<u64>(command).await.unwrap();
    assert!(!store
        .object_cas_with_counters(
            &header,
            Some((field, old.as_deref(), bytes.clone())),
            Some(&counters)
        )
        .await
        .unwrap());
    let mut command = redis::cmd("HSET");
    command
        .arg(format!("{}:business", store.key))
        .arg(field)
        .arg(encode(&counters.value).unwrap());
    store.query::<u64>(command).await.unwrap();
    // A new environment revision must not be overwritten by a stale caller.
    record.revision += 1;
    record.execution_artifacts.push(artifact("winner"));
    session.commit(record).await.unwrap();
    assert!(!store
        .object_cas_with_counters(&header, Some((field, old.as_deref(), bytes.clone())), None)
        .await
        .unwrap());
    let _new_coordinator = store.begin(1).await.unwrap();
    let [current] = store.fields([field.into()]).await.unwrap();
    assert!(!store
        .object_cas_with_counters(&header, Some((field, current.as_deref(), bytes)), None)
        .await
        .unwrap());
    assert!(
        session.shared_artifacts().await.is_err(),
        "old epoch remains fenced"
    );
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn pending_cleanup_excludes_aliases_until_retirement_or_cancellation() {
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    register(&session).await;
    let source = running(&session, "source").await;
    let mut other = running(&session, "other").await;
    let old = session.get("source").await.unwrap();
    let mut deleted = source.clone();
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    deleted.revision += 1;
    for storage in ["local", "shared"] {
        let mut candidate = artifact(&format!("unregistered-{storage}"));
        candidate.storage = storage.into();
        let prepared = session
            .prepare_checkpoint_cleanup(&old, &deleted, std::slice::from_ref(&candidate))
            .await
            .unwrap();
        assert_eq!(prepared.0.len(), 1);
        assert_eq!(prepared.0[0].artifacts, std::slice::from_ref(&candidate));
        other.execution_artifacts = vec![candidate.clone()];
        other.revision += 1;
        assert!(matches!(
            session.commit(other.clone()).await,
            Err(Error::Conflict)
        ));
        let snapshot = Snapshot::new(
            format!("saved-{storage}"),
            vec![],
            source.spec.clone(),
            "node".into(),
            source.runtime.id.clone(),
            candidate.clone(),
        )
        .unwrap();
        assert!(matches!(
            session.publish_snapshot(snapshot).await,
            Err(Error::Conflict)
        ));
        let mut unrelated = other.clone();
        unrelated.execution_artifacts = vec![artifact(&format!("unrelated-{storage}"))];
        session.commit(unrelated).await.unwrap();
        // Dropping an aborted preparation releases only its scoped exclusion.
        drop(prepared);
        other.revision += 1;
        session.commit(other.clone()).await.unwrap();
        match session
            .prepare_checkpoint_cleanup(&old, &deleted, std::slice::from_ref(&candidate))
            .await
        {
            Err(Error::Conflict) => {}
            Ok((tasks, guards)) => assert!(tasks.is_empty() && guards.is_empty()),
            Err(error) => panic!("unexpected cleanup error: {error}"),
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn committed_reference_index_preserves_cross_node_snapshots_and_excludes_new_references() {
    let rig = transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    register(&session).await;
    session.refresh_inspection_inventory().await.unwrap();
    let mut consumer = running(&session, "indexed-consumer").await;
    let point = artifact("cross-node-reference");
    let guard = session.claim_artifact_deletion(&point, None).await.unwrap();
    consumer.execution_artifacts.push(point.clone());
    consumer.revision += 1;
    assert!(matches!(
        session.commit(consumer.clone()).await,
        Err(Error::Conflict)
    ));
    // A held deletion guard must not serialize an unrelated object's metadata.
    let independent = running(&session, "independent-consumer").await;
    assert!(independent.execution_artifacts.is_empty());
    drop(guard);
    session.commit(consumer.clone()).await.unwrap();
    assert!(
        session
            .artifact_reference_status(&point, None)
            .await
            .unwrap()
            .referenced
    );
    let saved = Snapshot::new(
        "foreign-source-snapshot".into(),
        vec![],
        spec("foreign-source"),
        "other-node".into(),
        "foreign-source-1".into(),
        point.clone(),
    )
    .unwrap();
    session.publish_snapshot(saved).await.unwrap();
    consumer.execution_artifacts.clear();
    consumer.revision += 1;
    session.commit(consumer).await.unwrap();
    assert!(session
        .node_snapshot_view("node")
        .await
        .unwrap()
        .0
        .is_empty());
    assert_eq!(
        session
            .node_snapshot_view("other-node")
            .await
            .unwrap()
            .0
            .len(),
        1
    );
    let status = session
        .artifact_reference_status(&point, None)
        .await
        .unwrap();
    assert!(
        status.referenced,
        "source_node_id is not the set of consumers"
    );
    assert!(matches!(
        session.claim_artifact_deletion(&point, None).await,
        Err(Error::Conflict)
    ));
    let deleting = session
        .delete_snapshot("foreign-source-snapshot", "tenant")
        .await
        .unwrap();
    assert!(
        session
            .artifact_reference_status(&point, None)
            .await
            .unwrap()
            .referenced
    );
    assert!(
        !session
            .artifact_reference_status(&point, Some(&deleting.id))
            .await
            .unwrap()
            .referenced
    );
    session.finish_snapshot_deletion(&deleting).await.unwrap();
    assert!(
        !session
            .artifact_reference_status(&point, None)
            .await
            .unwrap()
            .referenced
    );
    session.inspection.invalidate();
    assert!(matches!(
        session.artifact_reference_status(&point, None).await,
        Err(Error::Unavailable(_))
    ));
    session.refresh_inspection_inventory().await.unwrap();
    assert!(
        !session
            .artifact_reference_status(&point, None)
            .await
            .unwrap()
            .referenced
    );
}
