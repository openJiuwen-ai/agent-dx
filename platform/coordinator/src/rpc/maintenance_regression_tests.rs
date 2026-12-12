//! Cancellation and per-object failure must preserve independent progress.
use super::*;
use adx_core::{snapshots::Reference, snapshots::Snapshot, CheckpointArtifact};

fn spec(id: &str) -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id":id,"tenant_id":"tenant","image":"image","runtime_class":"runc","priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap()
}

fn artifact(id: &str) -> CheckpointArtifact {
    CheckpointArtifact {
        storage: "shared".into(),
        scope: "scope".into(),
        location: format!("snapshot-bytes-{id}"),
        size_bytes: 1,
    }
}

async fn fixture() -> (cancellation_test_redis::Redis, Session) {
    let redis = cancellation_test_redis::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let report = super::super::node_failure_tests::report("node");
    session
        .register_session(
            Node::try_from(report.clone()).unwrap(),
            report.node_address,
            report.proxy_address,
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    (redis, session)
}

async fn reserve(session: &Session, spec: EnvironmentSpec) -> StoredEnvironment {
    let assignment = adx_core::Assignment {
        environment_id: spec.id.clone(),
        node_id: "node".into(),
        shard_id: 0,
        generation: session.next_generation().unwrap(),
        devices: vec![],
    };
    session.reserve(spec, assignment).await.unwrap()
}

async fn running(session: &Session, stored: StoredEnvironment) -> EnvironmentRecord {
    let mut record = stored.effective_record();
    record.state = EnvironmentState::Running;
    record.revision = 2;
    record.runtime.ip = Some("10.0.0.2".parse().unwrap());
    session.commit(record.clone()).await.unwrap();
    record
}

async fn pause_restored(session: &Session, stored: StoredEnvironment, suffix: &str) {
    let mut record = running(session, stored).await;
    record.state = EnvironmentState::Paused;
    record.revision += 1;
    record.resources_held = false;
    record.runtime.ip = None;
    record.checkpoint = Some(adx_core::RestorePoint {
        origin: None,
        recovery_profile: Default::default(),
        id: format!("checkpoint-{suffix}"),
        artifact: CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: format!("/checkpoints/new-{suffix}"),
            size_bytes: 1,
        },
        expires_at_unix_seconds: None,
        source_runtime_id: record.runtime.id.clone(),
    });
    session.commit(record).await.unwrap();
}

async fn publish_snapshot(session: &Session, id: &str) {
    session
        .publish_snapshot(
            Snapshot::new(
                id.into(),
                vec![],
                spec("seed"),
                "node".into(),
                "seed-1".into(),
                artifact(id),
            )
            .unwrap(),
        )
        .await
        .unwrap();
}

async fn rpc(session: &Session) -> CoordinatorRpc {
    CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
}

async fn register_live(rpc: &CoordinatorRpc) {
    rpc.0.state.lock().await.live.insert(
        "node".into(),
        LiveNode {
            expired: false,
            session: "boot".into(),
            sequence: 1,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: super::super::node_failure_tests::report("node"),
            create_channel: Default::default(),
        },
    );
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_deleted_restore_finishes_after_caller_cancellation() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "seed-snapshot").await;
    let reference = Reference::Restore {
        environment_id: "restore".into(),
    };
    session
        .acquire_snapshot("seed-snapshot", "tenant", reference.clone())
        .await
        .unwrap();
    let mut restored = spec("restore");
    restored.snapshot_id = Some("seed-snapshot".into());
    let mut deleted = running(&session, reserve(&session, restored).await).await;
    let mut other = running(&session, reserve(&session, spec("other")).await).await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    let writer = session.hold_snapshot_write_for_test("seed-snapshot").await;
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    deleted.revision += 1;
    let pending = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.commit(deleted, "boot".into()).await }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if matches!(session.get("restore").await, Err(Error::NotFound))
                && session
                    .publication_snapshot()
                    .is_ok_and(|(snapshot, _)| !snapshot.environments.contains_key("restore"))
            {
                break;
            }
            assert!(!pending.is_finished());
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!pending.is_finished());
    // Waiting for one Snapshot must neither hold State nor block another commit.
    drop(
        tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
            .await
            .expect("Snapshot reference release retained State"),
    );
    other.revision += 1;
    tokio::time::timeout(Duration::from_secs(1), rpc.commit(other, "boot".into()))
        .await
        .expect("an unrelated commit was blocked by Snapshot reference release")
        .unwrap();
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    drop(writer);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let state = rpc.0.state.lock().await;
            let removed = !state.lifecycle.environments.contains_key("restore")
                && !state
                    .scheduler
                    .snapshot()
                    .environments()
                    .contains_key("restore");
            drop(state);
            let released = !session
                .get_snapshot("seed-snapshot")
                .await
                .unwrap()
                .references
                .contains(&reference);
            if removed && released {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cancelled deletion left its ledger or Snapshot reference behind");
    assert!(session.inspection_ready().await);
    assert!(session
        .node_member_page("node", None, 256)
        .await
        .unwrap()
        .iter()
        .all(|id| id != "restore"));
    println!("maintenance_cancelled_deletion caller_cancelled=true durable_present=false local_present=false ledger_present=false restore_reference=false other_commit_completed=true");
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_saturated_restore_deletions_leave_other_commits_capacity() {
    // Fill the former shared queue completely. Distinct Snapshot writers let
    // cleanup finish deterministically without unrelated Snapshot CAS contention.
    const BLOCKED: usize = 512;
    let (_redis, session) = fixture().await;
    let mut deletions = Vec::new();
    for index in 0..=BLOCKED {
        let id = format!("blocked-{index:04}");
        publish_snapshot(&session, &id).await;
        session
            .acquire_snapshot(
                &id,
                "tenant",
                Reference::Restore {
                    environment_id: id.clone(),
                },
            )
            .await
            .unwrap();
        let mut restored = spec(&id);
        restored.snapshot_id = Some(id.clone());
        let mut deleted = running(&session, reserve(&session, restored).await).await;
        deleted.state = EnvironmentState::Deleted;
        deleted.resources_held = false;
        deleted.runtime.ip = None;
        deleted.revision += 1;
        deletions.push((id, deleted));
    }
    let mut other = running(&session, reserve(&session, spec("other-failed")).await).await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    let mut blocked = Vec::new();
    let (extra_id, extra_record) = deletions.pop().unwrap();
    for (id, record) in deletions {
        let writer = session.hold_snapshot_write_for_test(&id).await;
        rpc.0
            .state
            .lock()
            .await
            .live
            .get_mut("node")
            .unwrap()
            .last_seen = tokio::time::Instant::now();
        let call = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.commit(record, "boot".into()).await }
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if session
                    .publication_snapshot()
                    .is_ok_and(|(snapshot, _)| !snapshot.environments.contains_key(&id))
                {
                    break;
                }
                assert!(!call.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!call.is_finished());
        blocked.push((id, writer, call));
    }
    // Admission must wait before the destructive write when finalizers are full.
    let extra = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.commit(extra_record, "boot".into()).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!extra.is_finished());
    assert!(session.get(&extra_id).await.is_ok());
    extra.abort();
    assert!(extra.await.unwrap_err().is_cancelled());

    let free = rpc.0.commit_applies.capacity();
    let start = std::time::Instant::now();
    drop(
        tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
            .await
            .expect("blocked Snapshot writers retained State"),
    );
    let state_wait_us = start.elapsed().as_micros();
    // Failed takes the general apply queue; Running's fast path would miss this bug.
    other.state = EnvironmentState::Failed;
    other.resources_held = false;
    other.runtime.ip = None;
    other.revision += 1;
    let mut other = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.commit(other, "boot".into()).await }
    });
    let start = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(1), &mut other).await;
    let elapsed_us = start.elapsed().as_micros();
    let completed = matches!(&result, Ok(Ok(Ok(_))));
    let durable_failed = session
        .get("other-failed")
        .await
        .unwrap()
        .result
        .unwrap()
        .state
        == EnvironmentState::Failed;
    let local_failed = rpc
        .0
        .state
        .lock()
        .await
        .lifecycle
        .environments
        .get("other-failed")
        .unwrap()
        .result
        .as_ref()
        .unwrap()
        .state
        == EnvironmentState::Failed;
    println!("maintenance_saturated_deletions blocked={BLOCKED} apply_capacity_free={free} state_wait_us={state_wait_us} unrelated_elapsed_us={elapsed_us} unrelated_completed={completed} durable_failed={durable_failed} local_failed={local_failed} extra_durable_present=true");

    // Drain all owned finalizers even on the RED path, then check both catalogs.
    for (id, writer, call) in blocked {
        drop(writer);
        tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(session
            .get_snapshot(&id)
            .await
            .unwrap()
            .references
            .is_empty());
        assert!(!rpc
            .0
            .state
            .lock()
            .await
            .lifecycle
            .environments
            .contains_key(&id));
    }
    if result.is_err() {
        tokio::time::timeout(Duration::from_secs(3), other)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        session.node_member_page("node", None, 16).await.unwrap(),
        vec![extra_id, "other-failed".into()]
    );
    assert!(session.inspection_ready().await);
    assert!(
        completed && durable_failed && local_failed,
        "slow Snapshot finalizers blocked an unrelated Failed commit"
    );
}

#[derive(Default)]
struct Reclaimer(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl adx_checkpoint_storage::reclaim::ArtifactReclaimer for Reclaimer {
    fn storage_alias(&self) -> &str {
        "shared"
    }
    async fn remove(&self, _: &CheckpointArtifact) -> Result<()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_restore_failure_preserves_page_tail_and_physical_gc() {
    let (_redis, session) = fixture().await;
    for index in 0..100 {
        let id = format!("restore-snapshot-{index:03}");
        let environment = format!("restore-{index:03}");
        publish_snapshot(&session, &id).await;
        session
            .acquire_snapshot(
                &id,
                "tenant",
                Reference::Restore {
                    environment_id: environment.clone(),
                },
            )
            .await
            .unwrap();
        let mut restored = spec(&environment);
        restored.snapshot_id = Some(id);
        let stored = reserve(&session, restored).await;
        if index >= 16 {
            continue;
        }
        pause_restored(&session, stored, &index.to_string()).await;
    }
    let reclaimer = Arc::new(Reclaimer::default());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let rpc = rpc(&session).await.with_reclaimers(reclaimers);
    // All one hundred references have durable owners; startup must retain them.
    assert_eq!(session.snapshot_restore_page(None).await.unwrap().len(), 16);
    assert_eq!(
        session
            .get_snapshot("restore-snapshot-099")
            .await
            .unwrap()
            .references
            .len(),
        1
    );
    publish_snapshot(&session, "garbage").await;
    session.delete_snapshot("garbage", "tenant").await.unwrap();
    let guard = session
        .hold_artifact_deletion_for_test(&artifact("restore-snapshot-000"))
        .unwrap();
    assert!(matches!(
        rpc.collect_snapshots().await,
        Err(Error::Conflict)
    ));
    let mut retained = 0;
    for index in 1..16 {
        retained += session
            .get_snapshot(&format!("restore-snapshot-{index:03}"))
            .await
            .unwrap()
            .references
            .len();
    }
    let removed = reclaimer.0.load(Ordering::Relaxed);
    println!("maintenance_restore_page references=100 first_conflict=1 healthy_tail_retained={retained} independent_gc_completed={removed}");
    assert_eq!(
        retained, 0,
        "a release error discarded healthy page entries"
    );
    assert_eq!(
        removed, 1,
        "a release error prevented independent physical GC"
    );
    drop(guard);
    for _ in 0..8 {
        rpc.collect_snapshots().await.unwrap();
    }
    for index in 0..100 {
        let snapshot = session
            .get_snapshot(&format!("restore-snapshot-{index:03}"))
            .await
            .unwrap();
        assert_eq!(snapshot.references.len(), usize::from(index >= 16));
    }
    assert_eq!(reclaimer.0.load(Ordering::Relaxed), 1);
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_storage_pages_isolate_malformed_records() {
    use crate::storage::MaintenanceWork;
    use adx_core::snapshot_preparation::PreparationState;
    let (_redis, session) = fixture().await;
    let reclaimer = Arc::new(Reclaimer::default());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let rpc = rpc(&session).await.with_reclaimers(reclaimers);
    session
        .seed_maintenance_record_for_test(MaintenanceWork::Artifacts, "shared:aaa", "{malformed")
        .await
        .unwrap();
    for index in 0..15 {
        let artifact = artifact(&format!("valid-{index}"));
        session
            .seed_maintenance_record_for_test(
                MaintenanceWork::Artifacts,
                &format!("{}:{}", artifact.storage, artifact.location),
                &serde_json::to_string(&artifact).unwrap(),
            )
            .await
            .unwrap();
    }
    assert!(rpc.collect_shared_artifacts().await.is_err());
    let removed = reclaimer.0.load(Ordering::Relaxed);
    let artifacts_left = session
        .maintenance_page(MaintenanceWork::Artifacts, None)
        .await
        .unwrap()
        .len();
    session
        .seed_maintenance_record_for_test(
            MaintenanceWork::SnapshotPreparations,
            "00000000-0000-4000-8000-000000000000",
            "{malformed",
        )
        .await
        .unwrap();
    for index in 0..15 {
        let (template, _) = session
            .register_snapshot_preparation("tenant", &format!("valid-{index}"), spec("x").resources)
            .await
            .unwrap();
        session
            .update_snapshot_template(&template.id, |record| {
                record.deleted = true;
                record.preparation.state = PreparationState::Failed;
                record.preparation.cleanup_pending = false;
                Ok(())
            })
            .await
            .unwrap();
    }
    assert!(rpc.reconcile_snapshot_preparations().await.is_err());
    let templates_left = session
        .maintenance_page(MaintenanceWork::SnapshotPreparations, None)
        .await
        .unwrap()
        .len();
    println!("maintenance_malformed_pages artifact_completed={removed} artifact_retained={artifacts_left} templates_retained={templates_left}");
    assert_eq!(
        removed, 15,
        "malformed metadata blocked valid artifact deletions"
    );
    assert_eq!(artifacts_left, 1, "only malformed metadata should remain");
    assert_eq!(
        templates_left, 1,
        "malformed metadata blocked valid template retirement"
    );
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_orphan_restore_retries_after_retirement_error() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "error-input").await;
    let reference = Reference::Restore {
        environment_id: "retiring".into(),
    };
    session
        .acquire_snapshot("error-input", "tenant", reference.clone())
        .await
        .unwrap();
    let mut restored = spec("retiring");
    restored.snapshot_id = Some("error-input".into());
    let mut deleted = running(&session, reserve(&session, restored).await).await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    let guard = session
        .hold_artifact_deletion_for_test(&artifact("error-input"))
        .unwrap();
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    deleted.revision += 1;
    assert!(matches!(
        rpc.commit(deleted, "boot".into()).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        session.get("retiring").await,
        Err(Error::NotFound)
    ));
    {
        let state = rpc.0.recovered_state().await.unwrap();
        assert!(!state.lifecycle.environments.contains_key("retiring"));
        assert!(!state
            .scheduler
            .snapshot()
            .environments()
            .contains_key("retiring"));
    }
    assert!(session
        .node_member_page("node", None, 16)
        .await
        .unwrap()
        .is_empty());
    // The first maintenance pass also encounters the conflict. Keep the pin
    // discoverable and retry on cursor wrap without restarting or replaying Delete.
    let blocked = rpc.collect_snapshots().await;
    assert!(session
        .get_snapshot("error-input")
        .await
        .unwrap()
        .references
        .contains(&reference));
    drop(guard);
    for _ in 0..2 {
        rpc.collect_snapshots().await.unwrap();
    }
    let remaining = session
        .get_snapshot("error-input")
        .await
        .unwrap()
        .references
        .len();
    println!("maintenance_orphan_restore blocked={blocked:?} remaining={remaining} restarted=false replayed=false");
    assert_eq!(
        remaining, 0,
        "orphan Restore pin survived recovery and cursor wrap"
    );
    assert!(matches!(blocked, Err(Error::Conflict)));
    assert!(session
        .snapshot_restore_page(None)
        .await
        .unwrap()
        .is_empty());
    assert!(session.inspection_ready().await);
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_orphan_restore_protects_pending_and_recreated_owners() {
    let (_redis, session) = fixture().await;
    let rpc = rpc(&session).await;
    publish_snapshot(&session, "source").await;
    for id in ["creating", "claiming", "queued", "durable", "abandoned"] {
        session
            .acquire_snapshot(
                "source",
                "tenant",
                Reference::Restore {
                    environment_id: id.into(),
                },
            )
            .await
            .unwrap();
    }
    // A central create can drop publication before entering the scheduler.
    // A local claim uses only the publication guard. Neither has a Redis row yet.
    let creating = rpc.create_guard("environment:creating".into()).await;
    let claiming = rpc.create_guard("publication:claiming".into()).await;
    let mut queued = spec("queued");
    queued.snapshot_id = Some("source".into());
    {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.submit(queued.clone()).unwrap();
        state.specs.insert(queued.id.clone(), queued);
    }
    // Redis already has a new generation that the local catalog has not seen.
    let mut durable = spec("durable");
    durable.snapshot_id = Some("source".into());
    reserve(&session, durable).await;
    tokio::time::timeout(Duration::from_secs(2), rpc.collect_snapshots())
        .await
        .unwrap()
        .unwrap();
    let pins = session.get_snapshot("source").await.unwrap().references;
    for id in ["creating", "claiming", "queued", "durable"] {
        assert!(
            pins.contains(&Reference::Restore {
                environment_id: id.into()
            }),
            "lost {id} pin"
        );
    }
    assert_eq!(pins.len(), 4, "the abandoned pin should be released");
    drop((creating, claiming));
    for _ in 0..2 {
        rpc.collect_snapshots().await.unwrap();
    }
    let pins = session.get_snapshot("source").await.unwrap().references;
    assert_eq!(pins.len(), 2);
    for id in ["queued", "durable"] {
        assert!(pins.contains(&Reference::Restore {
            environment_id: id.into()
        }));
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_orphan_restore_rechecks_owner_at_snapshot_commit() {
    let (_redis, session) = fixture().await;
    let rpc = rpc(&session).await;
    publish_snapshot(&session, "raced").await;
    let pin = Reference::Restore {
        environment_id: "replacement".into(),
    };
    // The replacement is the second owner in the same atomic batch.
    let abandoned = Reference::Restore {
        environment_id: "abandoned".into(),
    };
    session
        .acquire_snapshot("raced", "tenant", abandoned.clone())
        .await
        .unwrap();
    let before = session
        .acquire_snapshot("raced", "tenant", pin.clone())
        .await
        .unwrap();
    let writer = session.hold_snapshot_write_for_test("raced").await;
    let gc = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.collect_snapshots().await }
    });
    // The Snapshot CAS takes artifact access after reading the owner, then
    // waits for the writer. Publish the replacement inside that interval.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            assert!(!gc.is_finished());
            if matches!(
                session.hold_artifact_deletion_for_test(&before.artifact),
                Err(Error::Conflict)
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(
        tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
            .await
            .unwrap(),
    );
    let mut replacement = spec("replacement");
    replacement.snapshot_id = Some("raced".into());
    reserve(&session, replacement).await;
    drop(writer);
    gc.await.unwrap().unwrap();
    assert_eq!(session.get_snapshot("raced").await.unwrap(), before);
    assert_eq!(session.snapshot_restore_page(None).await.unwrap().len(), 2);
    // On wrap the owner is visible and only the abandoned pin may be removed.
    for _ in 0..2 {
        rpc.collect_snapshots().await.unwrap();
    }
    let after = session.get_snapshot("raced").await.unwrap();
    assert!(after.references.contains(&pin));
    assert!(!after.references.contains(&abandoned));
    assert_eq!(session.snapshot_restore_page(None).await.unwrap().len(), 1);
}

// A reference CAS holds artifact access while queued behind the Snapshot writer.
async fn wait_for_snapshot_writer(session: &Session, id: &str) {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if matches!(
                session.hold_artifact_deletion_for_test(&artifact(id)),
                Err(Error::Conflict)
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_claim_waits_for_snapshot_outside_state() {
    let (_redis, session) = fixture().await;
    let service = rpc(&session).await;
    register_live(&service).await;
    let mut node = Node::try_from(super::super::node_failure_tests::report("node")).unwrap();
    node.available = true;
    node.labels
        .insert("ADX_CHECKPOINT_STORAGE".into(), "shared".into());
    node.labels.insert("NODE_ID".into(), "node".into());
    service
        .0
        .state
        .lock()
        .await
        .scheduler
        .register(node)
        .unwrap();
    publish_snapshot(&session, "review-hot").await;
    let mut new = spec("new-claim");
    new.snapshot_id = Some("review-hot".into());
    let new = cloning::normalize(&session, new.into()).await.unwrap();
    assert!(service
        .0
        .state
        .lock()
        .await
        .scheduler
        .local_candidate(&new, "node", &[])
        .unwrap());
    let writer = session.hold_snapshot_write_for_test("review-hot").await;
    let claim = tokio::spawn({
        let s = service.clone();
        async move {
            s.claim_local(
                "node".into(),
                pb::ClaimEnvironmentRequest {
                    create_deadline_unix_millis: 0,
                    request_id: "claim-request".into(),
                    spec: Some(new.into()),
                    node_session_id: "boot".into(),
                    devices: vec![],
                    caller: Some(pb::CallerContext {
                        tenant_id: "tenant".into(),
                        administrator: false,
                    }),
                },
                true,
            )
            .await
        }
    });
    wait_for_snapshot_writer(&session, "review-hot").await;
    let free = service.0.state.try_lock().is_ok();
    drop(writer);
    claim.await.unwrap().unwrap();
    let snapshot = session.get_snapshot("review-hot").await.unwrap();
    assert!(snapshot.references.contains(&Reference::Restore {
        environment_id: "new-claim".into()
    }));
    assert!(free, "Claim waited on the Snapshot while holding State");
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_central_deadline_keeps_control_available() {
    use pb::coordinator_service_server::CoordinatorService;
    let (_redis, session) = fixture().await;
    running(&session, reserve(&session, spec("unrelated")).await).await;
    let service = rpc(&session).await;
    publish_snapshot(&session, "central-hot").await;
    let mut queued = spec("z-queued");
    queued.snapshot_id = Some("central-hot".into());
    let create = tokio::spawn({
        let s = service.clone();
        async move {
            s.create_from_request(pb::CreateEnvironmentRequest {
                spec: Some(queued.into()),
                schedule_timeout_seconds: 1,
                create_timeout_seconds: 10,
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
                ..Default::default()
            })
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !service
            .0
            .state
            .lock()
            .await
            .scheduling_deadlines
            .contains_key("z-queued")
        {
            assert!(!create.is_finished());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let writer = session.hold_snapshot_write_for_test("central-hot").await;
    wait_for_snapshot_writer(&session, "central-hot").await;
    let control = || {
        let mut req = Request::new(pb::GetEnvironmentRequest {
            environment_id: "unrelated".into(),
            caller: Some(pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: false,
            }),
        });
        req.metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        req.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(b"node"),
        );
        service.get_environment(req)
    };
    let start = std::time::Instant::now();
    let read = tokio::time::timeout(Duration::from_millis(300), control()).await;
    let elapsed = start.elapsed().as_micros();
    drop(writer);
    let error = create.await.unwrap().unwrap_err();
    assert!(adx_protocol::scheduling_failure(&error).is_some());
    assert!(session
        .get_snapshot("central-hot")
        .await
        .unwrap()
        .references
        .is_empty());
    println!("maintenance_central_deadline control_us={elapsed}");
    read.expect("central scheduling timeout stalled unrelated control")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_restore_fanout() {
    for count in [16usize, 10000, 100000] {
        let (_redis, session) = fixture().await;
        let service = rpc(&session).await;
        publish_snapshot(&session, "fanout").await;
        let bytes = session
            .seed_restore_references_for_test("fanout", count)
            .await;
        let stop = Arc::new(std::sync::atomic::AtomicBool::default());
        let sampler = tokio::spawn({
            let session = session.clone();
            let stop = stop.clone();
            async move {
                let mut waits = vec![];
                while !stop.load(Ordering::Relaxed) {
                    let now = std::time::Instant::now();
                    session.node_snapshot_view("unrelated").await.unwrap();
                    waits.push(now.elapsed().as_micros());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                waits
            }
        });
        let revision = session.inspection_revision_for_test();
        let start = std::time::Instant::now();
        service.collect_snapshots().await.unwrap();
        let writes = session.inspection_revision_for_test() - revision;
        let elapsed = start.elapsed().as_micros();
        stop.store(true, Ordering::Relaxed);
        let waits = sampler.await.unwrap();
        let after = session.get_snapshot("fanout").await.unwrap();
        println!(
            "maintenance_restore_fanout count={count} bytes={bytes} elapsed_us={elapsed} \
             remaining={} max_unrelated_inventory_us={:?} samples={} writes={writes}",
            after.references.len(),
            waits.iter().max(),
            waits.len()
        );
        assert_eq!(after.references.len(), count - 16);
        assert_eq!(writes, 1, "one Snapshot page must commit once");
        let page = session.snapshot_restore_page(None).await.unwrap();
        assert_eq!(page.len(), (count - 16).min(16));
        assert!(page.iter().all(|(_, r)| after.references.contains(r)));
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_checkpoint_page_isolates_bad_task() {
    use crate::storage::MaintenanceWork::CheckpointCleanups;
    let (_redis, session) = fixture().await;
    let reclaimer = Arc::new(Reclaimer::default());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let service = rpc(&session).await.with_reclaimers(reclaimers);
    let task = |i: usize| {
        let id = format!("item-{i:02}");
        adx_core::CheckpointCleanup {
            assignment: adx_core::Assignment {
                environment_id: id.clone(),
                node_id: "node".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
            revision: 1,
            artifacts: vec![artifact(&id)],
        }
    };
    for i in 0..16 {
        let record = task(i);
        record.validate().unwrap();
        let value = serde_json::to_string(&record).unwrap();
        session
            .seed_maintenance_record_for_test(
                CheckpointCleanups,
                &record.id(),
                if i == 7 { "{broken" } else { &value },
            )
            .await
            .unwrap();
    }
    let mut outcomes = vec![];
    for _ in 0..2 {
        outcomes.push(service.collect_checkpoint_cleanups().await);
    }
    let before = reclaimer.0.load(Ordering::Relaxed);
    let retained = session
        .maintenance_page(CheckpointCleanups, None)
        .await
        .unwrap()
        .len();
    let fix = task(7);
    session
        .seed_maintenance_record_for_test(
            CheckpointCleanups,
            &fix.id(),
            &serde_json::to_string(&fix).unwrap(),
        )
        .await
        .unwrap();
    let retry = service.collect_checkpoint_cleanups().await;
    let after = reclaimer.0.load(Ordering::Relaxed);
    println!("maintenance_checkpoint_page_isolates_bad_task outcomes={outcomes:?} before={before} retained={retained} fixed_retry={retry:?} after={after}");
    assert!(outcomes[0].is_err());
    assert_eq!(retained, 1);
    assert_eq!(retry.unwrap(), 1);
    assert_eq!(after, 16);
    assert_eq!(
        before, 15,
        "one malformed cleanup starved its healthy neighbors"
    );
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_dormant_delete_waits_for_snapshot_outside_state() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "dormant-source").await;
    let mut old = spec("sleeping");
    old.snapshot_id = Some("dormant-source".into());
    session
        .acquire_snapshot(
            "dormant-source",
            "tenant",
            Reference::Restore {
                environment_id: old.id.clone(),
            },
        )
        .await
        .unwrap();
    pause_restored(&session, reserve(&session, old).await, "sleeping").await;
    session.invalidate_node("node", "boot").await.unwrap();
    assert!(Session::retirable(&session.get("sleeping").await.unwrap()));
    let service = rpc(&session).await;
    let writer = session.hold_snapshot_write_for_test("dormant-source").await;
    let deleting = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .retire_dormant(pb::RetireDormantRequest {
                    environment_id: "sleeping".into(),
                    caller: Some(pb::CallerContext {
                        tenant_id: "tenant".into(),
                        administrator: false,
                    }),
                    termination: None,
                })
                .await
        }
    });
    wait_for_snapshot_writer(&session, "dormant-source").await;
    let free = service
        .0
        .state
        .try_lock()
        .is_ok_and(|state| !state.needs_recovery);
    drop(writer);
    deleting.await.unwrap().unwrap();
    assert!(matches!(
        session.get("sleeping").await,
        Err(Error::NotFound)
    ));
    assert!(session
        .get_snapshot("dormant-source")
        .await
        .unwrap()
        .references
        .is_empty());
    assert!(
        free,
        "dormant deletion blocked the scheduler while waiting on a Snapshot"
    );
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_repair_receipt_finishes_missing_local_apply() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "source").await;
    let mut restored = spec("interrupted");
    restored.snapshot_id = Some("source".into());
    session
        .acquire_snapshot(
            "source",
            "tenant",
            Reference::Restore {
                environment_id: restored.id.clone(),
            },
        )
        .await
        .unwrap();
    let mut deleted = running(&session, reserve(&session, restored).await).await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    deleted.revision += 1;
    // Simulate the first attempt stopping just after its durable commit.
    session.commit(deleted.clone()).await.unwrap();
    assert!(rpc.0.lifecycle.environments.get("interrupted").is_some());
    assert_eq!(
        rpc.commit(deleted.clone(), "boot".into()).await.unwrap(),
        deleted
    );
    assert!(session
        .get_snapshot("source")
        .await
        .unwrap()
        .references
        .is_empty());
    let state = rpc.0.state.lock().await;
    assert!(!state.lifecycle.environments.contains_key("interrupted"));
    assert!(!state
        .scheduler
        .snapshot()
        .environments()
        .contains_key("interrupted"));
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_repair_delete_replay_against_queued_recreate() {
    use pb::snapshot_service_server::SnapshotService;

    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "source").await;
    let pin = Reference::Restore {
        environment_id: "reused".into(),
    };
    session
        .acquire_snapshot("source", "tenant", pin.clone())
        .await
        .unwrap();
    let mut restored = spec("reused");
    restored.snapshot_id = Some("source".into());
    let mut old = running(&session, reserve(&session, restored.clone()).await).await;
    old.state = EnvironmentState::Deleted;
    old.resources_held = false;
    old.runtime.ip = None;
    old.revision += 1;
    let reclaimer = Arc::new(Reclaimer::default());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let rpc = rpc(&session).await.with_reclaimers(reclaimers);
    register_live(&rpc).await;
    rpc.commit(old.clone(), "boot".into()).await.unwrap();
    assert!(session
        .get_snapshot("source")
        .await
        .unwrap()
        .references
        .is_empty());
    let create = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            rpc.create_from_request(pb::CreateEnvironmentRequest {
                spec: Some(restored.into()),
                schedule_timeout_seconds: 5,
                create_timeout_seconds: 10,
                request_id: "fresh-create".into(),
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
                ..Default::default()
            })
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if rpc
                .0
                .state
                .lock()
                .await
                .scheduling_deadlines
                .contains_key("reused")
            {
                break;
            }
            assert!(!create.is_finished(), "create returned before enqueue");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(session
        .get_snapshot("source")
        .await
        .unwrap()
        .references
        .contains(&pin));
    assert!(matches!(session.get("reused").await, Err(Error::NotFound)));
    // The old node retries after losing the ACK. Its receipt is valid, but
    // the same Restore key now belongs to the queued replacement.
    let replay = rpc.commit(old.clone(), "boot".into()).await;
    drop(rpc.0.recovered_state().await.unwrap());
    let mut req = Request::new(pb::DeleteSnapshotRequest {
        id: "source".into(),
        caller: Some(pb::CallerContext {
            tenant_id: "tenant".into(),
            administrator: false,
        }),
    });
    req.metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    let delete = rpc.delete_snapshot(req).await.map(|_| ());
    let gc = rpc.collect_snapshots().await;
    let final_state = session.get_snapshot("source").await.unwrap().state;
    let removes = reclaimer.0.load(Ordering::Relaxed);
    let pending_after = rpc.0.state.lock().await.scheduler.pending(0).unwrap();
    assert_eq!(replay.unwrap(), old);
    assert_eq!(delete.unwrap_err().code(), tonic::Code::FailedPrecondition);
    assert_eq!(gc.unwrap(), 0);
    assert_eq!(removes, 0);
    assert_eq!(final_state, adx_core::snapshots::SnapshotState::Ready);
    assert!(session
        .get_snapshot("source")
        .await
        .unwrap()
        .references
        .contains(&pin));
    assert_eq!(pending_after, 1);
    assert!(!create.is_finished());
    create.abort();
    assert!(create.await.unwrap_err().is_cancelled());
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_repair_quota_after_transient_release_error() {
    quota_retirement(true).await;
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_quota_local_matches_recovery() {
    quota_retirement(false).await;
}

async fn quota_retirement(block: bool) {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "quota-source").await;
    let mut old = spec("sleeping");
    old.snapshot_id = Some("quota-source".into());
    session
        .acquire_snapshot(
            "quota-source",
            "tenant",
            Reference::Restore {
                environment_id: old.id.clone(),
            },
        )
        .await
        .unwrap();
    pause_restored(&session, reserve(&session, old).await, "sleeping").await;
    session.invalidate_node("node", "boot").await.unwrap();
    let rpc = rpc(&session).await;
    let guard = block.then(|| {
        session
            .hold_artifact_deletion_for_test(&artifact("quota-source"))
            .unwrap()
    });
    let result = rpc
        .retire_dormant(pb::RetireDormantRequest {
            environment_id: "sleeping".into(),
            caller: Some(pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: false,
            }),
            termination: Some(pb::Termination {
                reason: pb::termination::TerminationReason::WorkspaceQuotaExceeded as i32,
                message: "workspace usage exceeds quota".into(),
                quota: Some(pb::WorkspaceQuota {
                    host_path: "/mnt/sfs/workspaces/tenant-a/user-1".into(),
                    quota_bytes: 1,
                    usage_bytes: 2,
                    sampled_at_unix_millis: 1_767_168_000_000,
                }),
            }),
        })
        .await;
    drop(guard);
    let stored = session.get("sleeping").await.unwrap();
    assert!(stored.quota_failed_retirement_settled());
    if block {
        assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
    } else {
        assert_eq!(
            result.unwrap().record.unwrap().state,
            pb::EnvironmentState::Failed as i32
        );
        let catalog = &rpc.0.lifecycle.environments;
        assert_eq!(catalog.get("sleeping").as_deref(), Some(&stored));
        assert!(catalog.node_has_records("node"));
        let before = catalog.observation_summary().states;
        assert_eq!(before.values().sum::<u64>(), 1);
        rpc.0.state.lock().await.set_recovery(true);
        drop(rpc.0.recovered_state().await.unwrap());
        assert_eq!(catalog.observation_summary().states, before);
    }
    let recovered = rpc
        .0
        .recovered_state()
        .await
        .unwrap()
        .lifecycle
        .environments
        .contains_key("sleeping");
    for _ in 0..6 {
        rpc.collect_snapshots().await.unwrap();
    }
    let after = session.get_snapshot("quota-source").await.unwrap();
    let page = session.snapshot_restore_page(None).await.unwrap();
    assert!(recovered);
    assert!(
        after.references.is_empty(),
        "quota retirement left a permanently retained pin"
    );
    assert!(page.is_empty());
    assert_eq!(session.get("sleeping").await.unwrap(), stored);
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_repair_volume_malformed_page() {
    use crate::storage::MaintenanceWork::VolumeReferences;
    let (_redis, session) = fixture().await;
    let rpc = rpc(&session).await;
    let fixed = serde_json::json!({
        "tenant_id": "tenant",
        "request_digest": "digest",
        "volumes": [],
        "active": false,
    })
    .to_string();
    for i in 0..16 {
        let id = format!("old-{i:02}");
        let mut deleted = running(&session, reserve(&session, spec(&id)).await).await;
        deleted.state = EnvironmentState::Deleted;
        deleted.resources_held = false;
        deleted.runtime.ip = None;
        deleted.revision += 1;
        session.commit(deleted).await.unwrap();
        session
            .seed_maintenance_record_for_test(
                VolumeReferences,
                &id,
                if i == 0 { "{broken" } else { &fixed },
            )
            .await
            .unwrap();
    }
    assert!(rpc.collect_retired_volume_references().await.is_err());
    let retained = session
        .maintenance_page(VolumeReferences, None)
        .await
        .unwrap();
    assert_eq!(
        retained,
        vec![(b"old-00".to_vec(), Some(b"{broken".to_vec()))]
    );
    session
        .seed_maintenance_record_for_test(VolumeReferences, "old-00", &fixed)
        .await
        .unwrap();
    for _ in 0..2 {
        rpc.collect_retired_volume_references().await.unwrap();
    }
    assert!(session
        .maintenance_page(VolumeReferences, None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_repair_startup_batches_orphans_per_snapshot() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "startup").await;
    let mut durable = spec("durable");
    durable.snapshot_id = Some("startup".into());
    let pin = Reference::Restore {
        environment_id: durable.id.clone(),
    };
    session
        .acquire_snapshot("startup", "tenant", pin.clone())
        .await
        .unwrap();
    reserve(&session, durable).await;
    for count in [32, 100_000] {
        session
            .seed_restore_references_for_test("startup", count)
            .await;
        let before = session.inspection_revision_for_test();
        let start = std::time::Instant::now();
        let service = rpc(&session).await;
        let elapsed = start.elapsed().as_micros();
        // One inventory refresh at startup, plus actual Snapshot commits.
        let writes = session.inspection_revision_for_test() - before - 1;
        let restored = session.get_snapshot("startup").await.unwrap();
        println!("maintenance_repair_startup orphans={count} writes={writes} elapsed_us={elapsed}");
        assert_eq!(restored.references, [pin.clone()].into_iter().collect());
        assert_eq!(writes, 1);
        assert_eq!(session.snapshot_restore_page(None).await.unwrap().len(), 1);
        drop(service);
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_mismatched_artifact() {
    use crate::storage::MaintenanceWork::Artifacts;
    let (_redis, session) = fixture().await;
    let reclaimer = Arc::new(Reclaimer::default());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let service = rpc(&session).await.with_reclaimers(reclaimers);
    session
        .seed_maintenance_record_for_test(
            Artifacts,
            "shared:wrong-key",
            &serde_json::to_string(&artifact("elsewhere")).unwrap(),
        )
        .await
        .unwrap();
    // A decodable row must not authorize deletion of another location.
    for _ in 0..2 {
        assert!(service.collect_shared_artifacts().await.is_err());
        assert_eq!(service.collect_shared_artifacts().await.unwrap(), 0);
    }
    assert_eq!(
        session
            .maintenance_page(Artifacts, None)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(reclaimer.0.load(Ordering::Relaxed), 0);
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_busy_preparation() {
    use adx_core::snapshot_preparation::PreparationState;
    let (_redis, session) = fixture().await;
    let service = rpc(&session).await;
    let (template, build) = session
        .register_snapshot_preparation("tenant", "busy", spec("seed").resources)
        .await
        .unwrap();
    let before = session
        .update_snapshot_template(&template.id, |t| {
            t.preparation.state = PreparationState::Creating;
            t.preparation.spec = Some(spec("seed"));
            t.preparation.cleanup_pending = true;
            Ok(())
        })
        .await
        .unwrap();
    let _busy = service
        .create_guard(format!("snapshot-preparation:{}", build.id))
        .await;
    let completed = service.reconcile_snapshot_preparations().await.unwrap();
    let after = session
        .get_snapshot_template("tenant", &template.id)
        .await
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(completed, 0);
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_resume_busy_publication() {
    let (_redis, session) = fixture().await;
    for id in ["one", "two"] {
        pause_restored(&session, reserve(&session, spec(id)).await, id).await;
        session
            .request_resume(id, recovery::now().unwrap())
            .await
            .unwrap();
    }
    let service = rpc(&session).await;
    let view = service.0.lifecycle.recovery_view().unwrap();
    let selected = service
        .maintenance_candidates(Cursor::Resume, view.epoch, view.generation, |_| true)
        .await
        .unwrap();
    assert_eq!(selected.len(), 2);
    service.0.maintenance_cursors.reset(Cursor::Resume);
    let first = &selected[0].spec.id;
    let second = &selected[1].spec.id;
    let guard = service.create_guard(format!("publication:{first}")).await;
    let count = tokio::time::timeout(Duration::from_secs(2), service.resume_pending()).await;
    drop(guard);
    assert_eq!(
        count
            .expect("busy publication stalled the whole resume page")
            .unwrap(),
        0
    );
    // The second candidate was driven even though its node was offline.
    assert!(service.0.resume_locks.lock().unwrap().contains_key(second));
    assert!(session.get(first).await.unwrap().resume.is_some());
}

#[tokio::test]
#[ignore = "requires isolated real Redis; run control-rpc suite"]
async fn maintenance_upgrade_ownership_tracks_commits_and_restart() {
    use crate::storage::{UpgradeNode, UpgradeOperation, UpgradeTask};
    let redis = cancellation_test_redis::Redis::new().await;
    let store = redis.store_with_timeout(Duration::from_secs(8)).await;
    let session = store.begin(1).await.unwrap();
    let report = super::super::node_failure_tests::report("node");
    session
        .register_session(
            Node::try_from(report.clone()).unwrap(),
            report.node_address,
            report.proxy_address,
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    for i in 0..16 {
        let id = format!("wake-{i}");
        pause_restored(&session, reserve(&session, spec(&id)).await, &id).await;
        session
            .request_resume(&id, recovery::now().unwrap())
            .await
            .unwrap();
    }
    let service = rpc(&session).await;
    let n = 100_000;
    let mut task = UpgradeTask {
        protocol_version: 3,
        task_id: "upgrade".into(),
        epoch: 1,
        namespace: "default".into(),
        daemonset_uid: "ds".into(),
        target_image: format!("image@sha256:{}", "a".repeat(64)),
        revision: 1,
        phase: "Active".into(),
        nodes: [(
            "node".into(),
            UpgradeNode {
                node_id: "node".into(),
                pod_uid: "pod".into(),
                node_session_id: "boot".into(),
                ..Default::default()
            },
        )]
        .into_iter()
        .collect(),
        operations: (0..n)
            .map(|i| {
                (
                    format!("op-{i}"),
                    UpgradeOperation {
                        environment_id: format!("env-{i}"),
                        source_node_id: "node".into(),
                        target_node_id: "target".into(),
                        automatic_target: false,
                        source_generation: 1,
                        source_revision: 1,
                        source_stopped_revision: None,
                        retry_target_admission: false,
                        source_session_id: "boot".into(),
                        target_session_id: "boot-b".into(),
                        was_running: false,
                        phase: "Completed".into(),
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    task.validate().unwrap();

    task.operations.get_mut("op-7").unwrap().phase = "Prepared".into();
    let raw = serde_json::to_string(&task).unwrap();
    let mut control = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: i64 = redis::cmd("HSET")
        .arg("adx:{test}:control:v1")
        .arg("node-upgrade")
        .arg(&raw)
        .arg("node-upgrade-version")
        .arg(1)
        .query_async(&mut control)
        .await
        .unwrap();
    // This Redis process belongs only to the test. Count all reply bytes,
    // including INFO itself, so the bound does not depend on host speed.
    async fn output_bytes(control: &mut redis::aio::MultiplexedConnection) -> u64 {
        let info: String = redis::cmd("INFO")
            .arg("stats")
            .query_async(control)
            .await
            .unwrap();
        info.lines()
            .find_map(|line| line.strip_prefix("total_net_output_bytes:"))
            .unwrap()
            .parse()
            .unwrap()
    }
    let before = output_bytes(&mut control).await;
    let start = std::time::Instant::now();
    assert_eq!(service.recover_environments().await.unwrap(), 0);
    let elapsed_us = start.elapsed().as_micros();
    let empty_bytes = output_bytes(&mut control).await - before;
    assert!(empty_bytes < 64 * 1024);
    println!(
        "maintenance_upgrade recovery_candidates=0 ops={n} bytes={} elapsed_us={elapsed_us} empty_reply_bytes={empty_bytes}",
        raw.len()
    );
    let read = |session: Session| async move {
        session
            .recovery_upgrade_owners(true)
            .await
            .unwrap()
            .unwrap()
    };
    let before = output_bytes(&mut control).await;
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        readers.spawn(read(session.clone()));
    }
    let owners = readers.join_next().await.unwrap().unwrap();
    while let Some(other) = readers.join_next().await {
        assert!(Arc::ptr_eq(&owners, &other.unwrap()));
    }
    let cold_bytes = output_bytes(&mut control).await - before;
    println!("maintenance_upgrade cold_readers=16 reply_bytes={cold_bytes}");
    assert!(cold_bytes >= raw.len() as u64 && cold_bytes < raw.len() as u64 + 1024 * 1024);
    assert_eq!(owners.len(), 1);
    assert!(owners.contains("env-7"));
    let before = output_bytes(&mut control).await;
    assert!(Arc::ptr_eq(&owners, &read(session.clone()).await));
    let warm_bytes = output_bytes(&mut control).await - before;
    assert!(warm_bytes < 64 * 1024);
    println!("maintenance_upgrade ops={n} warm_reply_bytes={warm_bytes}");
    // No owner is live. Sixteen existing intents should stay pending without
    // re-reading the migration journal for each environment.
    let before = output_bytes(&mut control).await;
    let start = std::time::Instant::now();
    assert_eq!(service.resume_pending().await.unwrap(), 0);
    let elapsed_us = start.elapsed().as_micros();
    let bytes = output_bytes(&mut control).await - before;
    println!("maintenance_resume_traffic intents=16 ops={n} task_bytes={} reply_bytes={bytes} elapsed_us={elapsed_us}",raw.len());
    assert!(bytes < 1024 * 1024);
    task.operations.retain(|id, _| id == "op-7");
    task.operations.get_mut("op-7").unwrap().phase = "Completed".into();
    let mut committed = session.save_upgrade(task, Some(1)).await.unwrap();
    assert!(read(session.clone()).await.is_empty());
    committed.operations.get_mut("op-7").unwrap().phase = "Prepared".into();
    session.save_upgrade(committed, Some(2)).await.unwrap();
    assert!(read(session.clone()).await.contains("env-7"));
    let next = store.begin(1).await.unwrap();
    assert!(session.recovery_upgrade_owners(true).await.is_err());
    assert!(read(next).await.contains("env-7"));
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_damaged_bytes_do_not_stall_valid_neighbor() {
    use crate::storage::MaintenanceWork;
    let (redis, session) = fixture().await;
    let reclaimer = Arc::new(Reclaimer::default());
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let service = rpc(&session).await.with_reclaimers(reclaimers);
    session
        .seed_maintenance_record_for_test(MaintenanceWork::Artifacts, "shared:aaa", "{}")
        .await
        .unwrap();
    let mut control = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: i64 = redis::cmd("HSET")
        .arg("adx:{test}:control:v1:artifacts")
        .arg("shared:aaa")
        .arg(vec![255u8])
        .query_async(&mut control)
        .await
        .unwrap();
    for i in 0..20 {
        let artifact = artifact(&format!("valid-{i}"));
        session
            .seed_maintenance_record_for_test(
                MaintenanceWork::Artifacts,
                &format!("{}:{}", artifact.storage, artifact.location),
                &serde_json::to_string(&artifact).unwrap(),
            )
            .await
            .unwrap();
    }
    for _ in 0..5 {
        let result = service.collect_shared_artifacts().await;
        println!(
            "maintenance_bad_bytes result={result:?} removed={}",
            reclaimer.0.load(Ordering::Relaxed)
        );
    }
    assert_eq!(reclaimer.0.load(Ordering::Relaxed), 20);
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_empty_value_stays_discoverable() {
    use crate::storage::MaintenanceWork;
    let (_redis, session) = fixture().await;
    let service = rpc(&session).await;
    session
        .seed_maintenance_record_for_test(MaintenanceWork::SnapshotPreparations, "bad", "")
        .await
        .unwrap();
    let r = service.reconcile_snapshot_preparations().await;
    let left = session
        .maintenance_page(MaintenanceWork::SnapshotPreparations, None)
        .await
        .unwrap()
        .len();
    println!("maintenance_empty_value result={r:?} indexed={left}");
    assert_eq!(left, 1);
    assert!(r.is_err());
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_stale_confirmed_delete() {
    let (_redis, session) = fixture().await;
    let mut deleted = running(&session, reserve(&session, spec("gone")).await).await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    deleted.revision += 1;
    rpc.commit(deleted.clone(), "boot".into()).await.unwrap();
    assert!(matches!(session.get("gone").await, Err(Error::NotFound)));
    assert!(!rpc.0.lifecycle.environments.contains_key("gone"));
    assert!(session.inspection_ready().await);
    rpc.0
        .state
        .lock()
        .await
        .live
        .get_mut("node")
        .unwrap()
        .expired = true;
    let gen = rpc.0.lifecycle.recovery_view().unwrap().generation;
    let result = rpc
        .commit_maintenance_retirement(deleted, "boot".into())
        .await;
    let ready = session.inspection_ready().await;
    drop(rpc.0.recovered_state().await.unwrap());
    let after = rpc.0.lifecycle.recovery_view().unwrap().generation;
    println!("maintenance_stale_confirmed_delete result={result:?} ready={ready} generation {gen}->{after}");
    assert!(matches!(result, Err(Error::Conflict)));
    assert!(ready);
    assert_eq!(after, gen);
}
