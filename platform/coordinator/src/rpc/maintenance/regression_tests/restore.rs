use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_restore_failure_preserves_page_tail_and_physical_gc() {
    let (redis, session) = fixture().await;
    for index in 0..100 {
        let id = format!("restore-snapshot-{index:03}");
        let environment = format!("restore-{index:03}");
        publish_snapshot(&session, &id).await;
        let stored = reserve_restore(&session, &id, &environment).await;
        if index >= 16 {
            continue;
        }
        pause_restored(&session, stored, &index.to_string()).await;
    }
    let (rpc, reclaimer) = gc_service(&session).await;
    // Reading the repair queue advances it. Check the owner directly.
    assert_eq!(
        snapshot(&session, "restore-snapshot-000")
            .await
            .references
            .len(),
        1
    );
    assert_eq!(
        snapshot(&session, "restore-snapshot-099")
            .await
            .references
            .len(),
        1
    );
    publish_snapshot(&session, "garbage").await;
    session.delete_snapshot("garbage", "tenant").await.unwrap();
    set_release_conflict(&redis, "restore-snapshot-000", true).await;
    assert!(matches!(
        rpc.collect_snapshots().await,
        Err(Error::Conflict)
    ));
    let mut retained = 0;
    for index in 1..16 {
        retained += snapshot(&session, &format!("restore-snapshot-{index:03}"))
            .await
            .references
            .len();
    }
    let removed = reclaimer.count();
    println!("maintenance_restore_page references=100 first_conflict=1 healthy_tail_retained={retained} independent_gc_completed={removed}");
    assert_eq!(
        retained, 0,
        "a release error discarded healthy page entries"
    );
    assert_eq!(
        removed, 1,
        "a release error prevented independent physical GC"
    );
    set_release_conflict(&redis, "restore-snapshot-000", false).await;
    for _ in 0..8 {
        rpc.collect_snapshots().await.unwrap();
    }
    for index in 0..100 {
        let snapshot = snapshot(&session, &format!("restore-snapshot-{index:03}")).await;
        assert_eq!(snapshot.references.len(), usize::from(index >= 16));
    }
    assert_eq!(reclaimer.count(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_orphan_restore_retries_after_retirement_error() {
    let (redis, session) = fixture().await;
    let deleted = restore_deletion(&session, "error-input", "retiring").await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    set_release_conflict(&redis, "error-input", true).await;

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
    assert!(snapshot(&session, "error-input")
        .await
        .references
        .contains(&pin("retiring")));
    set_release_conflict(&redis, "error-input", false).await;
    for _ in 0..2 {
        rpc.collect_snapshots().await.unwrap();
    }
    let remaining = snapshot(&session, "error-input").await.references.len();
    println!("maintenance_orphan_restore blocked={blocked:?} remaining={remaining} restarted=false replayed=false");
    assert_eq!(
        remaining, 0,
        "orphan Restore pin survived recovery and cursor wrap"
    );
    assert!(matches!(blocked, Err(Error::Conflict)));
    assert!(session.snapshot_restore_page().await.unwrap().is_empty());
    assert!(session.inspection_ready().await);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_orphan_restore_protects_pending_and_recreated_owners() {
    let (_redis, session) = fixture().await;
    let rpc = rpc(&session).await;
    publish_snapshot(&session, "source").await;
    for id in ["creating", "claiming", "queued", "durable", "abandoned"] {
        acquire(&session, "source", id).await;
    }
    // A central create can drop publication before entering the scheduler.
    // A local claim uses only the publication guard. Neither has a Redis row yet.
    let creating = rpc.create_guard("environment:creating".into()).await;
    let claiming = rpc.create_guard("publication:claiming".into()).await;
    let queued = restore_spec("source", "queued");
    {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.submit(queued.clone()).unwrap();
        state.specs.insert(queued.id.clone(), queued);
    }
    // Redis already has a new generation that the local catalog has not seen.
    let durable = restore_spec("source", "durable");
    reserve(&session, durable).await;
    tokio::time::timeout(Duration::from_secs(2), rpc.collect_snapshots())
        .await
        .unwrap()
        .unwrap();
    let pins = snapshot(&session, "source").await.references;
    for id in ["creating", "claiming", "queued", "durable"] {
        assert!(pins.contains(&pin(id)), "lost {id} pin");
    }
    assert_eq!(pins.len(), 4, "the abandoned pin should be released");
    drop((creating, claiming));
    for _ in 0..2 {
        rpc.collect_snapshots().await.unwrap();
    }
    let pins = snapshot(&session, "source").await.references;
    assert_eq!(pins.len(), 2);
    for id in ["queued", "durable"] {
        assert!(pins.contains(&pin(id)));
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_orphan_restore_rechecks_owner_at_snapshot_commit() {
    let (_redis, session) = fixture().await;
    let rpc = rpc(&session).await;
    publish_snapshot(&session, "raced").await;
    // The replacement is the second owner in the same atomic batch.
    acquire(&session, "raced", "abandoned").await;
    let before = acquire(&session, "raced", "replacement").await;
    let writer = session.hold_snapshot_write_for_test("raced").await;
    let gc = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.collect_snapshots().await }
    });
    // The Snapshot CAS takes artifact access after reading the owner, then
    // waits for the writer. Publish the replacement inside that interval.
    wait_for_snapshot_writer(&session, "raced").await;
    assert!(!gc.is_finished());
    drop(
        tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
            .await
            .unwrap(),
    );
    let replacement = restore_spec("raced", "replacement");
    reserve(&session, replacement).await;
    drop(writer);
    gc.await.unwrap().unwrap();
    assert_eq!(snapshot(&session, "raced").await, before);
    assert_eq!(session.snapshot_restore_page().await.unwrap().len(), 2);
    // On wrap the owner is visible and only the abandoned pin may be removed.
    for _ in 0..2 {
        rpc.collect_snapshots().await.unwrap();
    }
    let after = snapshot(&session, "raced").await;
    assert!(after.references.contains(&pin("replacement")));
    assert!(!after.references.contains(&pin("abandoned")));
    assert_eq!(session.snapshot_restore_page().await.unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_claim_waits_for_snapshot_outside_state() {
    let (_redis, session) = fixture().await;
    let service = rpc(&session).await;
    register_live(&service).await;
    let mut node = Node::try_from(report("node")).unwrap();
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
    let new = restore_spec("review-hot", "new-claim");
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
                    caller: caller(),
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
    let snapshot = snapshot(&session, "review-hot").await;
    assert!(snapshot.references.contains(&pin("new-claim")));
    assert!(free, "Claim waited on the Snapshot while holding State");
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_central_deadline_keeps_control_available() {
    use pb::coordinator_service_server::CoordinatorService;
    let (_redis, session) = fixture().await;
    running(&session, reserve(&session, spec("unrelated")).await).await;
    let service = rpc(&session).await;
    publish_snapshot(&session, "central-hot").await;
    let queued = restore_spec("central-hot", "z-queued");
    let create = tokio::spawn({
        let s = service.clone();
        async move {
            s.create_from_request(pb::CreateEnvironmentRequest {
                spec: Some(queued.into()),
                schedule_timeout_seconds: 1,
                create_timeout_seconds: 10,
                caller: caller(),
                ..Default::default()
            })
            .await
        }
    });
    wait_for_enqueue(&service, "z-queued", &create).await;
    let writer = session.hold_snapshot_write_for_test("central-hot").await;
    wait_for_snapshot_writer(&session, "central-hot").await;
    let control = || {
        let mut req = Request::new(pb::GetEnvironmentRequest {
            environment_id: "unrelated".into(),
            caller: caller(),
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
    assert!(snapshot(&session, "central-hot")
        .await
        .references
        .is_empty());
    println!("maintenance_central_deadline control_us={elapsed}");
    read.expect("central scheduling timeout stalled unrelated control")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Redis"]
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
        let after = snapshot(&session, "fanout").await;
        println!(
            "maintenance_restore_fanout count={count} bytes={bytes} elapsed_us={elapsed} \
             remaining={} max_unrelated_inventory_us={:?} samples={} writes={writes}",
            after.references.len(),
            waits.iter().max(),
            waits.len()
        );
        assert_eq!(after.references.len(), count - 16);
        assert_eq!(writes, 1, "one Snapshot page must commit once");
        let page = session.snapshot_restore_page().await.unwrap();
        assert_eq!(page.len(), (count - 16).min(16));
        assert!(page.iter().all(|(_, r)| after.references.contains(r)));
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_repair_startup_batches_orphans_per_snapshot() {
    let (_redis, session) = fixture().await;
    publish_snapshot(&session, "startup").await;
    reserve_restore(&session, "startup", "durable").await;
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
        let restored = snapshot(&session, "startup").await;
        println!("maintenance_repair_startup orphans={count} writes={writes} elapsed_us={elapsed}");
        assert_eq!(restored.references, [pin("durable")].into_iter().collect());
        assert_eq!(writes, 1);
        assert_eq!(session.snapshot_restore_page().await.unwrap().len(), 1);
        drop(service);
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_snapshot_cursor_revisits_busy_items_under_steady_arrivals() {
    let (_redis, session) = fixture().await;
    let (service, reclaimer) = gc_service(&session).await;
    publish_snapshot(&session, "input").await;
    let publication = service.create_guard("publication:pin-00".into()).await;
    async fn enqueue(session: &Session, i: usize) {
        let id = format!("snapshot-{i:02}");
        queue_snapshot_gc(session, &id).await;
        acquire(session, "input", &format!("pin-{i:02}")).await;
    }
    for i in 0..=20 {
        enqueue(&session, i).await;
    }
    let busy = session
        .hold_artifact_deletion_for_test(&artifact("snapshot-00"))
        .unwrap();
    service.collect_snapshots().await.unwrap();
    assert!(session.get_snapshot("snapshot-00").await.is_ok());
    assert!(snapshot(&session, "input")
        .await
        .references
        .contains(&pin("pin-00")));
    drop((busy, publication));
    for i in 21..40 {
        enqueue(&session, i).await;
        service.collect_snapshots().await.unwrap();
    }
    let remaining = snapshot(&session, "input").await.references.len();
    let deleted = reclaimer.count();
    println!("maintenance_snapshot_cursor gc_completed={deleted} restore_backlog={remaining}");
    assert_eq!((deleted, remaining), (40, 0));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_followup_restore_skips_released_page_tail() {
    let (_redis, session) = fixture().await;
    let service = rpc(&session).await;
    publish_snapshot(&session, "a").await;
    for i in 0..96 {
        acquire(&session, "a", &format!("e-{i:03}")).await;
    }
    service.collect_snapshots().await.unwrap();
    let old = snapshot(&session, "a").await;
    assert_eq!(old.references.len(), 80);
    for r in old.references {
        session.release_snapshot("a", r).await.unwrap();
    }
    publish_snapshot(&session, "z").await;
    acquire(&session, "z", "fresh").await;
    for _ in 0..2 {
        service.collect_snapshots().await.unwrap();
    }
    assert!(snapshot(&session, "z").await.references.is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_combined_recovery_retains_restore_and_gc_progress() {
    let (_redis, session) = fixture().await;
    let (svc, _) = gc_service(&session).await;
    publish_snapshot(&session, "input").await;
    let mut guards = Vec::new();
    for i in 0..64 {
        let id = format!("active-{i:03}");
        reserve_restore(&session, "input", &id).await;
        publish_snapshot(&session, &id).await;
        session.delete_snapshot(&id, "tenant").await.unwrap();
        guards.push(
            session
                .hold_artifact_deletion_for_test(&artifact(&id))
                .unwrap(),
        );
    }
    acquire(&session, "input", "z-orphan").await;
    publish_snapshot(&session, "z-free").await;
    session.delete_snapshot("z-free", "tenant").await.unwrap();
    let mut counts = Vec::new();
    let mut completed = 0;
    for pass in 0..5 {
        // Insert a full recovery interval of busy items before the old tail.
        // Recovery must not move those arrivals into the current pass.
        if pass > 0 {
            for i in 0..32 {
                let id = format!("late-{pass}-{i:03}");
                publish_snapshot(&session, &id).await;
                session.delete_snapshot(&id, "tenant").await.unwrap();
                guards.push(
                    session
                        .hold_artifact_deletion_for_test(&artifact(&id))
                        .unwrap(),
                );
            }
        }
        svc.0.state.lock().await.set_recovery(true);
        drop(svc.0.recovered_state().await.unwrap());
        for _ in 0..2 {
            completed += svc.collect_snapshots().await.unwrap();
            counts.push(snapshot(&session, "input").await.references.len());
        }
    }
    println!("maintenance_combined_recovery references={counts:?} physical={completed}");
    assert_eq!(counts, [65, 65, 65, 65, 64, 64, 64, 64, 64, 64]);
    assert_eq!(completed, 1);
    assert!(matches!(
        session.get_snapshot("z-free").await,
        Err(adx_core::Error::NotFound)
    ));
    assert!(snapshot(&session, "active-000").await.collectable());
}

async fn detached_clone(session: &Session) -> EnvironmentRecord {
    publish_snapshot(session, "source").await;
    let owner = reserve_restore(session, "source", "clone").await;
    pause_restored(session, owner, "local").await;
    session.get("clone").await.unwrap().effective_record()
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn snapshot_retirement_detached_clone_can_retire_after_source_removal() -> Result<()> {
    let (_redis, session) = fixture().await;
    let mut record = deleted(detached_clone(&session).await);
    let (rpc, backend) = gc_service(&session).await;
    register_live(&rpc).await;
    rpc.collect_snapshots().await?;
    assert!(snapshot(&session, "source").await.references.is_empty());
    session.delete_snapshot("source", "tenant").await?;
    assert_eq!(rpc.collect_snapshots().await?, 1);
    assert_eq!(backend.count(), 1);
    assert_eq!(session.get_snapshot("source").await, Err(Error::NotFound));
    record.checkpoint = None;
    rpc.commit(record, "boot".into()).await?;
    assert!(matches!(session.get("clone").await, Err(Error::NotFound)));
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn snapshot_retirement_reuses_only_the_committed_foreign_checkpoint() -> Result<()> {
    let (redis, session) = fixture().await;
    publish_snapshot(&session, "origin").await;
    let stored = reserve_restore(&session, "origin", "copied").await;
    let mut r = running(&session, stored).await;
    let source = snapshot(&session, "origin").await;
    let mut cp = adx_core::RestorePoint {
        mode: adx_core::checkpoint::CaptureMode::Full,
        origin: Some(source.origin()?),
        id: "copy".into(),
        supports_source_ip_control: false,
        recovery_profile: Default::default(),
        artifact: source.artifact,
        expires_at_unix_seconds: None,
        source_runtime_id: source.source_runtime_id,
    };
    r.revision += 1;
    r.checkpoint = Some(cp.clone());
    assert_eq!(session.commit(r.clone()).await, Err(Error::Conflict));
    cp.artifact = artifact("copy");
    r.checkpoint = Some(cp.clone());
    session.commit(r.clone()).await?;
    let (rpc, backend) = gc_service(&session).await;
    rpc.collect_snapshots().await?;
    session.delete_snapshot("origin", "tenant").await?;
    assert_eq!(rpc.collect_snapshots().await?, 1);
    assert_eq!(backend.count(), 1);
    assert_eq!(session.get_snapshot("origin").await, Err(Error::NotFound));

    // Handover trusts only the exact copy in the committed Environment.
    let session = redis.store().await.begin(1).await?;
    let _recovered = gc_service(&session).await;
    r.revision += 1;
    session.commit(r.clone()).await?;
    r.revision += 1;
    let mut changed_origin = cp.clone();
    changed_origin.source_runtime_id = "seed-1-r2".into();
    changed_origin.origin.as_mut().unwrap().runtime_id = changed_origin.source_runtime_id.clone();
    for changed in [
        adx_core::RestorePoint {
            mode: adx_core::checkpoint::CaptureMode::Full,
            artifact: artifact("other"),
            ..cp.clone()
        },
        adx_core::RestorePoint {
            mode: adx_core::checkpoint::CaptureMode::Full,
            id: "other".into(),
            ..cp.clone()
        },
        changed_origin,
    ] {
        r.checkpoint = Some(changed);
        assert_eq!(session.commit(r.clone()).await, Err(Error::NotFound));
    }
    cp.origin = None;
    cp.source_runtime_id = r.runtime.id.clone();
    cp.artifact = artifact("independent");
    cp.id = "independent".into();
    r.checkpoint = Some(cp);
    session.commit(r).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn snapshot_retirement_races_first_foreign_checkpoint_submission() -> Result<()> {
    let (_redis, session) = fixture().await;
    let mut r = detached_clone(&session).await;
    let (rpc, backend) = gc_service(&session).await;
    rpc.collect_snapshots().await?;
    let source = session.delete_snapshot("source", "tenant").await?;
    let cp = r.checkpoint.as_mut().unwrap();
    cp.origin = Some(source.origin()?);
    cp.source_runtime_id = source.source_runtime_id;
    cp.artifact = artifact("copy");
    r.revision += 1;

    // Only a copy accepted before GC can be reused afterwards.
    let (gc, commit) = tokio::join!(rpc.collect_snapshots(), session.commit(r.clone()));
    assert_eq!(gc?, 1);
    assert_eq!(backend.count(), 1);
    r.revision += 1;
    match commit {
        Ok(_) => {
            session.commit(r).await?;
        }
        Err(Error::NotFound) => assert_eq!(session.commit(r).await, Err(Error::NotFound)),
        Err(error) => return Err(error),
    }
    Ok(())
}
