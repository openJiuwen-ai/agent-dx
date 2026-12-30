use super::*;
use adx_core::snapshot_preparation::PreparationState;
use MaintenanceWork::{Artifacts, SnapshotPreparations, VolumeReferences};

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_bad_artifacts_do_not_stall_valid_neighbors() {
    for (bad, valid) in [(b"{malformed".as_slice(), 15), (&[255u8], 20)] {
        let (redis, session) = fixture().await;
        let (service, removed) = gc_service(&session).await;
        let key = "shared:aaa";
        session
            .seed_maintenance_record_for_test(Artifacts, key, "{}")
            .await
            .unwrap();
        // The normal fixture accepts only strings. Write the exact bytes to Redis.
        let mut c = connection(&redis).await;
        redis::cmd("HSET")
            .arg("adx:{test}:control:v1:artifacts")
            .arg(key)
            .arg(bad)
            .query_async::<usize>(&mut c)
            .await
            .unwrap();
        for i in 0..valid {
            seed_artifact(&session, &artifact(&format!("valid-{i}"))).await;
        }
        assert!(service.collect_shared_artifacts().await.is_err());
        assert_eq!(removed.count(), 15);
        if valid > 15 {
            assert_eq!(
                service.collect_shared_artifacts().await.unwrap(),
                valid - 15
            );
        }
        let left = session
            .maintenance_page(Artifacts, &mut None)
            .await
            .unwrap();
        assert_eq!(left, [(key.as_bytes().to_vec(), Some(bad.to_vec()))]);
        assert_eq!(removed.count(), valid);
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_bad_templates_do_not_stall_valid_neighbors() {
    for bad in ["{malformed", ""] {
        let (_redis, session) = fixture().await;
        let rpc = rpc(&session).await;
        let key = "00000000-0000-4000-8000-000000000000";
        session
            .seed_maintenance_record_for_test(SnapshotPreparations, key, bad)
            .await
            .unwrap();
        for index in 0..15 {
            let (template, _) = session
                .register_snapshot_preparation(
                    "tenant",
                    &format!("valid-{index}"),
                    spec("x").resources,
                )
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

        let left = session
            .maintenance_page(SnapshotPreparations, &mut None)
            .await
            .unwrap();
        assert_eq!(
            left,
            [(key.as_bytes().to_vec(), Some(bad.as_bytes().to_vec()))]
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_checkpoint_page_isolates_bad_task() {
    use MaintenanceWork::CheckpointCleanups;
    let (_redis, session) = fixture().await;
    let (service, reclaimer) = gc_service(&session).await;
    let task = |i: usize| {
        let id = format!("item-{i:02}");
        adx_core::CheckpointCleanup {
            batch: 0,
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
    let before = reclaimer.count();
    let retained = session
        .maintenance_page(CheckpointCleanups, &mut None)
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
    let after = reclaimer.count();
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
#[ignore = "requires isolated Redis"]
async fn maintenance_repair_volume_malformed_page() {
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
        let record = running(&session, reserve(&session, spec(&id)).await).await;
        session.commit(deleted(record)).await.unwrap();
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
        .maintenance_page(VolumeReferences, &mut None)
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
        .maintenance_page(VolumeReferences, &mut None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_mismatched_artifact() {
    let (_redis, session) = fixture().await;
    let (service, reclaimer) = gc_service(&session).await;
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
            .maintenance_page(Artifacts, &mut None)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(reclaimer.count(), 0);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_busy_preparation() {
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
#[ignore = "requires isolated Redis"]
async fn maintenance_counter_audit_skips_unchanged_summary_and_rechecks_writes() {
    let (_redis, session) = fixture().await;
    let mut revision = None;
    assert!(session.audit_business_changes(&mut revision).await.unwrap());
    assert!(!session.audit_business_changes(&mut revision).await.unwrap());
    shared_owner(&session, "counter-owner").await;
    assert!(session.audit_business_changes(&mut revision).await.unwrap());
    assert!(!session.audit_business_changes(&mut revision).await.unwrap());
    assert_eq!(
        session.business_counters().await.unwrap(),
        session.reconcile_business_counters().await.unwrap()
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_idle_templates_and_active_volumes_stay_out_after_restart() {
    let (redis, session) = fixture().await;
    let (template, _) = session
        .register_snapshot_preparation("tenant", "idle", spec("seed").resources)
        .await
        .unwrap();
    assert!(session
        .maintenance_page(SnapshotPreparations, &mut None)
        .await
        .unwrap()
        .is_empty());
    for active in [true, false] {
        session.seed_maintenance_record_for_test(VolumeReferences,if active {"live"} else {"retired"},&serde_json::json!({"tenant_id":"tenant","request_digest":"digest","volumes":[],"active":active}).to_string()).await.unwrap();
    }
    let next = redis.store().await.begin(1).await.unwrap();
    assert!(next
        .maintenance_page(SnapshotPreparations, &mut None)
        .await
        .unwrap()
        .is_empty());
    let volume = next
        .maintenance_page(VolumeReferences, &mut None)
        .await
        .unwrap();
    assert_eq!(volume.len(), 1);
    assert_eq!(volume[0].0, b"retired");
    next.update_snapshot_template(&template.id, |record| {
        record.deleted = true;
        record.preparation.state = adx_core::snapshot_preparation::PreparationState::Failed;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        next.maintenance_page(SnapshotPreparations, &mut None)
            .await
            .unwrap()
            .len(),
        1
    );
}
