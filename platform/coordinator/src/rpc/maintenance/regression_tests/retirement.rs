use super::*;

async fn dormant_restore(session: &Session, source: &str) {
    publish_snapshot(session, source).await;
    let old = reserve_restore(session, source, "sleeping").await;
    pause_restored(session, old, "sleeping").await;
    session.invalidate_node("node", "boot").await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_deleted_restore_finishes_after_caller_cancellation() {
    let (_redis, session) = fixture().await;
    let deleted = restore_deletion(&session, "seed-snapshot", "restore").await;
    let mut other = running(&session, reserve(&session, spec("other")).await).await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
    let writer = session.hold_snapshot_write_for_test("seed-snapshot").await;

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
            let released = !snapshot(&session, "seed-snapshot")
                .await
                .references
                .contains(&pin("restore"));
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
#[ignore = "requires isolated Redis"]
async fn maintenance_saturated_restore_deletions_leave_other_commits_capacity() {
    // Fill the former shared queue completely. Distinct Snapshot writers let
    // cleanup finish deterministically without unrelated Snapshot CAS contention.
    const BLOCKED: usize = 512;
    let (_redis, session) = fixture().await;
    let mut deletions = Vec::new();
    for index in 0..=BLOCKED {
        let id = format!("blocked-{index:04}");
        let deleted = restore_deletion(&session, &id, &id).await;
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
        assert!(snapshot(&session, &id).await.references.is_empty());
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

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_dormant_delete_waits_for_snapshot_outside_state() {
    let (_redis, session) = fixture().await;
    dormant_restore(&session, "dormant-source").await;
    assert!(Session::retirable(&session.get("sleeping").await.unwrap()));
    let service = rpc(&session).await;
    let writer = session.hold_snapshot_write_for_test("dormant-source").await;
    let deleting = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .retire_dormant(pb::RetireDormantRequest {
                    environment_id: "sleeping".into(),
                    caller: caller(),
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
    assert!(snapshot(&session, "dormant-source")
        .await
        .references
        .is_empty());
    assert!(
        free,
        "dormant deletion blocked the scheduler while waiting on a Snapshot"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_repair_receipt_finishes_missing_local_apply() {
    let (_redis, session) = fixture().await;
    let deleted = restore_deletion(&session, "source", "interrupted").await;
    let rpc = rpc(&session).await;
    register_live(&rpc).await;

    // Simulate the first attempt stopping just after its durable commit.
    session.commit(deleted.clone()).await.unwrap();
    assert!(rpc.0.lifecycle.environments.get("interrupted").is_some());
    assert_eq!(
        rpc.commit(deleted.clone(), "boot".into()).await.unwrap(),
        deleted
    );
    assert!(snapshot(&session, "source").await.references.is_empty());
    let state = rpc.0.state.lock().await;
    assert!(!state.lifecycle.environments.contains_key("interrupted"));
    assert!(!state
        .scheduler
        .snapshot()
        .environments()
        .contains_key("interrupted"));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_repair_delete_replay_against_queued_recreate() {
    use pb::snapshot_service_server::SnapshotService;

    let (_redis, session) = fixture().await;
    let old = restore_deletion(&session, "source", "reused").await;
    let (rpc, reclaimer) = gc_service(&session).await;
    register_live(&rpc).await;
    rpc.commit(old.clone(), "boot".into()).await.unwrap();
    assert!(snapshot(&session, "source").await.references.is_empty());
    let create = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            rpc.create_from_request(pb::CreateEnvironmentRequest {
                spec: Some(restore_spec("source", "reused").into()),
                schedule_timeout_seconds: 5,
                create_timeout_seconds: 10,
                request_id: "fresh-create".into(),
                caller: caller(),
                ..Default::default()
            })
            .await
        }
    });
    wait_for_enqueue(&rpc, "reused", &create).await;
    assert!(snapshot(&session, "source")
        .await
        .references
        .contains(&pin("reused")));
    assert!(matches!(session.get("reused").await, Err(Error::NotFound)));
    // The old node retries after losing the ACK. Its receipt is valid, but
    // the same Restore key now belongs to the queued replacement.
    let replay = rpc.commit(old.clone(), "boot".into()).await;
    drop(rpc.0.recovered_state().await.unwrap());
    let mut req = Request::new(pb::DeleteSnapshotRequest {
        id: "source".into(),
        caller: caller(),
    });
    req.metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    let delete = rpc.delete_snapshot(req).await.map(|_| ());
    let gc = rpc.collect_snapshots().await;
    let final_state = snapshot(&session, "source").await.state;
    let removes = reclaimer.count();
    let pending_after = rpc.0.state.lock().await.scheduler.pending(0).unwrap();
    assert_eq!(replay.unwrap(), old);
    assert_eq!(delete.unwrap_err().code(), tonic::Code::FailedPrecondition);
    assert_eq!(gc.unwrap(), 0);
    assert_eq!(removes, 0);
    assert_eq!(final_state, adx_core::snapshots::SnapshotState::Ready);
    assert!(snapshot(&session, "source")
        .await
        .references
        .contains(&pin("reused")));
    assert_eq!(pending_after, 1);
    assert!(!create.is_finished());
    create.abort();
    assert!(create.await.unwrap_err().is_cancelled());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_quota_retirement_matches_recovery_with_and_without_release_error() {
    for block in [false, true] {
        let (redis, session) = fixture().await;
        dormant_restore(&session, "quota-source").await;
        let rpc = rpc(&session).await;
        if block {
            set_release_conflict(&redis, "quota-source", true).await;
        }
        let result = rpc
            .retire_dormant(pb::RetireDormantRequest {
                environment_id: "sleeping".into(),
                caller: caller(),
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
        if block {
            set_release_conflict(&redis, "quota-source", false).await;
        }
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
            let mut control = connection(&redis).await;
            async fn hmgets(c: &mut MultiplexedConnection) -> u64 {
                let s: String = redis::cmd("INFO")
                    .arg("commandstats")
                    .query_async(c)
                    .await
                    .unwrap();
                s.lines()
                    .find_map(|line| line.strip_prefix("cmdstat_hmget:calls="))
                    .map(|v| v.split(',').next().unwrap().parse().unwrap())
                    .unwrap_or_default()
            }
            let mut rounds = Vec::new();
            for _ in 0..8 {
                let start = hmgets(&mut control).await;
                let n = rpc.collect_failed(Duration::ZERO).await.unwrap();
                rounds.push((hmgets(&mut control).await - start, n));
            }
            println!(
                "maintenance_quota_failed_since={:?} hmget_completed={rounds:?}",
                stored.failed_since_unix_seconds
            );
            assert_eq!(session.get("sleeping").await.unwrap(), stored);
            assert_eq!(rounds, [(0, 0); 8], "a quota failure cannot age into GC");
            rpc.0.state.lock().await.set_recovery(true);
            drop(rpc.0.recovered_state().await.unwrap());
            assert_eq!(catalog.observation_summary().states, before);
            let start = hmgets(&mut control).await;
            assert_eq!(rpc.collect_failed(Duration::ZERO).await.unwrap(), 0);
            assert_eq!(
                hmgets(&mut control).await,
                start,
                "recovery re-indexed a quota failure"
            );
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
        let after = snapshot(&session, "quota-source").await;
        let page = session.snapshot_restore_page().await.unwrap();
        assert!(recovered);
        assert!(
            after.references.is_empty(),
            "quota retirement left a permanently retained pin"
        );
        assert!(page.is_empty());
        assert_eq!(session.get("sleeping").await.unwrap(), stored);
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_stale_confirmed_delete() {
    let (_redis, session) = fixture().await;
    let deleted = deleted(running(&session, reserve(&session, spec("gone")).await).await);
    let rpc = rpc(&session).await;
    register_live(&rpc).await;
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
