//! Candidate enumeration is independent of the scheduler State mutex.
use super::*;

async fn fixture() -> (cancellation_test_redis::Redis, CoordinatorRpc) {
    let redis = cancellation_test_redis::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    session
        .register_session(
            Node {
                id: "node".into(),
                capacity: serde_json::from_value(serde_json::json!({
                    "cpu_millis":100,"memory_bytes":128,"disk_bytes":0
                }))
                .unwrap(),
                available: true,
                labels: Default::default(),
                devices: vec![],
                runtime_classes: vec!["runsc".into()],
            },
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let rpc = CoordinatorRpc::new(
        session,
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
        "spec":{"id":"candidate","tenant_id":"tenant","image":"image",
            "runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
        "assignment":{"environment_id":"candidate","node_id":"node","shard_id":0,
            "generation":1,"devices":[]},"creation_generation":1,"result":null,
        "resume":{"operation_id":"wake","local_rejected":false},
        "recovery":{"source":{"environment_id":"candidate","node_id":"node","shard_id":0,"generation":1,"devices":[]},"pending":true}
    }))
    .unwrap();
    rpc.0
        .lifecycle
        .environments
        .insert("candidate".into(), stored);
    (redis, rpc)
}

#[tokio::test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
async fn maintenance_scan_progresses_with_state_held() {
    let (_redis, rpc) = fixture().await;
    let state = rpc.0.state.lock().await;
    for cursor in [
        Cursor::RecoveryAdmission,
        Cursor::RecoveryExecution,
        Cursor::Resume,
    ] {
        let candidates = tokio::time::timeout(
            Duration::from_millis(200),
            rpc.maintenance_candidates(
                cursor,
                state.session.epoch(),
                state.recovery_generation,
                |_| true,
            ),
        )
        .await
        .expect("catalog scans must not wait for State")
        .unwrap();
        if matches!(cursor, Cursor::RecoveryAdmission) {
            assert!(candidates.is_empty());
        } else {
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].spec.id, "candidate");
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
async fn maintenance_scan_rejects_recovery_aba_during_filtering() {
    let (_redis, rpc) = fixture().await;
    let (epoch, generation) = {
        let state = rpc.0.state.lock().await;
        (state.session.epoch(), state.recovery_generation)
    };
    let result = rpc
        .maintenance_candidates(Cursor::Resume, epoch, generation, |_| {
            // A filter must run outside State.
            let mut state = rpc.0.state.try_lock().unwrap();
            state.set_recovery(true);
            state.set_recovery(false);
            true
        })
        .await;
    assert!(matches!(result, Err(Error::Conflict)));
}

#[tokio::test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
async fn maintenance_no_match_stops_at_scan_budget_with_state_held() {
    let (_redis, rpc) = fixture().await;
    let template = rpc.0.lifecycle.environments.get("candidate").unwrap();
    for index in 0..100_000 {
        let mut stored = (*template).clone();
        let id = format!("other-{index}");
        stored.spec.id = id.clone();
        stored.assignment.environment_id = id.clone();
        rpc.0.lifecycle.environments.insert(id, stored);
    }
    let state = rpc.0.state.lock().await;
    let mut visited = 0;
    let candidates = tokio::time::timeout(
        Duration::from_secs(10),
        rpc.maintenance_candidates(
            Cursor::Resume,
            state.session.epoch(),
            state.recovery_generation,
            |_| {
                visited += 1;
                false
            },
        ),
    )
    .await
    .expect("even a sparse full round must not wait for State")
    .unwrap();
    assert!(candidates.is_empty());
    assert!(
        visited <= 128,
        "examined {visited} records in one maintenance round"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
async fn scanned_candidates_remain_subject_to_commit_identity_fences() {
    for change in 0..3 {
        let (_redis, rpc) = fixture().await;
        let (epoch, generation) = {
            let state = rpc.0.state.lock().await;
            (state.session.epoch(), state.recovery_generation)
        };
        let candidates = rpc
            .maintenance_candidates(Cursor::RecoveryExecution, epoch, generation, |_| true)
            .await
            .unwrap();
        let mut state = rpc.0.state.lock().await;
        let evidence =
            create_recovery::ReconciliationEvidence::capture(&state, "candidate").unwrap();
        assert!(Arc::ptr_eq(
            &state.lifecycle.environments.get("candidate").unwrap(),
            &candidates[0]
        ));
        assert!(evidence.valid(&state, "candidate", None));
        match change {
            0 => {
                state.set_recovery(true);
                state.set_recovery(false);
            }
            1 => {
                state
                    .nodes
                    .get_mut("node")
                    .unwrap()
                    .session
                    .as_mut()
                    .unwrap()
                    .id = "replacement".into();
            }
            _ => {
                let mut replacement = (*candidates[0]).clone();
                replacement.assignment.generation += 1;
                state
                    .lifecycle
                    .environments
                    .insert("candidate".into(), replacement);
            }
        }
        assert!(
            !evidence.valid(&state, "candidate", None),
            "scanning cannot bypass the existing commit authority fence"
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; author scale acceptance"]
async fn maintenance_scale_zero_sparse_dense_and_skewed_converge() {
    let (_redis, rpc) = fixture().await;
    let template = rpc.0.lifecycle.environments.get("candidate").unwrap();
    rpc.0.lifecycle.environments.remove("candidate");
    let (epoch, generation) = {
        let state = rpc.0.state.lock().await;
        (state.session.epoch(), state.recovery_generation)
    };
    for (name, pending, eligible_stride, skewed) in [
        ("zero", 0usize, 1usize, false),
        ("sparse", 10, 1, false),
        ("dense", 100_000, 1, false),
        ("skewed", 100_000, 10_000, true),
    ] {
        let mut records = BTreeMap::new();
        for index in 0..100_000 {
            let mut stored = (*template).clone();
            let id = format!("work-{index:06}");
            stored.spec.id = id.clone();
            stored.assignment.environment_id = id.clone();
            stored.assignment.node_id = format!("node-{}", if skewed { 0 } else { index % 1000 });
            stored.recovery = None;
            if index >= pending {
                stored.resume = None;
            }
            records.insert(id, stored);
        }
        rpc.0.lifecycle.environments.replace(records);
        rpc.0.lifecycle.environments.reset_scan(Cursor::Resume);
        let start = std::time::Instant::now();
        let mut examined_total = 0;
        let mut completed = BTreeSet::new();
        let mut max_examined = 0;
        let mut max_selected = 0;
        let mut rounds = 0;
        let expected = pending.div_ceil(eligible_stride);
        // Even noneligible indexed entries end a pass and retain their cursor.
        for _ in 0..7000 {
            let mut examined = 0;
            let selected = rpc
                .maintenance_candidates(Cursor::Resume, epoch, generation, |record| {
                    examined += 1;
                    let n: usize = record
                        .spec
                        .id
                        .strip_prefix("work-")
                        .unwrap()
                        .parse()
                        .unwrap();
                    n.is_multiple_of(eligible_stride)
                })
                .await
                .unwrap();
            assert!(examined <= EXAMINED_PER_ROUND);
            assert!(selected.len() <= SELECTED_PER_ROUND);
            max_examined = max_examined.max(examined);
            max_selected = max_selected.max(selected.len());
            examined_total += examined;
            rounds += 1;
            for record in selected {
                assert!(
                    completed.insert(record.spec.id.clone()),
                    "duplicate completion"
                );
                rpc.0
                    .lifecycle
                    .environments
                    .update(&record.spec.id, |current| {
                        Arc::make_mut(current.unwrap()).resume = None;
                    });
            }
            if completed.len() == expected {
                break;
            }
        }
        assert_eq!(completed.len(), expected, "pending work must converge");
        println!("maintenance_scale workload={name} records=100000 nodes={} rounds={rounds} examined_total={examined_total} max_examined={max_examined} max_selected={max_selected} completed={} remaining_eligible=0 elapsed_us={}", if skewed {1} else {1000}, completed.len(), start.elapsed().as_micros());
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; author scale acceptance"]
async fn maintenance_pending_index_updates_and_rebuilds_with_publication() {
    let (_redis, rpc) = fixture().await;
    let original = rpc.0.lifecycle.environments.get("candidate").unwrap();
    let (epoch, generation) = {
        let state = rpc.0.state.lock().await;
        (state.session.epoch(), state.recovery_generation)
    };
    let selected = rpc
        .maintenance_candidates(Cursor::Resume, epoch, generation, |_| true)
        .await
        .unwrap();
    assert_eq!(selected.len(), 1);
    rpc.0.lifecycle.environments.update("candidate", |current| {
        Arc::make_mut(current.unwrap()).resume = None;
    });
    rpc.0.lifecycle.environments.reset_scan(Cursor::Resume);
    assert!(rpc
        .maintenance_candidates(Cursor::Resume, epoch, generation, |_| true)
        .await
        .unwrap()
        .is_empty());
    rpc.0
        .lifecycle
        .environments
        .replace(BTreeMap::from([("candidate".into(), (*original).clone())]));
    rpc.0.lifecycle.environments.reset_scan(Cursor::Resume);
    let selected = rpc
        .maintenance_candidates(Cursor::Resume, epoch, generation, |_| true)
        .await
        .unwrap();
    assert_eq!(selected.len(), 1);
    // Equal payload mutation can replace an Arc. Pending and primary catalogs
    // must still expose the same handle to existing result-application fences.
    rpc.0.lifecycle.environments.update("candidate", |current| {
        let _ = Arc::make_mut(current.unwrap());
    });
    rpc.0.lifecycle.environments.reset_scan(Cursor::Resume);
    let selected = rpc
        .maintenance_candidates(Cursor::Resume, epoch, generation, |_| true)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(
        &selected[0],
        &rpc.0.lifecycle.environments.get("candidate").unwrap()
    ));
    rpc.0.lifecycle.environments.remove("candidate");
    rpc.0.lifecycle.environments.reset_scan(Cursor::Resume);
    assert!(rpc
        .maintenance_candidates(Cursor::Resume, epoch, generation, |_| true)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis; author maintenance acceptance"]
async fn maintenance_retirement_lost_reply_recovers_members_ledger_and_business_counters() {
    use super::super::node_failure_tests::{redis_proxy::Proxy, report};
    let rig = cancellation_test_redis::Redis::new().await;
    let proxy = Proxy::new(&rig.url).await;
    let store = crate::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(10))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    session
        .register_session(
            Node::try_from(report("node")).unwrap(),
            "127.0.0.1:9000".into(),
            "127.0.0.1:9001".into(),
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"retiring","tenant_id":"tenant","image":"image","runtime_class":"runc","priority":0,
        "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap();
    let assignment = adx_core::Assignment {
        environment_id: spec.id.clone(),
        node_id: "node".into(),
        shard_id: 0,
        generation: session.next_generation().unwrap(),
        devices: vec![],
    };
    let stored = session.reserve(spec, assignment).await.unwrap();
    let mut record = stored.effective_record();
    record.state = EnvironmentState::Running;
    record.runtime.control_token_hash = Some([1; 32]);
    record.revision = 2;
    record.runtime.ip = Some("10.0.0.2".parse().unwrap());
    session.commit(record).await.unwrap();
    session.invalidate_node("node", "boot").await.unwrap();
    let counters = session.reconcile_business_counters().await.unwrap();
    let candidate = Arc::new(session.get("retiring").await.unwrap());
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    proxy.hold_matching_response(b"local cleanup_cursor=12");
    let pending = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.collect_failed(Duration::ZERO).await }
    });
    tokio::time::timeout(Duration::from_secs(3), proxy.gate.reached.notified())
        .await
        .unwrap();
    let observer = rig.store().await;
    // Redis executed the delete; only the response is held.
    assert!(observer
        .read_snapshot()
        .await
        .unwrap()
        .environments
        .is_empty());
    let start = std::time::Instant::now();
    let state = tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
        .await
        .expect("retirement Redis wait retained State");
    let wait = start.elapsed().as_micros();
    assert!(state.lifecycle.environments.contains_key("retiring"));
    drop(state);
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    proxy.release();
    let state = rpc.0.recovered_state().await.unwrap();
    assert!(!state.lifecycle.environments.contains_key("retiring"));
    assert!(!state.specs.contains_key("retiring"));
    assert!(state.scheduler.snapshot().environments().is_empty());
    drop(state);
    assert!(session
        .node_member_page("node", None, 256)
        .await
        .unwrap()
        .is_empty());
    assert!(session.checkpoint_cleanups().await.unwrap().is_empty());
    assert_eq!(
        session.reconcile_business_counters().await.unwrap(),
        counters
    );
    let replacement = observer.begin(1).await.unwrap();
    let restarted = CoordinatorRpc::new(
        replacement.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(restarted.collect_failed(Duration::ZERO).await.unwrap(), 0);
    assert_eq!(
        replacement.reconcile_business_counters().await.unwrap(),
        counters
    );
    assert!(session
        .retire_invalidated_failed(&candidate, u64::MAX)
        .await
        .is_err());
    println!("maintenance_lost_reply state_wait_us={wait} durable_deleted=1 members=0 ledger=0 retained=0 counters_unchanged=true restarted_epoch={}",replacement.epoch());
}

#[tokio::test]
#[ignore = "requires isolated Redis; author maintenance acceptance"]
async fn maintenance_resume_joins_slow_metadata_before_advancing_its_round() {
    let (redis, rpc) = fixture().await;
    let session = rpc.0.session.clone();
    let template = rpc.0.lifecycle.environments.get("candidate").unwrap();
    let stored = session
        .reserve(template.spec.clone(), template.assignment.clone())
        .await
        .unwrap();
    let mut record = stored.effective_record();
    record.state = EnvironmentState::Running;
    record.runtime.control_token_hash = Some([1; 32]);
    record.revision = 1;
    record.runtime.ip = Some("10.0.0.2".parse().unwrap());
    session.commit(record.clone()).await.unwrap();
    record.state = EnvironmentState::Paused;
    record.revision = 2;
    record.runtime.ip = None;
    record.resources_held = false;
    record.checkpoint = Some(adx_core::RestorePoint {
        mode: adx_core::checkpoint::CaptureMode::Full,
        origin: None,
        supports_source_ip_control: false,
        recovery_profile: Default::default(),
        id: "pause".into(),
        artifact: adx_core::CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: "/checkpoints/resume-budget".into(),
            size_bytes: 1,
        },
        expires_at_unix_seconds: None,
        source_runtime_id: record.runtime.id.clone(),
    });
    session.commit(record).await.unwrap();
    let current = session
        .request_resume("candidate", recovery::now().unwrap())
        .await
        .unwrap();
    rpc.0.state.lock().await.remember_environment(current);
    let mut control = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: String = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(1500)
        .arg("ALL")
        .query_async(&mut control)
        .await
        .unwrap();
    let pending = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.resume_pending().await }
    });
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        !pending.is_finished(),
        "a maintenance round abandoned a still-running metadata mutation after the caller timeout"
    );
    let start = std::time::Instant::now();
    drop(
        tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
            .await
            .expect("slow resume metadata retained State"),
    );
    let wait = start.elapsed().as_micros();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        0
    );
    assert!(session.get("candidate").await.unwrap().resume.is_some());
    println!("maintenance_resume_join state_wait_us={wait} round_joined_metadata=true pending_intent_retained=true");
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_followup_resume_skips_removed_ids_and_rebuilt_directory() {
    let (_redis, rpc) = fixture().await;
    let catalog = &rpc.0.lifecycle.environments;
    let template = catalog.get("candidate").unwrap();
    let view = rpc.0.lifecycle.recovery_view().unwrap();
    let page = || rpc.maintenance_candidates(Cursor::Resume, view.epoch, view.generation, |_| true);
    for rebuild in [false, true] {
        let count = if rebuild { 100_000 } else { 1024 };
        let mut records = BTreeMap::new();
        for n in 0..count {
            let mut v = (*template).clone();
            let id = format!("old-{n}");
            v.spec.id = id.clone();
            v.assignment.environment_id = id.clone();
            records.insert(id, v);
        }
        catalog.replace(records);
        assert_eq!(page().await.unwrap().len(), SELECTED_PER_ROUND);
        if rebuild {
            catalog.replace(BTreeMap::from([("candidate".into(), (*template).clone())]));
        } else {
            for n in 0..count {
                catalog.remove(&format!("old-{n}"));
            }
            catalog.insert("candidate".into(), (*template).clone());
        }
        let mut found = Vec::new();
        for round in 1..=2 {
            found = page().await.unwrap();
            if !found.is_empty() {
                println!("maintenance_followup_resume rebuild={rebuild} removed={count} first_fresh_round={round}");
                break;
            }
        }
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].spec.id, "candidate");
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_combined_directory_rebuild_preserves_unvisited_tail() {
    let (_redis, rpc) = fixture().await;
    let catalog = &rpc.0.lifecycle.environments;
    let template = catalog.get("candidate").unwrap();
    let view = rpc.0.lifecycle.recovery_view().unwrap();
    let mut records = BTreeMap::new();
    for i in 0..1024 {
        let mut v = (*template).clone();
        let id = format!("waiting-{i:04}");
        v.spec.id = id.clone();
        v.assignment.environment_id = id.clone();
        records.insert(id, v);
    }
    let mut visited = BTreeSet::new();
    for _ in 0..16 {
        catalog.replace(records.clone());
        rpc.maintenance_candidates(Cursor::Resume, view.epoch, view.generation, |v| {
            visited.insert(v.spec.id.clone());
            false
        })
        .await
        .unwrap();
        if visited.len() == records.len() {
            break;
        }
    }
    println!(
        "maintenance_combined_rebuild eligible={} visited={}",
        records.len(),
        visited.len()
    );
    assert_eq!(visited.len(), records.len());
}
