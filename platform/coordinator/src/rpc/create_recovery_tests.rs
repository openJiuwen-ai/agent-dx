use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn delayed_retry_and_discard_leave_state_available_and_reject_replacement() {
    for discard in [false, true] {
        let redis = cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        let node = Node {
            id: "node".into(),
            capacity: serde_json::from_value(serde_json::json!({
                "cpu_millis":100,"memory_bytes":128,"disk_bytes":0
            }))
            .unwrap(),
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        session
            .register_session(
                node,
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
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"delayed-retry", "tenant_id":"tenant", "image":"image",
            "runtime_class":"runsc", "priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        let assignment = adx_core::Assignment {
            environment_id: spec.id.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let initial = StoredEnvironment {
            creation_generation: 1,
            creation: None,
            last_interruption: None,
            volume_execution: None,
            resume: None,
            failed_since_unix_seconds: None,
            recovery: None,
            invalidated: false,
            spec: spec.clone(),
            assignment: assignment.clone(),
            result: None,
        };
        {
            let mut state = rpc.0.state.lock().await;
            state.remember_environment(initial.clone());
            state.live.insert(
                "node".into(),
                LiveNode {
                    expired: false,
                    session: "boot".into(),
                    sequence: 1,
                    last_seen: tokio::time::Instant::now(),
                    inspected: true,
                    report: pb::RegisterNodeRequest::default(),
                    create_channel: Default::default(),
                },
            );
        }
        let client = redis::Client::open(redis.url.as_str()).unwrap();
        let mut control = client.get_multiplexed_async_connection().await.unwrap();
        let _: String = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(400)
            .arg("ALL")
            .query_async(&mut control)
            .await
            .unwrap();
        let recovering = tokio::spawn({
            let rpc = rpc.clone();
            let spec = spec.clone();
            async move {
                if discard {
                    rpc.discard_unconfirmed(&spec).await;
                    Ok(())
                } else {
                    rpc.retry_initial(&spec.id, &assignment).await
                }
            }
        });
        tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                assert!(
                    !recovering.is_finished(),
                    "operation exited before pending Redis read"
                );
                let publication = rpc.create_lock(format!("publication:{}", spec.id));
                if publication.try_lock().is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("operation must hold publication while Redis is paused");
        assert!(!recovering.is_finished(), "Redis read must still be paused");
        {
            let mut state = tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
                .await
                .expect("unrelated state operations must progress during Redis I/O");
            let evidence = ReconciliationEvidence::capture(&state, &spec.id).unwrap();
            let live = state.live.get_mut("node").unwrap();
            live.last_seen = tokio::time::Instant::now();
            live.sequence += 1;
            assert!(
                evidence.valid(&state, &spec.id, None),
                "heartbeat progress is allowed"
            );
            state.live.get_mut("node").unwrap().expired = true;
            assert!(
                !evidence.valid(&state, &spec.id, None),
                "expired worker fences old reads"
            );
            state.live.get_mut("node").unwrap().expired = false;
            state.live.get_mut("node").unwrap().session = "replacement".into();
            assert!(
                !evidence.valid(&state, &spec.id, None),
                "worker session fences old reads"
            );
            state.live.get_mut("node").unwrap().session = "boot".into();
            state.set_recovery(true);
            state.set_recovery(false);
            assert!(
                !evidence.valid(&state, &spec.id, None),
                "recovery ABA fences old reads"
            );
            // Simulate deletion/recreation while the old durable read is pending.
            let before_recreate = ReconciliationEvidence::capture(&state, &spec.id).unwrap();
            state.lifecycle.environments.remove(&spec.id);
            let mut replacement = initial;
            replacement.creation_generation = 2;
            replacement.assignment.generation = 2;
            state.remember_environment(replacement);
            assert!(!before_recreate.valid(&state, &spec.id, None));
            state.specs.insert("unrelated-create".into(), spec.clone());
        }
        let _ = recovering.await.unwrap();
        let state = rpc.0.state.lock().await;
        assert_eq!(
            state
                .lifecycle
                .environments
                .get(&spec.id)
                .unwrap()
                .creation_generation,
            2,
            "old reconciliation must not remove a recreated environment"
        );
        assert!(state.specs.contains_key("unrelated-create"));
        let before_epoch = ReconciliationEvidence::capture(&state, &spec.id).unwrap();
        drop(state);
        let next_session = store.begin(1).await.unwrap();
        let mut state = rpc.0.state.lock().await;
        state.session = next_session;
        assert!(
            !before_epoch.valid(&state, &spec.id, None),
            "session epoch fences old reads"
        );
    }
}

#[test]
fn central_reservation_keeps_original_session_after_failure() {
    let assignment = adx_core::Assignment {
        environment_id: "pending".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    let lifecycle = lifecycle::Lifecycle::default();
    lifecycle.track_central_deadline(&assignment, "boot");
    let now = tokio::time::Instant::now();
    let journal_grace = now + Duration::from_secs(10);
    lifecycle.mark_central_create_failed(&assignment, Some(journal_grace));
    lifecycle.track_central_deadline(&assignment, "replacement");
    assert!(lifecycle.expired_central_reservations(now).next().is_none());
    assert_eq!(
        lifecycle
            .expired_central_reservations(journal_grace)
            .count(),
        1
    );
    assert!(lifecycle.central_session_matches(&assignment, Some("boot")));
    assert!(!lifecycle.central_session_matches(&assignment, Some("replacement")));
}
