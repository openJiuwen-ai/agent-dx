use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn retry_cannot_remove_a_success_being_published() {
    publication_race("retry").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn cleanup_cannot_remove_a_success_being_published() {
    publication_race("cleanup").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn publication_restores_a_rebuilt_catalog() {
    publication_race("rebuild").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn catalog_rebuild_preserves_memory_local_reservation_until_publication() {
    publication_race("local-rebuild").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn catalog_rebuild_preserves_dispatched_central_reservation_until_publication() {
    publication_race("central-rebuild").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn catalog_rebuild_does_not_retain_a_replaced_nodes_volatile_assignment() {
    publication_race("replaced-session-rebuild").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn catalog_rebuild_does_not_retain_a_retired_nodes_volatile_assignment() {
    publication_race("retired-session-rebuild").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn new_coordinator_process_does_not_invent_a_volatile_assignment() {
    publication_race("new-process").await;
}
#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn first_publication_installs_the_access_authority_of_a_memory_reservation() {
    let redis = cancellation_test_redis::Redis::new().await;
    let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(5))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"central-access","tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},
            "access":{"inlinePolicy":{"rules":[{"match":{"scheme":"http","host":"api.example.com","port":80}}]}}
        })).unwrap();
    let node = Node {
        id: "node".into(),
        capacity: spec.resources,
        available: true,
        labels: [(
            adx_core::scheduling::NODE_INLINE_ACCESS_LABEL.into(),
            adx_core::scheduling::NODE_INLINE_ACCESS_V1.into(),
        )]
        .into(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let saved = session
        .register_session(
            node.clone(),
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
    let assignment = {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.register(node.clone()).unwrap();
        state.nodes.insert("node".into(), saved);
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
        state.scheduler.submit(spec.clone()).unwrap();
        state.specs.insert(spec.id.clone(), spec.clone());
        state
            .lifecycle
            .requests
            .insert(spec.id.clone(), ["review-request".into()].into());
        state.drive().await.unwrap();
        // The memory reservation keeps the complete spec, including the
        // inline access configuration that travels with it to the first
        // publication.
        assert_eq!(
            state.lifecycle.environments.get(&spec.id).unwrap().spec,
            spec
        );
        state
            .lifecycle
            .environments
            .get(&spec.id)
            .unwrap()
            .assignment
            .clone()
    };
    assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
    let record = EnvironmentRecord {
        observation: None,
        spec: spec.clone(),
        assignment: assignment.clone(),
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: format!("{}-{}", spec.id, assignment.generation),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
        failure: None,
        snapshot_source: None,
        execution_artifacts: vec![],
    };
    assert_eq!(
        rpc.commit(record, "boot".into()).await.unwrap().spec.id,
        spec.id
    );
    // The published record is durable: the inline access configuration stays
    // attached to the spec through publication.
    let published = session.get(&spec.id).await.unwrap();
    assert_eq!(published.spec.access, spec.access);
    let state = rpc.0.state.lock().await;
    assert_eq!(
        state
            .lifecycle
            .environments
            .get(&spec.id)
            .map(|stored| stored.spec.access.clone()),
        Some(spec.access)
    );
}
async fn publication_race(action: &str) {
    let redis = cancellation_test_redis::Redis::new().await;
    let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(5))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let spec:EnvironmentSpec=serde_json::from_value(serde_json::json!({
            "id":"review-race","tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        })).unwrap();
    let node = Node {
        id: "node".into(),
        capacity: spec.resources,
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let saved = session
        .register_session(
            node.clone(),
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
    let assignment = {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.register(node.clone()).unwrap();
        state.nodes.insert("node".into(), saved);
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
        state.scheduler.submit(spec.clone()).unwrap();
        state.specs.insert(spec.id.clone(), spec.clone());
        state
            .lifecycle
            .requests
            .insert(spec.id.clone(), ["review-request".into()].into());
        state.drive().await.unwrap();
        state
            .lifecycle
            .environments
            .get(&spec.id)
            .unwrap()
            .assignment
            .clone()
    };
    let record = EnvironmentRecord {
        observation: None,
        spec: spec.clone(),
        assignment: assignment.clone(),
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: format!("{}-{}", spec.id, assignment.generation),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
        failure: None,
        snapshot_source: None,
        execution_artifacts: vec![],
    };
    if action == "new-process" {
        let restarted = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert!(!restarted
            .0
            .state
            .lock()
            .await
            .lifecycle
            .environments
            .contains_key(&spec.id));
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        return;
    }
    if matches!(
        action,
        "replaced-session-rebuild" | "retired-session-rebuild"
    ) {
        if action == "replaced-session-rebuild" {
            session
                .register_session(
                    node,
                    "127.0.0.1:1".into(),
                    "127.0.0.1:2".into(),
                    Some(NodeSession {
                        id: "replacement".into(),
                        sequence: 1,
                        routable: true,
                    }),
                )
                .await
                .unwrap();
        } else {
            session.invalidate_node("node", "boot").await.unwrap();
        }
        {
            let mut state = rpc.0.state.lock().await;
            state.set_recovery(true);
            drop(state);
            let state = rpc.0.recovered_state().await.unwrap();
            assert!(!state.lifecycle.environments.contains_key(&spec.id));
            assert!(!state
                .scheduler
                .snapshot()
                .environments()
                .contains_key(&spec.id));
        }
        assert!(rpc.commit(record, "boot".into()).await.is_err());
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        return;
    }
    if matches!(action, "local-rebuild" | "central-rebuild") {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        {
            let mut state = rpc.0.state.lock().await;
            if action == "local-rebuild" {
                state
                    .lifecycle
                    .deadlines
                    .insert(spec.id.clone(), (assignment.clone(), deadline));
            }
            state.set_recovery(true);
            drop(state);
            let state = rpc.0.recovered_state().await.unwrap();
            assert_eq!(
                state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .map(|e| e.assignment.clone()),
                Some(assignment.clone()),
                "catalog repair must retain an assignment already handed to a node"
            );
            assert_eq!(state.scheduler.pending(0).unwrap(), 0);
            if action == "local-rebuild" {
                assert_eq!(state.lifecycle.deadlines.get(&spec.id).unwrap().1, deadline);
            }
            assert!(state
                .scheduler
                .snapshot()
                .environments()
                .contains_key(&spec.id));
        }
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        assert_eq!(
            rpc.commit(record.clone(), "boot".into()).await.unwrap(),
            record
        );
        assert!(rpc.0.state.lock().await.lifecycle.deadlines.is_empty());
        assert_eq!(session.get(&spec.id).await.unwrap().result, Some(record));
        return;
    }
    let client = redis::Client::open(redis.url.as_str()).unwrap();
    let mut control = client.get_multiplexed_async_connection().await.unwrap();
    let _: String = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(3000)
        .arg("WRITE")
        .query_async(&mut control)
        .await
        .unwrap();
    let committing = tokio::spawn({
        let rpc = rpc.clone();
        let record = record.clone();
        async move { rpc.commit(record, "boot".into()).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !committing.is_finished(),
        "publication must be blocked in Redis"
    );
    assert!(
        rpc.0
            .create_locks
            .lock()
            .unwrap()
            .entries
            .get("publication:review-race")
            .and_then(std::sync::Weak::upgrade)
            .is_some(),
        "commit owns publication lock"
    );
    // Same path as a broken StartAssigned RPC while the node is publishing success.
    let retrying = tokio::spawn({
        let rpc = rpc.clone();
        let id = spec.id.clone();
        let assignment = assignment.clone();
        let spec = spec.clone();
        let action = action.to_owned();
        async move {
            if action == "cleanup" {
                rpc.discard_unconfirmed(&spec).await;
            } else if action == "rebuild" {
                let mut state = rpc.0.state.lock().await;
                state.scheduler.retry(&assignment).unwrap();
                state.lifecycle.environments.remove(&id);
            } else {
                rpc.retry_initial(&id, &assignment).await?;
            }
            Ok::<_, Status>(())
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    if action != "rebuild" {
        assert!(!retrying.is_finished(), "cleanup must wait for publication");
    }
    let _: String = redis::cmd("CLIENT")
        .arg("UNPAUSE")
        .query_async(&mut control)
        .await
        .unwrap();
    assert_eq!(committing.await.unwrap().unwrap(), record);
    retrying.await.unwrap().unwrap();
    assert_eq!(
        session.get(&spec.id).await.unwrap().result,
        Some(record.clone())
    );
    let state = rpc.0.state.lock().await;
    assert_eq!(
        state
            .lifecycle
            .environments
            .get(&spec.id)
            .and_then(|entry| entry.result.clone()),
        Some(record.clone()),
        "successful durable execution must remain in the authoritative reconciliation directory"
    );
    assert!(
        state
            .scheduler
            .snapshot()
            .environments()
            .contains_key(&spec.id),
        "published execution must retain its scheduling reservation"
    );
    drop(state);
    if action == "retry" {
        // A publication whose reply was lost is first discovered by retry.
        rpc.0
            .state
            .lock()
            .await
            .lifecycle
            .environments
            .update(&spec.id, |stored| {
                Arc::make_mut(stored.unwrap()).result = None
            });
        let changed = rpc.0.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        rpc.retry_initial(&spec.id, &assignment).await.unwrap();
        tokio::time::timeout(Duration::from_millis(100), changed)
            .await
            .expect("observed success must wake a create waiting for node readiness");
    }
}
