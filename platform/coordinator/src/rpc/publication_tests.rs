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
async fn catalog_rebuild_preserves_central_reservation_until_publication() {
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
async fn recovered_publication_accepts_current_node_session() {
    publication_race("published-session-rebuild").await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn failed_central_reservation_can_be_withdrawn_after_worker_replacement() {
    publication_race("tracked-replace-before").await;
    publication_race("tracked-replace-after").await;
    publication_race("tracked-unregister").await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn expiry_adopts_durable_result_without_contacting_worker() {
    publication_race("slow-expiry").await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn expired_create_withdraws_before_a_late_commit() {
    publication_race("withdraw-before-commit").await;
}

async fn register_worker(session: &Session, node: Node, boot: &str) -> StoredNode {
    session
        .register_session(
            node,
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
            Some(NodeSession {
                id: boot.into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn first_publication_installs_the_access_authority_of_a_memory_reservation() {
    publication_race("inline-access").await;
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
    let mut raw = serde_json::json!({
        "id":"review-race","tenant_id":"tenant","image":"image","runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    });
    let mut labels = BTreeMap::new();
    if action == "inline-access" {
        raw["id"] = "central-access".into();
        raw["access"] = serde_json::json!({
            "inlinePolicy":{"rules":[{"match":{"scheme":"http","host":"api.example.com","port":80}}]}
        });
        labels.insert(
            adx_core::scheduling::NODE_INLINE_ACCESS_LABEL.into(),
            adx_core::scheduling::NODE_INLINE_ACCESS_V1.into(),
        );
    }
    let spec: EnvironmentSpec = serde_json::from_value(raw).unwrap();
    let node = Node {
        id: "node".into(),
        capacity: spec.resources,
        available: true,
        labels,
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let saved = register_worker(&session, node.clone(), "boot").await;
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
        let owner = state.lifecycle.environments.get(&spec.id).unwrap();
        assert_eq!(owner.spec, spec);
        owner.assignment.clone()
    };
    let record = EnvironmentRecord {
        observation: None,
        spec: spec.clone(),
        assignment: assignment.clone(),
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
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
    let lifecycle = &rpc.0.lifecycle;
    if action == "inline-access" {
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        let committed = rpc.commit(record, "boot".into()).await.unwrap();
        assert_eq!(committed.spec.id, spec.id);
        let published = session.get(&spec.id).await.unwrap();
        let owner = lifecycle.environments.get(&spec.id).unwrap();
        assert_eq!(published.spec.access, spec.access);
        assert_eq!(owner.spec.access, spec.access);
        return;
    }
    let mark_failed = || lifecycle.mark_central_create_failed(&assignment, None);
    if action == "withdraw-before-commit" {
        mark_failed();
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        let expiry = lifecycle.deadlines.get(&spec.id).unwrap();
        let create = rpc.create_guard(format!("environment:{}", spec.id)).await;
        let publication = rpc.create_guard(format!("publication:{}", spec.id)).await;
        rpc.withdraw_failed_central_reservation(&expiry).await;
        assert!(lifecycle.environments.contains_key(&spec.id));
        drop(publication);
        drop(create);

        rpc.expire_central_reservation(&expiry).await;
        assert!(!lifecycle.environments.contains_key(&spec.id));
        assert!(!lifecycle.deadlines.contains_key(&spec.id));
        assert_eq!(
            rpc.commit(record.clone(), "boot".into()).await.unwrap_err(),
            Error::NotFound
        );
        {
            let mut state = rpc.0.state.lock().await;
            state.scheduler.submit(spec.clone()).unwrap();
            state.specs.insert(spec.id.clone(), spec.clone());
            assert!(state.drive().await.unwrap());
            assert_ne!(
                state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .unwrap()
                    .assignment
                    .generation,
                assignment.generation
            );
        }
        assert_eq!(
            rpc.commit(record, "boot".into()).await.unwrap_err(),
            Error::Conflict
        );
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        return;
    }
    let tracked = matches!(
        action,
        "tracked-replace-before" | "tracked-replace-after" | "tracked-unregister"
    );
    if tracked
        || matches!(
            action,
            "replaced-session-rebuild" | "retired-session-rebuild"
        )
    {
        if tracked {
            mark_failed();
        } else {
            lifecycle.clear_central_deadline(&assignment);
        }
        if action == "retired-session-rebuild" {
            session.invalidate_node("node", "boot").await.unwrap();
        } else {
            if action == "tracked-unregister" {
                session
                    .close_node_session("node", "boot", true)
                    .await
                    .unwrap();
            }
            let replacement = register_worker(&session, node, "replacement").await;
            if matches!(action, "tracked-replace-before" | "tracked-unregister") {
                let mut state = rpc.0.state.lock().await;
                state.nodes.insert("node".into(), replacement);
                state.live.get_mut("node").unwrap().session = "replacement".into();
            }
        }
        rpc.0.state.lock().await.set_recovery(true);
        let state = rpc.0.recovered_state().await.unwrap();
        let owner = lifecycle.environments.get(&spec.id);
        let scheduler = state.scheduler.snapshot();
        assert_eq!(scheduler.environments().contains_key(&spec.id), tracked);
        assert_eq!(lifecycle.deadlines.contains_key(&spec.id), tracked);
        drop(state);
        if tracked {
            assert_eq!(owner.unwrap().assignment, assignment);
            assert!(!lifecycle.central_session_matches(&assignment, Some("replacement")));
            let expiry = lifecycle.deadlines.get(&spec.id).unwrap();
            rpc.expire_central_reservation(&expiry).await;
            assert!(!lifecycle.environments.contains_key(&spec.id));
            assert!(!lifecycle.deadlines.contains_key(&spec.id));
        } else {
            assert!(owner.is_none());
        }
        assert!(rpc.commit(record, "boot".into()).await.is_err());
        assert_eq!(session.get(&spec.id).await.unwrap_err(), Error::NotFound);
        return;
    }
    if matches!(
        action,
        "retry" | "published-session-rebuild" | "slow-expiry"
    ) {
        mark_failed();
    }
    if action == "retry" {
        let original = lifecycle.deadlines.get(&spec.id).unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            state.live.get_mut("node").unwrap().inspected = false;
        }
        rpc.retry_initial(&spec.id, &assignment).await.unwrap();
        let mut state = rpc.0.state.lock().await;
        let owner = lifecycle.environments.get(&spec.id).unwrap();
        assert_eq!(owner.assignment, assignment);
        let scheduler = state.scheduler.snapshot();
        assert!(scheduler.environments().contains_key(&spec.id));
        assert_eq!(lifecycle.deadlines.get(&spec.id).unwrap().1, original.1);
        state.live.get_mut("node").unwrap().inspected = true;
    }
    if matches!(action, "slow-expiry" | "published-session-rebuild") {
        session
            .publish_initial(record.clone(), "review-request", "boot")
            .await
            .unwrap();
        if action == "slow-expiry" {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            {
                let mut state = rpc.0.state.lock().await;
                state.nodes.get_mut("node").unwrap().address =
                    listener.local_addr().unwrap().to_string();
            }
            let expiry = lifecycle.deadlines.get(&spec.id).unwrap();
            tokio::time::timeout(
                Duration::from_millis(500),
                rpc.expire_central_reservation(&expiry),
            )
            .await
            .expect("durable result must be adopted before probing the worker");
        } else {
            rpc.0.state.lock().await.set_recovery(true);
            drop(rpc.0.recovered_state().await.unwrap());
        }
        let recovered = lifecycle.environments.get(&spec.id).unwrap();
        assert_eq!(recovered.result.as_ref(), Some(&record));
        assert!(!lifecycle.deadlines.contains_key(&spec.id));
        if action == "slow-expiry" {
            return;
        }
        let replacement = register_worker(&session, node, "replacement").await;
        {
            let mut state = rpc.0.state.lock().await;
            state.nodes.insert("node".into(), replacement);
            let live = state.live.get_mut("node").unwrap();
            live.session = "replacement".into();
            live.last_seen = tokio::time::Instant::now();
            state.observe_live("node");
        }
        let mut next = record;
        next.revision += 1;
        assert!(matches!(
            rpc.commit(next.clone(), "boot".into()).await,
            Err(Error::Conflict)
        ));
        let committed = rpc.commit(next.clone(), "replacement".into()).await;
        assert_eq!(committed.unwrap(), next);
        return;
    }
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
    if matches!(action, "local-rebuild" | "central-rebuild") {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        {
            let mut state = rpc.0.state.lock().await;
            if action == "local-rebuild" {
                state.lifecycle.deadlines.insert(
                    spec.id.clone(),
                    (
                        assignment.clone(),
                        deadline,
                        lifecycle::ReservationKind::Local,
                    ),
                );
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
    let publication = rpc.create_lock(format!("publication:{}", spec.id));
    let _: String = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(5000)
        .arg("WRITE")
        .query_async(&mut control)
        .await
        .unwrap();
    let committing = tokio::spawn({
        let rpc = rpc.clone();
        let record = record.clone();
        async move { rpc.commit(record, "boot".into()).await }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while publication.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("commit owns publication lock");
    assert!(
        !committing.is_finished(),
        "publication must be blocked in Redis"
    );
    // Same path as a broken StartAssigned RPC while the node is publishing success.
    let retrying = async {
        if action == "cleanup" {
            rpc.discard_unconfirmed(&spec).await;
        } else if action == "rebuild" {
            let mut state = rpc.0.state.lock().await;
            state.scheduler.retry(&assignment).unwrap();
            state.lifecycle.environments.remove(&spec.id);
        } else {
            rpc.retry_initial(&spec.id, &assignment).await?;
        }
        Ok::<_, Status>(())
    };
    tokio::pin!(retrying);
    if action == "rebuild" {
        retrying.as_mut().await.unwrap();
    } else {
        let lock_refs = Arc::strong_count(&publication);
        let competing = tokio::task::unconstrained(retrying.as_mut());
        assert!(
            futures_util::poll!(competing).is_pending(),
            "cleanup must wait for publication"
        );
        assert_eq!(Arc::strong_count(&publication), lock_refs + 1);
    }
    let _: String = redis::cmd("CLIENT")
        .arg("UNPAUSE")
        .query_async(&mut control)
        .await
        .unwrap();
    assert_eq!(committing.await.unwrap().unwrap(), record);
    if action != "rebuild" {
        retrying.await.unwrap();
    }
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
        // Restore memory to the point before the durable publication was applied.
        {
            let _state = rpc.0.state.lock().await;
            lifecycle.track_central_deadline(&assignment, "boot");
            mark_failed();
            lifecycle.environments.update(&spec.id, |stored| {
                Arc::make_mut(stored.unwrap()).result = None;
            });
        }
        let changed = rpc.0.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        assert!(lifecycle.tracks_central_assignment(&assignment));
        rpc.retry_initial(&spec.id, &assignment).await.unwrap();
        let owner = lifecycle.environments.get(&spec.id).unwrap();
        assert_eq!(owner.result, Some(record));
        assert!(!lifecycle.deadlines.contains_key(&spec.id));
        tokio::time::timeout(Duration::from_millis(100), changed)
            .await
            .expect("observed success must wake a create waiting for node readiness");
    }
}
