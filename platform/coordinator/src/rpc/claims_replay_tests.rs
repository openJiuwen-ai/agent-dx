use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
async fn delayed_local_replay_unlocks_state_and_rejects_a_changed_worker() {
    for replace_worker in [false, true] {
        let redis = cancellation_test_redis::Redis::new().await;
        let store =
            crate::storage::RedisStore::connect(&redis.url, "local-replay", Duration::from_secs(5))
                .await
                .unwrap();
        let session = store.begin(1).await.unwrap();
        let record: EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec":{"id":"local-replay","tenant_id":"tenant","image":"image","runtime_class":"runsc",
                "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
            "assignment":{"environment_id":"local-replay","node_id":"node","shard_id":0,"generation":1,"devices":[]},
            "state":"Running","revision":1,"runtime":{"id":"local-replay-1","ip":"10.0.0.1","control_token_hash":vec![1u8;32]},
            "resources_held":true,"restart_attempts":0,"restart_pending":false
        })).unwrap();
        session
            .register_session(
                Node {
                    id: "node".into(),
                    capacity: record.spec.resources,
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
        session
            .publish_initial(record.clone(), "request", "boot")
            .await
            .unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let client = redis::Client::open(redis.url.as_str()).unwrap();
        let mut control = client.get_multiplexed_async_connection().await.unwrap();
        let _: String = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(400)
            .arg("ALL")
            .query_async(&mut control)
            .await
            .unwrap();
        let _publication = rpc.create_guard("publication:local-replay".into()).await;
        let refreshing = rpc.refresh_local_replay(&record.spec.id, &record.assignment);
        tokio::pin!(refreshing);
        // Poll on this task until the paused Redis read. No concurrent task
        // can replace the Worker before the identity evidence is captured.
        assert!(futures_util::poll!(tokio::task::unconstrained(refreshing.as_mut())).is_pending());
        {
            let mut state = tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock()).await
                .expect("unrelated Worker heartbeat and lifecycle work must acquire State during the read");
            // Exercise an independent state operation while this read is stalled.
            state.specs.insert("unrelated".into(), record.spec.clone());
            if replace_worker {
                state
                    .nodes
                    .get_mut("node")
                    .unwrap()
                    .session
                    .as_mut()
                    .unwrap()
                    .id = "replacement".into();
            }
        }
        let result = refreshing.await.unwrap();
        if replace_worker {
            assert!(matches!(result, LocalReplayRefresh::Changed));
            assert_eq!(
                rpc.0.state.lock().await.nodes["node"]
                    .session
                    .as_ref()
                    .unwrap()
                    .id,
                "replacement"
            );
        } else {
            let LocalReplayRefresh::Current(Some(stored)) = result else {
                panic!("an unchanged owner must retain its published result");
            };
            assert_eq!(stored.result.as_ref(), Some(&record));
        }
        assert_eq!(
            session.get(&record.spec.id).await.unwrap().result,
            Some(record.clone())
        );
    }
}
