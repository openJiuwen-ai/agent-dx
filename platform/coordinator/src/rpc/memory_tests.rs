use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn scalar_memory_observation_preserves_state_and_payload_owners() {
    let redis = cancellation_test_redis::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session,
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    // An ordinary queued create holds a spec and a set of request IDs, before
    // ownership or a node is available. Sampling must not mutate these owners.
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"memory-observation", "tenant_id":"tenant", "image":"image",
        "runtime_class":"runsc", "priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap();
    let request_owner = {
        let mut state = rpc.0.state.lock().await;
        state.specs.insert(spec.id.clone(), spec.clone());
        state
            .lifecycle
            .requests
            .insert(spec.id.clone(), BTreeSet::from(["request".into()]));
        Arc::downgrade(&state.lifecycle.requests.get(&spec.id).unwrap())
    };
    let expected = CoordinatorMemorySnapshot {
        lifecycle_environments: Some(0),
        lifecycle_requests: Some(1),
        lifecycle_deadlines: Some(0),
        specs: 1,
        failed_environments: 0,
        scheduling_deadlines: 0,
        live_nodes: 0,
        nodes: 0,
    };
    assert_eq!(rpc.memory_snapshot().await, expected);
    assert_eq!(rpc.memory_snapshot().await, expected);
    assert_eq!(
        request_owner.strong_count(),
        1,
        "observation retains no payload Arc"
    );
    let state = rpc.0.state.lock().await;
    assert_eq!(state.specs.get(&spec.id), Some(&spec));
    assert!(state
        .lifecycle
        .requests
        .inspect(&spec.id, |ids| ids.unwrap().contains("request")));
    assert!(
        tokio::time::timeout(Duration::from_millis(1), rpc.memory_snapshot())
            .await
            .is_err()
    );
    drop(state);
    assert_eq!(
        rpc.memory_snapshot().await,
        expected,
        "cancelled observation leaves State unchanged"
    );
}
