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
            "generation":1,"devices":[]},"creation_generation":1,"result":null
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
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].spec.id, "candidate");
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
async fn maintenance_no_match_scans_complete_directory_with_state_held() {
    let (_redis, rpc) = fixture().await;
    let template = rpc.0.lifecycle.environments.get("candidate").unwrap();
    for index in 0..40 {
        let mut stored = (*template).clone();
        let id = format!("other-{index}");
        stored.spec.id = id.clone();
        stored.assignment.environment_id = id.clone();
        rpc.0.lifecycle.environments.insert(id, stored);
    }
    let state = rpc.0.state.lock().await;
    let mut visited = 0;
    let candidates = tokio::time::timeout(
        Duration::from_millis(200),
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
    assert_eq!(visited, 41, "no page tail may be discarded");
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
