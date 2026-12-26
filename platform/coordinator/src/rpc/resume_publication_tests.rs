use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn resume_admission_releases_state_fences_replacement_and_survives_cancellation() {
    for action in ["keep", "replace", "cancel"] {
        let redis = cancellation_test_redis::Redis::new().await;
        let store =
            crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(10))
                .await
                .unwrap();
        let session = store.begin(1).await.unwrap();
        let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"resume-publication", "tenant_id":"tenant", "image":"image",
            "runtime_class":"runsc", "priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        spec.run_policy = Some(adx_core::environment_control::RunPolicy {
            timeout_seconds: 30,
            action: adx_core::environment_control::RunExpiryAction::Delete,
        });
        session
            .register_session(
                Node {
                    id: "node".into(),
                    capacity: spec.resources,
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
        let assignment = adx_core::Assignment {
            environment_id: spec.id.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: session.next_generation().unwrap(),
            devices: vec![],
        };
        session
            .reserve(spec.clone(), assignment.clone())
            .await
            .unwrap();
        session
            .commit(EnvironmentRecord {
                observation: None,
                spec: spec.clone(),
                assignment: assignment.clone(),
                state: EnvironmentState::Running,
                revision: 1,
                runtime: adx_core::Runtime {
                    control_auth: Default::default(),
                    control_token_hash: Some([1; 32]),
                    id: adx_core::runtime_id(&spec.id, assignment.generation),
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
            })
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
        {
            let mut state = rpc.0.state.lock().await;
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
        let generation_before = rpc.0.state.lock().await.recovery_generation;
        let client = redis::Client::open(redis.url.as_str()).unwrap();
        let mut control = client.get_multiplexed_async_connection().await.unwrap();
        let _: String = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(400)
            .arg("WRITE")
            .query_async(&mut control)
            .await
            .unwrap();
        let mut caller = tokio::spawn({
            let rpc = rpc.clone();
            let id = spec.id.clone();
            async move {
                rpc.resume_mutation(
                    &id,
                    ResumeMutation::Admit {
                        expected_runtime_id: String::new(),
                        run_timeout_seconds: Some(30),
                        only_pending: false,
                        explicit_resume: false,
                    },
                    true,
                    Some(&pb::CallerContext {
                        tenant_id: "tenant".into(),
                        administrator: false,
                    }),
                )
                .await
            }
        });
        tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                if caller.is_finished() {
                    match (&mut caller).await.unwrap() {
                        Err(error) => panic!(
                            "resume admission exited before its pending-write witness: {error}"
                        ),
                        Ok(_) => {
                            panic!("resume admission completed before its pending-write witness")
                        }
                    }
                }
                // PAUSE WRITE still permits this read-only observation. The
                // isolated fixture has exactly one writer: the resume CAS.
                let clients: String = redis::cmd("CLIENT")
                    .arg("LIST")
                    .query_async(&mut control)
                    .await
                    .unwrap();
                let pending_write = clients.lines().any(|line| {
                    line.split_whitespace().any(|field| {
                        field
                            .strip_prefix("flags=")
                            .is_some_and(|flags| flags.contains('b'))
                    }) && line.split_whitespace().any(|field| field == "cmd=eval")
                });
                if pending_write {
                    let publication = rpc.create_lock(format!("publication:{}", spec.id));
                    assert!(
                        publication.try_lock().is_err(),
                        "pending CAS must retain publication ownership"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Redis must report the resume CAS blocked by PAUSE WRITE");
        assert!(!caller.is_finished());
        // The business connection already has a blocked EVAL. Observe the
        // pre-publication record on the independent control connection.
        let raw: String = redis::cmd("HGET")
            .arg("adx:{test}:control:v1")
            .arg(format!("environment:{}", spec.id))
            .query_async(&mut control)
            .await
            .unwrap();
        let unpublished: StoredEnvironment = serde_json::from_str(&raw).unwrap();
        assert!(unpublished.resume.is_none());
        {
            let mut state = tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
                .await
                .expect("normal resume Redis mutation must not block State");
            assert!(
                !state.needs_recovery,
                "normal resume must not globally block other work"
            );
            assert_eq!(state.recovery_generation, generation_before);
            state.live.get_mut("node").unwrap().sequence += 1;
            state.live.get_mut("node").unwrap().last_seen = tokio::time::Instant::now();
            if action == "replace" {
                let mut replacement = state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .unwrap()
                    .as_ref()
                    .clone();
                replacement.creation_generation += 1;
                replacement.assignment.generation += 1;
                let result = replacement.result.as_mut().unwrap();
                result.assignment = replacement.assignment.clone();
                result.runtime.id =
                    adx_core::runtime_id(&spec.id, replacement.assignment.generation);
                state.remember_environment(replacement);
            }
        }
        if action == "cancel" {
            caller.abort();
            assert!(caller.await.err().unwrap().is_cancelled());
        } else {
            // Wait for the finite pause to expire without a control mutation.
            let result = caller.await.unwrap();
            if action == "replace" {
                assert!(result.is_err());
                let state = rpc.0.state.lock().await;
                assert!(state.needs_recovery);
                let current = state.lifecycle.environments.get(&spec.id).unwrap();
                assert_eq!(current.creation_generation, assignment.generation + 1);
                assert!(current.resume.is_none());
            } else {
                assert!(result.is_ok());
                let state = rpc.0.state.lock().await;
                assert!(!state.needs_recovery);
                assert_eq!(state.recovery_generation, generation_before);
                assert_eq!(
                    state
                        .lifecycle
                        .environments
                        .get(&spec.id)
                        .unwrap()
                        .resume
                        .as_ref()
                        .unwrap()
                        .run_timeout_seconds,
                    Some(30)
                );
            }
            continue;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if rpc
                    .0
                    .state
                    .lock()
                    .await
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .is_some_and(|current| current.resume.is_some())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("detached admission must synchronize after caller cancellation");
        let state = rpc.0.state.lock().await;
        assert!(!state.needs_recovery);
        assert_eq!(state.recovery_generation, generation_before);
    }
}
