use super::inspect_node_tests::receive_inspection;
use super::*;
use pb::coordinator_service_server::CoordinatorService;
#[path = "../../tests/common/redis_proxy.rs"]
pub mod redis_proxy;

pub(super) fn request<T>(id: &str, value: T) -> Request<T> {
    let mut request = Request::new(value);
    request
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    request.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(id.as_bytes()),
    );
    request
}
pub(super) fn report(id: &str) -> pb::RegisterNodeRequest {
    pb::RegisterNodeRequest {
        node_id: id.into(),
        node_address: "127.0.0.1:9000".into(),
        proxy_address: "127.0.0.1:9001".into(),
        capacity: Some(
            adx_core::Resources {
                cpu_millis: 100000,
                memory_bytes: 10000000,
                disk_bytes: 0,
            }
            .into(),
        ),
        accepting_allocations: true,
        session_id: "boot".into(),
        heartbeat_sequence: 1,
        runtime_classes: vec!["runc".into()],
        ..Default::default()
    }
}
fn quantiles(mut values: Vec<u128>) -> serde_json::Value {
    values.sort_unstable();
    let at = |p: usize| values[(values.len() * p).div_ceil(100).saturating_sub(1)];
    serde_json::json!({"samples":values.len(),"p95_us":at(95),"p99_us":at(99),"max_us":values.last()})
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn node_failure_redis_delay_keeps_state_and_control_reads_available() {
    for closing in [true, false] {
        let rig = cancellation_test_redis::Redis::new().await;
        let proxy = Arc::new(redis_proxy::Proxy::new(&rig.url).await);
        let store = crate::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        for id in ["lost", "healthy"] {
            let r = report(id);
            session
                .register_session(
                    Node::try_from(r).unwrap(),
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
        }
        let spec: EnvironmentSpec=serde_json::from_value(serde_json::json!({"id":"pending","tenant_id":"tenant","image":"image",
        "runtime_class":"runc","priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}})).unwrap();
        let mut lost_spec = spec.clone();
        lost_spec.id = "lost-owned".into();
        session
            .reserve(
                lost_spec,
                adx_core::Assignment {
                    environment_id: "lost-owned".into(),
                    node_id: "lost".into(),
                    shard_id: 0,
                    generation: 2,
                    devices: vec![],
                },
            )
            .await
            .unwrap();
        session
            .reserve(
                spec,
                adx_core::Assignment {
                    environment_id: "pending".into(),
                    node_id: "healthy".into(),
                    shard_id: 0,
                    generation: 1,
                    devices: vec![],
                },
            )
            .await
            .unwrap();
        let rpc = CoordinatorRpc::with_heartbeat_timeout(
            session,
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(5),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            for id in ["lost", "healthy"] {
                state.live.insert(
                    id.into(),
                    LiveNode {
                        expired: false,
                        session: "boot".into(),
                        sequence: 1,
                        last_seen: tokio::time::Instant::now()
                            - if id == "lost" {
                                Duration::from_secs(61)
                            } else {
                                Duration::ZERO
                            },
                        inspected: true,
                        report: report(id),
                        create_channel: Default::default(),
                    },
                );
            }
        }
        proxy.hold_matching_response(if closing {
            b"node:lost"
        } else {
            b":input-holds"
        });
        let failing = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.expire_nodes().await }
        });
        tokio::time::timeout(Duration::from_secs(3), proxy.gate.reached.notified())
            .await
            .unwrap();
        let duplicate = tokio::spawn({
            let rpc = rpc.clone();
            async move { rpc.expire_nodes().await }
        });
        // Always release, including when the old implementation retains State.
        let release = tokio::spawn({
            let proxy = Arc::clone(&proxy);
            async move {
                tokio::time::sleep(Duration::from_millis(600)).await;
                proxy.release();
            }
        });
        if std::env::var("ADX_EXPECT_FAILURE_LOCK_FREE").as_deref() != Ok("0") {
            let state = rpc.0.state.lock().await;
            assert!(
                state
                    .scheduler
                    .snapshot()
                    .environments()
                    .contains_key("lost-owned"),
                "an unacknowledged failure must retain local resources"
            );
            assert!(
                !state
                    .lifecycle
                    .environments
                    .get("lost-owned")
                    .unwrap()
                    .invalidated
            );
        }
        let mut waits = Vec::new();
        let mut inspections = Vec::new();
        let mut controls = Vec::new();
        let mut registrations = Vec::new();
        for index in 0..32 {
            let (wait, inspect, control, registration) = tokio::join!(
                async {
                    let start = std::time::Instant::now();
                    drop(rpc.0.state.lock().await);
                    start.elapsed().as_micros()
                },
                async {
                    let start = std::time::Instant::now();
                    receive_inspection(
                        rpc.inspect_node(request(
                            "healthy",
                            pb::InspectNodeRequest {
                                node_id: "healthy".into(),
                                session_id: "boot".into(),
                                ..Default::default()
                            },
                        ))
                        .await,
                    )
                    .await
                    .unwrap();
                    start.elapsed().as_micros()
                },
                async {
                    let start = std::time::Instant::now();
                    rpc.get_environment(request(
                        "healthy",
                        pb::GetEnvironmentRequest {
                            environment_id: "pending".into(),
                            caller: None,
                        },
                    ))
                    .await
                    .unwrap();
                    start.elapsed().as_micros()
                },
                async {
                    let mut heartbeat = report("healthy");
                    heartbeat.heartbeat_sequence = index + 2;
                    let start = std::time::Instant::now();
                    rpc.register_node(request("healthy", heartbeat))
                        .await
                        .unwrap();
                    start.elapsed().as_micros()
                }
            );
            waits.push(wait);
            inspections.push(inspect);
            controls.push(control);
            registrations.push(registration);
        }
        release.await.unwrap();
        assert_eq!(failing.await.unwrap().unwrap(), 1);
        assert_eq!(duplicate.await.unwrap().unwrap(), 0);
        {
            let state = rpc.0.state.lock().await;
            assert!(!state
                .scheduler
                .snapshot()
                .environments()
                .contains_key("lost-owned"));
            assert!(
                state
                    .lifecycle
                    .environments
                    .get("lost-owned")
                    .unwrap()
                    .invalidated
            );
        }
        let inspect_max = inspections.iter().copied().max().unwrap();
        let control_max = controls.iter().copied().max().unwrap();
        println!(
            "FAILURE_LATENCY {}",
            serde_json::json!({"phase":if closing {"close"} else {"page"},"injected_reply_delay_ms":600,"state_wait":quantiles(waits.clone()),
        "inspect":quantiles(inspections),"get_environment":quantiles(controls),"healthy_registration":quantiles(registrations.clone())})
        );
        if std::env::var("ADX_EXPECT_FAILURE_LOCK_FREE").as_deref() != Ok("0") {
            assert!(
                inspect_max < 100000,
                "healthy inspection must proceed during the held failure reply"
            );
            assert!(
                control_max < 100000,
                "ordinary reads must proceed during the held failure reply"
            );
            assert!(
                waits.into_iter().max().unwrap() < 100000,
                "State must remain available while failure storage waits"
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn node_retirement_only_releases_the_expired_unregistered_session() {
    let registration = |session: &str| {
        request(
            "node",
            pb::RegisterNodeRequest {
                session_id: session.into(),
                reconciling: true,
                accepting_allocations: false,
                ..report("node")
            },
        )
    };
    for (expired, unregistered, session, allowed) in [
        (true, true, "boot", true),
        (false, true, "boot", false),
        (true, false, "boot", false),
        (true, true, "other", false),
    ] {
        // The retained Environment prevents collection of the departed node.
        let (_rig, rpc) = inspect_node_tests::fixture(false).await;
        rpc.unregister_node(request(
            "node",
            pb::UnregisterNodeRequest {
                node_id: "node".into(),
                session_id: "boot".into(),
            },
        ))
        .await
        .unwrap();
        if allowed {
            rpc.register_node(registration("replacement"))
                .await
                .unwrap();
            let replay = rpc.register_node(registration("boot")).await.unwrap_err();
            assert_eq!(replay.code(), tonic::Code::FailedPrecondition);
            assert_eq!(replay.message(), "retired node session");
            continue;
        }
        // Remove one piece of departure evidence at a time while the
        // heartbeat is fresh, including a retirement for a different session.
        {
            let mut state = rpc.0.state.lock().await;
            let node = state.nodes.get_mut("node").unwrap();
            node.retirement.as_mut().unwrap().unregistered = unregistered;
            node.session.as_mut().unwrap().id = session.into();
            state.live.get_mut("node").unwrap().expired = expired;
        }
        let error = rpc
            .register_node(registration("replacement"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(error.message(), "another node process is still registered");
    }
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn pending_old_failure_cannot_invalidate_a_recovered_replacement_session() {
    let (_rig, rpc) = inspect_node_tests::fixture(false).await;
    let node = rpc.0.state.lock().await.nodes["node"].node.clone();
    let replacement = rpc
        .0
        .session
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
    {
        let mut state = rpc.0.state.lock().await;
        state.nodes.insert("node".into(), replacement.clone());
        state.pending_failures.insert("node".into(), "boot".into());
        // The previous process's heartbeat may still be present in recovery inputs.
        state.live.get_mut("node").unwrap().last_seen -= Duration::from_secs(61);
    }
    assert!(!rpc
        .invalidate_node_off_state("node", false, true, None, None)
        .await
        .unwrap());
    let state = rpc.0.state.lock().await;
    assert_eq!(state.nodes["node"], replacement);
    assert!(!state.pending_failures.contains_key("node"));
    drop(state);
    assert_eq!(rpc.0.session.get_node("node").await.unwrap(), replacement);
    assert_eq!(
        rpc.0
            .session
            .business_counters()
            .await
            .unwrap()
            .worker_incidents,
        0
    );
    rpc.0
        .state
        .lock()
        .await
        .pending_failures
        .insert("node".into(), "boot".into());
    assert!(rpc
        .invalidate_node_off_state("node", true, false, Some("replacement"), None)
        .await
        .unwrap());
    assert!(
        rpc.0
            .session
            .get_node("node")
            .await
            .unwrap()
            .retirement
            .unwrap()
            .unregistered
    );
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn new_primary_resumes_closed_session_members_without_waiting_for_probes() {
    for planned in [false, true] {
        let rig = cancellation_test_redis::Redis::new().await;
        let store = rig.store().await;
        let old = store.begin(1).await.unwrap();
        old.register_session(
            Node::try_from(report("lost")).unwrap(),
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
        let spec: EnvironmentSpec=serde_json::from_value(serde_json::json!({"id":"closed-owner","tenant_id":"tenant","image":"image",
        "runtime_class":"runc","priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}})).unwrap();
        old.claim(
            spec,
            &crate::storage::LocalClaim {
                request_id: String::new(),
                node_id: "lost".into(),
                node_session_id: "boot".into(),
                devices: vec![],
            },
        )
        .await
        .unwrap();
        let mut running = old.get("closed-owner").await.unwrap().effective_record();
        running.state = EnvironmentState::Running;
        running.runtime.control_token_hash = Some([1; 32]);
        running.revision = 2;
        running.runtime.id = format!("closed-owner-{}", running.assignment.generation);
        running.runtime.ip = Some("127.0.0.1".parse().unwrap());
        running.resources_held = true;
        old.commit(running).await.unwrap();
        old.close_node_session("lost", "boot", planned)
            .await
            .unwrap();
        let next = store.begin(1).await.unwrap();
        assert_eq!(
            old.invalidate_node_page("lost", "boot", None).await,
            Err(Error::Conflict)
        );
        let rpc = CoordinatorRpc::new(
            next.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(rpc
            .0
            .state
            .lock()
            .await
            .pending_failures
            .contains_key("lost"));
        assert_eq!(rpc.expire_nodes().await.unwrap(), 1);
        assert!(next.get("closed-owner").await.unwrap().invalidated);
        let counters = next.business_counters().await.unwrap();
        assert_eq!(counters.worker_incidents, u64::from(!planned));
        let reason = if planned {
            adx_core::observation::InterruptionReason::Unknown
        } else {
            adx_core::observation::InterruptionReason::NodeUnreachable
        };
        assert_eq!(counters.interruptions[2][reason as usize], 1);
        assert_eq!(
            next.get_node("lost")
                .await
                .unwrap()
                .retirement
                .unwrap()
                .unregistered,
            planned
        );
        eprintln!(
            "CLOSED_SESSION_RESTART planned={planned} worker_incidents={}",
            counters.worker_incidents
        );
        assert!(!rpc
            .0
            .state
            .lock()
            .await
            .scheduler
            .snapshot()
            .environments()
            .contains_key("closed-owner"));
    }
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn node_failure_task_panics_are_not_reported_as_retryable_storage_failures() {
    let (_rig, rpc) = inspect_node_tests::fixture(false).await;
    let poison = rpc.clone();
    assert!(std::thread::spawn(move || {
        let _registry = poison.0.create_locks.lock().unwrap();
        panic!("poison node failure lock registry for this test");
    })
    .join()
    .is_err());
    let result = tokio::spawn(async move {
        rpc.invalidate_node_off_state("node", false, true, None, None)
            .await
    })
    .await;
    let panic = result.expect_err("an invariant panic must not become a retryable storage error");
    assert!(panic.is_panic());
}
