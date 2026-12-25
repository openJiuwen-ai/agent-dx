use super::*;
use crate::storage::{MaintenanceEnd, ProcessMaintenanceReceipt};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepare {
    owner: String,
    node_id: String,
    pod_uid: String,
    expected_session_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn process_maintenance_http_expiry_reconciliation_and_release() {
        for hold_commit in [false, true] {
            exercise_maintenance(hold_commit, false).await;
            exercise_maintenance(hold_commit, true).await;
        }
    }

    async fn exercise_maintenance(hold_commit: bool, draining: bool) {
        use crate::rpc::node_failure_tests::{redis_proxy::Proxy, report};
        use pb::coordinator_service_server::CoordinatorService;

        let redis = cancellation_test_redis::Redis::new().await;
        let proxy = Proxy::new(&redis.url).await;
        let store = crate::storage::RedisStore::connect(
            &proxy.url,
            "maintenance_http",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        for id in ["node", "peer"] {
            let request = report(id);
            session
                .register_session(
                    Node::try_from(request.clone()).unwrap(),
                    request.node_address,
                    request.proxy_address,
                    Some(NodeSession {
                        id: request.session_id,
                        sequence: 1,
                        routable: true,
                    }),
                )
                .await
                .unwrap();
        }
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let heartbeat = |id: &str, session_id: &str, sequence, disk_bytes| {
            let mut request = report(id);
            request.session_id = session_id.into();
            request.heartbeat_sequence = sequence;
            request.capacity.as_mut().unwrap().disk_bytes = disk_bytes;
            node_request(id, request)
        };
        rpc.register_node(heartbeat("peer", "boot", 2, 0))
            .await
            .unwrap();
        let prepare = json!({"owner":"owner","node_id":"node","pod_uid":"pod"});
        let expire_on_abort = hold_commit && !draining;
        let status = || {
            rpc.process_maintenance_http(
                &hyper::Method::GET,
                "/v1/node-process-maintenance/owner",
                Value::Null,
            )
        };
        // Exercise heartbeats during both the initial read and the committed reply.
        let during_heartbeat =
            async |action: &str, body: Value, session_id: &str, sequence, disk_bytes| {
                let generation = rpc.0.state.lock().await.recovery_generation;
                if !hold_commit {
                    proxy.stall(1);
                } else if action == "prepare" {
                    proxy.hold_matching_response(b"local owner_node=");
                } else {
                    proxy.hold_matching_response(b"redis.call('HDEL',KEYS[3],ARGV[6])");
                }
                let path = format!("/v1/node-process-maintenance/{action}");
                let drain = draining && action == "release";
                let pending = rpc.process_maintenance_http(&hyper::Method::POST, &path, body);
                let (value, ()) = tokio::join!(pending, async {
                    tokio::time::timeout(Duration::from_secs(2), proxy.gate.reached.notified())
                        .await
                        .unwrap();
                    if expire_on_abort && action == "abort" {
                        rpc.0
                            .state
                            .lock()
                            .await
                            .live
                            .get_mut("node")
                            .unwrap()
                            .last_seen -= rpc.0.heartbeat_timeout;
                        proxy.release();
                        return;
                    }
                    let mut request = heartbeat("node", session_id, sequence, disk_bytes);
                    if drain {
                        request.get_mut().accepting_allocations = false;
                        request.get_mut().admission_blockers =
                            vec![pb::NodeAdmissionBlocker::Draining as i32];
                    }
                    rpc.register_node(request).await.unwrap();
                    proxy.release();
                });
                let value = match value {
                    Err(Error::Conflict) if drain => return status().await.unwrap(),
                    result => result.unwrap(),
                };
                let state = rpc.0.state.lock().await;
                assert_eq!(state.recovery_generation, generation);
                state.healthy().unwrap();
                let current = &state.nodes["node"];
                if expire_on_abort && action == "abort" {
                    assert_eq!(value["accepting_allocations"], current.node.available);
                    return value;
                }
                assert_eq!(current.session.as_ref().unwrap().sequence, sequence);
                assert_eq!(current.node.capacity.disk_bytes, disk_bytes);
                assert_eq!(session.observed_node("node").as_ref(), Some(current));
                value
            };
        for (request, sequence, disk_bytes) in [
            (
                json!({"owner":"peer-owner","node_id":"peer","pod_uid":"peer-pod"}),
                2,
                55_039_254_528,
            ),
            (prepare.clone(), 3, 55_039_045_632),
        ] {
            let value = during_heartbeat("prepare", request, "boot", sequence, disk_bytes).await;
            assert_eq!(value["state"], "active");
            assert_eq!(value["accepting_allocations"], false);
        }
        let restarted = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert!(
            restarted.0.state.lock().await.nodes["node"]
                .session
                .as_ref()
                .unwrap()
                .routable
        );
        assert_eq!(
            rpc.process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/prepare",
                prepare
            )
            .await
            .unwrap()["owner"],
            "owner"
        );
        {
            let mut state = rpc.0.state.lock().await;
            state.recovering.insert(
                "node".into(),
                RecoveryWatch {
                    since: tokio::time::Instant::now() - Duration::from_secs(120),
                    probe_failures: 0,
                },
            );
            assert!(!state.unconfirmed("node", Duration::from_secs(1)));
            state.invalidate_node("node").await.unwrap();
            assert!(state.nodes["node"].session.as_ref().unwrap().routable);
        }
        let request = report("node");
        let saved = session
            .register_session(
                Node::try_from(request.clone()).unwrap(),
                request.node_address,
                request.proxy_address,
                Some(NodeSession {
                    id: "new".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            state.nodes.insert("node".into(), saved);
            state.live.insert(
                "node".into(),
                LiveNode {
                    create_channel: Default::default(),
                    session: "new".into(),
                    sequence: 1,
                    expired: false,
                    inspected: true,
                    last_seen: tokio::time::Instant::now(),
                    report: pb::RegisterNodeRequest {
                        node_id: "node".into(),
                        session_id: "new".into(),
                        heartbeat_sequence: 1,
                        reconciling: true,
                        accepting_allocations: false,
                        ..Default::default()
                    },
                },
            );
        }
        let release = json!({"owner":"owner","node_id":"node","expected_session_id":"new"});
        assert_eq!(
            rpc.process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/release",
                release.clone()
            )
            .await
            .unwrap_err(),
            Error::Conflict
        );
        rpc.register_node(heartbeat("node", "new", 2, 1024))
            .await
            .unwrap();
        let released = during_heartbeat("release", release.clone(), "new", 3, 768).await;
        assert_eq!(released["state"], "released");
        assert_eq!(released["released_session_id"], "new");
        let replay = rpc.process_maintenance_http(
            &hyper::Method::POST,
            "/v1/node-process-maintenance/release",
            release,
        );
        if draining {
            proxy.stall(1);
            let (result, ()) = tokio::join!(replay, async {
                proxy.gate.reached.notified().await;
                let pause = session.pause_publication_recovery();
                rpc.0.state.lock().await.set_recovery(true);
                let (recovered, ()) = tokio::join!(biased; rpc.0.recovered_state(), async {
                    proxy.release();
                    pause.read.notified().await;
                    pause.resume.notify_one();
                });
                drop(recovered.unwrap());
            });
            assert_eq!(result.unwrap(), released);
        } else {
            assert_eq!(replay.await.unwrap(), released);
        }
        assert_eq!(status().await.unwrap(), released);
        let spec = serde_json::from_value(json!({
            "id":"placement", "tenant_id":"tenant", "image":"img", "runtime_class":"runc",
            "priority":0, "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
        }))
        .unwrap();
        let shard = {
            let mut state = rpc.0.state.lock().await;
            let shard = state.scheduler.submit(spec).unwrap();
            let placed = state.scheduler.schedule(shard).unwrap();
            assert_eq!(released["accepting_allocations"], !draining);
            assert_eq!(
                placed.as_ref().map(|a| a.node_id.as_str()),
                (!draining).then_some("node")
            );
            shard
        };
        if draining {
            rpc.register_node(heartbeat("node", "new", 4, 768))
                .await
                .unwrap();
            let mut state = rpc.0.state.lock().await;
            assert_eq!(
                state.scheduler.schedule(shard).unwrap().unwrap().node_id,
                "node"
            );
        }
        rpc.process_maintenance_http(
            &hyper::Method::POST,
            "/v1/node-process-maintenance/prepare",
            json!({"owner":"next","node_id":"node","pod_uid":"pod"}),
        )
        .await
        .unwrap();
        let aborted = during_heartbeat(
            "abort",
            json!({"owner":"next","node_id":"node","expected_session_id":"new"}),
            "new",
            5,
            512,
        )
        .await;
        assert_eq!(aborted["accepting_allocations"], !expire_on_abort);
        assert_eq!(aborted["state"], "aborted");
        assert!(rpc.0.state.lock().await.nodes["node"]
            .process_maintenance
            .is_none());
    }

    struct LoopbackNodeSession {
        node_id: String,
        session: Arc<std::sync::Mutex<String>>,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[tonic::async_trait]
    impl pb::node_service_server::NodeService for LoopbackNodeSession {
        async fn get_session(
            &self,
            _: Request<pb::GetNodeSessionRequest>,
        ) -> std::result::Result<Response<pb::GetNodeSessionResponse>, Status> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Response::new(pb::GetNodeSessionResponse {
                node_id: self.node_id.clone(),
                session_id: self.session.lock().unwrap().clone(),
            }))
        }
        async fn get_environment_control(
            &self,
            _: Request<pb::NodeGetEnvironmentControlRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentControlRecord>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn batch_get_environment_control(
            &self,
            _: Request<pb::NodeBatchGetEnvironmentControlRequest>,
        ) -> std::result::Result<Response<pb::BatchGetEnvironmentControlResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn update_environment_control(
            &self,
            _: Request<pb::NodeUpdateEnvironmentControlRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentControlRecord>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn apply_node_upgrade_control(
            &self,
            _: Request<pb::NodeUpgradeControl>,
        ) -> std::result::Result<Response<pb::NodeUpgradeInspection>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn inspect_node_upgrade(
            &self,
            _: Request<pb::NodeUpgradeInspectRequest>,
        ) -> std::result::Result<Response<pb::NodeUpgradeInspection>, Status> {
            Ok(Response::new(pb::NodeUpgradeInspection {
                protocol_version: 3,
                node_session_id: self.session.lock().unwrap().clone(),
                observed_pod_uid: "pod-1".into(),
                ..Default::default()
            }))
        }
        async fn check_node_recovery_admission(
            &self,
            _: Request<pb::NodeRecoveryAdmissionRequest>,
        ) -> std::result::Result<Response<pb::NodeRecoveryAdmissionResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn wake_node_reconciliation(
            &self,
            _: Request<pb::WakeNodeReconciliationRequest>,
        ) -> std::result::Result<Response<pb::WakeNodeReconciliationResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn create_local_environment(
            &self,
            _: Request<pb::LocalEnvironmentCreateRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn recover_environment(
            &self,
            _: Request<pb::RecoverEnvironmentRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn create_environment(
            &self,
            _: Request<pb::StartAssignedEnvironmentRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn delete_environment(
            &self,
            _: Request<pb::DeleteEnvironmentRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn pause_environment(
            &self,
            _: Request<pb::PauseEnvironmentRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn resume_environment(
            &self,
            _: Request<pb::ResumeEnvironmentRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn ensure_environment_running(
            &self,
            _: Request<pb::EnsureEnvironmentRunningRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn update_network_policy(
            &self,
            _: Request<pb::UpdateNetworkPolicyRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn reload_environment(
            &self,
            _: Request<pb::ReloadEnvironmentRequest>,
        ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn create_snapshot(
            &self,
            _: Request<pb::CreateSnapshotRequest>,
        ) -> std::result::Result<Response<pb::CreateSnapshotResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn collect_snapshot(
            &self,
            _: Request<pb::CollectSnapshotRequest>,
        ) -> std::result::Result<Response<pb::CollectSnapshotResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn collect_checkpoint_cleanup(
            &self,
            _: Request<pb::CollectCheckpointCleanupRequest>,
        ) -> std::result::Result<Response<pb::CollectCheckpointCleanupResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn elasticity_pause_checkpoint(
            &self,
            _: Request<pb::ElasticityPauseCheckpointRequest>,
        ) -> std::result::Result<Response<pb::ElasticityPauseCheckpointResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn elasticity_restore(
            &self,
            _: Request<pb::ElasticityRestoreRequest>,
        ) -> std::result::Result<Response<pb::ElasticityRestoreResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn elasticity_shim_wake(
            &self,
            _: Request<pb::ElasticityShimWakeRequest>,
        ) -> std::result::Result<Response<pb::ElasticityShimWakeResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
        async fn elasticity_drop_peak(
            &self,
            _: Request<pb::ElasticityDropPeakRequest>,
        ) -> std::result::Result<Response<pb::ElasticityDropPeakResponse>, Status> {
            Err(Status::unimplemented("fixture"))
        }
    }

    fn node_request<T>(node_id: &str, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request
            .metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        request.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(node_id.as_bytes()),
        );
        request
    }

    #[tokio::test]
    async fn real_get_session_takeover_past_heartbeat_timeout_retains_published_routes() {
        use adx_protocol::control::{
            coordinator_service_server::CoordinatorService, route_service_server::RouteService,
        };
        use tokio_stream::StreamExt;

        let redis = cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(
            &redis.url,
            "maintenance_real_takeover",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let publisher = crate::routes::RoutePublisher::new(session.clone(), Peers::network());
        publisher.refresh().await.unwrap();
        let updater = publisher.clone();
        let publisher_task = tokio::spawn(updater.run(Duration::from_millis(10)));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = listener.local_addr().unwrap().to_string();
        let proxy_addr = "127.0.0.1:17002".to_string();
        let active_session = Arc::new(std::sync::Mutex::new("old".to_string()));
        let get_session_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let node_server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(pb::node_service_server::NodeServiceServer::new(
                    LoopbackNodeSession {
                        node_id: "node".into(),
                        session: active_session.clone(),
                        calls: get_session_calls.clone(),
                    },
                ))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );

        let capacity = pb::Resources {
            cpu_millis: 4000,
            memory_bytes: 4 * 1024 * 1024 * 1024,
            disk_bytes: 0,
        };
        rpc.register_node(node_request(
            "node",
            pb::RegisterNodeRequest {
                node_id: "node".into(),
                node_address: node_addr.clone(),
                proxy_address: proxy_addr.clone(),
                capacity: Some(capacity),
                runtime_classes: vec!["runsc".into()],
                session_id: "old".into(),
                heartbeat_sequence: 1,
                accepting_allocations: false,
                reconciling: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        inspection::inspect(
            rpc.inspect_node(node_request(
                "node",
                pb::InspectNodeRequest {
                    node_id: "node".into(),
                    session_id: "old".into(),
                    ..Default::default()
                },
            ))
            .await,
        )
        .await
        .unwrap();
        rpc.register_node(node_request(
            "node",
            pb::RegisterNodeRequest {
                node_id: "node".into(),
                node_address: node_addr.clone(),
                proxy_address: proxy_addr.clone(),
                capacity: Some(capacity),
                runtime_classes: vec!["runsc".into()],
                session_id: "old".into(),
                heartbeat_sequence: 2,
                accepting_allocations: true,
                reconciling: false,
                ..Default::default()
            },
        ))
        .await
        .unwrap();

        // Persist one Running environment assigned to "node" so RoutePublisher publishes it.
        let env_spec: adx_core::EnvironmentSpec = serde_json::from_value(json!({
            "id": "env-live", "tenant_id": "tenant", "image": "img",
            "runtime_class": "runsc", "priority": 0,
            "resources": {"cpu_millis": 500, "memory_bytes": 1024, "disk_bytes": 0}
        }))
        .unwrap();
        let assignment = adx_core::Assignment {
            environment_id: "env-live".into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let reserved = session
            .reserve(env_spec.clone(), assignment.clone())
            .await
            .unwrap();
        let runtime_id = adx_core::runtime_id(&reserved.spec.id, reserved.assignment.generation);
        let running = adx_core::EnvironmentRecord {
            observation: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
            spec: env_spec,
            assignment: reserved.assignment,
            revision: 1,
            state: adx_core::EnvironmentState::Running,
            runtime: adx_core::Runtime {
                control_token_hash: Some([1; 32]),
                id: runtime_id,
                ip: Some("10.0.0.10".parse().unwrap()),
            },
            resources_held: true,
            checkpoint: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            last_operation: None,
        };
        session.commit(running).await.unwrap();
        publisher.refresh().await.unwrap();

        let mut watch_req = Request::new(pb::WatchRoutesRequest {});
        watch_req
            .metadata_mut()
            .insert("adx-component", "ingress".parse().unwrap());
        let mut route_stream = publisher
            .watch_routes(watch_req)
            .await
            .unwrap()
            .into_inner();
        let initial = tokio::time::timeout(Duration::from_secs(2), route_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            initial
                .upserts
                .iter()
                .any(|route| route.environment_id == "env-live"),
            "initial published route must include env-live"
        );

        let prepare = json!({
            "owner": "owner-real",
            "node_id": "node",
            "pod_uid": "pod-1",
            "expected_session_id": "old"
        });
        let active = rpc
            .process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/prepare",
                prepare.clone(),
            )
            .await
            .unwrap();
        assert_eq!(active["state"], "active");
        assert_eq!(active["accepting_allocations"], false);

        // Age only the old heartbeat so Redis latency during release cannot also
        // exhaust a shortened timeout for the replacement session.
        {
            let mut state = rpc.0.state.lock().await;
            state.live.get_mut("node").unwrap().last_seen -= rpc.0.heartbeat_timeout;
        }
        rpc.expire_nodes().await.unwrap();
        let snap_after_expire = session.snapshot().await.unwrap();
        let env_after_expire = &snap_after_expire.environments["env-live"];
        assert!(!env_after_expire.invalidated);
        assert_eq!(
            env_after_expire.effective_record().state,
            adx_core::EnvironmentState::Running
        );

        // Switch loopback NodeService to "new" and call real RegisterNode(reconciling=true).
        *active_session.lock().unwrap() = "new".into();
        rpc.register_node(node_request(
            "node",
            pb::RegisterNodeRequest {
                node_id: "node".into(),
                node_address: node_addr.clone(),
                proxy_address: proxy_addr.clone(),
                capacity: Some(capacity),
                runtime_classes: vec!["runsc".into()],
                session_id: "new".into(),
                heartbeat_sequence: 1,
                accepting_allocations: false,
                reconciling: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        assert!(
            get_session_calls.load(std::sync::atomic::Ordering::SeqCst) >= 1,
            "Coordinator must invoke real NodeService::GetSession during takeover"
        );
        // P1-2: replaying original prepare with expected_session_id="old" after takeover stays idempotent 200.
        let replayed_prepare = rpc
            .process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/prepare",
                prepare,
            )
            .await
            .unwrap();
        assert_eq!(replayed_prepare["state"], "active");
        assert_eq!(replayed_prepare["old_session_id"], "old");
        assert_eq!(replayed_prepare["current_session_id"], "new");
        assert_eq!(replayed_prepare["current_session_routable"], true);
        assert_eq!(replayed_prepare["current_reconciling"], true);
        assert_eq!(replayed_prepare["accepting_allocations"], false);

        // Finish reconciling (InspectNode + RegisterNode reconciling=false) and release maintenance.
        inspection::inspect(
            rpc.inspect_node(node_request(
                "node",
                pb::InspectNodeRequest {
                    node_id: "node".into(),
                    session_id: "new".into(),
                    ..Default::default()
                },
            ))
            .await,
        )
        .await
        .unwrap();
        rpc.register_node(node_request(
            "node",
            pb::RegisterNodeRequest {
                node_id: "node".into(),
                node_address: node_addr,
                proxy_address: proxy_addr,
                capacity: Some(capacity),
                runtime_classes: vec!["runsc".into()],
                session_id: "new".into(),
                heartbeat_sequence: 2,
                accepting_allocations: true,
                reconciling: false,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        let released = rpc
            .process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/release",
                json!({
                    "owner": "owner-real",
                    "node_id": "node",
                    "expected_session_id": "new"
                }),
            )
            .await
            .unwrap();
        assert_eq!(released["state"], "released");
        assert_eq!(released["released"], true);
        assert_eq!(released["released_session_id"], "new");
        assert_eq!(released["accepting_allocations"], true);

        let target_revision = session.revision().await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let frame = tokio::time::timeout_at(deadline, route_stream.next())
                .await
                .expect("timed out waiting for the maintenance release revision")
                .expect("route stream closed before the maintenance release revision")
                .expect("route stream failed during maintenance takeover");
            assert!(
                !frame.deleted.iter().any(|id| id == "env-live"),
                "RoutePublisher must never withdraw env-live during maintenance takeover: {frame:?}"
            );
            if frame.reset {
                assert!(
                    frame
                        .upserts
                        .iter()
                        .any(|route| route.environment_id == "env-live"),
                    "reset frame must retain env-live"
                );
            }
            if frame.revision >= target_revision {
                break;
            }
        }
        publisher.close_subscriptions();
        publisher_task.abort();
        node_server.abort();
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Finish {
    owner: String,
    node_id: String,
    expected_session_id: Option<String>,
}

struct MaintenanceWrite {
    session: Session,
    recovery: u64,
    transport: u64,
    timeout: Duration,
    node: Option<StoredNode>,
    accepting: Option<bool>,
}

impl MaintenanceWrite {
    fn heartbeat(&self) -> Option<(&NodeSession, bool)> {
        Some((self.node.as_ref()?.session.as_ref()?, self.accepting?))
    }

    fn publish<T>(self, state: &mut State, result: Result<(T, Option<StoredNode>)>) -> Result<T> {
        let (value, node) = result.inspect_err(|error| {
            if matches!(error, Error::Unavailable(_)) {
                state.set_recovery(true);
            }
        })?;
        if let Some(mut node) = node {
            let current = state.nodes.get(&node.node.id);
            let mut expected = self.node;
            let admission = state.maintenance_admission(&node.node.id, self.timeout);
            // Even an unchanged heartbeat can expire while Redis is committing.
            let mut refresh = node.node.available && admission != Some(true);
            node.node.available &= admission == Some(true);
            // A heartbeat can see either side of the maintenance commit.
            if let (Some(snapshot), Some(live), Some(saved)) =
                (expected.as_mut(), current, node.session.as_mut())
            {
                match (&mut snapshot.session, &live.session) {
                    (Some(before), Some(now))
                        if now.id == saved.id
                            && now.sequence > before.sequence
                            && admission == self.accepting =>
                    {
                        before.sequence = now.sequence;
                        // Capacity is sampled with each heartbeat, including free disk space.
                        snapshot.node.capacity = live.node.capacity;
                        if snapshot.process_maintenance.is_some()
                            != node.process_maintenance.is_some()
                            && live.process_maintenance == node.process_maintenance
                        {
                            snapshot
                                .process_maintenance
                                .clone_from(&node.process_maintenance);
                            snapshot.node.available = node.node.available;
                        }
                        if now.sequence > saved.sequence {
                            saved.sequence = now.sequence;
                            node.node.capacity = live.node.capacity;
                            refresh = true;
                        }
                    }
                    _ => {}
                }
            }
            if state.needs_recovery
                || state.recovery_generation != self.recovery
                || state.session.epoch() != self.session.epoch()
                || self.session.transport_generation() != self.transport
                || current != expected.as_ref()
            {
                state.set_recovery(true);
                return Err(Error::Conflict);
            }
            if refresh {
                // The Redis reply replaced the heartbeat in the publication catalog.
                self.session.observe_node(node.clone());
            }
            state.apply_maintenance_node(node)?;
        }
        Ok(value)
    }
}

impl State {
    fn maintenance_write(&self, id: &str, timeout: Duration) -> MaintenanceWrite {
        MaintenanceWrite {
            session: self.session.clone(),
            recovery: self.recovery_generation,
            transport: self.session.transport_generation(),
            timeout,
            node: self.nodes.get(id).cloned(),
            accepting: self.maintenance_admission(id, timeout),
        }
    }

    fn maintenance_admission(&self, id: &str, timeout: Duration) -> Option<bool> {
        let node = self.nodes.get(id)?;
        let live = self.live.get(id)?;
        if !live.matches_registration(node)
            || live.report.reconciling
            || !live.inspected
            || live.fresh_heartbeat_age(timeout).is_none()
        {
            return None;
        }
        Some(live.report.accepting_allocations)
    }

    fn apply_maintenance_node(&mut self, node: StoredNode) -> Result<()> {
        let id = node.node.id.clone();
        if let Err(error) = self.scheduler.register_at(node.node.clone(), node.shard_id) {
            self.set_recovery(true);
            return Err(error);
        }
        self.nodes.insert(id.clone(), node);
        self.observe_metric_node(&id);
        Ok(())
    }

    fn active_maintenance_status(&self, owner: &str) -> Result<Value> {
        let (node, maintenance) = self
            .nodes
            .values()
            .filter_map(|node| {
                node.process_maintenance
                    .as_ref()
                    .map(|maintenance| (node, maintenance))
            })
            .find(|(_, maintenance)| maintenance.owner == owner)
            .ok_or(Error::NotFound)?;
        let current = node.session.as_ref();
        let reconciling = self
            .live
            .get(&maintenance.node_id)
            .is_none_or(|live| !live.matches_registration(node) || live.report.reconciling);
        Ok(json!({
            "owner": owner, "node_id": maintenance.node_id, "pod_uid": maintenance.pod_uid,
            "state": "active", "old_session_id": maintenance.old_session_id,
            "current_session_id": current.map(|session| &session.id),
            "current_session_routable": node.serves_existing_routes(),
            "current_reconciling": reconciling,
            "admin_scheduling_paused": node.scheduling_paused,
            "accepting_allocations": node.node.available,
            "released": false, "aborted": false, "abort_reason": null,
            "released_session_id": null, "released_at_unix_ms": null,
        }))
    }
}

fn terminal_status(state: &State, receipt: ProcessMaintenanceReceipt, timeout: Duration) -> Value {
    let current = state.nodes.get(&receipt.node_id).filter(|node| {
        node.session
            .as_ref()
            .is_some_and(|session| session.id == receipt.released_session_id)
    });
    let (routable, reconciling, paused, available) = current.map_or(
        (
            receipt.session_routable,
            !receipt.session_routable,
            receipt.admin_scheduling_paused,
            receipt.accepting_allocations,
        ),
        |node| {
            let admission = state.maintenance_admission(&receipt.node_id, timeout);
            (
                node.serves_existing_routes(),
                admission.is_none(),
                node.scheduling_paused,
                node.node.available && admission == Some(true),
            )
        },
    );
    json!({
        "owner": receipt.owner, "node_id": receipt.node_id, "pod_uid": receipt.pod_uid,
        "state": if receipt.abort_reason.is_some() { "aborted" } else { "released" },
        "old_session_id": receipt.old_session_id,
        "current_session_id": receipt.released_session_id,
        "current_session_routable": routable,
        "current_reconciling": reconciling,
        "admin_scheduling_paused": paused,
        "accepting_allocations": available,
        "released": true,
        "aborted": receipt.abort_reason.is_some(),
        "abort_reason": receipt.abort_reason,
        "released_session_id": receipt.released_session_id,
        "released_at_unix_ms": receipt.released_at_unix_ms,
    })
}

impl CoordinatorRpc {
    pub(super) async fn expire_process_maintenance(&self, id: &str, now: u64) -> Result<bool> {
        let state = self.0.recovered_state().await?;
        state.healthy()?;
        let Some(owner) = state
            .nodes
            .get(id)
            .and_then(|node| node.process_maintenance.as_ref())
            .filter(|maintenance| maintenance.expired_at(now))
            .map(|maintenance| maintenance.owner.clone())
        else {
            return Ok(false);
        };
        let write = state.maintenance_write(id, self.0.heartbeat_timeout);
        drop(state);
        let result = write
            .session
            .finish_process_maintenance(&owner, id, MaintenanceEnd::Expire, write.heartbeat())
            .await;
        let mut state = self.0.state.lock().await;
        write.publish(&mut state, result)?;
        self.0.changed.notify_waiters();
        Ok(true)
    }

    pub(crate) async fn process_maintenance_http(
        &self,
        method: &hyper::Method,
        path: &str,
        body: Value,
    ) -> Result<Value> {
        let suffix = path
            .strip_prefix("/v1/node-process-maintenance/")
            .ok_or(Error::NotFound)?;
        if *self.0.draining.borrow() {
            return Err(Error::Unavailable(
                "Coordinator handover in progress; retry against the next primary".into(),
            ));
        }
        let mut state = self.0.recovered_state().await?;
        state.healthy()?;
        let owner = match (method, suffix) {
            (&hyper::Method::POST, "prepare") => {
                let request: Prepare = serde_json::from_value(body)
                    .map_err(|_| Error::Invalid("invalid maintenance prepare request".into()))?;
                drop(state);
                self.expire_process_maintenance(
                    &request.node_id,
                    adx_core::observation::now_millis()?,
                )
                .await?;
                state = self.0.recovered_state().await?;
                state.healthy()?;
                if state.heartbeat_expired(&request.node_id, self.0.heartbeat_timeout) {
                    drop(state);
                    self.invalidate_node_off_state(&request.node_id, false, true, None, None)
                        .await?;
                    state = self.0.recovered_state().await?;
                    state.healthy()?;
                    self.0.changed.notify_waiters();
                }
                let write = state.maintenance_write(&request.node_id, self.0.heartbeat_timeout);
                if !state.in_process_maintenance(&request.node_id) && write.accepting.is_none() {
                    return Err(Error::Conflict);
                }
                drop(state);
                let result = write
                    .session
                    .prepare_process_maintenance(
                        request.owner.clone(),
                        request.node_id,
                        request.pod_uid,
                        request.expected_session_id.as_deref().or_else(|| {
                            let node = write.node.as_ref()?;
                            node.process_maintenance
                                .as_ref()
                                .map(|maintenance| maintenance.old_session_id.as_str())
                                .or_else(|| {
                                    node.session.as_ref().map(|session| session.id.as_str())
                                })
                        }),
                    )
                    .await;
                state = self.0.state.lock().await;
                write.publish(&mut state, result.map(|node| ((), Some(node))))?;
                self.0.changed.notify_waiters();
                request.owner
            }
            (&hyper::Method::POST, "release" | "abort") => {
                let request: Finish = serde_json::from_value(body)
                    .map_err(|_| Error::Invalid("invalid maintenance completion request".into()))?;
                let expected = request.expected_session_id.as_deref();
                let end = if suffix == "release" {
                    MaintenanceEnd::Release(expected.ok_or_else(|| {
                        Error::Invalid("release requires an expected session ID".into())
                    })?)
                } else {
                    MaintenanceEnd::Abort(expected)
                };
                let write = state.maintenance_write(&request.node_id, self.0.heartbeat_timeout);
                drop(state);
                let result = write
                    .session
                    .finish_process_maintenance(
                        &request.owner,
                        &request.node_id,
                        end,
                        write.heartbeat(),
                    )
                    .await;
                state = self.0.recovered_state().await?;
                let receipt = write.publish(&mut state, result)?;
                self.0.changed.notify_waiters();
                return Ok(terminal_status(&state, receipt, self.0.heartbeat_timeout));
            }
            (&hyper::Method::GET, owner) if !owner.is_empty() && !owner.contains('/') => {
                // Preserve the active observation if completion races the receipt read.
                let active = state.active_maintenance_status(owner);
                let session = state.session.clone();
                drop(state);
                let receipt = session.process_maintenance_receipt(owner).await?;
                state = self.0.recovered_state().await?;
                state.healthy()?;
                if let Some(receipt) = receipt {
                    return Ok(terminal_status(&state, receipt, self.0.heartbeat_timeout));
                }
                return active;
            }
            _ => return Err(Error::NotFound),
        };
        state.active_maintenance_status(&owner)
    }
}
