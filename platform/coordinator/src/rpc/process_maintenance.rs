use super::*;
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
        let redis = cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(
            &redis.url,
            "maintenance_http",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        let node: Node = serde_json::from_value(json!({
            "id":"node", "capacity":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},
            "available":true,"labels":{},"devices":[],"runtime_classes":["runsc"]
        }))
        .unwrap();
        session
            .register_session(
                node.clone(),
                "localhost:1".into(),
                "localhost:2".into(),
                Some(NodeSession {
                    id: "old".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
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
        let saved = session
            .register_session(
                node.clone(),
                "localhost:1".into(),
                "localhost:2".into(),
                Some(NodeSession {
                    id: "old".into(),
                    sequence: 2,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        rpc.0.state.lock().await.nodes.insert("node".into(), saved);
        let prepare = json!({"owner":"owner","node_id":"node","pod_uid":"pod"});
        let value = rpc
            .process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/prepare",
                prepare.clone(),
            )
            .await
            .unwrap();
        assert_eq!(value["state"], "active");
        assert_eq!(value["accepting_allocations"], false);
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
        let saved = session
            .register_session(
                node,
                "localhost:1".into(),
                "localhost:2".into(),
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
        rpc.0
            .state
            .lock()
            .await
            .live
            .get_mut("node")
            .unwrap()
            .report
            .reconciling = false;
        let released = rpc
            .process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/release",
                release.clone(),
            )
            .await
            .unwrap();
        assert_eq!(released["state"], "released");
        assert_eq!(released["released_session_id"], "new");
        assert_eq!(
            rpc.process_maintenance_http(
                &hyper::Method::POST,
                "/v1/node-process-maintenance/release",
                release
            )
            .await
            .unwrap(),
            released
        );
        assert_eq!(
            rpc.process_maintenance_http(
                &hyper::Method::GET,
                "/v1/node-process-maintenance/owner",
                Value::Null
            )
            .await
            .unwrap(),
            released
        );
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
            Err(Status::unimplemented("fixture"))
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
        let rpc = CoordinatorRpc::with_heartbeat_timeout(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(3),
            Duration::from_millis(150),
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

        // Wait past heartbeat_timeout and run real expiration sweep: env-live must survive.
        tokio::time::sleep(Duration::from_millis(220)).await;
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

        // Drain all RoutePublisher frames emitted during the entire takeover and assert env-live was NEVER deleted.
        tokio::time::sleep(Duration::from_millis(60)).await;
        while let Ok(Some(Ok(frame))) =
            tokio::time::timeout(Duration::from_millis(30), route_stream.next()).await
        {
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
        }
        publisher.close_subscriptions();
        publisher_task.abort();
        node_server.abort();
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Release {
    owner: String,
    node_id: String,
    expected_session_id: String,
}

impl CoordinatorRpc {
    pub(crate) async fn process_maintenance_http(
        &self,
        method: &hyper::Method,
        path: &str,
        body: Value,
    ) -> Result<Value> {
        let suffix = path
            .strip_prefix("/v1/node-process-maintenance/")
            .ok_or(Error::NotFound)?;
        let mut state = self.0.recovered_state().await?;
        state.healthy()?;
        let owner = if method == hyper::Method::POST && suffix == "prepare" {
            let request: Prepare = serde_json::from_value(body)
                .map_err(|_| Error::Invalid("invalid maintenance prepare request".into()))?;
            let node = state
                .session
                .prepare_process_maintenance(
                    request.owner.clone(),
                    request.node_id.clone(),
                    request.pod_uid,
                    request.expected_session_id.as_deref(),
                )
                .await?;
            state
                .scheduler
                .register_at(node.node.clone(), node.shard_id)?;
            state.nodes.insert(request.node_id.clone(), node);
            state.observe_metric_node(&request.node_id);
            request.owner
        } else if method == hyper::Method::POST && suffix == "release" {
            let request: Release = serde_json::from_value(body)
                .map_err(|_| Error::Invalid("invalid maintenance release request".into()))?;
            if state
                .session
                .process_maintenance_receipt(&request.owner)
                .await?
                .is_none()
                && state.live.get(&request.node_id).is_none_or(|live| {
                    live.session != request.expected_session_id || live.report.reconciling
                })
            {
                return Err(Error::Conflict);
            }
            state
                .session
                .release_process_maintenance(
                    &request.owner,
                    &request.node_id,
                    &request.expected_session_id,
                )
                .await?;
            let mut node = state.session.get_node(&request.node_id).await?;
            node.node.available = !node.scheduling_paused
                && state.live.get(&request.node_id).is_some_and(|live| {
                    !live.expired
                        && !live.report.reconciling
                        && live.report.accepting_allocations
                        && live.last_seen.elapsed() < self.0.heartbeat_timeout
                });
            state.session.observe_node(node.clone());
            state
                .scheduler
                .register_at(node.node.clone(), node.shard_id)?;
            state.nodes.insert(request.node_id.clone(), node);
            state.observe_metric_node(&request.node_id);
            request.owner
        } else if method == hyper::Method::GET && !suffix.is_empty() && !suffix.contains('/') {
            suffix.to_owned()
        } else {
            return Err(Error::NotFound);
        };
        self.0.changed.notify_waiters();
        let receipt = state.session.process_maintenance_receipt(&owner).await?;
        let (node_id, pod_uid, old_session_id) = if let Some(receipt) = &receipt {
            (
                receipt.node_id.clone(),
                receipt.pod_uid.clone(),
                receipt.old_session_id.clone(),
            )
        } else {
            let maintenance = state
                .nodes
                .values()
                .filter_map(|node| node.process_maintenance.as_ref())
                .find(|pm| pm.owner == owner)
                .ok_or(Error::NotFound)?;
            (
                maintenance.node_id.clone(),
                maintenance.pod_uid.clone(),
                maintenance.old_session_id.clone(),
            )
        };
        let node = state.nodes.get(&node_id);
        let current = node.and_then(|node| node.session.as_ref());
        let reconciling = state
            .live
            .get(&node_id)
            .is_none_or(|live| live.report.reconciling);
        Ok(json!({
            "owner": owner, "node_id": node_id, "pod_uid": pod_uid,
            "state": if receipt.is_some() { "released" } else { "active" },
            "old_session_id": old_session_id,
            "current_session_id": current.map(|session| &session.id),
            "current_session_routable": current.is_some_and(|session| session.routable),
            "current_reconciling": reconciling,
            "admin_scheduling_paused": node.is_some_and(|node| node.scheduling_paused),
            "accepting_allocations": node.is_some_and(|node| node.node.available),
            "released": receipt.is_some(),
            "released_session_id": receipt.as_ref().map(|receipt| &receipt.released_session_id),
            "released_at_unix_ms": receipt.as_ref().map(|receipt| receipt.released_at_unix_ms),
        }))
    }
}
