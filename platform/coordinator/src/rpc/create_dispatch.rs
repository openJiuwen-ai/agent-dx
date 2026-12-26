//! Dispatch a validated central reservation through the lifecycle fast path.
use super::*;

pub(super) struct Plan {
    pub(super) stored: Arc<StoredEnvironment>,
    pub(super) node: StoredNode,
    pub(super) session_id: String,
    pub(super) shared: Option<Arc<OnceCell<Channel>>>,
    pub(super) coordinator_epoch: u64,
    pub(super) lifecycle_version: u64,
}

pub(super) fn prepare(owner: &Inner, state: &State, id: &str) -> Option<Plan> {
    let stored = state.lifecycle.environments.get(id)?;
    if stored.invalidated || stored.recovery.is_some() || stored.result.is_some() {
        return None;
    }
    let node = state.nodes.get(&stored.assignment.node_id)?.clone();
    let session_id = node.session.as_ref()?.id.clone();
    let live = state.live.get(&node.node.id)?;
    if !node.node.available
        || !live.inspected
        || live.expired
        || live.session != session_id
        || live.last_seen.elapsed() >= owner.heartbeat_timeout
    {
        return None;
    }
    let shared =
        (live.report.node_address == node.address).then(|| Arc::clone(&live.create_channel));
    Some(Plan {
        stored,
        node,
        session_id,
        shared,
        coordinator_epoch: state.session.epoch(),
        lifecycle_version: state.lifecycle.version(),
    })
}

impl State {
    pub(super) fn validate_live_central_dispatch(
        &self,
        assignment: &adx_core::Assignment,
        session: &str,
        timeout: Duration,
    ) -> Result<bool> {
        self.healthy()?;
        self.lifecycle
            .validate_pending_dispatch(assignment, session, || {
                self.live_claimant(&assignment.node_id, session, timeout)
                    .map_err(|_| Error::Unavailable("create owner session is not ready".into()))
            })
    }
}

impl CoordinatorRpc {
    pub(super) async fn dispatch_prepared(
        &self,
        spec: &EnvironmentSpec,
        plan: Plan,
        snapshot: Option<pb::ReusableSnapshot>,
        create_deadline: adx_transport::deadline::Deadline,
        stats: &ScheduleStats,
    ) -> std::result::Result<Option<pb::EnvironmentResult>, Status> {
        let Plan {
            stored,
            node,
            session_id,
            shared,
            coordinator_epoch,
            lifecycle_version,
        } = plan;
        let ordinary = create_recovery::ordinary_create(spec);
        if !ordinary
            && !self
                .0
                .lifecycle
                .central_session_matches(&stored.assignment, Some(&session_id))
        {
            return Err(Status::unavailable(
                "create assignment belongs to another node session",
            ));
        }
        let connect_timeout = self.0.timeout.min(create_deadline.remaining()?);
        let response_timeout =
            adx_transport::deadline::create_response_timeout(create_deadline.remaining()?);
        let address = node.address.as_str();
        let connect = |pooled| async move {
            let endpoint = self
                .0
                .node_tls
                .endpoint(address)
                .map_err(|_| Status::invalid_argument("invalid node address"))?
                .connect_timeout(connect_timeout);
            let endpoint = if pooled {
                endpoint
            } else {
                endpoint.timeout(response_timeout)
            };
            endpoint
                .connect()
                .await
                .map_err(|_| Status::unavailable("node channel connect failed"))
        };
        let channel = if let Some(cell) = &shared {
            match tokio::time::timeout(connect_timeout, cell.get_or_try_init(|| connect(true)))
                .await
            {
                Ok(result) => result.cloned(),
                Err(_) => Err(Status::unavailable("node channel connect timed out")),
            }
        } else {
            connect(false).await
        };
        let channel = match channel {
            Ok(channel) => channel,
            Err(error) if error.code() == tonic::Code::InvalidArgument => return Err(error),
            Err(_) => {
                stats.retry(
                    i32::from(tonic::Code::Unavailable).to_string(),
                    "node channel connect failed".into(),
                );
                self.retry_initial(&spec.id, &stored.assignment).await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
                return Ok(None);
            }
        };
        let request = pb::StartAssignedEnvironmentRequest {
            creation_request_id: stored
                .creation
                .as_ref()
                .map(|creation| creation.request_id.clone())
                .unwrap_or_default(),
            create_deadline_unix_millis: create_deadline.unix_millis(),
            snapshot,
            node_session_id: session_id,
            spec: Some(spec.clone().into()),
            assignment: Some(stored.assignment.clone().try_into().map_err(status)?),
            coordinator_epoch,
        };
        let mut request = adx_observability::trace::inject(request);
        let mut response_timeout =
            adx_transport::deadline::create_response_timeout(create_deadline.remaining()?);
        request.set_timeout(response_timeout);
        let mut client =
            pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel));
        if ordinary {
            let node_session = &request.get_ref().node_session_id;
            let timeout = self.0.heartbeat_timeout;
            let valid = self.0.lifecycle.try_validate_live_dispatch(
                &stored.assignment,
                node_session,
                lifecycle_version,
                timeout,
            );
            let valid = match valid {
                Some(valid) => valid.map_err(status)?,
                None => {
                    // Node registration or recovery can clear the cached authority.
                    let state = self.0.state.lock().await;
                    if state.lifecycle.version() != lifecycle_version {
                        return Ok(None);
                    }
                    state
                        .validate_live_central_dispatch(&stored.assignment, node_session, timeout)
                        .map_err(status)?
                }
            };
            if !valid {
                return Ok(None);
            }
            response_timeout =
                adx_transport::deadline::create_response_timeout(create_deadline.remaining()?);
            request.set_timeout(response_timeout);
        }
        let create = client.create_environment(request);
        let result = if shared.is_some() {
            match tokio::time::timeout(response_timeout, create).await {
                Ok(response) => response,
                Err(_) => Err(Status::deadline_exceeded("node create response timed out")),
            }
        } else {
            create.await
        };
        let mut result = match result {
            Ok(result) => result.into_inner(),
            Err(error)
                if error.code() == tonic::Code::ResourceExhausted
                    && error
                        .metadata()
                        .get("adx-backend-failure")
                        .is_none_or(|value| value != "true") =>
            {
                // A node can hold an as-yet unconfirmed local attempt.
                // Keep this confirmed owner; retry admission after that
                // attempt resolves, never allocate another generation.
                stats.retry(
                    i32::from(error.code()).to_string(),
                    error.message().to_owned(),
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
                return Ok(None);
            }
            Err(error)
                if adx_protocol::deadline_failure(&error).is_none()
                    // A confirmed terminal create failure (for example a
                    // readiness probe failure) must not be retried as if
                    // it were a transient transport error.
                    && !confirmed_create_failure(&error)
                    && matches!(
                        error.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::FailedPrecondition
                            | tonic::Code::Cancelled
                            | tonic::Code::Unknown
                            | tonic::Code::DeadlineExceeded
                    ) =>
            {
                stats.retry(
                    i32::from(error.code()).to_string(),
                    error.message().to_owned(),
                );
                self.retry_initial(&spec.id, &stored.assignment).await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let observed = result
            .record
            .as_mut()
            .ok_or_else(|| Status::unavailable("node result missing"))?;
        let record: EnvironmentRecord = observed.clone().try_into().map_err(status)?;
        let creation_request_id = stored
            .creation
            .as_ref()
            .map_or("", |creation| creation.request_id.as_str());
        if &record.spec != spec
            || record.assignment != stored.assignment
            || record.state != EnvironmentState::Running
            || (!observed.creation_request_id.is_empty()
                && observed.creation_request_id != creation_request_id)
        {
            return Err(Status::failed_precondition(
                "node returned inconsistent result",
            ));
        }
        if result.durability == pb::Durability::Published as i32 {
            let session = &self.0.session;
            result.directory_seed = session.create_directory_seed(&record);
            if result.directory_seed.is_none()
                && session.get(&spec.id).await.map_err(status)?.result.as_ref() != Some(&record)
            {
                return Err(Status::unavailable("node result has not been committed"));
            }
        } else if result.durability == pb::Durability::Journaled as i32 {
            result.directory_seed = None;
            if ordinary {
                // Give the worker its existing response grace to publish the journal.
                self.0.lifecycle.mark_central_create_failed(
                    &stored.assignment,
                    Some(
                        create_deadline.instant() + adx_transport::deadline::CREATE_RESPONSE_GRACE,
                    ),
                );
            }
        } else {
            return Err(Status::unavailable("unknown result durability"));
        }
        // Older nodes omit this response metadata. The Coordinator owns
        // its value; spec, assignment, state and durability remain checked.
        observed.creation_request_id = creation_request_id.to_owned();
        observed.creation_generation = stored.creation_generation;
        Ok(Some(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn prepared_dispatch_retains_session_channel_and_fences_unready_owners() {
        let redis = super::super::cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(
            &redis.url,
            "dispatch-plan",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"dispatch-plan", "tenant_id":"tenant", "image":"image",
            "runtime_class":"runsc", "priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}")).unwrap();
        // A listening server without NodeService acknowledges arrival with Unimplemented.
        let routes = crate::routes::RoutePublisher::new(session.clone(), Peers::network());
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(pb::route_service_server::RouteServiceServer::new(routes))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let channel = channel.connect().await.unwrap();
        let node = Node {
            id: "worker".into(),
            capacity: spec.resources,
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        let saved = session
            .register_session(
                node.clone(),
                address.clone(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let mut state = rpc.0.state.lock().await;
        state.scheduler.register(node).unwrap();
        state.nodes.insert("worker".into(), saved);
        state.live.insert(
            "worker".into(),
            LiveNode {
                expired: false,
                session: "boot".into(),
                sequence: 1,
                last_seen: tokio::time::Instant::now(),
                inspected: true,
                report: pb::RegisterNodeRequest {
                    node_address: address,
                    ..Default::default()
                },
                create_channel: Arc::new(OnceCell::new_with(Some(channel))),
            },
        );
        state.specs.insert(spec.id.clone(), spec.clone());
        state.scheduler.submit(spec.clone()).unwrap();
        state.drive().await.unwrap();
        state.observe_live("worker");
        let plan = prepare(&rpc.0, &state, &spec.id).unwrap();
        assert_eq!(plan.stored.assignment.environment_id, spec.id);
        assert_eq!(plan.session_id, "boot");
        assert!(Arc::ptr_eq(
            plan.shared.as_ref().unwrap(),
            &state.live["worker"].create_channel
        ));
        state.live.get_mut("worker").unwrap().inspected = false;
        assert!(prepare(&rpc.0, &state, &spec.id).is_none());
        state.live.get_mut("worker").unwrap().inspected = true;
        state.live.get_mut("worker").unwrap().session = "replaced".into();
        assert!(prepare(&rpc.0, &state, &spec.id).is_none());
        state.live.get_mut("worker").unwrap().session = "boot".into();
        state.live.get_mut("worker").unwrap().expired = true;
        assert!(prepare(&rpc.0, &state, &spec.id).is_none());
        state.live.get_mut("worker").unwrap().expired = false;

        let stats = ScheduleStats::default();
        let deadline = adx_transport::deadline::Deadline::after(Duration::from_secs(5)).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            rpc.dispatch_prepared(&spec, plan, None, deadline, &stats),
        )
        .await
        .expect("an unrelated State owner blocked the node RPC");
        drop(state);
        assert_eq!(result.unwrap_err().code(), tonic::Code::Unimplemented);
        let mut state = rpc.0.state.lock().await;
        let previous_version = prepare(&rpc.0, &state, &spec.id).unwrap();
        state.set_recovery(true);
        state.set_recovery(false);
        state.observe_live("worker");
        let previous_session = prepare(&rpc.0, &state, &spec.id).unwrap();
        drop(state);
        assert!(rpc
            .dispatch_prepared(&spec, previous_version, None, deadline, &stats)
            .await
            .unwrap()
            .is_none());

        let mut state = rpc.0.state.lock().await;
        state.lifecycle.revoke("worker");
        state
            .nodes
            .get_mut("worker")
            .unwrap()
            .session
            .as_mut()
            .unwrap()
            .id = "new".into();
        state.live.get_mut("worker").unwrap().session = "new".into();
        state.observe_live("worker");
        let replacement = prepare(&rpc.0, &state, &spec.id).unwrap();
        drop(state);
        for stale in [previous_session, replacement] {
            let result = rpc
                .dispatch_prepared(&spec, stale, None, deadline, &stats)
                .await;
            assert_eq!(result.unwrap_err().code(), tonic::Code::Unavailable);
        }

        let state = rpc.0.state.lock().await;
        let local = prepare(&rpc.0, &state, &spec.id).unwrap();
        state.lifecycle.deadlines.insert(
            spec.id.clone(),
            (
                local.stored.assignment.clone(),
                deadline.instant(),
                lifecycle::ReservationKind::Local,
            ),
        );
        drop(state);
        let result = rpc
            .dispatch_prepared(&spec, local, None, deadline, &stats)
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::Unimplemented);
        server.abort();
    }
}
