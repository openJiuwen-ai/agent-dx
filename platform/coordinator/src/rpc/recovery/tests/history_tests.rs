use super::*;
use adx_core::checkpoint::{
    RECOVERY_EXECD_BIND, RECOVERY_EXECD_HISTORY, RECOVERY_EXECD_SHA256, RECOVERY_SPLIT_INIT,
};
use tonic::codegen::{http, Body, BoxFuture, Service, StdError};

#[derive(Clone)]
struct Receiver(tokio::sync::mpsc::UnboundedSender<pb::PrepareExecdRequest>);

impl tonic::server::NamedService for Receiver {
    const NAME: &'static str = "adx.control.v1.NodeService";
}

impl tonic::server::UnaryService<pb::PrepareExecdRequest> for Receiver {
    type Response = pb::PrepareExecdResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<pb::PrepareExecdRequest>) -> Self::Future {
        let r = request.into_inner();
        self.0.send(r.clone()).unwrap();
        Box::pin(async move {
            if r.environment_id == "missing" {
                return Err(tonic::Status::unavailable("archive unavailable"));
            }
            Ok(tonic::Response::new(pb::PrepareExecdResponse {
                prepared: Some(r),
                valid_until_unix_seconds: now().unwrap() + 60,
            }))
        })
    }
}

impl<B> Service<http::Request<B>> for Receiver
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        assert_eq!(
            request.uri().path(),
            "/adx.control.v1.NodeService/PrepareExecd"
        );
        let receiver = self.clone();
        Box::pin(async move {
            Ok(
                tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                    .unary(receiver, request)
                    .await,
            )
        })
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn cold_recovery_preserves_source_and_isolates_missing_artifacts() {
    let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(Receiver(tx))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let (template, checkpoint, mut target) = fixture();
    let root = "/opt/adx/runtime";
    target.capacity.cpu_millis *= 4;
    target.capacity.memory_bytes *= 4;
    for (id, version) in [("source", "a"), ("target", "b")] {
        let mut node = target.clone();
        node.id = id.into();
        node.labels.extend([
            ("NODE_ID".into(), id.into()),
            (RECOVERY_EXECD_HISTORY.into(), root.into()),
            (RECOVERY_SPLIT_INIT.into(), "1".into()),
            (RECOVERY_EXECD_SHA256.into(), version.repeat(64)),
            (
                RECOVERY_EXECD_BIND.into(),
                format!("{root}/execd/{}", version.repeat(64)),
            ),
        ]);
        session
            .register_session_with_scopes(
                node,
                address.clone(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: format!("{id}-session"),
                    sequence: 1,
                    routable: true,
                }),
                ["backend".into()].into(),
            )
            .await
            .unwrap();
    }
    for (id, version, generation) in [("move", "a", 1), ("hot", "b", 2), ("missing", "c", 3)] {
        let mut stored = template.clone();
        stored.spec.id = id.into();
        stored.assignment.environment_id = id.into();
        stored.assignment.generation = generation;
        let bind = &mut stored.spec.runtime_profile.as_mut().unwrap().bootstrap;
        bind.r#type = "bind".into();
        bind.root = format!("{root}/execd/{}", version.repeat(64));
        bind.target = "/__adx".into();
        bind.entrypoint = vec![adx_core::runtime_profile::INIT_ENTRY.into()];
        let mut cp = checkpoint.clone();
        cp.artifact.location = id.into();
        cp.recovery_profile.extend([
            (RECOVERY_SPLIT_INIT.into(), "1".into()),
            (RECOVERY_EXECD_SHA256.into(), version.repeat(64)),
            (RECOVERY_EXECD_BIND.into(), bind.root.clone()),
        ]);
        session
            .reserve(stored.spec.clone(), stored.assignment.clone())
            .await
            .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Failed;
        record.revision = 1;
        record.resources_held = false;
        cp.source_runtime_id = record.runtime.id.clone();
        record.checkpoint = Some(cp);
        session.commit(record).await.unwrap();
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
    {
        let mut state = rpc.0.state.lock().await;
        report_recovery_target(&mut state).await;
        state.invalidate_node("source").await.unwrap();
    }
    let result = rpc.recover_environments().await;
    server.abort();
    let mut requests = BTreeMap::new();
    while let Ok(r) = calls.try_recv() {
        requests.insert(r.environment_id.clone(), r);
    }
    assert_eq!(requests.len(), 2, "{result:?} {requests:?}");
    assert_eq!(requests["move"].source_generation, 1);
    assert_eq!(requests["missing"].source_generation, 3);
    assert!(result.is_ok(), "{result:?}");
    for id in ["hot", "move"] {
        let moved = session.get(id).await.unwrap();
        assert_eq!(moved.assignment.node_id, "target");
        let original = moved.result.unwrap().checkpoint.unwrap().origin.unwrap();
        assert_eq!(original.environment_id, id);
    }
    assert_eq!(
        session.get("missing").await.unwrap().assignment.node_id,
        "source"
    );
    assert!(!rpc.0.state.lock().await.needs_recovery);
    let mut spec = session.get("move").await.unwrap().spec;
    let mut policy = pb::ExecdExecutionPolicy {
        revision: 1,
        restore_only: vec!["a".repeat(64)],
        ..Default::default()
    };
    rpc.0
        .execd_policy
        .send_replace(Some(Arc::new(policy.clone())));
    assert!(rpc.admit_execd(&spec).is_err());
    spec.snapshot_id = Some("snapshot".into());
    rpc.admit_execd(&spec).unwrap();
    policy.revision += 1;
    policy.denied = std::mem::take(&mut policy.restore_only);
    rpc.0.execd_policy.send_replace(Some(Arc::new(policy)));
    assert!(rpc.admit_execd(&spec).is_err());
    let old = session.get("missing").await.unwrap().assignment;
    let replacement = adx_core::Assignment {
        node_id: "target".into(),
        generation: session.next_generation().unwrap(),
        ..old.clone()
    };
    // A delayed receipt from a previous boot and a stale receipt from this
    // boot must both be rejected by storage, even with compatible labels.
    for (id, until) in [
        ("previous-session", now().unwrap() + 60),
        ("target-session", now().unwrap()),
    ] {
        let proof = crate::storage::PreparedExecd {
            policy: None,
            session: id.into(),
            until,
        };
        let result = session
            .transfer_checkpoint(
                &old,
                replacement.clone(),
                now().unwrap(),
                None,
                None,
                Some(&proof),
            )
            .await;
        assert!(matches!(result, Err(Error::Conflict)));
        assert_eq!(session.get("missing").await.unwrap().assignment, old);
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn execd_policy_persists_and_rejects_rollback_across_takeover() {
    let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
    let db = rig.store().await;
    let first = db.begin(1).await.unwrap();
    let policy = pb::ExecdExecutionPolicy {
        revision: 2,
        denied: vec!["a".repeat(64)],
        restore_only: vec!["b".repeat(64)],
        operator: "release".into(),
        reason: "withdraw A".into(),
    };
    assert_eq!(first.execd_policy(None).await.unwrap(), None);
    assert_eq!(
        first.execd_policy(Some(&policy)).await.unwrap(),
        Some(policy.clone())
    );
    let second = db.begin(1).await.unwrap();
    assert_eq!(
        second.execd_policy(None).await.unwrap(),
        Some(policy.clone())
    );
    let mut changed = policy.clone();
    changed.denied.clear();
    for revision in [2, 1] {
        changed.revision = revision;
        assert!(second.execd_policy(Some(&changed)).await.is_err());
    }
    changed.revision = 3;
    assert!(first.execd_policy(Some(&changed)).await.is_err());
    assert_eq!(
        second.execd_policy(Some(&changed)).await.unwrap(),
        Some(changed)
    );
}
