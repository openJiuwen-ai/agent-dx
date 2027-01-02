use super::{common, recovery_profile};
use adx_coordinator::{
    storage::{NodeSession, Session},
    Node, Placement,
};
use adx_core::{
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources, Runtime,
};
use adx_protocol::{
    auth::{Peers, Principal},
    control as pb,
};
use adx_transport::rpc::RpcClient;
use std::time::Duration;

fn spec() -> EnvironmentSpec {
    let mut specification = serde_json::from_value(serde_json::json!({
        "id":"review-env", "tenant_id":"tenant", "image":"image", "runtime_class":"runc",
        "priority":0, "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap();
    recovery_profile::qualify(&mut specification);
    specification
}
async fn registered(session: &Session, id: &str) {
    let mut labels = recovery_profile::qualify(&mut spec());
    labels.extend([
        ("ADX_CHECKPOINT_STORAGE".into(), "shared".into()),
        ("ADX_CHECKPOINT_SCOPE".into(), "test-scope".into()),
    ]);
    session
        .register_session_with_scopes(
            Node {
                id: id.into(),
                capacity: Resources {
                    cpu_millis: 1000,
                    memory_bytes: 1024,
                    disk_bytes: 0,
                },
                available: true,
                labels,
                devices: vec![],
                runtime_classes: vec!["runc".into()],
            },
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
            ["test-scope".into()].into(),
        )
        .await
        .unwrap();
}
fn running() -> EnvironmentRecord {
    EnvironmentRecord {
        observation: None,
        spec: spec(),
        assignment: Assignment {
            environment_id: "review-env".into(),
            node_id: "source".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        },
        runtime: Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "review-env-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        state: EnvironmentState::Running,
        revision: 2,
        resources_held: true,
        checkpoint: None,
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
        failure: None,
        snapshot_source: None,
        execution_artifacts: vec![],
    }
}
#[tokio::test]
#[ignore = "requires isolated Redis; run storage regression suite"]
async fn receipt_follows_recovered_environment() {
    // This scenario spans multiple recoveries and a Redis restart. Keep its
    // complete state machine off the default debug test thread's stack.
    Box::pin(receipt_recovery_scenario()).await;
}

async fn receipt_recovery_scenario() {
    let mut rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    registered(&session, "source").await;
    registered(&session, "target").await;
    let mut first = running();
    first.checkpoint = Some(adx_core::RestorePoint {
        supports_source_ip_control: false,
        recovery_profile: recovery_profile::qualify(&mut first.spec.clone()),
        id: "pause".into(),
        origin: None,
        expires_at_unix_seconds: None,
        source_runtime_id: first.runtime.id.clone(),
        artifact: adx_core::CheckpointArtifact {
            scope: "test-scope".into(),
            storage: "shared".into(),
            location: "artifact".into(),
            size_bytes: 8,
        },
    });
    session
        .publish_initial(first.clone(), "review-request", "boot")
        .await
        .unwrap();
    session.invalidate_node("source", "boot").await.unwrap();
    let replacement = Assignment {
        node_id: "target".into(),
        generation: 2,
        ..first.assignment.clone()
    };
    let saved = session
        .reserve_recovery(&first.assignment, replacement, 1)
        .await
        .unwrap();
    let mut restored = saved.result.unwrap();
    assert!(restored.runtime.control_token_hash.is_none());
    restored.runtime.control_token_hash = Some([2; 32]);
    restored.state = EnvironmentState::Running;
    restored.resources_held = true;
    restored.runtime.ip = Some("10.0.0.3".parse().unwrap());
    restored.runtime.id = "review-env-2-r2".into();
    restored.revision += 2;
    restored.last_operation = Some(adx_core::CompletedOperation {
        id: "recover-2".into(),
        kind: adx_core::LifecycleKind::Resume,
        expected_revision: 1,
    });
    session.commit(restored.clone()).await.unwrap();
    assert_eq!(
        session.get("review-env").await.unwrap().result,
        Some(restored.clone())
    );
    let replay = session
        .published_request("tenant", "review-request")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        replay, restored,
        "same Environment lifetime must replay its recovered execution"
    );
    // The atomic publication replay path must resolve the same current owner.
    assert_eq!(
        session
            .publish_initial(first.clone(), "review-request", "boot")
            .await
            .unwrap(),
        restored
    );
    registered(&session, "third").await;
    session.invalidate_node("target", "boot").await.unwrap();
    let next = Assignment {
        node_id: "third".into(),
        generation: 3,
        ..restored.assignment.clone()
    };
    let saved = session
        .reserve_recovery(&restored.assignment, next, 1)
        .await
        .unwrap();
    let mut current = saved.result.unwrap();
    assert!(current.runtime.control_token_hash.is_none());
    current.runtime.control_token_hash = Some([3; 32]);
    current.state = EnvironmentState::Running;
    current.resources_held = true;
    current.runtime.ip = Some("10.0.0.4".parse().unwrap());
    current.runtime.id = "review-env-3-r2".into();
    current.revision += 2;
    current.last_operation = Some(adx_core::CompletedOperation {
        id: "recover-3".into(),
        kind: adx_core::LifecycleKind::Resume,
        expected_revision: 1,
    });
    session.commit(current.clone()).await.unwrap();
    rig.crash();
    rig.start().await;
    let session = rig.store().await.begin(1).await.unwrap();
    assert_eq!(
        session
            .published_request("tenant", "review-request")
            .await
            .unwrap(),
        Some(current.clone())
    );
    let mut deleted = current.clone();
    // Recovery retains input objects until old nodes acknowledge reconciliation.
    // Complete that independent cleanup contract before testing receipt/name reuse.
    for id in ["source", "target"] {
        let stored = session.snapshot().await.unwrap().nodes[id].clone();
        let mut node = stored.node;
        node.available = true;
        session
            .register_session(
                node,
                stored.address,
                stored.proxy_address,
                Some(NodeSession {
                    id: "reconciled".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        session
            .release_execution_holds(id, "reconciled")
            .await
            .unwrap();
    }
    assert!(session.execution_holds().await.unwrap().is_empty());
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    deleted.revision += 2;
    session.commit(deleted).await.unwrap();
    let mut recreated = running();
    recreated.assignment.node_id = "third".into();
    recreated.assignment.generation = 4;
    recreated.runtime.id = "review-env-4".into();
    session
        .publish_initial(recreated.clone(), "new-lifetime", "boot")
        .await
        .unwrap();
    let old = session
        .published_request("tenant", "review-request")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old, recreated);
    let current = session.get("review-env").await.unwrap();
    assert_eq!(
        current.creation.as_ref().unwrap().request_id,
        "new-lifetime"
    );
    assert_eq!(
        session
            .publish_initial(first, "review-request", "boot")
            .await
            .unwrap(),
        recreated
    );
    assert_eq!(
        session
            .published_request("tenant", "new-lifetime")
            .await
            .unwrap(),
        Some(recreated)
    );
}
#[tokio::test]
#[ignore = "requires isolated Redis; run storage regression suite"]
async fn environment_identity_precedes_new_snapshot_normalization() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    registered(&session, "source").await;
    let first = running();
    session
        .publish_initial(first.clone(), "first-request", "boot")
        .await
        .unwrap();
    let rpc = adx_coordinator::rpc::CoordinatorRpc::new(
        session,
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(rpc))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let transport = RpcClient::network(Principal::ApiServer);
    let channel = transport.wrap(
        transport
            .endpoint(&addr.to_string())
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );
    let mut api = pb::coordinator_service_client::CoordinatorServiceClient::new(channel);
    let mut retry: pb::EnvironmentSpec = spec().into();
    retry.snapshot_id = Some("unused-new-snapshot".into());
    let result = api
        .create_environment(pb::CreateEnvironmentRequest {
            request_id: "new-request".into(),
            spec: Some(retry),
            caller: Some(pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: false,
            }),
            schedule_limit_unix_ms: 0,
            schedule_timeout_source: String::new(),
            schedule_timeout_seconds: 30,
            create_timeout_seconds: 90,
            create_deadline_unix_millis: 0,
            expected_assignment: None,
        })
        .await;
    server.abort();
    assert!(
        result.is_ok(),
        "confirmed Environment ID should reuse old success: {result:?}"
    );
    let record = result.unwrap().into_inner().record.unwrap();
    assert_eq!(record.creation_request_id, "first-request");
    assert_eq!(record.spec.unwrap().snapshot_id, None);
}

#[test]
fn committed_environment_public_fields_round_trip() {
    use adx_coordinator::storage::CommittedEnvironment;
    let record = running();
    let accepted = CommittedEnvironment {
        result: record.clone(),
        stored: None,
    };
    let CommittedEnvironment { result, stored } = accepted;
    assert_eq!(result, record);
    assert!(stored.is_none());
}
