use super::*;
use adx_core::checkpoint::{RECOVERY_EXECD_BIND, RECOVERY_EXECD_HISTORY, RECOVERY_EXECD_SHA256};

const ROOT: &str = "/opt/adx/runtime";

pub(super) fn deploy(node: &mut Node, version: &str) {
    let digest = version.repeat(64);
    node.labels.extend([
        (RECOVERY_EXECD_HISTORY.into(), ROOT.into()),
        (RECOVERY_EXECD_BIND.into(), format!("{ROOT}/execd/{digest}")),
        (RECOVERY_EXECD_SHA256.into(), digest),
    ]);
}

pub(super) fn bind(stored: &mut StoredEnvironment, cp: &mut adx_core::RestorePoint, version: &str) {
    let digest = version.repeat(64);
    let bind = &mut stored.spec.runtime_profile.as_mut().unwrap().bootstrap;
    bind.r#type = "bind".into();
    bind.root = format!("{ROOT}/execd/{digest}");
    bind.target = "/__adx".into();
    bind.entrypoint = vec![adx_core::runtime_profile::INIT_ENTRY.into()];
    cp.recovery_profile.extend([
        (RECOVERY_EXECD_SHA256.into(), digest),
        (RECOVERY_EXECD_BIND.into(), bind.root.clone()),
    ]);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn recovery_places_history_without_node_rpc_and_rejects_foreign_scope() {
    let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    // No node RPC server. Placement must be independent of local Execd files.
    let address = "127.0.0.1:1".to_string();
    let (template, checkpoint, mut target) = fixture();
    target.capacity.cpu_millis *= 4;
    target.capacity.memory_bytes *= 4;
    for (id, version) in [("source", "a"), ("target", "b")] {
        let mut node = target.clone();
        node.id = id.into();
        node.labels.insert("NODE_ID".into(), id.into());
        deploy(&mut node, version);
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
    for (id, version, generation) in [("move", "a", 1), ("hot", "b", 2), ("foreign", "c", 3)] {
        let mut stored = template.clone();
        stored.spec.id = id.into();
        stored.assignment.environment_id = id.into();
        stored.assignment.generation = generation;
        let mut cp = checkpoint.clone();
        bind(&mut stored, &mut cp, version);
        cp.artifact.location = id.into();
        if id == "foreign" {
            cp.artifact.scope = "other-backend".into();
        }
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
    assert!(result.is_ok(), "{result:?}");
    for id in ["hot", "move"] {
        let moved = session.get(id).await.unwrap();
        assert_eq!(moved.assignment.node_id, "target");
        let original = moved.result.unwrap().checkpoint.unwrap().origin.unwrap();
        assert_eq!(original.environment_id, id);
    }
    assert_eq!(
        session.get("foreign").await.unwrap().assignment.node_id,
        "source"
    );
    assert!(!rpc.0.state.lock().await.needs_recovery);
}
