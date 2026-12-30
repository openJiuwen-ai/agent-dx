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
        (RECOVERY_EXECD_HISTORY.into(), ROOT.into()),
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
        report_recovery_node(&mut state, "target").await;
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

#[test]
fn running_migration_history_requires_archive_at_transfer() {
    let (mut stored, mut point, mut node) = fixture();
    bind(&mut stored, &mut point, "a");
    deploy(&mut node, "b");
    let mut source: StoredNode = serde_json::from_value(serde_json::json!({
        "node":node,"shard_id":0,"address":"","proxy_address":"","checkpoint_scopes":["backend"]
    }))
    .unwrap();
    let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
    scheduler.register(node).unwrap();
    let plan =
        |source: &StoredNode| checkpoint_spec(&stored, None, Some(source), &BTreeSet::new(), None);
    for version in ["a", "c"] {
        deploy(&mut source.node, version);
        assert_eq!(
            scheduler
                .recovery_candidate(&plan(&source).unwrap())
                .unwrap()
                .as_deref(),
            Some("target")
        );
    }
    deploy(&mut source.node, "a");
    source.node.labels.remove(RECOVERY_EXECD_HISTORY);
    assert!(scheduler
        .recovery_candidate(&plan(&source).unwrap())
        .unwrap()
        .is_none());
    deploy(&mut source.node, "b");
    point.recovery_profile.remove(RECOVERY_EXECD_HISTORY);
    assert!(crate::storage::validate_checkpoint_target(&stored.spec, &point, &source).is_err());
    point
        .recovery_profile
        .insert(RECOVERY_EXECD_HISTORY.into(), ROOT.into());
    crate::storage::validate_checkpoint_target(&stored.spec, &point, &source).unwrap();
}

fn versioned_node(mut node: Node, version: &str) -> Node {
    node.id = version.into();
    node.labels.insert("NODE_ID".into(), version.into());
    node.labels.insert("zone".into(), version.into());
    deploy(&mut node, version);
    node
}

#[test]
fn create_candidates_do_not_cross_execd_versions() {
    for cache in [0, 32] {
        for order in [["a", "b"], ["b", "a"]] {
            let config = crate::SchedulerConfig {
                candidate_cache_entries: cache,
                ..Default::default()
            };
            let mut scheduler = Coordinator::with_config(1, Placement::Pack, config).unwrap();
            let (mut stored, mut point, node) = fixture();
            scheduler
                .register(versioned_node(node.clone(), "a"))
                .unwrap();
            scheduler.register(versioned_node(node, "b")).unwrap();
            for version in order {
                bind(&mut stored, &mut point, version);
                stored.spec.id = version.into();
                scheduler.submit(stored.spec.clone()).unwrap();
                let assigned = scheduler.schedule(0).unwrap();
                assert_eq!(
                    assigned.map(|a| a.node_id),
                    Some(version.into()),
                    "cache={cache}"
                );
            }
        }
    }
}

#[test]
fn recovery_spread_excludes_incompatible_execd_domains() {
    use adx_core::scheduling::{SpreadMode, TopologySpread};

    let (mut stored, mut point, mut node) = fixture();
    bind(&mut stored, &mut point, "a");
    let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
    node.capacity.cpu_millis *= 4;
    node.capacity.memory_bytes *= 4;
    scheduler
        .register(versioned_node(node.clone(), "a"))
        .unwrap();
    let mut b = versioned_node(node, "b");
    b.labels.remove(RECOVERY_EXECD_HISTORY);
    scheduler.register(b.clone()).unwrap();
    for id in ["one", "two"] {
        let mut spec = stored.spec.clone();
        spec.id = id.into();
        scheduler.submit(spec).unwrap();
        assert_eq!(scheduler.schedule(0).unwrap().unwrap().node_id, "a");
    }
    assert_eq!(scheduler.stats(0).unwrap().cache_hits, 1);
    stored.spec.scheduling.topology_spread.push(TopologySpread {
        selector: Default::default(),
        topology_key: "zone".into(),
        min_domains: 1,
        max_skew: 1,
        when_unsatisfiable: SpreadMode::DoNotSchedule,
    });
    let plan = checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).unwrap();
    assert_eq!(
        scheduler.recovery_candidate(&plan).unwrap().as_deref(),
        Some("a")
    );
    // Once B can fetch A, the empty domain must count again.
    deploy(&mut b, "b");
    scheduler.register(b).unwrap();
    assert_eq!(
        scheduler.recovery_candidate(&plan).unwrap().as_deref(),
        Some("b")
    );
}
