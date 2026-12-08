//! Authoritative, bounded Environment queries for node scaling operations.
use super::*;
use crate::autoscaling::{InstancePage, InstanceQuery, InstanceView, NodeAdmission};

impl CoordinatorRpc {
    pub(crate) async fn scaling_instances(&self, query: InstanceQuery) -> Result<InstancePage> {
        let state = self.0.state.lock().await;
        state.healthy()?;
        let (mut snapshot, local_owners) = match query.node_id.as_deref() {
            Some(node) => {
                let local = state.lifecycle.environments.node_records(node);
                (
                    state.session.node_publication(node, &local.records)?,
                    Some(local),
                )
            }
            None => (state.session.publication_snapshot()?.0, None),
        };
        if query
            .node_id
            .as_ref()
            .is_some_and(|node| !snapshot.nodes.contains_key(node))
        {
            return Err(Error::NotFound);
        }
        let node = query
            .node_id
            .as_ref()
            .and_then(|id| snapshot.nodes.get(id))
            .map(|node| NodeAdmission {
                node_id: node.node.id.clone(),
                scheduling_paused: node.scheduling_paused,
                accepting_allocations: node.node.available
                    && !node.scheduling_paused
                    && node.session.as_ref().is_some_and(|s| s.routable)
                    && state.live.get(&node.node.id).is_some_and(|live| {
                        !live.expired
                            && live.inspected
                            && !live.report.reconciling
                            && live.last_seen.elapsed() < self.0.heartbeat_timeout
                    }),
            });
        if let Some((paused, local)) = node
            .as_ref()
            .filter(|node| node.scheduling_paused)
            .zip(local_owners)
        {
            // A claim may have committed before its publication/response has
            // reached this Coordinator. Refuse to certify an empty worker then.
            if state.claims_by_node.contains_key(&paused.node_id) {
                return Err(Error::Unavailable(
                    "paused node ownership claims are settling".into(),
                ));
            }
            // Both local reservations and central placements can own a node
            // in memory before publishing their first durable result.
            for env in local.records {
                if env.invalidated
                    || env.result.as_ref().is_some_and(|r| {
                        r.state == EnvironmentState::Deleted && !env.resources_held()
                    })
                {
                    continue;
                }
                let id = &env.spec.id;
                match snapshot.environments.get(id) {
                    Some(saved)
                        if saved.assignment == env.assignment
                            && saved.result.as_ref().is_none_or(|r| {
                                r.state != EnvironmentState::Deleted || saved.resources_held()
                            }) => {}
                    None if env.result.is_none() => {
                        snapshot.environments.insert(id.clone(), env);
                    }
                    // A fast Running commit can update the sharded lifecycle
                    // catalog after the publication snapshot without taking State.
                    _ => {
                        return Err(Error::Unavailable(
                            "paused node ownership is reconciling".into(),
                        ))
                    }
                }
            }
            if !state
                .lifecycle
                .environments
                .node_is_current(&paused.node_id, &local.version)
            {
                return Err(Error::Unavailable(
                    "paused node ownership is reconciling".into(),
                ));
            }
        }
        let epoch = state.session.epoch();
        drop(state);
        let mut count = 0usize;
        let mut instances = Vec::new();
        for stored in snapshot.environments.values() {
            let record = stored.effective_record();
            if (record.state == EnvironmentState::Deleted && !stored.resources_held())
                || query
                    .node_id
                    .as_ref()
                    .is_some_and(|id| id != &stored.assignment.node_id)
                || query
                    .tenant_id
                    .as_ref()
                    .is_some_and(|id| id != &stored.spec.tenant_id)
                || query
                    .instance_id
                    .as_ref()
                    .is_some_and(|id| id != &stored.spec.id)
            {
                continue;
            }
            if count >= query.offset && instances.len() < query.page_size {
                instances.push(InstanceView {
                    instance_id: stored.spec.id.clone(),
                    tenant_id: stored.spec.tenant_id.clone(),
                    node_id: stored.assignment.node_id.clone(),
                    generation: stored.assignment.generation,
                    revision: record.revision,
                    status: format!("{:?}", record.state).to_ascii_lowercase(),
                    resources_held: stored.resources_held(),
                    invalidated: stored.invalidated,
                    restart_pending: record.restart_pending,
                    resume_pending: stored.resume.is_some(),
                    recovery_pending: stored.recovery.as_ref().is_some_and(|r| r.pending),
                });
            }
            count += 1;
        }
        Ok(InstancePage {
            count,
            instance_infos: instances,
            epoch,
            revision: snapshot.revision,
            node,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::{Assignment, Resources};
    use pb::coordinator_service_server::CoordinatorService;

    fn paused_query() -> InstanceQuery {
        InstanceQuery {
            node_id: Some("paused".into()),
            tenant_id: None,
            instance_id: None,
            offset: 0,
            page_size: 1,
        }
    }

    async fn fixture() -> (cancellation_test_redis::Redis, Session, CoordinatorRpc) {
        let redis = cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        session
            .register(
                Node {
                    id: "paused".into(),
                    capacity: Resources {
                        cpu_millis: 100,
                        memory_bytes: 128,
                        disk_bytes: 0,
                    },
                    available: true,
                    labels: BTreeMap::new(),
                    devices: vec![],
                    runtime_classes: vec!["runsc".into()],
                },
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
            )
            .await
            .unwrap();
        session
            .set_node_scheduling("paused", true, false)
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
        (redis, session, rpc)
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn paused_inventory_skips_the_full_lifecycle_catalog() {
        let (_redis, _session, rpc) = fixture().await;
        let directory = &rpc.0.lifecycle.environments;
        let prior = directory.snapshot_calls();
        let page = rpc.scaling_instances(paused_query()).await.unwrap();
        assert_eq!(page.count, 0);
        assert!(page.node.unwrap().scheduling_paused);
        assert_eq!(directory.snapshot_calls(), prior);
    }

    fn pending_record() -> StoredEnvironment {
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"other", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
            "priority":0, "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
        }))
        .unwrap();
        StoredEnvironment {
            assignment: Assignment {
                environment_id: spec.id.clone(),
                node_id: "peer".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
            spec,
            creation_generation: 1,
            creation: None,
            last_interruption: None,
            volume_execution: None,
            resume: None,
            failed_since_unix_seconds: None,
            recovery: None,
            invalidated: false,
            result: None,
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run coordinator library suite"]
    async fn paused_inventory_rejects_an_owner_published_on_another_node() {
        let (_redis, session, rpc) = fixture().await;
        let record = pending_record();
        let id = record.spec.id.clone();
        let mut saved = session.snapshot().await.unwrap();
        saved.environments.insert(id.clone(), record.clone());
        session.seed_inventory_fixture(saved);
        let mut local = record.clone();
        local.assignment.node_id = "paused".into();
        let directory = &rpc.0.lifecycle.environments;
        directory.insert(id.clone(), local);
        assert!(matches!(
            rpc.scaling_instances(paused_query()).await,
            Err(Error::Unavailable(message)) if message.contains("ownership is reconciling")
        ));
        directory.insert(id.clone(), record);
        assert_eq!(
            rpc.scaling_instances(paused_query()).await.unwrap().count,
            0
        );
        directory.remove(&id);
        assert!(directory.node_records("peer").records.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires isolated Redis; benchmarks a 100,000-environment catalog"]
    async fn paused_inventory_at_scale_keeps_unrelated_control_responsive() {
        let (_redis, session, rpc) = fixture().await;
        let template = pending_record();
        let report = pb::RegisterNodeRequest {
            node_id: "peer".into(),
            node_address: "127.0.0.1:1".into(),
            proxy_address: "127.0.0.1:2".into(),
            capacity: Some(template.spec.resources.into()),
            accepting_allocations: true,
            session_id: "peer-session".into(),
            heartbeat_sequence: 1,
            runtime_classes: vec!["runsc".into()],
            ..Default::default()
        };
        let node = Node::try_from(report.clone()).unwrap();
        let saved = session
            .register_session(
                node.clone(),
                report.node_address.clone(),
                report.proxy_address.clone(),
                Some(NodeSession {
                    id: report.session_id.clone(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            state.scheduler.register(node).unwrap();
            state.nodes.insert("peer".into(), saved);
            state.live.insert(
                "peer".into(),
                LiveNode {
                    expired: false,
                    session: report.session_id.clone(),
                    sequence: 1,
                    last_seen: tokio::time::Instant::now(),
                    inspected: true,
                    report: report.clone(),
                    create_channel: Default::default(),
                },
            );
        }
        let mut saved = session.snapshot().await.unwrap();
        for generation in 1..=100_000 {
            let id = format!("other-{generation:06}");
            let mut record = template.clone();
            record.assignment.environment_id = id.clone();
            record.assignment.generation = generation;
            record.creation_generation = generation;
            record.spec.id.clone_from(&id);
            saved.environments.insert(id, record);
        }
        let directory = &rpc.0.lifecycle.environments;
        directory.replace(saved.environments.clone());
        session.seed_inventory_fixture(saved);

        let prior = directory.snapshot_calls();
        let ready = Arc::new(tokio::sync::Barrier::new(2));
        let polling = tokio::spawn({
            let ready = ready.clone();
            let rpc = rpc.clone();
            async move {
                ready.wait().await;
                let mut inventory = Vec::new();
                for _ in 0..240 {
                    let start = std::time::Instant::now();
                    assert_eq!(
                        rpc.scaling_instances(paused_query()).await.unwrap().count,
                        0
                    );
                    inventory.push(start.elapsed());
                    tokio::task::yield_now().await;
                }
                inventory
            }
        });
        let mut heartbeat = Vec::new();
        let mut scheduler = Vec::new();
        ready.wait().await;
        for sequence in 2..=25 {
            let mut report = report.clone();
            report.heartbeat_sequence = sequence;
            let (heartbeat_elapsed, scheduler_elapsed) = tokio::join!(
                async {
                    let start = std::time::Instant::now();
                    let mut request = Request::new(report);
                    request
                        .metadata_mut()
                        .insert("adx-component", "node".parse().unwrap());
                    request.metadata_mut().insert_bin(
                        "adx-node-id-bin",
                        tonic::metadata::MetadataValue::from_bytes(b"peer"),
                    );
                    rpc.register_node(request).await.unwrap();
                    start.elapsed()
                },
                async {
                    let start = std::time::Instant::now();
                    assert!(!rpc.drive_scheduling().await.unwrap());
                    start.elapsed()
                }
            );
            heartbeat.push(heartbeat_elapsed);
            scheduler.push(scheduler_elapsed);
        }
        let inventory = polling.await.unwrap();
        assert_eq!(directory.snapshot_calls(), prior);
        for (label, mut values) in [
            ("inventory (upper bound on State hold)", inventory),
            ("unrelated heartbeat", heartbeat),
            ("unrelated idle scheduling round", scheduler),
        ] {
            values.sort_unstable();
            let percentile = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
            println!("{label}: p50={:?} p95={:?}", percentile(50), percentile(95));
        }
    }
}
