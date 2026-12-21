//! Authoritative, bounded Environment queries for node scaling operations.
use super::*;
use crate::autoscaling::{InstancePage, InstanceQuery, InstanceView, NodeAdmission};
use pb::NodeAdmissionBlocker as Blocker;

// Bound diagnostic work per query independently of protobuf enum numbering.
const MAX_REPORTED_ADMISSION_BLOCKERS: usize = 32;

pub(super) fn node_admission_snapshot(
    node: &StoredNode,
    live: Option<&LiveNode>,
    heartbeat_timeout: Duration,
) -> NodeAdmission {
    node_admission(node, live, heartbeat_timeout)
}

fn node_admission(
    node: &StoredNode,
    live: Option<&LiveNode>,
    heartbeat_timeout: Duration,
) -> NodeAdmission {
    let live = live.and_then(|live| {
        live.fresh_heartbeat_age(heartbeat_timeout)
            .map(|age| (live, age))
    });
    let routable = node
        .session
        .as_ref()
        .is_some_and(|session| session.routable);
    // A replacement process or an older sequence cannot supply admission
    // evidence about the node in this snapshot.
    let matching_live = live.filter(|(live, _)| live.matches_registration(node));
    let accepting_allocations = node.node.available
        && !node.scheduling_paused
        && !node.memory_pressure_blocked
        && node.process_maintenance.is_none()
        && routable
        && matching_live.is_some_and(|(live, _)| live.reports_accepting());
    let mut blockers = Vec::new();
    if !accepting_allocations {
        if node.memory_pressure_blocked {
            blockers.push(Blocker::MemoryPressure);
        }
        if let Some(pause) = &node.upgrade_pause {
            blockers.push(Blocker::Upgrading);
            if pause.original_paused {
                blockers.push(Blocker::AdministrativePause);
            }
        } else if node.scheduling_paused {
            blockers.push(Blocker::AdministrativePause);
        }
        if node.process_maintenance.is_some() {
            blockers.push(Blocker::Upgrading);
        }
        if !routable {
            blockers.push(Blocker::SessionUnroutable);
        }
        match matching_live {
            Some((live, _)) => {
                if !live.inspected {
                    blockers.push(Blocker::InspectionPending);
                }
                if live.report.reconciling {
                    blockers.push(Blocker::Reconciling);
                }
                if !live.report.accepting_allocations {
                    let reported = &live.report.admission_blockers;
                    if reported.is_empty() || reported.len() > MAX_REPORTED_ADMISSION_BLOCKERS {
                        blockers.push(Blocker::Unknown);
                    }
                    for &value in reported.iter().take(MAX_REPORTED_ADMISSION_BLOCKERS) {
                        blockers.push(match Blocker::try_from(value) {
                            // Worker reports cannot set Coordinator-owned reasons.
                            Ok(
                                Blocker::AdministrativePause
                                | Blocker::SessionUnroutable
                                | Blocker::HeartbeatUnavailable
                                | Blocker::InspectionPending,
                            )
                            | Err(_) => Blocker::Unknown,
                            Ok(blocker) => blocker,
                        });
                    }
                }
            }
            None if live.is_none() => blockers.push(Blocker::HeartbeatUnavailable),
            None => blockers.push(Blocker::Unknown),
        }
        if blockers.is_empty() {
            blockers.push(Blocker::Unknown);
        }
    }
    let mut admission_blockers: Vec<_> = blockers
        .into_iter()
        .map(|blocker| {
            blocker
                .as_str_name()
                .trim_start_matches("NODE_ADMISSION_BLOCKER_")
                .to_ascii_lowercase()
        })
        .collect();
    admission_blockers.sort_unstable();
    admission_blockers.dedup();
    NodeAdmission {
        node_id: node.node.id.clone(),
        scheduling_paused: node.scheduling_paused,
        accepting_allocations,
        admission_blockers,
        admission_session_id: matching_live.map(|(live, _)| live.session.clone()),
        admission_heartbeat_age_millis: matching_live
            .map(|(_, age)| u64::try_from(age.as_millis()).unwrap_or(u64::MAX)),
    }
}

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
            .map(|node| {
                node_admission(
                    node,
                    state.live.get(&node.node.id),
                    self.0.heartbeat_timeout,
                )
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
                    .is_some_and(|id| stored.effective_physical_owner() != Some(id.as_str()))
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
                    detached: stored.detached_storage.is_some(),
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
    use serde_json::json;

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
            detached_storage: None,
            memory: None,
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
    const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(30);

    fn node() -> StoredNode {
        StoredNode {
            process_maintenance: None,
            retirement: None,
            last_incident_id: None,
            node: Node {
                id: "node".into(),
                capacity: Default::default(),
                available: false,
                labels: Default::default(),
                devices: vec![],
                runtime_classes: vec!["runsc".into()],
            },
            shard_id: 0,
            address: "127.0.0.1:1".into(),
            proxy_address: "127.0.0.1:2".into(),
            session: Some(NodeSession {
                id: "boot".into(),
                sequence: 7,
                routable: true,
            }),
            scheduling_paused: false,
            checkpoint_scopes: Default::default(),
            checkpoint_gc_fenced: false,
            upgrade_pause: None,
            emergency_headroom_bps: None,
            memory_pressure_blocked: false,
        }
    }

    fn heartbeat(blockers: &[Blocker]) -> LiveNode {
        LiveNode {
            expired: false,
            session: "boot".into(),
            sequence: 7,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: pb::RegisterNodeRequest {
                node_id: "node".into(),
                session_id: "boot".into(),
                heartbeat_sequence: 7,
                admission_blockers: blockers.iter().map(|blocker| *blocker as i32).collect(),
                ..Default::default()
            },
            create_channel: Default::default(),
        }
    }

    #[test]
    fn node_admission_reports_concurrent_worker_and_coordinator_blockers() {
        let mut node = node();
        node.scheduling_paused = true;
        let live = heartbeat(&[
            Blocker::DiskPressure,
            Blocker::MemoryPressure,
            Blocker::DiskOvercommit,
            Blocker::DiskPressure,
        ]);

        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert!(response.scheduling_paused);
        assert!(!response.accepting_allocations);
        assert_eq!(response.admission_session_id.as_deref(), Some("boot"));
        assert!(response.admission_heartbeat_age_millis.is_some());
        let serialized = serde_json::to_value(response).unwrap();
        assert_eq!(
            serialized["admission_blockers"],
            json!([
                "administrative_pause",
                "disk_overcommit",
                "disk_pressure",
                "memory_pressure"
            ])
        );
    }

    #[test]
    fn node_admission_distinguishes_upgrade_and_administrator_pauses() {
        let mut node = node();
        node.scheduling_paused = true;
        for (original_paused, expected) in [
            (false, vec!["upgrading"]),
            (true, vec!["administrative_pause", "upgrading"]),
        ] {
            node.upgrade_pause = Some(crate::storage::UpgradePause {
                task_id: "upgrade".into(),
                epoch: 1,
                original_paused,
            });
            // The Coordinator may pause the node before the worker observes the upgrade.
            for worker_accepting in [true, false] {
                let mut live = heartbeat(&[]);
                live.report.accepting_allocations = worker_accepting;
                if !worker_accepting {
                    live.report
                        .admission_blockers
                        .push(Blocker::Upgrading as i32);
                }
                let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
                assert!(response.scheduling_paused);
                assert!(!response.accepting_allocations);
                assert_eq!(response.admission_blockers, expected);
            }
        }
    }

    #[test]
    fn node_admission_reports_unknown_for_old_worker_and_unrecognized_blockers() {
        let node = node();
        let mut live = heartbeat(&[]);
        // An older adxlet reports a refusal and omits the reason list.
        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert_eq!(response.admission_blockers, ["unknown"]);

        // A newer adxlet may report a reason code this Coordinator cannot read.
        // Coordinator-owned reasons cannot come from a worker heartbeat.
        live.report.admission_blockers = vec![i32::MAX, Blocker::AdministrativePause as i32];
        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert!(!response.scheduling_paused);
        assert_eq!(response.admission_blockers, ["unknown"]);
    }

    #[test]
    fn node_admission_keeps_known_reasons_in_oversized_reports() {
        let live = heartbeat(&[Blocker::MemoryPressure; 64]);
        let response = node_admission(&node(), Some(&live), HEARTBEAT_TIMEOUT);
        assert_eq!(response.admission_blockers, ["memory_pressure", "unknown"]);
    }

    #[test]
    fn node_admission_ignores_stale_heartbeat_and_replaced_session() {
        let node = node();
        let mut live = heartbeat(&[Blocker::DiskPressure]);
        live.last_seen -= HEARTBEAT_TIMEOUT;
        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert_eq!(response.admission_blockers, ["heartbeat_unavailable"]);
        assert!(response.admission_session_id.is_none());
        assert!(response.admission_heartbeat_age_millis.is_none());

        let mut live = heartbeat(&[Blocker::DiskPressure]);
        live.session = "previous-boot".into();
        live.report.session_id = live.session.clone();
        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert_eq!(response.admission_blockers, ["unknown"]);
        assert!(response.admission_session_id.is_none());
        assert!(response.admission_heartbeat_age_millis.is_none());
    }

    #[test]
    fn node_admission_rejects_accepting_heartbeat_from_earlier_sequence() {
        let mut node = node();
        node.node.available = true;
        let mut live = heartbeat(&[]);
        live.sequence -= 1;
        live.report.heartbeat_sequence = live.sequence;
        live.report.accepting_allocations = true;
        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert!(!response.accepting_allocations);
        assert_eq!(response.admission_blockers, ["unknown"]);
        assert!(response.admission_session_id.is_none());
    }

    #[test]
    fn unpause_requires_an_inspected_routable_session() {
        let mut node = node();
        let mut live = heartbeat(&[]);
        live.report.accepting_allocations = true;
        assert!(live.confirms_admission(&node, HEARTBEAT_TIMEOUT));
        live.inspected = false;
        assert!(!live.confirms_admission(&node, HEARTBEAT_TIMEOUT));
        live.inspected = true;
        node.session.as_mut().unwrap().routable = false;
        assert!(!live.confirms_admission(&node, HEARTBEAT_TIMEOUT));
    }

    #[test]
    fn node_admission_preserves_worker_blocker_after_unpause() {
        let mut node = node();
        node.node.available = true;
        let live = heartbeat(&[Blocker::DiskPressure]);
        let response = node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT);
        assert!(!response.scheduling_paused);
        assert!(!response.accepting_allocations);
        assert_eq!(response.admission_blockers, ["disk_pressure"]);
        assert_eq!(response.admission_session_id.as_deref(), Some("boot"));
    }

    #[test]
    fn node_admission_omits_blockers_while_accepting_allocations() {
        let mut node = node();
        node.node.available = true;
        let mut live = heartbeat(&[]);
        live.report.accepting_allocations = true;
        let serialized =
            serde_json::to_value(node_admission(&node, Some(&live), HEARTBEAT_TIMEOUT)).unwrap();
        assert_eq!(serialized["accepting_allocations"], true);
        assert!(serialized.get("admission_blockers").is_none());
    }
}
