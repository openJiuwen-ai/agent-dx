use super::*;
use adx_core::{
    execution::{Mount, MountSource},
    volumes::{AccessMode, StorageDomain, VolumeRef, VolumeSource, VolumeSpec},
};

struct Rig {
    _redis: cancellation_test_redis::Redis,
    rpc: CoordinatorRpc,
    session: Session,
    spec: EnvironmentSpec,
    control: redis::aio::MultiplexedConnection,
}

fn spec(id: &str) -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id":id, "tenant_id":"tenant", "image":"image",
        "runtime_class":"runsc", "priority":0,
        "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap()
}

fn pending(spec: EnvironmentSpec, assignment: adx_core::Assignment) -> StoredEnvironment {
    StoredEnvironment {
        creation_generation: assignment.generation,
        creation: None,
        last_interruption: None,
        volume_execution: None,
        resume: None,
        failed_since_unix_seconds: None,
        recovery: None,
        invalidated: false,
        spec,
        assignment,
        detached_storage: None,
        memory: None,
        result: None,
    }
}

impl Rig {
    async fn new() -> Self {
        let redis = cancellation_test_redis::Redis::new().await;
        let store =
            crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(10))
                .await
                .unwrap();
        let session = store.begin(1).await.unwrap();
        let domains = BTreeMap::from([(
            "sfs".into(),
            StorageDomain {
                dynamic_nodes: false,
                backend_id: "server:/export".into(),
                node_roots: BTreeMap::from([("target".into(), "/mnt/sfs".into())]),
                base_path: None,
                tenant_paths: BTreeMap::from([("tenant".into(), "workspaces".into())]),
            },
        )]);
        session
            .ensure_volume(
                VolumeSpec {
                    tenant_id: "tenant".into(),
                    id: "workspace".into(),
                    source: VolumeSource::Directory {
                        storage_domain: "sfs".into(),
                        path: "workspaces/user".into(),
                    },
                    access_mode: AccessMode::Shared,
                    create_if_missing: false,
                    create_options: None,
                },
                &domains,
            )
            .await
            .unwrap();
        for id in ["target", "other"] {
            session
                .register_session(
                    Node {
                        id: id.into(),
                        capacity: adx_core::Resources {
                            cpu_millis: 200,
                            memory_bytes: 256,
                            disk_bytes: 0,
                        },
                        available: id == "target",
                        labels: Default::default(),
                        devices: vec![],
                        runtime_classes: vec!["runsc".into()],
                    },
                    "127.0.0.1:1".into(),
                    "127.0.0.1:2".into(),
                    Some(NodeSession {
                        id: format!("boot-{id}"),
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
        .unwrap()
        .with_volume_domains(domains)
        .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            for id in ["target", "other"] {
                let node = state.nodes.get(id).unwrap().node.clone();
                state.scheduler.register(node).unwrap();
                state.live.insert(
                    id.into(),
                    LiveNode {
                        expired: false,
                        session: format!("boot-{id}"),
                        sequence: 1,
                        last_seen: tokio::time::Instant::now(),
                        inspected: true,
                        report: pb::RegisterNodeRequest::default(),
                        create_channel: Default::default(),
                    },
                );
            }
        }
        let mut spec = spec("scheduled-volume");
        spec.execution.mounts.push(Mount {
            kind: "bind".into(),
            target: "/workspace".into(),
            options: vec!["rw".into()],
            source: MountSource::Volume(VolumeRef {
                id: "workspace".into(),
                uid: None,
            }),
            create_if_missing: false,
            create_options: None,
        });
        let publication = rpc.create_guard(format!("publication:{}", spec.id)).await;
        let evidence = rpc
            .prepare_volumes_locked(&spec, &publication)
            .await
            .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            evidence.validate(&state).unwrap();
            state.scheduler.submit(spec.clone()).unwrap();
            state.specs.insert(spec.id.clone(), spec.clone());
        }
        drop(publication);
        let client = redis::Client::open(redis.url.as_str()).unwrap();
        let control = client.get_multiplexed_async_connection().await.unwrap();
        Self {
            _redis: redis,
            rpc,
            session,
            spec,
            control,
        }
    }

    async fn pause(&mut self) {
        // Redis 7 also suspends UNPAUSE in ALL mode. Let this bounded pause
        // expire naturally, well before the ten-second storage deadline.
        let _: String = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(400)
            .arg("ALL")
            .query_async(&mut self.control)
            .await
            .unwrap();
    }

    async fn pending_assignment(&self) -> adx_core::Assignment {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let assignment = {
                    let state = self.rpc.0.state.lock().await;
                    state
                        .scheduler
                        .shards
                        .iter()
                        .find_map(|shard| shard.assignment(&self.spec.id).cloned())
                };
                let publication = self
                    .rpc
                    .create_lock(format!("publication:{}", self.spec.id));
                let publishing = publication.try_lock().is_err();
                if let Some(assignment) = assignment.filter(|_| publishing) {
                    return assignment;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("detached reservation must reach its publication section")
    }

    async fn assert_reserved_once(&self, assignment: &adx_core::Assignment) {
        let state = self.rpc.0.state.lock().await;
        assert!(!state.needs_recovery);
        let stored = state.lifecycle.environments.get(&self.spec.id).unwrap();
        assert_eq!(&stored.assignment, assignment);
        assert_eq!(
            state.scheduler.shards[assignment.shard_id]
                .node_resources("target")
                .unwrap()
                .1
                .cpu_millis,
            100
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn delayed_volume_reservation_leaves_state_and_other_heartbeat_available() {
    let mut rig = Rig::new().await;
    rig.pause().await;
    let caller = tokio::spawn({
        let rpc = rig.rpc.clone();
        async move { rpc.drive_scheduling().await }
    });
    let assignment = rig.pending_assignment().await;
    {
        let mut state = tokio::time::timeout(Duration::from_millis(200), rig.rpc.0.state.lock())
            .await
            .expect("Redis reserve must not retain State");
        let other = state.live.get_mut("other").unwrap();
        other.sequence += 1;
        other.last_seen = tokio::time::Instant::now();
        assert!(!state.lifecycle.environments.contains_key(&rig.spec.id));
    }
    assert!(!caller.is_finished());
    assert!(caller.await.unwrap().unwrap());
    rig.assert_reserved_once(&assignment).await;
    assert_eq!(
        rig.session.get(&rig.spec.id).await.unwrap().assignment,
        assignment
    );
    rig.rpc.drive_scheduling().await.unwrap();
    rig.assert_reserved_once(&assignment).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn delayed_reservation_rejects_worker_replacement_and_new_environment_generation() {
    for replace_worker in [true, false] {
        let mut rig = Rig::new().await;
        rig.pause().await;
        let caller = tokio::spawn({
            let rpc = rig.rpc.clone();
            async move { rpc.drive_scheduling().await }
        });
        let assignment = rig.pending_assignment().await;
        let mut replacement = assignment.clone();
        replacement.generation += 1;
        {
            let mut state = rig.rpc.0.state.lock().await;
            if replace_worker {
                state
                    .nodes
                    .get_mut("target")
                    .unwrap()
                    .session
                    .as_mut()
                    .unwrap()
                    .id = "new-boot".into();
                state.live.get_mut("target").unwrap().session = "new-boot".into();
            } else {
                state.remember_environment(pending(rig.spec.clone(), replacement.clone()));
            }
        }
        assert!(matches!(caller.await.unwrap(), Err(Error::Conflict)));
        let state = rig.rpc.0.state.lock().await;
        assert!(state.needs_recovery);
        if replace_worker {
            assert!(!state.lifecycle.environments.contains_key(&rig.spec.id));
            assert_eq!(state.live["target"].session, "new-boot");
        } else {
            assert_eq!(
                state
                    .lifecycle
                    .environments
                    .get(&rig.spec.id)
                    .unwrap()
                    .assignment,
                replacement
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn cancelled_driver_still_finishes_detached_reservation_without_capacity_leak() {
    let mut rig = Rig::new().await;
    rig.pause().await;
    let caller = tokio::spawn({
        let rpc = rig.rpc.clone();
        async move { rpc.drive_scheduling().await }
    });
    let assignment = rig.pending_assignment().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    let following = tokio::spawn({
        let rpc = rig.rpc.clone();
        async move { rpc.drive_scheduling().await }
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        !following.is_finished(),
        "another round must wait for detached publication"
    );
    {
        let mut state = tokio::time::timeout(Duration::from_millis(200), rig.rpc.0.state.lock())
            .await
            .expect("waiting for a round must not retain State");
        state.live.get_mut("other").unwrap().sequence += 1;
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if rig
                .rpc
                .0
                .state
                .lock()
                .await
                .lifecycle
                .environments
                .contains_key(&rig.spec.id)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("detached publication must synchronize after caller cancellation");
    rig.assert_reserved_once(&assignment).await;
    assert_eq!(
        rig.session.get(&rig.spec.id).await.unwrap().assignment,
        assignment
    );
    following.await.unwrap().unwrap();
    rig.assert_reserved_once(&assignment).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn same_round_source_fence_allows_only_the_expected_inspection_change() {
    let rig = Rig::new().await;
    let mut state = rig.rpc.0.state.lock().await;
    let second = spec("second-recovery");
    state.scheduler.submit(second.clone()).unwrap();
    state.specs.insert(second.id.clone(), second);
    state.scheduler.generation = 100;
    let mut round = state.stage_scheduling_round().unwrap().unwrap();
    assert_eq!(round.reservations.len(), 2);
    for reservation in &mut round.reservations {
        let mut old_assignment = reservation.assignment.clone();
        old_assignment.node_id = "other".into();
        old_assignment.generation -= 1;
        let mut old = pending(reservation.spec.clone(), old_assignment);
        old.invalidated = true;
        state.remember_environment(old);
        reservation.previous = state.lifecycle.environments.get(&reservation.spec.id);
        reservation.source = create_recovery::WorkerEvidence::capture(&state, "other");
    }
    let none = BTreeSet::new();
    assert!(round
        .reservations
        .iter()
        .all(|reservation| reservation.valid(&state, &none)));
    state.live.get_mut("other").unwrap().inspected = false;
    let fenced = BTreeSet::from(["other".into()]);
    assert!(round
        .reservations
        .iter()
        .all(|reservation| !reservation.valid(&state, &none)));
    assert!(round
        .reservations
        .iter()
        .all(|reservation| reservation.valid(&state, &fenced)));
    state.live.get_mut("other").unwrap().session = "replaced-source".into();
    assert!(round
        .reservations
        .iter()
        .all(|reservation| !reservation.valid(&state, &fenced)));
    state.live.get_mut("other").unwrap().session = "boot-other".into();
    state.live.get_mut("target").unwrap().expired = true;
    assert!(round
        .reservations
        .iter()
        .all(|reservation| !reservation.valid(&state, &fenced)));
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn maintenance_resume_scan_covers_persistent_candidates_and_sparse_pages() {
    let rig = Rig::new().await;
    let (epoch, generation, last) = {
        let state = rig.rpc.0.state.lock().await;
        for index in 0..1000 {
            let spec = spec(&format!("resume-{index:04}"));
            let assignment = adx_core::Assignment {
                environment_id: spec.id.clone(),
                node_id: "target".into(),
                shard_id: 0,
                generation: index + 1,
                devices: vec![],
            };
            let mut record = pending(spec, assignment);
            record.resume = Some(crate::storage::ResumeIntent {
                run_timeout_seconds: None,
                operation_id: "resume".into(),
                local_rejected: false,
                rejected_nodes: BTreeSet::new(),
                retry_after_unix_seconds: 0,
            });
            state
                .lifecycle
                .environments
                .insert(record.spec.id.clone(), record);
        }
        let mut cursor = lifecycle::ScanCursor::default();
        let last = state
            .lifecycle
            .environments
            .scan(&mut cursor, 1000)
            .values
            .last()
            .unwrap()
            .spec
            .id
            .clone();
        (state.session.epoch(), state.recovery_generation, last)
    };
    let mut seen = BTreeSet::new();
    for _ in 0..64 {
        let page = rig
            .rpc
            .maintenance_candidates(maintenance::Cursor::Resume, epoch, generation, |record| {
                record.resume.is_some()
            })
            .await
            .unwrap();
        assert!(page.len() <= 16);
        for record in page {
            assert!(
                seen.insert(record.spec.id.clone()),
                "candidate repeated before all 1000 were visited"
            );
        }
        if seen.len() == 1000 {
            break;
        }
    }
    assert_eq!(
        seen.len(),
        1000,
        "persistent early candidates must not starve later ones"
    );
    rig.rpc
        .0
        .lifecycle
        .environments
        .reset_scan(maintenance::Cursor::Resume);
    let mut found = false;
    for _ in 0..16 {
        let mut inspected = 0;
        let sparse = rig
            .rpc
            .maintenance_candidates(maintenance::Cursor::Resume, epoch, generation, |record| {
                inspected += 1;
                record.spec.id == last
            })
            .await
            .unwrap();
        assert!(inspected <= maintenance::EXAMINED_PER_ROUND);
        if let Some(record) = sparse.first() {
            assert_eq!(record.spec.id, last);
            found = true;
            break;
        }
    }
    assert!(
        found,
        "sparse candidate must be reached across bounded rounds"
    );
    rig.rpc
        .0
        .lifecycle
        .environments
        .reset_scan(maintenance::Cursor::Resume);
    let mut seen_empty = BTreeSet::new();
    for _ in 0..16 {
        let mut inspected = 0;
        let empty = rig
            .rpc
            .maintenance_candidates(maintenance::Cursor::Resume, epoch, generation, |record| {
                inspected += 1;
                assert!(seen_empty.insert(record.spec.id.clone()));
                false
            })
            .await
            .unwrap();
        assert!(empty.is_empty());
        assert!(inspected <= maintenance::EXAMINED_PER_ROUND);
        if seen_empty.len() == 1000 {
            break;
        }
    }
    assert_eq!(
        seen_empty.len(),
        1000,
        "empty rounds must retain scan progress"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn recovery_generation_wrap_cannot_accept_old_evidence() {
    let rig = Rig::new().await;
    let mut state = rig.rpc.0.state.lock().await;
    state.recovery_generation = u64::MAX;
    state.set_recovery(true);
    state.set_recovery(false);
    assert!(state.recovery_generation_exhausted);
    assert!(state.needs_recovery);
    assert!(state.healthy().is_err());
}
