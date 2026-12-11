use super::*;
use adx_core::{
    execution::{Mount, MountSource},
    volumes::{AccessMode, VolumeRef, VolumeSource},
};

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn volume_preparation_releases_state_and_rejects_changed_spec() {
    for change_spec in [true, false] {
        let redis = cancellation_test_redis::Redis::new().await;
        let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        let domains = BTreeMap::from([(
            "sfs".into(),
            StorageDomain {
                dynamic_nodes: false,
                backend_id: "server:/export".into(),
                node_roots: BTreeMap::from([("node".into(), "/mnt/sfs".into())]),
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
                    access_mode: AccessMode::Exclusive,
                    create_if_missing: false,
                    create_options: None,
                },
                &domains,
            )
            .await
            .unwrap();
        let rpc = CoordinatorRpc::new(
            session,
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap()
        .with_volume_domains(domains)
        .unwrap();
        let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"volume-preparation", "tenant_id":"tenant", "image":"image",
            "runtime_class":"runsc", "priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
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
        // A guard for another Environment is rejected before any Redis operation.
        let wrong = rpc.create_guard("publication:other".into()).await;
        assert!(matches!(
            rpc.prepare_volumes_locked(&spec, &wrong).await,
            Err(Error::Invalid(_))
        ));
        drop(wrong);
        let client = redis::Client::open(redis.url.as_str()).unwrap();
        let mut control = client.get_multiplexed_async_connection().await.unwrap();
        let _: String = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(400)
            .arg("ALL")
            .query_async(&mut control)
            .await
            .unwrap();
        let preparing = tokio::spawn({
            let rpc = rpc.clone();
            let spec = spec.clone();
            async move {
                let publication = rpc.create_guard(format!("publication:{}", spec.id)).await;
                rpc.prepare_volumes_locked(&spec, &publication).await
            }
        });
        tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                assert!(
                    !preparing.is_finished(),
                    "operation exited before pending Redis read"
                );
                let publication = rpc.create_lock(format!("publication:{}", spec.id));
                if publication.try_lock().is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("operation must hold publication while Redis is paused");
        assert!(!preparing.is_finished());
        {
            let mut state = tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock())
                .await
                .expect("Volume Redis I/O must not block unrelated State operations");
            if change_spec {
                let mut changed = spec.clone();
                changed.image = "replacement".into();
                state.specs.insert(spec.id.clone(), changed);
            } else {
                let mut unrelated = spec.clone();
                unrelated.id = "unrelated".into();
                unrelated.execution.mounts.clear();
                state
                    .scheduler
                    .register(Node {
                        id: "other-node".into(),
                        capacity: unrelated.resources,
                        available: true,
                        labels: Default::default(),
                        devices: vec![],
                        runtime_classes: vec!["runsc".into()],
                    })
                    .unwrap();
                state.scheduler.submit(unrelated).unwrap();
                let before = state.scheduler.generation;
                let shard = state.scheduler.take_ready_shard().unwrap();
                let round = state.scheduler.schedule_round(shard).unwrap();
                assert_eq!(round.assignments.len(), 1);
                assert!(state.scheduler.generation > before);
            }
        }
        let result = preparing.await.unwrap();
        let state = rpc.0.state.lock().await;
        if change_spec {
            assert!(matches!(result, Err(Error::Conflict)));
            assert!(!state.scheduler.volume_placement.contains_key(&spec.id));
        } else {
            let Ok(evidence) = result else {
                panic!("unrelated generation must not reject Volume preparation");
            };
            evidence.validate(&state).unwrap();
            assert!(state.scheduler.volume_placement.contains_key(&spec.id));
        }
    }
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn expired_volume_initialization_does_not_wait_for_node_failure_workers() {
    for (expired, pending) in [
        (false, None),
        (true, None),
        (false, Some("boot")),
        (false, Some("predecessor")),
    ] {
        let (_rig, rpc) = inspect_node_tests::fixture(false).await;
        let record = {
            let mut state = rpc.0.state.lock().await;
            if expired {
                state.live.get_mut("node").unwrap().last_seen -= Duration::from_secs(61);
            }
            if let Some(pending) = pending {
                state.pending_failures.insert("node".into(), pending.into());
            }
            state
                .lifecycle
                .environments
                .get("own")
                .unwrap()
                .effective_record()
        };
        let _workers = rpc.0.node_failure_slots.acquire_many(2).await.unwrap();
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            rpc.initialization_session(&record, "boot"),
        )
        .await
        .expect("volume initialization must not join the failure worker queue");
        if expired || pending == Some("boot") {
            assert!(matches!(result, Err(Error::Conflict)));
        } else {
            assert!(result.is_ok());
        }
        let state = rpc.0.state.lock().await;
        assert_eq!(
            state
                .lifecycle
                .environments
                .get("own")
                .unwrap()
                .effective_record(),
            record
        );
    }
}
