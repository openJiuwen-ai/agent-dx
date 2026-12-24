//! Destructive collectors exclude new references while unrelated control work advances.
use super::*;
use adx_core::{snapshots::Snapshot, Assignment, CheckpointArtifact};

fn spec(id: &str) -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id":id, "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
        "priority":0, "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
    }))
    .unwrap()
}

async fn running(session: &Session, id: &str) -> EnvironmentRecord {
    let spec = spec(id);
    let assignment = Assignment {
        environment_id: id.into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec.clone(), assignment.clone())
        .await
        .unwrap();
    let record: EnvironmentRecord = serde_json::from_value(serde_json::json!({
        "spec":spec, "assignment":assignment, "state":EnvironmentState::Running, "revision":2,
        "runtime":{"id":format!("{id}-1"),"ip":"10.0.0.2","control_token_hash":vec![1u8;32]}, "resources_held":true,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    }))
    .unwrap();
    session.commit(record.clone()).await.unwrap();
    record
}

async fn collection_excludes_new_references(
    snapshot: bool,
    duplicate_location: bool,
    shared: bool,
) {
    let redis = cancellation_test_redis::Redis::new().await;
    let store = crate::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(5))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let node = Node {
        id: "node".into(),
        capacity: spec("x").resources,
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    let stored = session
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
    {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.register(node.clone()).unwrap();
        state.nodes.insert(node.id.clone(), stored);
        state.live.insert(
            node.id.clone(),
            LiveNode {
                expired: false,
                session: "boot".into(),
                sequence: 1,
                last_seen: tokio::time::Instant::now(),
                inspected: true,
                report: pb::RegisterNodeRequest {
                    node_id: node.id,
                    node_address: address,
                    session_id: "boot".into(),
                    heartbeat_sequence: 1,
                    accepting_allocations: true,
                    ..Default::default()
                },
                create_channel: Default::default(),
            },
        );
    }
    let healthy_report = super::node_failure_tests::report("healthy");
    let healthy_node = Node::try_from(healthy_report.clone()).unwrap();
    let healthy_stored = session
        .register_session(
            healthy_node.clone(),
            healthy_report.node_address.clone(),
            healthy_report.proxy_address.clone(),
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.register(healthy_node).unwrap();
        state.nodes.insert("healthy".into(), healthy_stored);
        state.live.insert(
            "healthy".into(),
            LiveNode {
                expired: false,
                session: "boot".into(),
                sequence: 1,
                last_seen: tokio::time::Instant::now(),
                inspected: true,
                report: healthy_report,
                create_channel: Default::default(),
            },
        );
    }
    let backend = Arc::new(RetryReclaimer::default());
    backend.block.store(shared, Ordering::Relaxed);
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(backend.clone()).unwrap();
    let rpc = rpc.with_reclaimers(reclaimers);
    let artifact = CheckpointArtifact {
        storage: if shared { "shared" } else { "local" }.into(),
        scope: String::new(),
        location: "/checkpoints/gc-in-flight".into(),
        size_bytes: 1,
    };
    if snapshot {
        let saved = Snapshot::new(
            "local-gc".into(),
            vec![],
            spec("source"),
            "node".into(),
            "source-1".into(),
            artifact.clone(),
        )
        .unwrap();
        session.publish_snapshot(saved).await.unwrap();
        session.delete_snapshot("local-gc", "tenant").await.unwrap();
    } else {
        let mut retired = running(&session, "source").await;
        retired.state = EnvironmentState::Deleted;
        retired.resources_held = false;
        retired.runtime.ip = None;
        retired.revision += 1;
        let mut artifacts = vec![artifact.clone()];
        if duplicate_location {
            artifacts.push(CheckpointArtifact {
                size_bytes: 0,
                ..artifact.clone()
            });
        }
        session
            .commit_with_cleanup(retired, &artifacts)
            .await
            .unwrap();
    }
    let mut consumer = running(&session, "consumer").await;
    let mut unrelated = running(&session, "unrelated").await;
    let pending = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            if snapshot {
                rpc.collect_snapshots().await
            } else {
                rpc.collect_checkpoint_cleanups().await
            }
        }
    });
    // Hold either the actual outbound collector socket or the shared reclaimer
    // after metadata checks. Both cases retain deletion exclusion while the
    // other maintenance classes and authenticated handlers run.
    let socket = if shared {
        tokio::time::timeout(Duration::from_secs(3), backend.entered.notified())
            .await
            .unwrap();
        None
    } else {
        Some(
            tokio::time::timeout(Duration::from_secs(3), listener.accept())
                .await
                .unwrap()
                .unwrap()
                .0,
        )
    };
    // The destructive node RPC remains blocked while independent maintenance,
    // authenticated heartbeats and control reads must finish.
    use pb::coordinator_service_server::CoordinatorService;
    fn node_request<T>(value: T) -> Request<T> {
        let mut request = Request::new(value);
        request
            .metadata_mut()
            .insert("adx-component", "node".parse().unwrap());
        request.metadata_mut().insert_bin(
            "adx-node-id-bin",
            tonic::metadata::MetadataValue::from_bytes(b"healthy"),
        );
        request
    }
    let mut waits = Vec::new();
    let mut registrations = Vec::new();
    let mut controls = Vec::new();
    let mut maintenance = Vec::new();
    for index in 0..16 {
        let measured = tokio::time::timeout(Duration::from_secs(2), async {
            let (wait, registration, control, maintenance) = tokio::join!(
                async {
                    let start = std::time::Instant::now();
                    drop(rpc.0.state.lock().await);
                    start.elapsed().as_micros()
                },
                async {
                    let mut report = super::node_failure_tests::report("healthy");
                    report.heartbeat_sequence = index + 2;
                    let start = std::time::Instant::now();
                    rpc.register_node(node_request(report)).await.unwrap();
                    start.elapsed().as_micros()
                },
                async {
                    let start = std::time::Instant::now();
                    rpc.get_environment(node_request(pb::GetEnvironmentRequest {
                        environment_id: "unrelated".into(),
                        caller: Some(pb::CallerContext {
                            tenant_id: "tenant".into(),
                            administrator: false,
                        }),
                    }))
                    .await
                    .unwrap();
                    start.elapsed().as_micros()
                },
                async {
                    let start = std::time::Instant::now();
                    rpc.collect_retired_volume_references().await.unwrap();
                    if shared {
                        assert_eq!(rpc.collect_shared_artifacts().await.unwrap(), 0);
                    }
                    assert_eq!(rpc.resume_pending().await.unwrap(), 0);
                    if snapshot {
                        assert_eq!(rpc.collect_checkpoint_cleanups().await.unwrap(), 0);
                    } else {
                        assert_eq!(rpc.collect_snapshots().await.unwrap(), 0);
                    }
                    start.elapsed().as_micros()
                }
            );
            (wait, registration, control, maintenance)
        })
        .await
        .expect("independent work blocked behind physical deletion");
        waits.push(measured.0);
        registrations.push(measured.1);
        controls.push(measured.2);
        maintenance.push(measured.3);
    }
    fn quantiles(mut values: Vec<u128>) -> serde_json::Value {
        values.sort_unstable();
        serde_json::json!({"samples":values.len(),"p95_us":values[(values.len()*95).div_ceil(100)-1],"max_us":values.last()})
    }
    println!("maintenance_blocked_delete snapshot={snapshot} shared={shared} state_wait={} registration={} control={} other_maintenance={}", quantiles(waits),quantiles(registrations),quantiles(controls),quantiles(maintenance));
    unrelated.execution_artifacts.push(CheckpointArtifact {
        location: "unrelated".into(),
        ..artifact.clone()
    });
    unrelated.revision += 1;
    let independent = session.commit(unrelated).await;
    consumer.execution_artifacts.push(artifact.clone());
    consumer.revision += 1;
    let attached = session.commit(consumer.clone()).await;
    pending.abort();
    let _ = pending.await;
    drop(socket);
    assert!(
        independent.is_ok(),
        "unrelated references must not wait for local deletion"
    );
    assert!(
        matches!(attached, Err(Error::Conflict)),
        "local deletion RPC raced a new reference: {attached:?}"
    );
    // A lost/cancelled RPC is not a successful deletion. Release exclusion for
    // an authoritative retry; retain the durable cleanup intent.
    session.commit(consumer).await.unwrap();
    assert!(matches!(
        session
            .claim_artifact_deletion(&artifact, snapshot.then_some("local-gc"))
            .await,
        Err(Error::Conflict)
    ));
    if snapshot {
        assert_eq!(
            session.get_snapshot("local-gc").await.unwrap().state,
            adx_core::snapshots::SnapshotState::Deleting
        );
    } else {
        assert_eq!(session.checkpoint_cleanups().await.unwrap().len(), 1);
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn local_snapshot_gc_excludes_references_during_node_rpc() {
    collection_excludes_new_references(true, false, false).await;
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn local_checkpoint_cleanup_excludes_references_during_node_rpc() {
    collection_excludes_new_references(false, false, false).await;
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn local_checkpoint_cleanup_aliases_share_one_deletion_guard() {
    collection_excludes_new_references(false, true, false).await;
}

#[derive(Default)]
struct RetryReclaimer {
    block: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    fail: std::sync::atomic::AtomicBool,
    removed: std::sync::Mutex<BTreeSet<String>>,
}
#[async_trait::async_trait]
impl adx_checkpoint_storage::reclaim::ArtifactReclaimer for RetryReclaimer {
    fn storage_alias(&self) -> &str {
        "shared"
    }
    async fn remove(&self, artifact: &CheckpointArtifact) -> Result<()> {
        if self.block.load(Ordering::Relaxed) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.fail.load(Ordering::Relaxed) {
            return Err(Error::Unavailable("injected deletion failure".into()));
        }
        self.removed
            .lock()
            .unwrap()
            .insert(artifact.location.clone());
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis; author maintenance acceptance"]
async fn maintenance_snapshot_gc_retry_and_restart_converge_in_bounded_rounds() {
    let rig = cancellation_test_redis::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    let reclaimer = Arc::new(RetryReclaimer::default());
    reclaimer.fail.store(true, Ordering::Relaxed);
    let mut reclaimers = adx_checkpoint_storage::reclaim::Reclaimers::default();
    reclaimers.insert(reclaimer.clone()).unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_reclaimers(reclaimers.clone());
    for index in 0..33 {
        let id = format!("gc-{index:03}");
        let saved = Snapshot::new(
            id.clone(),
            vec![],
            spec("source"),
            "node".into(),
            "source-1".into(),
            CheckpointArtifact {
                storage: "shared".into(),
                scope: String::new(),
                location: id.clone(),
                size_bytes: 1,
            },
        )
        .unwrap();
        session.publish_snapshot(saved).await.unwrap();
        session.delete_snapshot(&id, "tenant").await.unwrap();
    }
    assert!(matches!(
        rpc.collect_snapshots().await,
        Err(Error::Unavailable(_))
    ));
    assert!(reclaimer.removed.lock().unwrap().is_empty());
    assert_eq!(
        session
            .retained_snapshots()
            .await
            .unwrap()
            .iter()
            .filter(|s| s.collectable())
            .count(),
        33
    );
    // A new Session fences the old epoch and rebuilds the committed inventory.
    let replacement = store.begin(1).await.unwrap();
    let restarted = CoordinatorRpc::new(
        replacement.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
    .with_reclaimers(reclaimers);
    assert!(rpc.collect_snapshots().await.is_err());
    reclaimer.fail.store(false, Ordering::Relaxed);
    let mut completed = 0;
    for round in 0..8 {
        let count = restarted.collect_snapshots().await.unwrap();
        assert!(count <= 16);
        completed += count;
        println!(
            "maintenance_gc round={round} completed={count} total={completed} backlog={}",
            33 - completed
        );
        if completed == 33 {
            break;
        }
    }
    assert_eq!(completed, 33);
    assert_eq!(reclaimer.removed.lock().unwrap().len(), 33);
    assert!(replacement.retained_snapshots().await.unwrap().is_empty());
    assert!(replacement.shared_artifacts().await.unwrap().is_empty());
    assert!(replacement
        .node_member_page("node", None, 256)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires isolated real Redis; author maintenance acceptance"]
async fn shared_snapshot_gc_keeps_other_maintenance_and_control_progressing() {
    collection_excludes_new_references(true, false, true).await;
}
