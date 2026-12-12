//! Inspection must not keep State while a response builder is queued or running.
#[path = "../../tests/common/inspection.rs"]
mod inspection;
pub(super) use inspection::inspect as receive_inspection;
async fn inspect(
    rpc: &CoordinatorRpc,
    request: Request<pb::InspectNodeRequest>,
) -> std::result::Result<Response<adx_protocol::inspection::Complete>, Status> {
    receive_inspection(rpc.inspect_node_catalog(request).await).await
}
use super::*;
use pb::coordinator_service_server::CoordinatorService;
use std::{
    future::{poll_fn, Future},
    sync::mpsc as std_mpsc,
    task::Poll,
};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
}

// Occupy the only blocking worker. Drop always releases it, including an
// assertion unwind, so the runtime cannot hang while shutting down a red test.
struct PoolGate(Option<std_mpsc::Sender<()>>);

impl PoolGate {
    async fn closed() -> Self {
        let (release, wait) = std_mpsc::channel();
        let (entered, ready) = oneshot::channel();
        let _blocked = tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            let _ = wait.recv();
        });
        ready.await.unwrap();
        Self(Some(release))
    }

    fn open(&mut self) {
        if let Some(release) = self.0.take() {
            let _ = release.send(());
        }
    }
}

impl Drop for PoolGate {
    fn drop(&mut self) {
        self.open();
    }
}

fn request() -> Request<pb::InspectNodeRequest> {
    let mut request = Request::new(pb::InspectNodeRequest {
        node_id: "node".into(),
        session_id: "boot".into(),
        ..Default::default()
    });
    request
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    request.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(b"node"),
    );
    request
}

fn environment(id: &str, node: &str, size: u64, invalid: bool) -> StoredEnvironment {
    let mut stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
        "spec":{"id":id,"tenant_id":"tenant","image":"image","runtime_class":"runsc",
            "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
        "assignment":{"environment_id":id,"node_id":node,"shard_id":0,
            "generation":1,"devices":[]},"creation_generation":1,"result":null
    }))
    .unwrap();
    let mut record = stored.effective_record();
    record.execution_artifacts = vec![
        adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: "scope".into(),
            location: "same-artifact".into(),
            size_bytes: size,
        },
        adx_core::CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: "local-artifact".into(),
            size_bytes: 100,
        },
    ];
    if invalid {
        record.assignment.devices = vec![adx_core::scheduling::DeviceAllocation {
            id: 1,
            kind: adx_core::scheduling::DeviceKind::Gpu,
            model: String::new(),
        }];
    }
    stored.result = Some(record);
    stored
}

pub(super) async fn fixture(invalid: bool) -> (cancellation_test_redis::Redis, CoordinatorRpc) {
    let redis = cancellation_test_redis::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    session
        .register_session(
            Node {
                id: "node".into(),
                capacity: environment("own", "node", 1, false).spec.resources,
                available: true,
                labels: Default::default(),
                devices: vec![],
                runtime_classes: vec!["runsc".into()],
            },
            "127.0.0.1:1".into(),
            "127.0.0.1:2".into(),
            Some(NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session,
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(5),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    {
        let mut state = rpc.0.state.lock().await;
        state.live.insert(
            "node".into(),
            LiveNode {
                expired: false,
                session: "boot".into(),
                sequence: 1,
                last_seen: tokio::time::Instant::now(),
                inspected: false,
                report: Default::default(),
                create_channel: Default::default(),
            },
        );
        state
            .lifecycle
            .environments
            .insert("own".into(), environment("own", "node", 1, invalid));
        state.lifecycle.environments.insert(
            "foreign".into(),
            environment("foreign", "other-node", 2, false),
        );
    }
    seed_reference_fixture(&rpc).await;
    (redis, rpc)
}
async fn seed_reference_fixture(rpc: &CoordinatorRpc) {
    let state = rpc.0.state.lock().await;
    let mut saved = crate::storage::StoredSnapshot {
        shard_count: 1,
        generation: 1,
        revision: 0,
        nodes: state.nodes.clone(),
        environments: BTreeMap::new(),
    };
    saved.environments = state
        .lifecycle
        .environments
        .values()
        .map(|s| (s.spec.id.clone(), s.as_ref().clone()))
        .collect();
    state.session.seed_inventory_fixture(saved);
}

async fn assert_builder_pending<F: Future>(future: std::pin::Pin<&mut F>) {
    let mut future = future;
    let first = poll_fn(|cx| {
        // All cached reads are ready in this single-threaded fixture. Remove
        // cooperative budget yields so Pending proves an actual offload await.
        let mut unconstrained = std::pin::pin!(tokio::task::unconstrained(future.as_mut()));
        Poll::Ready(unconstrained.as_mut().poll(cx))
    })
    .await;
    assert!(
        first.is_pending(),
        "response construction must await the blocking pool"
    );
}

#[test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
fn inspect_node_build_releases_state_and_preserves_inventory_semantics() {
    runtime().block_on(async {
        let (_redis, rpc) = fixture(false).await;
        let mut gate = PoolGate::closed().await;
        let mut inspecting = Box::pin(inspect(&rpc, request()));
        assert_builder_pending(inspecting.as_mut()).await;
        {
            let mut state = rpc
                .0
                .state
                .try_lock()
                .expect("State must be free during response build");
            let live = state.live.get_mut("node").unwrap();
            assert!(!live.inspected);
            live.sequence += 1;
            live.last_seen = tokio::time::Instant::now();
        }
        gate.open();
        let response = inspecting.await.unwrap().into_inner();
        assert_eq!(response.coordinator_epoch, 1);
        assert_eq!(response.records.len(), 1);
        assert_eq!(response.records[0].spec.as_ref().unwrap().id, "own");
        assert!(response.snapshots.is_empty());
        assert_eq!(response.delta.upsert.len(), 1);
        assert_eq!(response.delta.upsert[0].size_bytes, 2);
        assert!(rpc.0.state.lock().await.live["node"].inspected);
    });
}

#[test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
fn legacy_inspect_node_returns_the_complete_unary_catalog() {
    runtime().block_on(async {
        let (_redis, rpc) = fixture(false).await;
        let response = rpc.inspect_node(request()).await.unwrap().into_inner();
        assert_eq!(response.coordinator_epoch, 1);
        assert_eq!(response.records.len(), 1);
        assert_eq!(response.records[0].spec.as_ref().unwrap().id, "own");
        assert!(response.snapshots.is_empty());
        assert_eq!(response.retained_artifacts.len(), 1);
        assert_eq!(response.retained_artifacts[0].size_bytes, 2);
        assert!(rpc.0.state.lock().await.live["node"].inspected);
    });
}

#[test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
fn inspect_node_build_rechecks_recovery_and_same_session_aba() {
    runtime().block_on(async {
        for recovery in [false, true] {
            let (_redis, rpc) = fixture(false).await;
            let mut gate = PoolGate::closed().await;
            let mut inspecting = Box::pin(inspect(&rpc, request()));
            assert_builder_pending(inspecting.as_mut()).await;
            {
                let mut state = rpc.0.state.try_lock().unwrap();
                if recovery {
                    state.set_recovery(true);
                    state.set_recovery(false);
                } else {
                    // The final session string matches, but the old connection
                    // identity must not authorize a replacement Worker.
                    let live = state.live.get_mut("node").unwrap();
                    live.session = "replacement".into();
                    live.create_channel = Default::default();
                    live.session = "boot".into();
                }
            }
            gate.open();
            assert_eq!(
                inspecting.await.unwrap_err().code(),
                tonic::Code::FailedPrecondition
            );
            assert!(!rpc.0.state.lock().await.live["node"].inspected);
        }
    });
}

#[test]
#[ignore = "requires isolated Redis; run coordinator library suite"]
fn inspect_node_cancel_or_conversion_failure_never_marks_inspected() {
    runtime().block_on(async {
        for cancel in [false, true] {
            let (_redis, rpc) = fixture(!cancel).await;
            let mut gate = PoolGate::closed().await;
            let mut inspecting = Box::pin(inspect(&rpc, request()));
            assert_builder_pending(inspecting.as_mut()).await;
            assert!(!rpc.0.state.try_lock().unwrap().live["node"].inspected);
            if cancel {
                drop(inspecting);
                gate.open();
                tokio::task::spawn_blocking(|| ()).await.unwrap();
            } else {
                gate.open();
                assert_eq!(
                    inspecting.await.unwrap_err().code(),
                    tonic::Code::InvalidArgument
                );
            }
            assert!(!rpc.0.state.lock().await.live["node"].inspected);
        }
    });
}

#[test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
fn inspect_node_rejects_membership_change_during_response_build() {
    runtime().block_on(async {
        let (_redis, rpc) = fixture(false).await;
        let mut gate = PoolGate::closed().await;
        let mut inspecting = Box::pin(inspect(&rpc, request()));
        assert_builder_pending(inspecting.as_mut()).await;
        {
            let state = rpc.0.state.try_lock().unwrap();
            let mut moved = environment("own", "new-node", 1, false);
            moved.assignment.generation += 1;
            state.lifecycle.environments.insert("own".into(), moved);
        }
        gate.open();
        assert_eq!(
            inspecting.await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert!(!rpc.0.state.lock().await.live["node"].inspected);
    });
}

#[test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
fn inspect_node_allows_new_assignments_after_capture() {
    runtime().block_on(async {
        let (_redis, rpc) = fixture(false).await;
        let mut gate = PoolGate::closed().await;
        let mut inspecting = Box::pin(inspect(&rpc, request()));
        assert_builder_pending(inspecting.as_mut()).await;
        rpc.0
            .lifecycle
            .environments
            .insert("new".into(), environment("new", "node", 1, false));
        gate.open();
        let response = inspecting.await.unwrap().into_inner();
        assert_eq!(response.records.len(), 1);
        assert_eq!(response.records[0].spec.as_ref().unwrap().id, "own");
    });
}

#[test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
fn inspect_node_retains_artifacts_from_captured_records_after_newer_result() {
    runtime().block_on(async {
        let (_redis, rpc) = fixture(false).await;
        rpc.0
            .lifecycle
            .environments
            .insert("own".into(), environment("own", "node", 10, false));
        seed_reference_fixture(&rpc).await;
        let mut gate = PoolGate::closed().await;
        let mut inspecting = Box::pin(inspect(&rpc, request()));
        assert_builder_pending(inspecting.as_mut()).await;
        rpc.0.lifecycle.environments.update("own", |stored| {
            let record = Arc::make_mut(stored.unwrap()).result.as_mut().unwrap();
            record.execution_artifacts.clear();
            record.revision += 1;
        });
        gate.open();
        let response = inspecting.await.unwrap().into_inner();
        assert_eq!(response.records.len(), 1);
        assert_eq!(response.delta.upsert.len(), 1);
        assert_eq!(response.delta.upsert[0].size_bytes, 10);
    });
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn inspection_same_reference_version_sends_no_global_set() {
    let (_redis, rpc) = fixture(false).await;
    let first = inspect(&rpc, request()).await.unwrap().into_inner();
    assert!(first.references_reset);
    assert!(!first.delta.upsert.is_empty());
    let mut next = request();
    next.get_mut().references_version = first.references_version.clone();
    let unchanged = inspect(&rpc, next).await.unwrap().into_inner();
    assert_eq!(unchanged.references_version, first.references_version);
    assert!(!unchanged.references_reset);
    assert!(unchanged.delta.upsert.is_empty() && unchanged.delta.removed.is_empty());
    assert_eq!(unchanged.records.len(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn inspection_stream_reuses_validation_after_one_directory_change() {
    use futures_util::StreamExt;
    for replace_owner in [false, true] {
        let (_redis, rpc) = fixture(false).await;
        let mut own = environment("own", "node", 1, false);
        own.spec
            .env
            .insert("PAYLOAD".into(), "x".repeat(1024 * 1024));
        own.result.as_mut().unwrap().spec = own.spec.clone();
        rpc.0.lifecycle.environments.insert("own".into(), own);
        let mut stream = rpc
            .inspect_node_catalog(request())
            .await
            .unwrap()
            .into_inner();
        let first = stream.next().await.unwrap().unwrap();
        let captured_version = first.node_directory_version;
        assert!(!first.complete);
        let before = rpc.0.lifecycle.environments.owner_scan_count();
        rpc.0
            .lifecycle
            .environments
            .insert("later".into(), environment("later", "node", 1, false));
        let next = stream.next().await.unwrap().unwrap();
        assert_eq!(next.node_directory_version, captured_version);
        assert_eq!(rpc.0.lifecycle.environments.owner_scan_count(), before);
        if replace_owner {
            rpc.0.lifecycle.environments.update("own", |own| {
                Arc::make_mut(own.unwrap()).invalidated = true;
            });
            assert_eq!(
                stream.next().await.unwrap().unwrap_err().code(),
                tonic::Code::FailedPrecondition
            );
            assert!(!rpc.0.state.lock().await.live["node"].inspected);
        } else {
            while let Some(frame) = stream.next().await {
                assert_eq!(frame.unwrap().node_directory_version, captured_version);
            }
            assert_eq!(
                rpc.0.lifecycle.environments.owner_scan_count(),
                before,
                "benign additions or unchanged continuation chunks repeated the owner walk"
            );
            assert!(rpc.0.state.lock().await.live["node"].inspected);
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn large_node_stream_fences_recovery_and_publishes_only_its_complete_view() {
    use futures_util::StreamExt;
    for recovery_change in [false, true] {
        let (_redis, rpc) = fixture(false).await;
        let mut own = environment("own", "node", 1, false);
        own.spec
            .env
            .insert("LARGE_RECORD".into(), "x".repeat(1024 * 1024));
        own.result.as_mut().unwrap().spec = own.spec.clone();
        rpc.0.lifecycle.environments.insert("own".into(), own);
        let mut stream = rpc
            .inspect_node_catalog(request())
            .await
            .unwrap()
            .into_inner();
        let first = stream.next().await.unwrap().unwrap();
        assert!(!first.complete);
        assert!(!rpc.0.state.lock().await.live["node"].inspected);
        let mut assembly = adx_protocol::inspection::Assembly::default();
        assert!(assembly.push(first).unwrap().is_none());
        if recovery_change {
            let mut state = rpc.0.state.lock().await;
            state.set_recovery(true);
            state.set_recovery(false);
            drop(state);
            assert_eq!(
                stream.next().await.unwrap().unwrap_err().code(),
                tonic::Code::FailedPrecondition
            );
            assert!(!rpc.0.state.lock().await.live["node"].inspected);
        } else {
            let mut complete = None;
            while let Some(frame) = stream.next().await {
                if let Some(view) = assembly.push(frame.unwrap()).unwrap() {
                    complete = Some(view);
                }
            }
            let complete = complete.unwrap();
            assert_eq!(complete.records.len(), 1);
            assert_eq!(
                complete.records[0].spec.as_ref().unwrap().env["LARGE_RECORD"].len(),
                1024 * 1024
            );
            assert!(rpc.0.state.lock().await.live["node"].inspected);
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn cancelled_stream_releases_its_captured_directory() {
    use futures_util::StreamExt;
    let (_redis, rpc) = fixture(false).await;
    let mut own = environment("own", "node", 1, false);
    own.spec
        .env
        .insert("LARGE_RECORD".into(), "x".repeat(1024 * 1024));
    own.result.as_mut().unwrap().spec = own.spec.clone();
    rpc.0.lifecycle.environments.insert("own".into(), own);
    let owner = Arc::downgrade(&rpc.0.lifecycle.environments.get("own").unwrap());
    let mut stream = rpc
        .inspect_node_catalog(request())
        .await
        .unwrap()
        .into_inner();
    assert!(!stream.next().await.unwrap().unwrap().complete);
    rpc.0.lifecycle.environments.remove("own");
    assert!(
        owner.upgrade().is_some(),
        "in-progress stream must pin its fixed view"
    );
    drop(stream);
    assert!(
        owner.upgrade().is_none(),
        "cancelled stream retained its directory"
    );
    assert!(!rpc.0.state.lock().await.live["node"].inspected);
}
