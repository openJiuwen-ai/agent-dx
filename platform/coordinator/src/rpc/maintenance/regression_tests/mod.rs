//! Cancellation and per-object failure must preserve independent progress.
use super::*;
use crate::rpc::node_failure_tests::report;
use crate::storage::{artifact_key, MaintenanceWork};
use adx_checkpoint_storage::reclaim::{ArtifactReclaimer, Reclaimers};
use adx_core::{snapshots::Reference, snapshots::Snapshot, CheckpointArtifact};
use redis::aio::MultiplexedConnection;

mod artifacts;
mod holds;
mod pages;
mod restore;
mod resume;
mod retirement;
mod snapshot_retirement;

fn spec(id: &str) -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id":id,"tenant_id":"tenant","image":"image","runtime_class":"runc","priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap()
}

fn artifact(id: &str) -> CheckpointArtifact {
    CheckpointArtifact {
        storage: "shared".into(),
        scope: "scope".into(),
        location: format!("snapshot-bytes-{id}"),
        size_bytes: 1,
    }
}

async fn fixture() -> (cancellation_test_redis::Redis, Session) {
    let redis = cancellation_test_redis::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    register(&session, "boot", 1).await;
    (redis, session)
}

async fn reserve(session: &Session, spec: EnvironmentSpec) -> StoredEnvironment {
    let assignment = adx_core::Assignment {
        environment_id: spec.id.clone(),
        node_id: "node".into(),
        shard_id: 0,
        generation: session.next_generation().unwrap(),
        devices: vec![],
    };
    session.reserve(spec, assignment).await.unwrap()
}

async fn running(session: &Session, stored: StoredEnvironment) -> EnvironmentRecord {
    let mut record = stored.effective_record();
    record.state = EnvironmentState::Running;
    record.runtime.control_token_hash = Some([1; 32]);
    record.revision = 2;
    record.runtime.ip = Some("10.0.0.2".parse().unwrap());
    session.commit(record.clone()).await.unwrap();
    record
}

async fn pause_restored(session: &Session, stored: StoredEnvironment, suffix: &str) {
    let mut record = running(session, stored).await;
    record.state = EnvironmentState::Paused;
    record.revision += 1;
    record.resources_held = false;
    record.runtime.ip = None;
    record.checkpoint = Some(adx_core::RestorePoint {
        mode: adx_core::checkpoint::CaptureMode::Full,
        origin: None,
        supports_source_ip_control: false,
        recovery_profile: Default::default(),
        id: format!("checkpoint-{suffix}"),
        artifact: CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: format!("/checkpoints/new-{suffix}"),
            size_bytes: 1,
        },
        expires_at_unix_seconds: None,
        source_runtime_id: record.runtime.id.clone(),
    });
    session.commit(record).await.unwrap();
}

async fn publish_snapshot(session: &Session, id: &str) {
    session
        .publish_snapshot(
            Snapshot::new(
                id.into(),
                vec![],
                spec("seed"),
                "node".into(),
                "seed-1".into(),
                artifact(id),
            )
            .unwrap(),
        )
        .await
        .unwrap();
}

async fn rpc(session: &Session) -> CoordinatorRpc {
    CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(2),
    )
    .await
    .unwrap()
}

async fn register_live(rpc: &CoordinatorRpc) {
    rpc.0.state.lock().await.live.insert(
        "node".into(),
        LiveNode {
            expired: false,
            session: "boot".into(),
            sequence: 1,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: report("node"),
            create_channel: Default::default(),
        },
    );
}

async fn register(session: &Session, id: &str, sequence: u64) {
    let report = report("node");
    session
        .register_session(
            Node::try_from(report.clone()).unwrap(),
            report.node_address,
            report.proxy_address,
            Some(NodeSession {
                id: id.into(),
                sequence,
                routable: true,
            }),
        )
        .await
        .unwrap();
}

async fn connection(redis: &cancellation_test_redis::Redis) -> MultiplexedConnection {
    redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

fn caller() -> Option<pb::CallerContext> {
    Some(pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    })
}

fn deleted(mut record: EnvironmentRecord) -> EnvironmentRecord {
    record.state = EnvironmentState::Deleted;
    record.resources_held = false;
    record.runtime.ip = None;
    record.revision += 1;
    record
}

fn restore_spec(source: &str, id: &str) -> EnvironmentSpec {
    let mut restored = spec(id);
    restored.snapshot_id = Some(source.into());
    restored
}

fn pin(id: &str) -> Reference {
    Reference::Restore {
        environment_id: id.into(),
    }
}

async fn acquire(session: &Session, source: &str, id: &str) -> Snapshot {
    session
        .acquire_snapshot(source, "tenant", pin(id))
        .await
        .unwrap()
}

async fn reserve_restore(session: &Session, source: &str, id: &str) -> StoredEnvironment {
    acquire(session, source, id).await;
    reserve(session, restore_spec(source, id)).await
}

async fn snapshot(session: &Session, id: &str) -> Snapshot {
    session.get_snapshot(id).await.unwrap()
}

async fn queue_snapshot_gc(session: &Session, id: &str) {
    publish_snapshot(session, id).await;
    session.delete_snapshot(id, "tenant").await.unwrap();
}

#[derive(Default)]
struct Reclaimer(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl ArtifactReclaimer for Reclaimer {
    fn storage_alias(&self) -> &str {
        "shared"
    }
    async fn remove(&self, _: &CheckpointArtifact) -> Result<()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

impl Reclaimer {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

async fn with_reclaimer(session: &Session, backend: Arc<dyn ArtifactReclaimer>) -> CoordinatorRpc {
    let mut stores = Reclaimers::default();
    stores.insert(backend).unwrap();
    rpc(session).await.with_reclaimers(stores)
}

async fn gc_service(session: &Session) -> (CoordinatorRpc, Arc<Reclaimer>) {
    let backend = Arc::new(Reclaimer::default());
    (with_reclaimer(session, backend.clone()).await, backend)
}

async fn shared_owner(session: &Session, id: &str) -> EnvironmentRecord {
    let mut record = running(session, reserve(session, spec(id)).await).await;
    record.execution_artifacts.push(artifact(id));
    record.revision += 1;
    session.commit(record.clone()).await.unwrap();
    record
}

async fn drop_shared_owner(session: &Session, record: EnvironmentRecord) {
    let mut record = deleted(record);
    record.execution_artifacts.clear();
    session.commit(record).await.unwrap();
}

async fn create_and_release(session: &Session, id: &str) {
    drop_shared_owner(session, shared_owner(session, id).await).await;
}

async fn seed_artifact(session: &Session, item: &CheckpointArtifact) {
    session
        .seed_maintenance_record_for_test(
            MaintenanceWork::Artifacts,
            &artifact_key(item),
            &serde_json::to_string(item).unwrap(),
        )
        .await
        .unwrap();
}

async fn restore_deletion(session: &Session, source: &str, id: &str) -> EnvironmentRecord {
    publish_snapshot(session, source).await;
    let stored = reserve_restore(session, source, id).await;
    deleted(running(session, stored).await)
}

// A release waits for artifact inspection. Holding that lock in the caller
// cannot simulate a failed release. Instead, temporarily trip the snapshot
// CAS's deletion receipt check in the isolated Redis fixture.
async fn set_release_conflict(redis: &cancellation_test_redis::Redis, id: &str, active: bool) {
    use redis::AsyncCommands;
    let mut conn = connection(redis).await;
    let key = format!("adx:{{test}}:control:v1:deleted-snapshot:{id}");
    if active {
        let inserted: bool = conn.set_nx(key, "conflict").await.unwrap();
        assert!(inserted);
    } else {
        assert_eq!(conn.del::<_, usize>(key).await.unwrap(), 1);
    }
}

// A reference CAS holds artifact access while queued behind the Snapshot writer.
async fn wait_for_snapshot_writer(session: &Session, id: &str) {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if matches!(
                session.hold_artifact_deletion_for_test(&artifact(id)),
                Err(Error::Conflict)
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

async fn wait_for_enqueue<T>(rpc: &CoordinatorRpc, id: &str, create: &tokio::task::JoinHandle<T>) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !rpc
            .0
            .state
            .lock()
            .await
            .scheduling_deadlines
            .contains_key(id)
        {
            assert!(
                !create.is_finished(),
                "create returned before enqueueing {id}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("create did not enter the scheduling queue");
}
