use super::{authority, Runtime};
use adx_core::{snapshots::Snapshot, CheckpointArtifact, EnvironmentRecord, Result};
use adx_protocol::control as pb;
use adxlet::checkpoint::{
    CheckpointAccess, CheckpointCooperation, LocalCheckpointStore, RestoreAccess,
};
use async_trait::async_trait;
use prost::Message;
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

fn artifact(i: usize) -> CheckpointArtifact {
    CheckpointArtifact {
        storage: "shared".into(),
        scope: "remote".into(),
        location: format!("point-{i}"),
        size_bytes: 10,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn startup_reference_catalog_keeps_the_event_loop_responsive() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let references = (0..100_000).map(artifact).collect();
    let progress = Arc::new(AtomicUsize::new(0));
    let ticker = tokio::spawn({
        let progress = progress.clone();
        async move {
            loop {
                tokio::task::yield_now().await;
                progress.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    tokio::task::yield_now().await;
    let before = progress.load(Ordering::Relaxed);
    let start = std::time::Instant::now();
    node.reconcile_retained(vec![], vec![], references)
        .await
        .unwrap();
    let ticks = progress.load(Ordering::Relaxed) - before;
    ticker.abort();
    eprintln!(
        "startup recovery: references=100000 elapsed_us={} event_loop_progress={ticks}",
        start.elapsed().as_micros()
    );
    assert!(
        ticks > 0,
        "startup recovery blocked the single-thread event loop"
    );
    assert!(node.accepting_allocations());
}

#[tokio::test]
async fn journal_lookup_preserves_assignment_membership() {
    use adxlet::StateSink;
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    let wanted: EnvironmentRecord = serde_json::from_value(serde_json::json!({
        "spec":super::creating_spec(),
        "assignment":{"environment_id":"creating","node_id":"n","shard_id":0,"generation":1,"devices":[]},
        "runtime":{"id":"creating-1","ip":"10.0.0.2"},"state":"Running","revision":1,"resources_held":true,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    })).unwrap();
    let mut other = wanted.clone();
    other.spec.id = "other".into();
    other.assignment.environment_id = "other".into();
    other.runtime.id = "other-1".into();
    let other: pb::EnvironmentRecord = other.try_into().unwrap();
    *fixture.authority.records.lock().unwrap() =
        vec![other.clone(), wanted.clone().try_into().unwrap()];
    let sink = adxlet::rpc::CoordinatorStateSink::with_rpc_channel(
        fixture.channel.clone(),
        std::time::Duration::from_secs(2),
    )
    .unwrap()
    .with_session("test-session".into());
    assert!(sink.has_current_assignment(&wanted).await.unwrap());
    *fixture.authority.records.lock().unwrap() = vec![other];
    assert!(!sink.has_current_assignment(&wanted).await.unwrap());
}

#[derive(Clone, Debug)]
struct Observed {
    count: usize,
    first: bool,
    second: Option<(u64, String)>,
    added: bool,
}
struct Store {
    inner: LocalCheckpointStore,
    observed: Mutex<Vec<Observed>>,
}
#[async_trait]
impl CheckpointAccess for Store {
    async fn begin_capture(&self) -> Result<PathBuf> {
        self.inner.begin_capture().await
    }
    async fn discard_staged(&self, path: &Path) -> Result<()> {
        self.inner.discard_staged(path).await
    }
    async fn retain_staged(&self, path: &Path) -> Result<CheckpointArtifact> {
        self.inner.retain_staged(path).await
    }
    async fn seal(&self, path: &Path) -> Result<CheckpointArtifact> {
        self.inner.seal(path).await
    }
    async fn prepare_restore(&self, artifact: &CheckpointArtifact) -> Result<RestoreAccess> {
        self.inner.prepare_restore(artifact).await
    }
    async fn release(&self, artifact: &CheckpointArtifact) -> Result<()> {
        self.inner.release(artifact).await
    }
    async fn reconcile_local(&self, retained: &[CheckpointArtifact]) -> Result<()> {
        let mut observed = Observed {
            count: retained.len(),
            first: false,
            second: None,
            added: false,
        };
        for a in retained {
            match a.location.as_str() {
                "point-0" => observed.first = true,
                "point-1" => observed.second = Some((a.size_bytes, a.scope.clone())),
                "point-new" => observed.added = true,
                _ => {}
            }
        }
        self.observed.lock().unwrap().push(observed);
        self.inner.reconcile_local(retained).await
    }
}
struct Cooperation;
#[async_trait]
impl CheckpointCooperation for Cooperation {
    async fn prepare_plan(
        &self,
        _: &EnvironmentRecord,
        _: adxlet::checkpoint::PreparePlan,
    ) -> Result<adxlet::checkpoint::PreparedCheckpoint> {
        Ok(Default::default())
    }
    async fn abort_unstarted_until(
        &self,
        _: &EnvironmentRecord,
        _: &str,
        _: tokio::time::Instant,
    ) -> Result<()> {
        Ok(())
    }
}

fn pages(
    delta: pb::ArtifactReferenceDelta,
    snapshot: &Snapshot,
    epoch: u64,
    version: &str,
    reset: bool,
) -> Vec<pb::InspectNodeResponse> {
    let references = delta.encode_to_vec();
    let catalog = pb::NodeInspectionRecords {
        records: vec![],
        snapshots: vec![snapshot.clone().try_into().unwrap()],
    }
    .encode_to_vec();
    let count = references
        .len()
        .max(catalog.len())
        .div_ceil(256 * 1024)
        .max(1);
    (0..count)
        .map(|i| {
            let part = |bytes: &[u8]| {
                bytes
                    .get(i * 256 * 1024..bytes.len().min((i + 1) * 256 * 1024))
                    .unwrap_or_default()
                    .to_vec()
            };
            pb::InspectNodeResponse {
                coordinator_epoch: epoch,
                references_version: version.into(),
                references_reset: reset,
                chunk_index: i as u32,
                complete: i + 1 == count,
                reference_chunk: part(&references),
                catalog_chunk: part(&catalog),
                ..Default::default()
            }
        })
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn startup_and_recovery_consume_only_complete_reference_views() {
    let root = tempfile::tempdir().unwrap();
    let retained = root.path().join("11111111-1111-4111-8111-111111111111");
    let orphan = root.path().join("22222222-2222-4222-8222-222222222222");
    std::fs::create_dir(&retained).unwrap();
    std::fs::create_dir(&orphan).unwrap();
    let snapshot = Snapshot::new(
        "owned".into(),
        vec![],
        super::creating_spec(),
        "n".into(),
        "creating-1".into(),
        CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: retained.to_str().unwrap().into(),
            size_bytes: 1,
        },
    )
    .unwrap();
    let store = Arc::new(Store {
        inner: LocalCheckpointStore::new(root.path().to_owned()).unwrap(),
        observed: Mutex::new(vec![]),
    });
    let node = authority::manager(Arc::new(Runtime::default()))
        .with_checkpointing(store.clone(), Arc::new(Cooperation))
        .unwrap();
    let mut fixture = authority::Fixture::new().await;
    *fixture.authority.inspection_pages.lock().unwrap() = pages(
        pb::ArtifactReferenceDelta {
            upsert: (0..100_000).map(|i| artifact(i).into()).collect(),
            removed: vec![],
        },
        &snapshot,
        0,
        "0/10/1",
        true,
    );
    fixture.cycle(&node).await.unwrap();
    let first = store.observed.lock().unwrap()[0].clone();
    assert_eq!(first.count, 100_001);
    assert!(first.first && !first.added);
    assert_eq!(first.second, Some((10, "remote".into())));
    assert!(retained.exists() && !orphan.exists());

    *fixture.authority.inspection_pages.lock().unwrap() =
        pages(Default::default(), &snapshot, 0, "0/10/1", false);
    fixture.cycle(&node).await.unwrap();
    assert_eq!(
        store.observed.lock().unwrap().len(),
        1,
        "live comparison must not run directory GC"
    );

    let mut incomplete = pages(Default::default(), &snapshot, 0, "0/10/2", false);
    incomplete[0].complete = false;
    *fixture.authority.inspection_pages.lock().unwrap() = incomplete;
    assert!(fixture.cycle(&node).await.is_err());
    assert!(node.accepting_allocations());
    assert_eq!(store.observed.lock().unwrap().len(), 1);

    let mut changed = artifact(1);
    changed.size_bytes = 3;
    changed.scope = "remaining".into();
    let mut added = artifact(2);
    added.location = "point-new".into();
    fixture.registration.reconciling = true;
    *fixture.authority.inspection_pages.lock().unwrap() = pages(
        pb::ArtifactReferenceDelta {
            upsert: vec![changed.into(), added.into()],
            removed: vec![pb::ArtifactIdentity {
                storage: "shared".into(),
                location: "point-0".into(),
            }],
        },
        &snapshot,
        0,
        "0/10/2",
        false,
    );
    fixture.cycle(&node).await.unwrap();
    assert_eq!(
        fixture
            .authority
            .inspections
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .references_version,
        "0/10/1",
        "interrupted transfer advanced the published version"
    );
    let next = store.observed.lock().unwrap()[1].clone();
    assert_eq!(next.count, 100_001);
    assert!(!next.first && next.added);
    assert_eq!(next.second, Some((3, "remaining".into())));

    fixture.authority.epoch.store(1, Ordering::SeqCst);
    fixture.registration.reconciling = true;
    *fixture.authority.inspection_pages.lock().unwrap() = pages(
        pb::ArtifactReferenceDelta {
            upsert: vec![artifact(0).into(), artifact(1).into()],
            removed: vec![],
        },
        &snapshot,
        1,
        "1/20/1",
        true,
    );
    fixture.cycle(&node).await.unwrap();
    assert!(fixture
        .authority
        .inspections
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .references_version
        .is_empty());
    let reset = store.observed.lock().unwrap()[2].clone();
    assert_eq!(reset.count, 3);
    assert!(reset.first && !reset.added);
    assert!(retained.exists());
    assert!(node.accepting_allocations());
    let reports = fixture.authority.reports.lock().unwrap();
    assert!(reports
        .windows(2)
        .all(|pair| pair[0].heartbeat_sequence < pair[1].heartbeat_sequence));
}
