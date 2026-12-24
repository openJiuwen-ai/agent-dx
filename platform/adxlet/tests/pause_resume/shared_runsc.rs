use super::*;
use adx_core::CheckpointArtifact;
use adxlet::checkpoint::{CheckpointAccess, RestoreAccess, SnapshotRequest};
use std::path::PathBuf;

const SCOPE: &str = "fs:a6718340-43ac-421e-94a3-1753df70835f";

struct ReservedStore {
    local: LocalCheckpointStore,
    root: PathBuf,
    fail_retention: bool,
}

impl ReservedStore {
    fn local_artifact(&self, a: &CheckpointArtifact) -> CheckpointArtifact {
        CheckpointArtifact {
            storage: "local".into(),
            scope: String::new(),
            location: self.root.join(&a.location).to_string_lossy().into_owned(),
            size_bytes: a.size_bytes,
        }
    }
}
#[async_trait]
impl CheckpointAccess for ReservedStore {
    fn storage_alias(&self) -> &str {
        "shared"
    }
    fn shared_scope(&self) -> Option<&str> {
        Some(SCOPE)
    }
    async fn begin_capture(&self) -> Result<PathBuf> {
        let path = self.local.begin_capture().await?;
        std::fs::create_dir(path.join("runsc")).unwrap();
        Ok(path)
    }
    fn capture_references(&self, path: &Path) -> Result<Vec<CheckpointArtifact>> {
        Ok(vec![CheckpointArtifact {
            storage: "shared".into(),
            scope: SCOPE.into(),
            location: path.file_name().unwrap().to_string_lossy().into_owned(),
            size_bytes: 0,
        }])
    }
    async fn discard_staged(&self, path: &Path) -> Result<()> {
        self.local.discard_staged(path).await
    }
    async fn retain_staged(&self, path: &Path) -> Result<CheckpointArtifact> {
        if self.fail_retention {
            return Err(Error::Unavailable("cannot retain execution input".into()));
        }
        self.seal(path).await
    }
    async fn seal(&self, path: &Path) -> Result<CheckpointArtifact> {
        let mut artifact = self.capture_references(path)?.remove(0);
        artifact.size_bytes = self.local.seal(path).await?.size_bytes;
        Ok(artifact)
    }
    async fn prepare_restore(&self, a: &CheckpointArtifact) -> Result<RestoreAccess> {
        self.local.prepare_restore(&self.local_artifact(a)).await
    }
    async fn release(&self, a: &CheckpointArtifact) -> Result<()> {
        self.local.release(&self.local_artifact(a)).await
    }
}

fn shared_node(
    temp: &tempfile::TempDir,
    backend: &Arc<Backend>,
    spec: &EnvironmentSpec,
    fail_retention: bool,
) -> Adxlet {
    let store = ReservedStore {
        local: LocalCheckpointStore::new(temp.path().into()).unwrap(),
        root: temp.path().into(),
        fail_retention,
    };
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(Arc::new(store), backend.clone())
    .unwrap()
    .with_snapshot_catalog(backend.clone())
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(60))
        .unwrap();
    node
}

#[tokio::test]
async fn workload_marker_failure_rejects_once_and_protects_live_inputs() {
    let (temp, backend, _, mut spec, assignment) = fixture();
    spec.runtime_class = "runsc".into();
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let running = h.create().await.unwrap().record;
    *backend.workload_request.lock().unwrap() = Some("workload-missing-receipt".into());
    assert!(matches!(h.tick().await, Err(Error::Unavailable(_))));
    assert!(backend.workload_request.lock().unwrap().is_none());
    let committed = backend.committed_records.lock().unwrap()["environment"].clone();
    assert_eq!(committed.state, EnvironmentState::Running);
    assert_eq!(committed.runtime, running.runtime);
    assert!(committed.checkpoint.is_none());
    let [input] = committed.execution_artifacts.as_slice() else {
        panic!("the live runtime may already depend on the new image")
    };
    assert!(input.size_bytes > 0);
    assert!(temp.path().join(&input.location).join("memory").is_file());
    h.tick().await.unwrap();
    let events = backend.events.lock().unwrap();
    let committed = events.iter().rposition(|e| e == "commit:Running").unwrap();
    let rejected = events.iter().position(|e| e == "checkpoint-error").unwrap();
    assert!(committed < rejected);
    for expected in ["checkpoint-running", "checkpoint-error"] {
        assert_eq!(events.iter().filter(|e| *e == expected).count(), 1);
    }
    assert!(!events.iter().any(|e| e == "checkpoint-ack"));
}

#[tokio::test]
async fn unprotected_workload_input_survives_an_unconfirmed_stop() {
    for stop_fails in [false, true] {
        let (temp, backend, _, mut spec, assignment) = fixture();
        spec.runtime_class = "runsc".into();
        let node = shared_node(&temp, &backend, &spec, true);
        let h = node.environment(spec, assignment).unwrap();
        h.create().await.unwrap();
        *backend.fail_remove.lock().unwrap() = stop_fails;
        *backend.workload_request.lock().unwrap() = Some("workload-unprotected".into());
        assert!(matches!(h.tick().await, Err(Error::Unavailable(_))));
        assert!(backend.workload_request.lock().unwrap().is_none());
        let record = backend.committed_records.lock().unwrap()["environment"].clone();
        assert!(record.checkpoint.is_none());
        if stop_fails {
            let [slot] = record.execution_artifacts.as_slice() else {
                panic!("a possibly live writer still needs its reservation")
            };
            assert_eq!(slot.size_bytes, 0);
            assert!(temp.path().join(&slot.location).join("memory").is_file());
        } else {
            assert_eq!(record.state, EnvironmentState::Failed);
            assert!(record.execution_artifacts.is_empty());
            assert_eq!(node.used(), Resources::default());
        }
        let events = backend.events.lock().unwrap();
        for expected in ["checkpoint-running", "checkpoint-error", "remove"] {
            assert_eq!(events.iter().filter(|e| *e == expected).count(), 1);
        }
        assert!(!events.iter().any(|e| e == "checkpoint-ack"));
    }
}

#[tokio::test]
async fn shared_marker_failure_retries_publication_in_reserved_slot() {
    let (temp, backend, _, mut spec, assignment) = fixture();
    spec.runtime_class = "runsc".into();
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-a".into(),
        expected_revision: created.record.revision,
        names: vec!["base".into()],
        timeout_seconds: 60,
    };
    assert!(matches!(
        h.snapshot(request.clone()).await,
        Err(Error::Unavailable(_))
    ));
    let reservation = backend.committed_records.lock().unwrap()["environment"].clone();
    let [slot] = reservation.execution_artifacts.as_slice() else {
        panic!("expected a single reservation")
    };
    assert_eq!(slot.size_bytes, 0);
    let marker = temp
        .path()
        .join(&slot.location)
        .join("runsc/reference.json");
    let receipt =
        serde_json::json!({"Scope": &SCOPE[3..], "Slot": slot.location,"Origin":"","Previous":""});
    std::fs::write(marker, receipt.to_string()).unwrap();
    let saved = h.snapshot(request).await.unwrap();
    assert_eq!(saved.snapshot.artifact.location, slot.location);
    assert_eq!(
        saved.environment.record.execution_artifacts,
        vec![saved.snapshot.artifact]
    );
    // Only the sealed hold and the completed operation change the reservation.
    assert_eq!(saved.environment.record.revision, reservation.revision + 2);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.as_str() == "checkpoint-running")
            .count(),
        1
    );
}
