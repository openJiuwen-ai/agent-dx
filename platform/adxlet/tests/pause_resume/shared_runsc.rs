use super::*;
use adx_core::CheckpointArtifact;
use adxlet::checkpoint::{CheckpointAccess, RestoreAccess, SnapshotRequest};
use std::path::PathBuf;

const SCOPE: &str = "fs:a6718340-43ac-421e-94a3-1753df70835f";

pub(super) fn declare_current_input(record: &EnvironmentRecord, path: &Path) {
    let output = path.file_name().unwrap().to_str().unwrap();
    let released = record
        .execution_artifacts
        .iter()
        .filter(|a| a.size_bytes != 0)
        .map(|a| &a.location)
        .collect::<Vec<_>>();
    let receipt = serde_json::json!({
        "version": 1, "execution": record.runtime.id, "scope": SCOPE,
        "output": output, "retained": [output], "released": released,
        "deferred_reclamation": true,
    });
    std::fs::write(
        path.join("checkpoint-dependencies.json"),
        receipt.to_string(),
    )
    .unwrap();
}

#[tokio::test]
async fn deleting_after_many_shared_workload_captures_only_submits_the_last_point() {
    for count in [1024, 1025] {
        let (temp, backend, _, spec, assignment) = fixture();
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec, assignment).unwrap();
        let original = h.create().await.unwrap().record;
        let mut last = None;
        for index in 0..count {
            let id = format!("live-{index}");
            *backend.workload_request.lock().unwrap() = Some(id.clone());
            h.tick().await.unwrap();
            let record = backend.committed_records.lock().unwrap()["environment"].clone();
            assert_eq!(record.runtime, original.runtime);
            let cp = record.checkpoint.unwrap();
            assert_eq!(cp.id, id);
            assert_eq!(
                record.execution_artifacts.as_slice(),
                std::slice::from_ref(&cp.artifact)
            );
            last = Some(cp.artifact);
        }
        h.delete().await.unwrap();
        let tasks = backend.checkpoint_cleanups.lock().unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].artifacts, [last.unwrap()]);
    }
}

struct ReservedStore {
    backend: Arc<Backend>,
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
        self.local.begin_capture().await
    }
    async fn capture_references(&self, path: &Path) -> Result<Vec<CheckpointArtifact>> {
        // The filesystem store resolves the staged path before returning its ID.
        if !path.is_dir() {
            return Err(Error::NotFound);
        }
        Ok(vec![CheckpointArtifact {
            storage: "shared".into(),
            scope: SCOPE.into(),
            location: path.file_name().unwrap().to_string_lossy().into_owned(),
            size_bytes: 0,
        }])
    }
    async fn discard_staged(&self, path: &Path) -> Result<()> {
        self.local.discard_staged(path).await?;
        // A blocking removal can finish before its acknowledgement is polled.
        let gate = self.backend.discard_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            self.backend.discarded.notify_one();
            gate.notified().await;
        }
        Ok(())
    }
    async fn retain_staged(&self, path: &Path) -> Result<CheckpointArtifact> {
        if self.fail_retention {
            return Err(Error::Unavailable("cannot retain execution input".into()));
        }
        self.seal(path).await
    }
    async fn seal_inventory(
        &self,
        _: &Path,
        _: &adxlet::checkpoint::SyncedInventory,
    ) -> Result<(CheckpointArtifact, RestoreAccess)> {
        panic!("a late or legacy reply cannot carry a synchronized tree")
    }
    async fn seal(&self, path: &Path) -> Result<CheckpointArtifact> {
        self.backend.publication_steps.lock().unwrap().push("seal");
        let mut artifact = self.capture_references(path).await?.remove(0);
        artifact.size_bytes = self.local.seal(path).await?.size_bytes;
        Ok(artifact)
    }
    async fn prepare_restore(&self, a: &CheckpointArtifact) -> Result<RestoreAccess> {
        if a.size_bytes == 0 {
            return Err(Error::Invalid("cannot restore a reservation".into()));
        }
        self.backend
            .publication_steps
            .lock()
            .unwrap()
            .push("prepare");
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
    shared_node_with_control(temp, backend, spec, fail_retention, backend.clone())
}

fn shared_node_with_control(
    temp: &tempfile::TempDir,
    backend: &Arc<Backend>,
    spec: &EnvironmentSpec,
    fail_retention: bool,
    control: Arc<dyn CheckpointCooperation>,
) -> Adxlet {
    backend
        .declared_capture
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let store = ReservedStore {
        backend: backend.clone(),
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
    .with_checkpointing(Arc::new(store), control)
    .unwrap()
    .with_snapshot_catalog(backend.clone())
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(60))
        .unwrap();
    node
}

#[tokio::test]
async fn failed_snapshot_reservation_publication_releases_before_next_capture() {
    for (journaled, slow_discard) in [(false, false), (true, false), (false, true)] {
        let (temp, backend, _, mut spec, assignment) = fixture();
        spec.runtime_class = "runsc".into();
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        *backend.strict_revision.lock().unwrap() = true;
        let (node, journal) = if journaled {
            let (node, journal) = snapshot_journal_node(&temp, &backend, spec.resources);
            (node, Some(journal))
        } else {
            (shared_node(&temp, &backend, &spec, false), None)
        };
        let handle = node.environment(spec, assignment).unwrap();
        let source = handle.create().await.unwrap().record;
        let request = SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "unpublished".into(),
            expected_revision: source.revision,
            names: vec![],
            timeout_seconds: 1,
        };
        *backend.unavailable_commit.lock().unwrap() = true;
        let error = handle.snapshot(request.clone()).await.unwrap_err();
        let expected = if journaled {
            "publication timed out"
        } else {
            "Coordinator unavailable"
        };
        assert!(
            matches!(error, Error::Unavailable(ref reason) if reason.contains(expected)),
            "{error:?}"
        );
        if slow_discard {
            *backend.unavailable_commit.lock().unwrap() = false;
            let gate = Arc::new(tokio::sync::Notify::new());
            *backend.discard_gate.lock().unwrap() = Some(gate.clone());
            let retry = handle.snapshot(request.clone());
            tokio::pin!(retry);
            tokio::select! {
                result = &mut retry => panic!("retry finished before discard: {result:?}"),
                () = backend.discarded.notified() => {}
            }
            // Drive the retry deadline while the discard acknowledgement is withheld.
            tokio::time::pause();
            tokio::time::sleep(Duration::from_secs(request.timeout_seconds + 1)).await;
            tokio::time::resume();
            gate.notify_one();
            assert_eq!(
                retry.await.unwrap_err(),
                Error::Unavailable("snapshot reservation release timed out".into())
            );
        }
        // Without a user retry, fail the first release commit too.
        handle.tick().await.unwrap();
        if journaled {
            let pending = handle.sync().await.unwrap();
            assert_eq!(pending.durability, Durability::Journaled);
            assert_eq!(pending.record.revision, source.revision + 2);
            assert_eq!(
                handle
                    .snapshot(SnapshotRequest {
                        operation_id: "too-early".into(),
                        expected_revision: pending.record.revision,
                        ..request.clone()
                    })
                    .await
                    .unwrap_err(),
                Error::Unavailable("snapshot reservation release pending".into())
            );
            assert_eq!(
                handle.sync().await.unwrap().record.revision,
                pending.record.revision
            );
        } else {
            assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
        }
        *backend.unavailable_commit.lock().unwrap() = false;
        if journaled {
            handle.tick().await.unwrap();
        } else if !slow_discard {
            // No more commands. The actor's retry must reach the sink on its own.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(2)).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while backend.committed_records.lock().unwrap()["environment"].revision
                    == source.revision
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            tokio::time::resume();
        }
        assert!(backend.prepare_ids.lock().unwrap().is_empty());
        assert!(!backend.events.lock().unwrap().iter().any(|e| matches!(
            e.as_str(),
            "abort" | "checkpoint-running" | "retire" | "remove"
        )));
        let after = backend.committed_records.lock().unwrap()["environment"].clone();
        assert_eq!(after.revision, source.revision + 2);
        assert_eq!(after.runtime, source.runtime);
        assert!(after.resources_held && after.execution_artifacts.is_empty());
        assert!(after
            .observation
            .as_ref()
            .is_none_or(|o| o.capture.is_none()));
        assert!(!std::fs::read_dir(temp.path())
            .unwrap()
            .any(|e| e.unwrap().path().is_dir()));
        if let Some(journal) = journal {
            assert_eq!(journal.pending().await.unwrap(), 0);
        }
        let saved = handle
            .snapshot(SnapshotRequest {
                operation_id: "next".into(),
                expected_revision: after.revision,
                timeout_seconds: 30,
                ..request.clone()
            })
            .await
            .unwrap();
        // A different operation has advanced the source. The old request is stale.
        assert_eq!(handle.snapshot(request).await.unwrap_err(), Error::Conflict);
        let paused = handle
            .pause(pause(saved.environment.record.revision))
            .await
            .unwrap();
        assert_eq!(paused.record.state, EnvironmentState::Paused);
    }
}

#[tokio::test]
async fn failed_snapshot_reservation_replays_original_request() {
    for (after_tick, fail_release) in [(false, false), (true, false), (false, true)] {
        let (temp, backend, _, spec, assignment) = fixture();
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        *backend.strict_revision.lock().unwrap() = true;
        let node = shared_node(&temp, &backend, &spec, false);
        let handle = node.environment(spec, assignment).unwrap();
        let source = handle.create().await.unwrap().record;
        let request = SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "snapshot-retry".into(),
            expected_revision: source.revision,
            names: vec!["original".into()],
            timeout_seconds: 30,
        };
        *backend.unavailable_commit.lock().unwrap() = true;
        assert_eq!(
            handle.snapshot(request.clone()).await.unwrap_err(),
            Error::Unavailable("Coordinator unavailable".into())
        );
        if fail_release {
            assert_eq!(
                handle.snapshot(request.clone()).await.unwrap_err(),
                Error::Unavailable("Coordinator unavailable".into())
            );
            assert!(backend.prepare_ids.lock().unwrap().is_empty());
        }
        *backend.unavailable_commit.lock().unwrap() = false;
        if after_tick {
            handle.tick().await.unwrap();
        }
        for changed in [
            SnapshotRequest {
                names: vec!["different".into()],
                ..request.clone()
            },
            SnapshotRequest {
                kind: adx_core::snapshots::SnapshotKind::Golden,
                ..request.clone()
            },
            SnapshotRequest {
                expected_revision: source.revision - 1,
                ..request.clone()
            },
        ] {
            assert_eq!(handle.snapshot(changed).await.unwrap_err(), Error::Conflict);
        }
        // The API server reuses the original expected revision on retries.
        let saved = handle.snapshot(request.clone()).await.unwrap();
        assert_eq!(saved.environment.record.runtime, source.runtime);
        assert_eq!(
            saved
                .environment
                .record
                .last_operation
                .unwrap()
                .expected_revision,
            source.revision
        );
        assert_eq!(
            handle.snapshot(request).await.unwrap().snapshot,
            saved.snapshot
        );
        assert_eq!(
            backend.prepare_ids.lock().unwrap().as_slice(),
            ["snapshot-retry"]
        );
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "checkpoint-running")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn failed_reservation_discards_the_stage_and_allows_another_operation() {
    for workload in [false, true] {
        let (temp, backend, node, mut spec, assignment) = fixture();
        spec.runtime_class = "runsc".into();
        let h = node.environment(spec, assignment).unwrap();
        let running = h.create().await.unwrap();
        // A declared in-place capture cannot reserve a local directory.
        backend
            .declared_capture
            .store(true, std::sync::atomic::Ordering::Relaxed);
        if workload {
            *backend.workload_request.lock().unwrap() = Some("bad-reservation".into());
            assert!(matches!(h.tick().await, Err(Error::Conflict)));
            assert!(backend.workload_request.lock().unwrap().is_none());
        } else {
            let request = SnapshotRequest {
                kind: adx_core::snapshots::SnapshotKind::Regular,
                operation_id: "bad-reservation".into(),
                expected_revision: running.record.revision,
                names: vec!["base".into()],
                timeout_seconds: 60,
            };
            assert!(matches!(h.snapshot(request).await, Err(Error::Conflict)));
        }
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
        assert!(backend.prepare_ids.lock().unwrap().is_empty());
        backend
            .declared_capture
            .store(false, std::sync::atomic::Ordering::Relaxed);
        *backend.workload_request.lock().unwrap() = Some("next-operation".into());
        h.tick().await.unwrap();
        let current = h.sync().await.unwrap().record;
        assert_eq!(current.runtime, running.record.runtime);
        assert_eq!(current.checkpoint.unwrap().id, "next-operation");
    }
}

#[tokio::test]
async fn workload_declaration_failure_rejects_once_and_protects_live_inputs() {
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
async fn shared_declaration_failure_retries_publication_in_reserved_slot() {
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
    let declaration = temp
        .path()
        .join(&slot.location)
        .join("checkpoint-dependencies.json");
    let receipt = serde_json::json!({"version":1,"execution":reservation.runtime.id, "scope":SCOPE,"output":slot.location,"retained":[slot.location],"released":[],"deferred_reclamation":true});
    std::fs::write(declaration, receipt.to_string()).unwrap();
    let saved = h.snapshot(request).await.unwrap();
    assert!(saved.snapshot.deferred_reclamation);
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

#[tokio::test]
async fn pause_rollback_releases_only_the_confirmed_unstarted_reservation() {
    for lose_abort in [false, true] {
        let (temp, backend, _, spec, assignment) = fixture();
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec, assignment).unwrap();
        h.create().await.unwrap();
        *backend.workload_request.lock().unwrap() = Some("previous".into());
        h.tick().await.unwrap();
        let previous = h.sync().await.unwrap().record;
        *backend.runtime_unavailable.lock().unwrap() = true;
        *backend.lost_detach_reply.lock().unwrap() = true;
        *backend.fail_abort.lock().unwrap() = lose_abort;
        assert!(matches!(
            h.pause(pause(previous.revision)).await,
            Err(Error::Unavailable(_))
        ));
        let current = backend.committed_records.lock().unwrap()["environment"].clone();
        assert_eq!(current.checkpoint, previous.checkpoint);
        assert!(current
            .execution_artifacts
            .starts_with(&previous.execution_artifacts));
        assert_eq!(
            current.execution_artifacts.len(),
            previous.execution_artifacts.len() + usize::from(lose_abort)
        );
        for input in &current.execution_artifacts {
            assert!(temp.path().join(&input.location).is_dir());
        }
        if lose_abort {
            assert_eq!(current.state, EnvironmentState::Failed);
        } else {
            assert_eq!(current.state, EnvironmentState::Running);
            *backend.runtime_unavailable.lock().unwrap() = false;
            *backend.workload_request.lock().unwrap() = Some("next".into());
            h.tick().await.unwrap();
            assert_eq!(
                h.sync().await.unwrap().record.checkpoint.unwrap().id,
                "next"
            );
        }
    }
}

#[tokio::test]
async fn rejected_preflight_releases_only_after_confirmed_abort() {
    for (workload, lose_abort) in [(true, false), (true, true), (false, false), (false, true)] {
        let (temp, backend, _, spec, assignment) = fixture();
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec, assignment).unwrap();
        let original = h.create().await.unwrap().record;
        *backend.workload_request.lock().unwrap() = Some("previous".into());
        h.tick().await.unwrap();
        let previous = h.sync().await.unwrap().record;
        *backend.reject_running_capture.lock().unwrap() = true;
        *backend.fail_abort.lock().unwrap() = lose_abort;
        if workload {
            *backend.workload_request.lock().unwrap() = Some("reject".into());
            assert!(h.tick().await.is_err());
            assert!(backend.workload_request.lock().unwrap().is_none());
        } else {
            let request = SnapshotRequest {
                kind: adx_core::snapshots::SnapshotKind::Regular,
                operation_id: "reject".into(),
                expected_revision: previous.revision,
                names: vec!["base".into()],
                timeout_seconds: 60,
            };
            assert!(h.snapshot(request).await.is_err());
        }
        let current = h.sync().await.unwrap().record;
        assert_eq!(current.state, EnvironmentState::Running);
        assert_eq!(current.runtime, original.runtime);
        assert_eq!(current.checkpoint, previous.checkpoint);
        assert!(backend.snapshots.lock().unwrap().is_empty());
        assert!(backend.events.lock().unwrap().iter().any(|s| s == "abort"));
        assert_eq!(
            current.execution_artifacts.len(),
            previous.execution_artifacts.len() + usize::from(lose_abort)
        );
        assert_eq!(
            std::fs::read_dir(temp.path()).unwrap().count(),
            current.execution_artifacts.len()
        );
        for a in &current.execution_artifacts {
            assert!(temp.path().join(&a.location).is_dir());
        }
        *backend.reject_running_capture.lock().unwrap() = false;
        *backend.workload_request.lock().unwrap() = Some("next".into());
        if lose_abort {
            assert!(h.tick().await.is_err());
            assert_eq!(
                h.sync().await.unwrap().record.checkpoint,
                previous.checkpoint
            );
        } else {
            h.tick().await.unwrap();
            assert_eq!(
                h.sync().await.unwrap().record.checkpoint.unwrap().id,
                "next"
            );
        }
    }
}

#[tokio::test]
async fn failed_workload_reply_after_abort_does_not_retire_a_running_execution() {
    check_failed_reply(adx_core::runtime::CheckpointPhase::Aborted).await;
}

#[tokio::test]
async fn snapshot_after_acknowledged_workload_does_not_query_execd_again() {
    let (temp, backend, _, spec, assignment) = fixture();
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    for generation in 1..=3 {
        *backend.workload_request.lock().unwrap() = Some(format!("workload-{generation}"));
        h.tick().await.unwrap();
        let current = h.sync().await.unwrap().record;
        h.snapshot(SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: format!("snapshot-{generation}"),
            expected_revision: current.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap();
        // Each tick observes the request once. Neither capture needs another read.
        assert_eq!(*backend.workload_status_reads.lock().unwrap(), generation);
    }
}

#[tokio::test]
async fn polling_reply_loss_does_not_arm_stream_disconnect() {
    use adxlet::runtime_control::RuntimeControlClient;
    let (temp, backend, _, spec, assignment) = fixture();
    let (node, _) = snapshot_journal_node(&temp, &backend, spec.resources);
    let node = node
        .with_runtime_control(RuntimeControlClient::new(1, Duration::from_secs(2)).unwrap())
        .unwrap()
        .with_health_check(Some(1))
        .unwrap();
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("workload-a".into());
    *backend.lose_workload_reply.lock().unwrap() = true;
    assert!(h.tick().await.is_err());
    assert!(backend.workload_request.lock().unwrap().is_none());

    // Wake the lifecycle timer for an unrelated journal retry, then pass
    // the reconnect grace period without another polling tick.
    *backend.unavailable_commit.lock().unwrap() = true;
    assert_eq!(h.sync().await.unwrap().durability, Durability::Journaled);
    *backend.unavailable_commit.lock().unwrap() = false;
    for seconds in [2, 6] {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
        let state = h.sync().await.unwrap().record.state;
        assert_eq!(state, EnvironmentState::Running);
    }
    assert_eq!(*backend.workload_status_reads.lock().unwrap(), 1);

    // An empty poll clears the pending request. B needs no extra lookup.
    *backend.activity.lock().unwrap() = Some((1, 0));
    h.tick().await.unwrap();
    h.snapshot(SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-b".into(),
        expected_revision: h.sync().await.unwrap().record.revision,
        names: vec![],
        timeout_seconds: 60,
    })
    .await
    .unwrap();
    assert_eq!(*backend.workload_status_reads.lock().unwrap(), 2);
}

#[tokio::test]
async fn snapshot_waits_for_failed_workload_reply_before_replacing_the_hold() {
    check_interleaved_snapshot(WorkloadOutcome::MissingDeclaration, false).await;
}

#[tokio::test]
async fn snapshot_waits_for_aborted_workload_reply() {
    check_interleaved_snapshot(WorkloadOutcome::Aborted, false).await;
}

#[tokio::test]
async fn snapshot_waits_for_committed_workload_reply() {
    check_interleaved_snapshot(WorkloadOutcome::Committed, false).await;
}

#[tokio::test]
async fn snapshot_can_follow_an_acknowledged_workload_after_reply_loss() {
    for outcome in [
        WorkloadOutcome::Aborted,
        WorkloadOutcome::MissingDeclaration,
        WorkloadOutcome::Committed,
    ] {
        check_interleaved_snapshot(outcome, true).await;
    }
}

enum WorkloadOutcome {
    Aborted,
    MissingDeclaration,
    Committed,
}

async fn check_interleaved_snapshot(outcome: WorkloadOutcome, delivered: bool) {
    use adx_core::runtime::CheckpointPhase;
    let aborted = matches!(outcome, WorkloadOutcome::Aborted);
    let committed = matches!(outcome, WorkloadOutcome::Committed);
    let (temp, backend, _, spec, assignment) = fixture();
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let running = h.create().await.unwrap().record;
    *backend.workload_request.lock().unwrap() = Some("workload-a".into());
    *backend.reject_running_capture.lock().unwrap() = aborted;
    backend
        .declare_running_inputs
        .store(committed, std::sync::atomic::Ordering::Relaxed);
    *backend.workload_ack_failures.lock().unwrap() = usize::from(!delivered);
    *backend.lose_workload_reply.lock().unwrap() = delivered;
    assert!(h.tick().await.is_err());
    *backend.workload_phase.lock().unwrap() = Some(if aborted {
        CheckpointPhase::Aborted
    } else {
        CheckpointPhase::Resumed
    });
    assert_eq!(
        backend.workload_request.lock().unwrap().is_none(),
        delivered
    );
    let pending = h.sync().await.unwrap().record;
    assert_eq!(
        pending.checkpoint.as_ref().map(|cp| cp.id.as_str()),
        committed.then_some("workload-a")
    );
    if aborted {
        assert!(pending.execution_artifacts.is_empty());
    } else {
        assert!(matches!(pending.execution_artifacts.as_slice(), [a] if a.size_bytes > 0));
    }
    let request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-b".into(),
        expected_revision: pending.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    *backend.reject_running_capture.lock().unwrap() = false;
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    if !delivered {
        let result = h.snapshot(request.clone()).await;
        let current = h.sync().await.unwrap().record;
        assert_eq!(current.state, EnvironmentState::Running);
        assert!(matches!(result, Err(Error::Unavailable(_))));
        assert_eq!(current.runtime, running.runtime);
        assert_eq!(current.checkpoint, pending.checkpoint);
        assert_eq!(current.execution_artifacts, pending.execution_artifacts);
        assert_eq!(current.observation, pending.observation);
        assert_eq!(
            std::fs::read_dir(temp.path()).unwrap().count(),
            usize::from(!aborted)
        );
        assert_eq!(
            backend.prepare_ids.lock().unwrap().as_slice(),
            ["workload-a"]
        );
        assert!(!backend.events.lock().unwrap().iter().any(|e| e == "remove"));
        assert_eq!(h.tick().await.is_ok(), committed);
        assert!(backend.workload_request.lock().unwrap().is_none());
    }
    h.snapshot(request).await.unwrap();
    let current = h.sync().await.unwrap().record;
    assert_eq!(current.runtime, running.runtime);
    assert_eq!(current.state, EnvironmentState::Running);
    assert_eq!(current.checkpoint, pending.checkpoint);
    let events = backend.events.lock().unwrap();
    let count = |name: &str| events.iter().filter(|e| e.as_str() == name).count();
    assert_eq!(count("checkpoint-running"), 2);
    assert_eq!(count("handoff"), if aborted { 1 } else { 2 });
    assert_eq!(count("checkpoint-ack"), usize::from(committed));
    assert_eq!(count("checkpoint-error"), usize::from(!committed));
    assert_eq!(count("remove"), 0);
}

#[tokio::test]
async fn failed_workload_reply_after_handoff_keeps_the_protected_execution() {
    check_failed_reply(adx_core::runtime::CheckpointPhase::Resumed).await;
}

async fn check_failed_reply(phase: adx_core::runtime::CheckpointPhase) {
    let aborted = phase == adx_core::runtime::CheckpointPhase::Aborted;
    for restart in [false, true] {
        let (temp, backend, _, spec, assignment) = fixture();
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec.clone(), assignment.clone()).unwrap();
        let running = h.create().await.unwrap().record;
        *backend.reject_running_capture.lock().unwrap() = aborted;
        *backend.workload_request.lock().unwrap() = Some("reject".into());
        *backend.workload_ack_failures.lock().unwrap() = 1;
        assert!(h.tick().await.is_err());
        let pending = h.sync().await.unwrap().record;
        let held = pending.execution_artifacts.clone();
        if aborted {
            assert!(held.is_empty());
        } else {
            assert!(matches!(held.as_slice(), [a] if a.size_bytes > 0));
        }
        assert!(backend.workload_request.lock().unwrap().is_some());

        // The first failure response never reached Execd.
        *backend.workload_phase.lock().unwrap() = Some(phase);
        let current = if restart {
            let recovered = shared_node(&temp, &backend, &spec, false);
            recovered.reconcile(vec![pending]).await.unwrap();
            let h = recovered.environment(spec, assignment).unwrap();
            h.sync().await.unwrap().record
        } else {
            assert!(h.tick().await.is_err());
            h.sync().await.unwrap().record
        };
        assert!(backend.workload_request.lock().unwrap().is_none());
        assert_eq!(current.state, EnvironmentState::Running);
        assert_eq!(current.runtime, running.runtime);
        assert!(current.checkpoint.is_none());
        assert_eq!(current.execution_artifacts, held);
        for input in held {
            assert!(temp.path().join(input.location).join("memory").is_file());
        }
        let events = backend.events.lock().unwrap();
        assert_eq!(
            events.iter().filter(|e| *e == "checkpoint-running").count(),
            1
        );
        assert!(!events.iter().any(|e| e == "remove"));
    }
}

#[tokio::test]
async fn uncertain_running_capture_preserves_the_reservation_without_a_second_capture() {
    for workload in [true, false] {
        let (temp, backend, _, spec, assignment) = fixture();
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec.clone(), assignment.clone()).unwrap();
        let running = h.create().await.unwrap();
        *backend.fail_workload_checkpoint.lock().unwrap() = true;
        let request = SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "ambiguous".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        };
        if workload {
            *backend.workload_request.lock().unwrap() = Some("ambiguous".into());
            assert!(h.tick().await.is_err());
            assert!(backend.workload_request.lock().unwrap().is_none());
            h.tick().await.unwrap();
        } else {
            assert!(h.snapshot(request.clone()).await.is_err());
            // Monitoring cannot roll back a dispatched capture with a lost reply.
            h.tick().await.unwrap();
            assert!(h.snapshot(request.clone()).await.is_err());
        }
        let prior = backend.committed_records.lock().unwrap()["environment"].clone();
        assert_eq!(prior.state, EnvironmentState::Running);
        assert!(prior.checkpoint.is_none());
        assert!(matches!(prior.execution_artifacts.as_slice(), [a] if a.size_bytes==0));
        assert!(backend.snapshots.lock().unwrap().is_empty());
        drop(h);
        drop(node);
        let restarted = shared_node(&temp, &backend, &spec, false);
        restarted.reconcile(vec![prior.clone()]).await.unwrap();
        let h = restarted.environment(spec, assignment).unwrap();
        assert!(h.snapshot(request).await.is_err());
        let current = backend.committed_records.lock().unwrap()["environment"].clone();
        assert_eq!(current.state, EnvironmentState::Running);
        assert_eq!(current.execution_artifacts, prior.execution_artifacts);
        assert!(backend.snapshots.lock().unwrap().is_empty());
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|s| *s == "checkpoint-running")
                .count(),
            1
        );
        assert!(!backend.events.lock().unwrap().iter().any(|e| e == "remove"));
        assert!(!backend.events.lock().unwrap().iter().any(|e| e == "abort"));
        h.delete().await.unwrap();
        assert!(backend.running.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn reload_releases_the_old_online_reservation_only_after_stop() {
    let (temp, backend, _, spec, assignment) = fixture();
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let original = h.create().await.unwrap().record;
    *backend.workload_request.lock().unwrap() = Some("first".into());
    h.tick().await.unwrap();
    *backend.fail_workload_checkpoint.lock().unwrap() = true;
    *backend.workload_request.lock().unwrap() = Some("lost".into());
    assert!(h.tick().await.is_err());
    let pending = h.sync().await.unwrap().record;
    assert!(pending
        .execution_artifacts
        .iter()
        .any(|a| a.size_bytes == 0));
    *backend.fail_workload_checkpoint.lock().unwrap() = false;
    let reloaded = h
        .reload("reload".into(), pending.revision)
        .await
        .unwrap()
        .record;
    assert_ne!(reloaded.runtime.id, original.runtime.id);
    assert_eq!(reloaded.state, EnvironmentState::Running);
    assert!(!backend
        .running
        .lock()
        .unwrap()
        .contains(&original.runtime.id));
    *backend.workload_request.lock().unwrap() = Some("next".into());
    h.tick().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.checkpoint.unwrap().id,
        "next"
    );
}

#[tokio::test]
async fn lost_snapshot_reply_is_not_a_version_conflict_or_a_second_capture() {
    let (temp, backend, _, spec, assignment) = fixture();
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let running = h.create().await.unwrap();
    let request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "unknown".into(),
        expected_revision: running.record.revision,
        names: vec!["base".into()],
        timeout_seconds: 60,
    };
    *backend.fail_workload_checkpoint.lock().unwrap() = true;
    let original = h.snapshot(request.clone()).await.unwrap_err();
    assert_eq!(original, Error::Unavailable("reply lost".into()));
    let reserved = h.sync().await.unwrap().record;
    assert!(reserved.revision > request.expected_revision);
    let [slot] = reserved.execution_artifacts.as_slice() else {
        panic!("missing reservation")
    };
    // Even a complete-looking declaration is not a successful runtime reply.
    declare_current_input(&reserved, &temp.path().join(&slot.location));
    assert_eq!(h.snapshot(request.clone()).await.unwrap_err(), original);
    for changed in [
        SnapshotRequest {
            names: vec!["other".into()],
            ..request.clone()
        },
        SnapshotRequest {
            expected_revision: reserved.revision,
            ..request.clone()
        },
        SnapshotRequest {
            operation_id: "other".into(),
            ..request.clone()
        },
    ] {
        assert_eq!(h.snapshot(changed).await.unwrap_err(), Error::Conflict);
    }
    let next = SnapshotRequest {
        operation_id: "other".into(),
        expected_revision: reserved.revision,
        ..request
    };
    assert!(matches!(h.snapshot(next).await, Err(Error::Unavailable(_))));
    assert!(matches!(
        h.pause(pause(reserved.revision)).await,
        Err(Error::Unavailable(_))
    ));
    // Reapplying the same policy does not change the captured template.
    h.update_network_policy(None, "network".into(), reserved.revision)
        .await
        .unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.execution_artifacts,
        reserved.execution_artifacts
    );
    assert!(backend.snapshots.lock().unwrap().is_empty());
    assert_eq!(backend.prepare_ids.lock().unwrap().len(), 1);
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "remove" || e == "abort"));
    h.delete().await.unwrap();
}

fn network_policy() -> adx_core::execution::NetworkPolicy {
    use adx_core::execution::{NetworkAction, NetworkPolicy, TrafficMode, TrafficPolicy};
    NetworkPolicy {
        traffic: Some(TrafficPolicy {
            ingress_default_action: NetworkAction::Deny,
            egress_default_action: NetworkAction::Allow,
            rules: vec![],
            mode: TrafficMode::Stateful,
        }),
        dns: None,
    }
}

async fn assert_network_change_blocked(
    h: &adxlet::EnvironmentHandle,
    backend: &Backend,
    reserved: &EnvironmentRecord,
) {
    let result = h
        .update_network_policy(
            Some(network_policy()),
            "network-update".into(),
            reserved.revision,
        )
        .await;
    assert_eq!(result.unwrap_err(), Error::Conflict);
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "apply-network"));
    assert_eq!(h.sync().await.unwrap().record, *reserved);
}

async fn check_network_change_after_publication(h: &adxlet::EnvironmentHandle) {
    let revision = h.sync().await.unwrap().record.revision;
    let updated = h
        .update_network_policy(Some(network_policy()), "network-update".into(), revision)
        .await
        .unwrap();
    let next = h
        .snapshot(SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "next".into(),
            expected_revision: updated.record.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap();
    assert_eq!(
        next.snapshot.template.execution.network,
        Some(network_policy())
    );
}

#[tokio::test]
async fn shared_snapshot_retries_the_missing_handoff_without_recapturing() {
    let (temp, backend, _, spec, assignment) = fixture();
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let running = h.create().await.unwrap();
    let request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "missing-handoff".into(),
        expected_revision: running.record.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    let entered = Arc::new(tokio::sync::Notify::new());
    *backend.missing_resume_notification.lock().unwrap() = Some(entered.clone());
    let first = h.snapshot(request.clone());
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("returned before handoff: {result:?}"),
        () = entered.notified() => {}
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    assert!(
        matches!(first.await, Err(Error::Unavailable(s)) if s.contains("runtime-resume-handoff"))
    );
    assert!(backend.snapshots.lock().unwrap().is_empty());
    let reserved = h.sync().await.unwrap().record;
    assert!(matches!(reserved.execution_artifacts.as_slice(), [a] if a.size_bytes == 0));
    assert_network_change_blocked(&h, &backend, &reserved).await;
    *backend.missing_resume_notification.lock().unwrap() = None;
    let saved = h.snapshot(request.clone()).await.unwrap();
    assert_eq!(
        saved.snapshot.artifact.location,
        reserved.execution_artifacts[0].location
    );
    assert!(saved.snapshot.artifact.size_bytes > 0);
    assert_eq!(h.snapshot(request).await.unwrap().snapshot, saved.snapshot);
    assert_eq!(backend.prepare_ids.lock().unwrap().len(), 1);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "checkpoint-running")
            .count(),
        1
    );
    check_network_change_after_publication(&h).await;
    h.delete().await.unwrap();
}

#[tokio::test]
async fn a_late_reply_must_match_the_original_reservation() {
    for (rejected, fail_commit) in [(true, false), (true, true), (false, false)] {
        let (temp, backend, _, spec, assignment) = fixture();
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec, assignment).unwrap();
        let running = h.create().await.unwrap();
        let request = SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "delayed".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        };
        *backend.running_checkpoint_delay.lock().unwrap() = Duration::from_secs(120);
        let first = h.snapshot(request.clone());
        tokio::pin!(first);
        tokio::select! {
            result = &mut first => panic!("returned before capture: {result:?}"),
            () = backend.checkpoint_entered.notified() => {}
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::time::resume();
        let timeout = first.await.unwrap_err();
        assert!(matches!(&timeout, Error::Unavailable(s) if s.contains("runtime-capture")));
        assert_eq!(h.snapshot(request.clone()).await.unwrap_err(), timeout);
        let reserved = h.sync().await.unwrap().record;
        assert_network_change_blocked(&h, &backend, &reserved).await;
        let slot = &reserved.execution_artifacts[0];
        let staged = temp.path().join(&slot.location).canonicalize().unwrap();
        let reply = |result| Some((reserved.runtime.id.clone(), staged.clone(), result));
        if rejected {
            let rejection = Error::Invalid("capture rejected".into());
            *backend.late_reply.lock().unwrap() =
                reply(Err(adxlet::CaptureFailure::NotStarted(rejection.clone())));
            *backend.fail_abort.lock().unwrap() = true;
            assert!(matches!(
                h.snapshot(request.clone()).await,
                Err(Error::Unavailable(_))
            ));
            assert_eq!(
                h.sync().await.unwrap().record.execution_artifacts,
                reserved.execution_artifacts
            );
            assert!(staged.is_dir());
            *backend.fail_abort.lock().unwrap() = false;
            if fail_commit {
                *backend.unavailable_commit.lock().unwrap() = true;
                assert_eq!(
                    h.snapshot(request.clone()).await.unwrap_err(),
                    Error::Unavailable("Coordinator unavailable".into())
                );
                assert!(!staged.exists());
                // The local release is final even if the backend reply expires.
                *backend.late_reply.lock().unwrap() = None;
                *backend.unavailable_commit.lock().unwrap() = false;
            }
            assert_eq!(h.snapshot(request.clone()).await.unwrap_err(), rejection);
            assert!(!staged.exists());
            let released = backend.committed_records.lock().unwrap()["environment"].clone();
            assert!(released.execution_artifacts.is_empty());
            assert_eq!(released.revision, reserved.revision + 1);
            assert_eq!(h.snapshot(request).await.unwrap_err(), Error::Conflict);
            assert_eq!(h.sync().await.unwrap().record, released);
            // One unconfirmed abort, then one confirmed abort.
            assert_eq!(
                backend
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|e| *e == "abort")
                    .count(),
                2
            );
            assert!(backend.snapshots.lock().unwrap().is_empty());
        } else {
            std::fs::write(staged.join("memory"), b"actual saved memory").unwrap();
            *backend.late_reply.lock().unwrap() = reply(Ok(()));
            // A late success still has to pass the ordinary dependency checks.
            assert!(matches!(
                h.snapshot(request.clone()).await,
                Err(Error::Unavailable(_))
            ));
            assert!(backend.snapshots.lock().unwrap().is_empty());
            declare_current_input(&reserved, &staged);
            let saved = h.snapshot(request).await.unwrap();
            assert_eq!(saved.snapshot.artifact.location, slot.location);
            assert!(saved.snapshot.artifact.size_bytes > 0);
        }
        assert_eq!(backend.prepare_ids.lock().unwrap().len(), 1);
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "checkpoint-running")
                .count(),
            1
        );
        *backend.running_checkpoint_delay.lock().unwrap() = Duration::ZERO;
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        check_network_change_after_publication(&h).await;
        h.delete().await.unwrap();
    }
}

#[tokio::test]
async fn publishing_a_journaled_rejection_unblocks_the_source_without_snapshot_replay() {
    check_journaled_rejection(false).await;
}

#[tokio::test]
async fn a_journaled_rejection_can_still_be_replayed_after_publication() {
    check_journaled_rejection(true).await;
}

async fn check_journaled_rejection(replay: bool) {
    let (temp, backend, _, spec, assignment) = fixture();
    let (node, journal) = snapshot_journal_node(&temp, &backend, spec.resources);
    backend
        .declared_capture
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let store = ReservedStore {
        backend: backend.clone(),
        local: LocalCheckpointStore::new(temp.path().into()).unwrap(),
        root: temp.path().into(),
        fail_retention: false,
    };
    let node = node
        .with_checkpointing(Arc::new(store), backend.clone())
        .unwrap();
    let h = node.environment(spec, assignment).unwrap();
    let request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "delayed".into(),
        expected_revision: h.create().await.unwrap().record.revision,
        names: vec![],
        timeout_seconds: 1,
    };
    *backend.fail_workload_checkpoint.lock().unwrap() = true;
    assert_eq!(
        h.snapshot(request.clone()).await.unwrap_err(),
        Error::Unavailable("reply lost".into())
    );
    *backend.fail_workload_checkpoint.lock().unwrap() = false;
    let reserved = h.sync().await.unwrap().record;
    let staged = temp
        .path()
        .join(&reserved.execution_artifacts[0].location)
        .canonicalize()
        .unwrap();
    let rejection = Error::Invalid("capture rejected".into());
    *backend.late_reply.lock().unwrap() = Some((
        reserved.runtime.id.clone(),
        staged.clone(),
        Err(adxlet::CaptureFailure::NotStarted(rejection.clone())),
    ));
    *backend.unavailable_commit.lock().unwrap() = true;
    assert_eq!(
        h.snapshot(request.clone()).await.unwrap_err(),
        Error::Unavailable("snapshot state publication timed out".into())
    );
    assert!(!staged.exists());
    *backend.late_reply.lock().unwrap() = None;
    let released = h.sync().await.unwrap();
    assert_eq!(released.durability, Durability::Journaled);
    assert_eq!(released.record.revision, reserved.revision + 1);
    assert!(released.record.execution_artifacts.is_empty());
    assert_network_change_blocked(&h, &backend, &released.record).await;
    assert!(journal.pending().await.unwrap() > 0);

    *backend.unavailable_commit.lock().unwrap() = false;
    h.tick().await.unwrap();
    assert_eq!(journal.pending().await.unwrap(), 0);
    assert_eq!(
        backend.committed_records.lock().unwrap()["environment"],
        released.record
    );
    if replay {
        let mut changed = request.clone();
        changed.expected_revision = released.record.revision;
        assert_eq!(h.snapshot(changed).await.unwrap_err(), Error::Conflict);
        assert_eq!(h.snapshot(request.clone()).await.unwrap_err(), rejection);
        assert_eq!(h.snapshot(request).await.unwrap_err(), Error::Conflict);
    }
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    check_network_change_after_publication(&h).await;
    assert_eq!(backend.snapshots.lock().unwrap().len(), 1);
    {
        let events = backend.events.lock().unwrap();
        assert_eq!(events.iter().filter(|e| *e == "abort").count(), 1);
        assert_eq!(
            events.iter().filter(|e| *e == "checkpoint-running").count(),
            2
        );
    }
    h.delete().await.unwrap();
}

#[tokio::test]
async fn reload_after_unknown_snapshot_uses_the_previous_point() {
    let (temp, backend, _, spec, assignment) = fixture();
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("previous".into());
    h.tick().await.unwrap();
    let previous = h.sync().await.unwrap().record;
    *backend.fail_workload_checkpoint.lock().unwrap() = true;
    let request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "lost".into(),
        expected_revision: previous.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    assert!(matches!(
        h.snapshot(request).await,
        Err(Error::Unavailable(_))
    ));
    let pending = h.sync().await.unwrap().record;
    assert_eq!(pending.checkpoint, previous.checkpoint);
    assert!(pending
        .execution_artifacts
        .iter()
        .any(|a| a.size_bytes == 0));
    let restored = h
        .reload("reload".into(), pending.revision)
        .await
        .unwrap()
        .record;
    assert_ne!(restored.runtime.id, previous.runtime.id);
    assert!(restored
        .execution_artifacts
        .iter()
        .all(|a| a.size_bytes > 0));
    assert!(backend.snapshots.lock().unwrap().is_empty());
    h.delete().await.unwrap();
}

#[tokio::test]
async fn withdrawn_publication_replay_finishes_without_republishing() {
    let (temp, backend, _, spec, assignment) = fixture();
    backend
        .declare_running_inputs
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let node = shared_node(&temp, &backend, &spec, false);
    let h = node.environment(spec, assignment).unwrap();
    let running = h.create().await.unwrap().record;
    let mut request = SnapshotRequest {
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "withdraw".into(),
        expected_revision: running.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    *backend.withdraw_before_reply.lock().unwrap() = true;
    assert!(matches!(
        h.snapshot(request.clone()).await,
        Err(Error::Unavailable(_))
    ));
    assert!(matches!(
        h.snapshot(request.clone()).await,
        Err(Error::NotFound)
    ));
    let current = h.sync().await.unwrap().record;
    let deleted = backend
        .snapshots
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    assert_eq!(deleted.state, adx_core::snapshots::SnapshotState::Deleting);
    assert_eq!(
        *backend.publication_steps.lock().unwrap(),
        ["seal", "prepare", "publish"]
    );
    assert!(current.execution_artifacts.contains(&deleted.artifact));
    assert!(temp
        .path()
        .join(&deleted.artifact.location)
        .join("memory")
        .is_file());
    assert_eq!(current.runtime, running.runtime);
    request.expected_revision = current.revision;
    request.operation_id = "next".into();
    h.snapshot(request).await.unwrap();
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "checkpoint-running")
            .count(),
        2
    );
}

#[path = "snapshot_prepare.rs"]
mod snapshot_prepare;

#[tokio::test]
async fn legacy_and_recovered_success_seal_once_even_when_the_catalog_reply_is_lost() {
    for recovered in [false, true] {
        let (temp, backend, _, spec, assignment) = fixture();
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let node = shared_node(&temp, &backend, &spec, false);
        let h = node.environment(spec, assignment).unwrap();
        let request = SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "same-reservation".into(),
            expected_revision: h.create().await.unwrap().record.revision,
            names: vec![],
            timeout_seconds: 60,
        };
        if recovered {
            *backend.fail_workload_checkpoint.lock().unwrap() = true;
            let lost = h.snapshot(request.clone()).await.unwrap_err();
            assert_eq!(lost, Error::Unavailable("reply lost".into()));
            let reserved = h.sync().await.unwrap().record;
            let staged = temp
                .path()
                .join(&reserved.execution_artifacts[0].location)
                .canonicalize()
                .unwrap();
            declare_current_input(&reserved, &staged);
            std::fs::write(staged.join("memory"), b"completed output").unwrap();
            let reply = |result| Some((reserved.runtime.id.clone(), staged.clone(), result));
            // Neither complete files nor an inconclusive lookup settle a lost RPC.
            for uncertain in [
                None,
                reply(Err(adxlet::CaptureFailure::Uncertain(Error::Conflict))),
            ] {
                *backend.late_reply.lock().unwrap() = uncertain;
                assert_eq!(h.snapshot(request.clone()).await.unwrap_err(), lost);
                assert_eq!(
                    h.sync().await.unwrap().record.execution_artifacts,
                    reserved.execution_artifacts
                );
                assert!(backend.publication_steps.lock().unwrap().is_empty());
            }
            *backend.late_reply.lock().unwrap() = reply(Ok(()));
        }
        *backend.lose_publish_reply.lock().unwrap() = true;
        assert_eq!(
            h.snapshot(request.clone()).await.unwrap_err(),
            Error::Unavailable("lost publication reply".into())
        );
        *backend.late_reply.lock().unwrap() = None;
        let lookup_failure = Error::Unavailable("catalog unavailable".into());
        *backend.lookup_error.lock().unwrap() = Some(lookup_failure.clone());
        assert_eq!(
            h.snapshot(request.clone()).await.unwrap_err(),
            lookup_failure
        );
        // The same ID with different immutable contents is never a receipt.
        let change_size = |size: u64| {
            let mut catalog = backend.snapshots.lock().unwrap();
            let artifact = &mut catalog.values_mut().next().unwrap().artifact;
            std::mem::replace(&mut artifact.size_bytes, size)
        };
        let actual_size = change_size(u64::MAX);
        assert_eq!(
            h.snapshot(request.clone()).await.unwrap_err(),
            Error::Conflict
        );
        change_size(actual_size);
        let saved = h.snapshot(request.clone()).await.unwrap();
        assert_eq!(h.snapshot(request).await.unwrap().snapshot, saved.snapshot);
        assert_eq!(
            *backend.publication_steps.lock().unwrap(),
            ["seal", "prepare", "publish"]
        );
        assert_eq!(backend.prepare_ids.lock().unwrap().len(), 1);
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|s| *s == "checkpoint-running")
                .count(),
            1
        );
        assert_eq!(backend.snapshots.lock().unwrap().len(), 1);
        h.delete().await.unwrap();
    }
}
