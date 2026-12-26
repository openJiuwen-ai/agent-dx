use super::*;
#[tokio::test]
async fn startup_recovers_independent_executions_with_bounded_concurrency() {
    let backend = Arc::new(Backend::default());
    backend.block_readiness.store(true, Ordering::SeqCst);
    let records = (0..8)
        .map(|i| record(&format!("e{i}"), EnvironmentState::Running))
        .collect::<Vec<_>>();
    *backend.actual.lock().unwrap() = records.iter().map(|r| observed(&r.spec.id)).collect();
    let node = Arc::new(Adxlet::new(
        "n".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    ));
    node.update_capacity(
        Resources {
            cpu_millis: 1000,
            memory_bytes: 1000,
            disk_bytes: 0,
        },
        Duration::from_secs(60),
    )
    .unwrap();
    let recovery = tokio::spawn({
        let node = node.clone();
        async move { node.reconcile(records).await }
    });
    let parallel = tokio::time::timeout(Duration::from_millis(200), async {
        while backend.readiness_active.load(Ordering::SeqCst) < 4 {
            backend.readiness_entered.notified().await;
        }
    })
    .await;
    let peak = backend.readiness_peak.load(Ordering::SeqCst);
    backend.block_readiness.store(false, Ordering::SeqCst);
    backend.readiness_release.notify_waiters();
    recovery.await.unwrap().unwrap();
    parallel.expect("independent recoveries must make progress concurrently");
    assert_eq!(peak, 4, "startup must bound concurrent backend recovery");
}

#[tokio::test]
async fn startup_does_not_validate_unused_paused_checkpoint() {
    use adxlet::checkpoint::{CheckpointAccess, RestoreAccess};
    struct DeferredValidation {
        inner: LocalCheckpointStore,
        calls: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl CheckpointAccess for DeferredValidation {
        async fn begin_capture(&self) -> Result<std::path::PathBuf> {
            self.inner.begin_capture().await
        }
        async fn discard_staged(&self, path: &std::path::Path) -> Result<()> {
            self.inner.discard_staged(path).await
        }
        async fn retain_staged(
            &self,
            path: &std::path::Path,
        ) -> Result<adx_core::CheckpointArtifact> {
            self.inner.retain_staged(path).await
        }
        async fn seal(&self, path: &std::path::Path) -> Result<adx_core::CheckpointArtifact> {
            self.inner.seal(path).await
        }
        async fn prepare_restore(
            &self,
            artifact: &adx_core::CheckpointArtifact,
        ) -> Result<RestoreAccess> {
            self.inner.prepare_restore(artifact).await
        }
        async fn release(&self, artifact: &adx_core::CheckpointArtifact) -> Result<()> {
            self.inner.release(artifact).await
        }
        async fn validate_artifact(&self, _: &adx_core::CheckpointArtifact) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            std::future::pending().await
        }
    }
    let backend = Arc::new(Backend::default());
    *backend.actual.lock().unwrap() = vec![observed("busy")];
    let root = tempfile::tempdir().unwrap();
    let previous = checkpoint_node(&backend, root.path());
    let mut authority = authority::Fixture::new().await;
    authority.authority.records.lock().unwrap().push(
        record("busy", EnvironmentState::Running)
            .try_into()
            .unwrap(),
    );
    authority.cycle(&previous).await.unwrap();
    let paused = pause(&previous, record("busy", EnvironmentState::Running)).await;
    *authority.authority.records.lock().unwrap() = vec![paused.try_into().unwrap()];
    let storage = Arc::new(DeferredValidation {
        inner: LocalCheckpointStore::new(root.path().to_owned()).unwrap(),
        calls: Default::default(),
    });
    let node = Adxlet::new(
        "n".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(storage.clone(), backend)
    .unwrap();
    node.update_capacity(
        Resources {
            cpu_millis: 1000,
            memory_bytes: 1000,
            disk_bytes: 0,
        },
        Duration::from_secs(60),
    )
    .unwrap();
    let mut fresh = authority::Fixture::new().await;
    *fresh.authority.records.lock().unwrap() = authority.authority.records.lock().unwrap().clone();
    tokio::time::timeout(Duration::from_millis(200), fresh.cycle(&node))
        .await
        .expect("unused checkpoint validation must not block node admission")
        .unwrap();
    assert!(node.accepting_allocations());
    assert_eq!(storage.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_allows_new_allocations_and_healthy_control_while_cleanup_runs() {
    let backend = Arc::new(Backend::default());
    backend.block_remove.store(true, Ordering::SeqCst);
    backend.actual.lock().unwrap().push(observed("orphan"));
    backend.actual.lock().unwrap().push(observed("healthy"));
    let node = Arc::new(authority::manager(backend.clone()));
    let mut authority = authority::Fixture::new().await;
    let mut healthy = record("healthy", EnvironmentState::Running);
    healthy.spec.run_policy = Some(adx_core::environment_control::RunPolicy {
        timeout_seconds: 3600,
        action: adx_core::environment_control::RunExpiryAction::Delete,
    });
    authority
        .authority
        .records
        .lock()
        .unwrap()
        .push(healthy.clone().try_into().unwrap());
    let recovery = tokio::spawn({
        let node = node.clone();
        async move { authority.cycle(&node).await }
    });
    backend.remove_entered.notified().await;
    let rpc = adxlet::rpc::NodeRpc::new(node.clone(), Peers::network(), "session".into());
    let mut request = tonic::Request::new(pb::NodeGetEnvironmentControlRequest {
        assignment: Some(healthy.assignment.try_into().unwrap()),
        caller: Some(pb::CallerContext {
            tenant_id: "t".into(),
            administrator: false,
        }),
        node_session_id: "session".into(),
        coordinator_epoch: 0,
    });
    request
        .metadata_mut()
        .insert("adx-component", "coordinator".parse().unwrap());
    let control = tokio::time::timeout(
        Duration::from_millis(100),
        rpc.get_environment_control(request),
    )
    .await;
    assert!(node.accepting_allocations());
    let fresh = record("fresh", EnvironmentState::Pending);
    let reservation = node.reserve_local(&fresh.spec).unwrap();
    node.release_local(&fresh.spec.id, &reservation).unwrap();
    backend.block_remove.store(false, Ordering::SeqCst);
    backend.remove_release.notify_one();
    recovery.await.unwrap().unwrap();
    control
        .expect("healthy RPC must not wait for orphan cleanup")
        .unwrap();
    assert!(node.accepting_allocations());
}

#[tokio::test]
async fn session_reconciliation_adopts_newer_paused_authority_without_restart() {
    let backend = Arc::new(Backend::default());
    *backend.actual.lock().unwrap() = vec![observed("busy")];
    let root = tempfile::tempdir().unwrap();
    let node = checkpoint_node(&backend, root.path());
    let mut authority = authority::Fixture::new().await;
    authority.authority.records.lock().unwrap().push(
        record("busy", EnvironmentState::Running)
            .try_into()
            .unwrap(),
    );
    authority.cycle(&node).await.unwrap();
    let mut advanced = pause(&node, record("busy", EnvironmentState::Running)).await;
    advanced.revision += 1;
    advanced.last_operation = None;
    *authority.authority.records.lock().unwrap() = vec![advanced.clone().try_into().unwrap()];
    authority
        .authority
        .requires_handshake
        .store(true, Ordering::SeqCst);
    assert_eq!(
        authority.cycle(&node).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    authority.cycle(&node).await.unwrap();
    let handle = node
        .environment(advanced.spec.clone(), advanced.assignment.clone())
        .unwrap();
    assert_eq!(handle.sync().await.unwrap().record, advanced);
    authority.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
    assert!(backend.actual.lock().unwrap().is_empty());
}

use adx_protocol::{
    auth::Peers,
    control::{self as pb, node_service_server::NodeService},
};
use adxlet::checkpoint::{CheckpointCooperation, LocalCheckpointStore};
use std::sync::atomic::Ordering;

#[tokio::test]
async fn older_paused_catalog_replays_journaled_resume_without_stopping_execution() {
    check_journaled_resume_authority(false).await;
}

#[tokio::test]
async fn newer_paused_authority_retires_journaled_resume_without_replaying_it() {
    check_journaled_resume_authority(true).await;
}

async fn check_journaled_resume_authority(newer: bool) {
    let backend = Arc::new(Backend::default());
    *backend.actual.lock().unwrap() = vec![observed("busy")];
    let root = tempfile::tempdir().unwrap();
    let node = checkpoint_node(&backend, root.path());
    let mut authority = authority::Fixture::new().await;
    authority.authority.records.lock().unwrap().push(
        record("busy", EnvironmentState::Running)
            .try_into()
            .unwrap(),
    );
    authority.cycle(&node).await.unwrap();
    let paused = pause(&node, record("busy", EnvironmentState::Running)).await;
    *authority.authority.records.lock().unwrap() = vec![paused.clone().try_into().unwrap()];
    let handle = node
        .environment(paused.spec.clone(), paused.assignment.clone())
        .unwrap();
    backend.journal_running.store(true, Ordering::SeqCst);
    let resumed = handle
        .resume(adxlet::checkpoint::ResumeRequest {
            operation_id: "resume-journaled".into(),
            expected_revision: paused.revision,
            run_timeout_seconds: None,
        })
        .await
        .unwrap();
    assert_eq!(resumed.durability, Durability::Journaled);
    assert_eq!(resumed.record.state, EnvironmentState::Running);
    let mut authoritative = paused;
    if newer {
        authoritative.revision = resumed.record.revision + 1;
        authoritative.last_operation = None;
        *authority.authority.records.lock().unwrap() =
            vec![authoritative.clone().try_into().unwrap()];
    }
    let comparison = authority.cycle(&node).await;
    if newer {
        comparison.expect(
            "newer released authority must reconcile while Running publication is unavailable",
        );
    }
    backend.journal_running.store(false, Ordering::SeqCst);
    // A Journaled result keeps its controller fenced until a fresh comparison
    // can publish it. Reconcile again after publication becomes available.
    let _ = authority.cycle(&node).await;
    let published = handle.sync().await.unwrap();
    assert_eq!(published.durability, Durability::Published);
    if newer {
        assert_eq!(published.record, authoritative);
        assert!(backend.actual.lock().unwrap().is_empty());
    } else {
        assert_eq!(
            published.record, resumed.record,
            "an older pause must not replace the pending Running result"
        );
        assert!(backend
            .actual
            .lock()
            .unwrap()
            .iter()
            .any(|runtime| runtime.runtime_id == resumed.record.runtime.id));
    }
}

#[async_trait]
impl CheckpointCooperation for Backend {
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
    async fn resumed(&self, _: &EnvironmentRecord, _: &str) -> Result<()> {
        Ok(())
    }
}

fn checkpoint_node(backend: &Arc<Backend>, root: &std::path::Path) -> Arc<Adxlet> {
    backend.allow_start.store(true, Ordering::SeqCst);
    let node = Adxlet::new(
        "n".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(root.to_owned()).unwrap()),
        backend.clone(),
    )
    .unwrap();
    node.update_capacity(
        Resources {
            cpu_millis: 1000,
            memory_bytes: 1000,
            disk_bytes: 0,
        },
        Duration::from_secs(60),
    )
    .unwrap();
    Arc::new(node)
}

fn request<T>(value: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(value);
    request
        .metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    request
}

#[tokio::test(start_paused = true)]
async fn reconciliation_wake_requires_current_coordinator_session_and_coalesces() {
    let dir = tempfile::tempdir().unwrap();
    let node = checkpoint_node(&Arc::new(Backend::default()), dir.path());
    let rpc = adxlet::rpc::NodeRpc::new(node.clone(), Peers::network(), "test-session".into());
    let wake = |component: &'static str, session: &str| {
        let mut request = tonic::Request::new(pb::WakeNodeReconciliationRequest {
            node_session_id: session.into(),
        });
        request
            .metadata_mut()
            .insert("adx-component", component.parse().unwrap());
        request
    };
    let mut report = tokio::time::interval(Duration::from_secs(60));
    report.tick().await;
    for (component, session, expected) in [
        ("apiserver", "test-session", tonic::Code::PermissionDenied),
        (
            "coordinator",
            "old-session",
            tonic::Code::FailedPrecondition,
        ),
    ] {
        let error = rpc
            .wake_node_reconciliation(wake(component, session))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected);
    }
    assert!(futures_util::poll!(Box::pin(node.wait_for_reconciliation(&mut report))).is_pending());
    for _ in 0..2 {
        rpc.wake_node_reconciliation(wake("coordinator", "test-session"))
            .await
            .unwrap();
    }
    let start = tokio::time::Instant::now();
    node.wait_for_reconciliation(&mut report).await;
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(futures_util::poll!(Box::pin(node.wait_for_reconciliation(&mut report))).is_pending());
}

async fn pause(node: &Arc<Adxlet>, record: EnvironmentRecord) -> EnvironmentRecord {
    let rpc = adxlet::rpc::NodeRpc::new(node.clone(), Peers::network(), "test-session".into());
    rpc.pause_environment(request(pb::PauseEnvironmentRequest {
        mode: 0,
        disconnect_streams_after_seconds: None,
        assignment: Some(record.assignment.try_into().unwrap()),
        caller: Some(pb::CallerContext {
            tenant_id: "t".into(),
            administrator: false,
        }),
        operation_id: format!("pause-{}", record.revision),
        expected_revision: record.revision,

        node_session_id: String::new(),
        timeout_seconds: 5,
        retention: Some(adx_core::lifecycle::RetentionPolicy::Forever.into()),
    }))
    .await
    .unwrap()
    .into_inner()
    .record
    .unwrap()
    .try_into()
    .unwrap()
}

async fn resume(node: &Arc<Adxlet>, record: EnvironmentRecord) -> EnvironmentRecord {
    let rpc = adxlet::rpc::NodeRpc::new(node.clone(), Peers::network(), "test-session".into());
    rpc.resume_environment(request(pb::ResumeEnvironmentRequest {
        assignment: Some(record.assignment.try_into().unwrap()),
        caller: Some(pb::CallerContext {
            tenant_id: "t".into(),
            administrator: false,
        }),
        operation_id: format!("resume-{}", record.revision),
        expected_revision: record.revision,
    }))
    .await
    .unwrap()
    .into_inner()
    .record
    .unwrap()
    .try_into()
    .unwrap()
}

#[tokio::test]
async fn isolated_replacement_reports_strict_empty_only_after_reconciliation() {
    let backend = Arc::new(Backend::default());
    let directory = tempfile::tempdir().unwrap();
    let node = manager(&backend)
        .with_upgrade_control(directory.path().join("upgrade.json"), "replacement".into())
        .unwrap();
    let control = adxlet::upgrade::NodeControl {
        task_id: "task".into(),
        epoch: 1,
        node_session_id: "replacement".into(),
        revision: 1,
        phase: "isolated".into(),
        ..Default::default()
    };
    let startup = node.apply_upgrade_control(control).await.unwrap();
    assert!(startup.unknown);
    assert!(!startup.strict_empty);

    node.reconcile(vec![]).await.unwrap();
    let ready = node.inspect_upgrade().await.unwrap();
    assert_eq!(ready.phase, "isolated");
    assert_eq!(ready.node_session_id, "replacement");
    assert!(!ready.unknown);
    assert!(ready.strict_empty);
    assert!(!node.accepting_allocations());

    backend.actual.lock().unwrap().push(observed("unexpected"));
    let busy = node.inspect_upgrade().await.unwrap();
    assert_eq!(busy.backends, 1);
    assert!(!busy.unknown);
    assert!(!busy.strict_empty);
}

#[tokio::test]
async fn blocked_restore_allows_repeated_catalogs_new_creation_and_other_pause_resume() {
    let backend = Arc::new(Backend::default());
    *backend.actual.lock().unwrap() =
        vec![observed("busy"), observed("other"), observed("retired")];
    let root = tempfile::tempdir().unwrap();
    let node = checkpoint_node(&backend, root.path());
    let mut authority = authority::Fixture::new().await;
    *authority.authority.records.lock().unwrap() = ["busy", "other", "retired"]
        .iter()
        .map(|id| record(id, EnvironmentState::Running).try_into().unwrap())
        .collect();
    authority.cycle(&node).await.unwrap();
    let paused = pause(&node, record("busy", EnvironmentState::Running)).await;
    authority.authority.records.lock().unwrap()[0] = paused.clone().try_into().unwrap();
    backend.block_restore.store(true, Ordering::SeqCst);
    let restoring = tokio::spawn({
        let node = node.clone();
        async move { resume(&node, paused).await }
    });
    backend.restore_entered.notified().await;
    authority.authority.records.lock().unwrap().pop();
    for _ in 0..4 {
        tokio::time::timeout(Duration::from_millis(250), authority.cycle(&node))
            .await
            .unwrap()
            .unwrap();
        assert!(node.accepting_allocations());
    }
    assert!(
        !backend
            .actual
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.environment_id == "retired"),
        "C cleanup must progress while A restore is pending"
    );
    let other = tokio::time::timeout(Duration::from_secs(1), async {
        let paused = pause(&node, record("other", EnvironmentState::Running)).await;
        resume(&node, paused).await
    })
    .await
    .expect("B pause/resume must not wait for A restore");
    assert_eq!(other.state, EnvironmentState::Running);
    let new = record("new", EnvironmentState::Pending);
    let new = tokio::time::timeout(
        Duration::from_secs(1),
        node.environment(new.spec, new.assignment).unwrap().create(),
    )
    .await
    .unwrap()
    .unwrap()
    .record;
    assert_eq!(new.state, EnvironmentState::Running);
    backend.restore_release.notify_one();
    let busy = restoring.await.unwrap();
    *authority.authority.records.lock().unwrap() = [busy.clone(), other.clone(), new]
        .into_iter()
        .map(|r| r.try_into().unwrap())
        .collect();
    // The in-flight old comparison observes the completed restore as newer;
    // the following fresh comparison must preserve it.
    let _ = authority.cycle(&node).await;
    authority.cycle(&node).await.unwrap();
    assert!(backend
        .actual
        .lock()
        .unwrap()
        .iter()
        .any(|r| r.runtime_id == busy.runtime.id));
    assert!(backend
        .actual
        .lock()
        .unwrap()
        .iter()
        .any(|r| r.runtime_id == other.runtime.id));
}

#[tokio::test]
async fn live_comparison_preserves_in_progress_checkpoint_directory() {
    let backend = Arc::new(Backend::default());
    *backend.actual.lock().unwrap() = vec![observed("busy")];
    let root = tempfile::tempdir().unwrap();
    let node = checkpoint_node(&backend, root.path());
    let mut authority = authority::Fixture::new().await;
    authority.authority.records.lock().unwrap().push(
        record("busy", EnvironmentState::Running)
            .try_into()
            .unwrap(),
    );
    authority.cycle(&node).await.unwrap();
    backend.block_checkpoint.store(true, Ordering::SeqCst);
    let capture = tokio::spawn({
        let node = node.clone();
        async move { pause(&node, record("busy", EnvironmentState::Running)).await }
    });
    backend.checkpoint_entered.notified().await;
    let path = backend.checkpoint_path.lock().unwrap().clone().unwrap();
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
        assert_eq!(
            std::fs::read(path.join("state")).unwrap(),
            b"checkpoint data"
        );
    }
    backend.checkpoint_release.notify_one();
    let paused = capture.await.unwrap();
    assert_eq!(paused.state, EnvironmentState::Paused);
    assert_eq!(
        std::fs::read(path.join("state")).unwrap(),
        b"checkpoint data"
    );
}

#[tokio::test]
async fn periodic_cleanup_retires_all_observed_orphan_generations() {
    let backend = Arc::new(Backend::default());
    let node = authority::manager(backend.clone());
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let mut late = observed("orphan");
    late.runtime_id = "orphan-8".into();
    late.generation = 8;
    backend
        .actual
        .lock()
        .unwrap()
        .extend([observed("orphan"), late]);
    authority.cycle(&node).await.unwrap();
    assert!(backend.actual.lock().unwrap().is_empty());
    assert!(node.accepting_allocations());
    let mut candidate = record("orphan", EnvironmentState::Pending);
    assert!(node
        .environment(candidate.spec.clone(), candidate.assignment.clone())
        .is_err());
    candidate.assignment.generation = 9;
    assert!(node
        .environment(candidate.spec, candidate.assignment)
        .is_ok());
}

#[tokio::test]
async fn periodic_journal_recovery_does_not_wait_for_another_environments_commit() {
    let backend = Arc::new(Backend::default());
    backend.allow_start.store(true, Ordering::SeqCst);
    *backend.actual.lock().unwrap() = vec![observed("busy")];
    let root = tempfile::tempdir().unwrap();
    let journal = Arc::new(adxlet::journal::JournalSink::new(
        root.path().join("journal.sqlite"),
        backend.clone(),
    ));
    let node = Arc::new(Adxlet::new(
        "n".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        journal.clone(),
    ));
    node.update_capacity(
        Resources {
            cpu_millis: 100,
            memory_bytes: 100,
            disk_bytes: 0,
        },
        Duration::from_secs(60),
    )
    .unwrap();
    let mut authority = authority::Fixture::new().await;
    authority.authority.records.lock().unwrap().push(
        record("busy", EnvironmentState::Running)
            .try_into()
            .unwrap(),
    );
    authority
        .cycle_with_journal(&node, Some(&journal))
        .await
        .unwrap();
    let busy = record("busy", EnvironmentState::Running);
    let handle = node.environment(busy.spec, busy.assignment).unwrap();
    backend.block_commit.store(true, Ordering::SeqCst);
    let committing = tokio::spawn(async move { handle.sync().await });
    backend.commit_entered.notified().await;
    let result = tokio::time::timeout(Duration::from_millis(300), async {
        authority
            .cycle_with_journal(&node, Some(&journal))
            .await
            .unwrap();
        let new = record("new", EnvironmentState::Pending);
        node.environment(new.spec, new.assignment)
            .unwrap()
            .create()
            .await
            .unwrap();
    })
    .await;
    backend.block_commit.store(false, Ordering::SeqCst);
    backend.commit_release.notify_one();
    committing.await.unwrap().unwrap();
    result.expect("live journal replay must not enqueue a global writer behind A");
}

#[tokio::test]
async fn session_invalidation_still_drains_pending_environment_work_before_reopening() {
    let backend = Arc::new(Backend::default());
    *backend.actual.lock().unwrap() = vec![observed("busy")];
    let node = Arc::new(authority::manager(backend.clone()));
    let mut authority = authority::Fixture::new().await;
    authority.authority.records.lock().unwrap().push(
        record("busy", EnvironmentState::Running)
            .try_into()
            .unwrap(),
    );
    authority.cycle(&node).await.unwrap();
    backend.block_observation.store(true, Ordering::SeqCst);
    let monitor = tokio::spawn({
        let node = node.clone();
        async move { node.monitor_environments().await }
    });
    backend.observation_entered.notified().await;
    authority.cycle(&node).await.unwrap();
    authority
        .authority
        .requires_handshake
        .store(true, Ordering::SeqCst);
    let server = authority.authority.clone();
    let before = server.reports.lock().unwrap().len();
    let fencing = tokio::spawn({
        let node = node.clone();
        async move {
            let result = authority.cycle(&node).await;
            (authority, result)
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.reports.lock().unwrap().len() < before + 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("coordinator should accept heartbeats while lifecycle work drains");
    assert!(server.reports.lock().unwrap()[before..]
        .iter()
        .all(|report| report.reconciling && !report.accepting_allocations));
    assert!(!fencing.is_finished());
    assert!(!node.accepting_allocations());
    let new = record("new", EnvironmentState::Pending);
    assert!(node.environment(new.spec, new.assignment).is_err());
    backend.block_observation.store(false, Ordering::SeqCst);
    backend.observation_release.notify_one();
    monitor.await.unwrap().unwrap();
    let (mut authority, result) = tokio::time::timeout(Duration::from_secs(1), fencing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
    authority.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
    assert_eq!(*backend.actual.lock().unwrap(), vec![observed("busy")]);
}

#[path = "late_restore.rs"]
mod late_restore;
