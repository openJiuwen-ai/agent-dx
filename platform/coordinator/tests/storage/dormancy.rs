use super::*;

async fn paused_fixture() -> (
    common::Redis,
    adx_coordinator::storage::Session,
    EnvironmentRecord,
) {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    for id in ["source", "target"] {
        maintenance_register(&session, id, &format!("{id}-session"), 1).await;
    }
    let assignment = Assignment {
        environment_id: "sleep".into(),
        node_id: "source".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    let mut specification = spec("sleep");
    let profile = recovery_profile::qualify(&mut specification);

    session
        .reserve(specification.clone(), assignment.clone())
        .await
        .unwrap();
    let mut record = running(specification, assignment);
    record.state = EnvironmentState::Paused;
    record.resources_held = false;
    record.runtime.ip = None;
    record.checkpoint = Some(adx_core::RestorePoint {
        recovery_profile: profile,
        id: "pause".into(),
        origin: None,
        expires_at_unix_seconds: None,
        source_runtime_id: "sleep-1".into(),
        artifact: adx_core::CheckpointArtifact {
            scope: "test-scope".into(),
            storage: "obs".into(),
            location: "artifact".into(),
            size_bytes: 8,
        },
    });
    session.commit(record.clone()).await.unwrap();
    (rig, session, record)
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn traffic_wakes_manually_paused_environment_without_opt_in() {
    let (_rig, session, _) = paused_fixture().await;
    assert!(session.request_resume("sleep", 1).await.is_ok());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn permanent_pause_survives_coordinator_epoch_and_can_transfer_after_node_loss() {
    let (rig, session, record) = paused_fixture().await;
    session
        .register_session(
            node("source"),
            "source:1".into(),
            "source:2".into(),
            Some(adx_coordinator::storage::NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    session.invalidate_node("source", "boot").await.unwrap();
    let replacement = rig.store().await.begin(1).await.unwrap();
    let dormant = replacement.get("sleep").await.unwrap();
    assert_eq!(
        dormant.result.as_ref().unwrap().state,
        EnvironmentState::Paused
    );
    assert!(dormant.resume.is_none());
    replacement.request_resume("sleep", u64::MAX).await.unwrap();
    let moved = replacement
        .reserve_recovery(
            &record.assignment,
            Assignment {
                node_id: "target".into(),
                generation: 2,
                ..record.assignment.clone()
            },
            u64::MAX,
        )
        .await
        .unwrap();
    assert_eq!(moved.assignment.node_id, "target");
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn invalidated_pause_can_recover_on_its_healthy_source_with_a_new_generation() {
    let (_rig, session, record) = paused_fixture().await;
    session
        .invalidate_node("source", "source-session")
        .await
        .unwrap();
    let dormant = session.get("sleep").await.unwrap();
    assert!(dormant.invalidated);
    assert_eq!(dormant.result.unwrap().state, EnvironmentState::Paused);
    session.request_resume("sleep", 1).await.unwrap();
    let replacement = Assignment {
        generation: 2,
        ..record.assignment.clone()
    };
    assert!(session
        .reserve_recovery(&record.assignment, replacement.clone(), 1)
        .await
        .is_err());
    maintenance_register(&session, "source", "source-session", 2).await;
    let recovered = session
        .reserve_recovery(&record.assignment, replacement, 1)
        .await
        .unwrap();
    assert_eq!(recovered.assignment.node_id, "source");
    assert!(!recovered.invalidated);
    let intent = recovered.resume.unwrap();
    let rejected = session
        .reject_local_resume(&recovered.assignment, &intent.operation_id, 1)
        .await
        .unwrap();
    assert!(rejected.resume.unwrap().rejected_nodes.contains("source"));
    let moved = session
        .reserve_recovery(
            &recovered.assignment,
            Assignment {
                node_id: "target".into(),
                generation: 3,
                ..recovered.assignment.clone()
            },
            1,
        )
        .await
        .unwrap();
    assert_eq!(moved.assignment.node_id, "target");
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn concurrent_traffic_and_manual_resume_share_durable_intent() {
    let (_rig, session, _) = paused_fixture().await;
    let mut work = Vec::new();
    for _ in 0..16 {
        let s = session.clone();
        work.push(tokio::spawn(async move {
            s.request_resume("sleep", 1).await.unwrap()
        }));
    }
    let first = work.remove(0).await.unwrap();
    for work in work {
        assert_eq!(work.await.unwrap().resume, first.resume);
    }
    assert!(!first.resume.unwrap().local_rejected);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn shared_storage_alone_does_not_permit_transfer_before_local_rejection() {
    let (_rig, session, record) = paused_fixture().await;
    let demanded = session.request_resume("sleep", 1).await.unwrap();
    let replacement = Assignment {
        node_id: "target".into(),
        generation: 2,
        ..record.assignment.clone()
    };
    assert_eq!(
        session
            .reserve_recovery(&record.assignment, replacement.clone(), 1)
            .await,
        Err(Error::Conflict)
    );
    let operation = demanded.resume.unwrap().operation_id;
    let rejected = session
        .reject_local_resume(&record.assignment, &operation, 1)
        .await
        .unwrap();
    assert!(rejected.resume_point(1).is_some());
    let transfer = session
        .reserve_recovery(&record.assignment, replacement, 1)
        .await
        .unwrap();
    assert!(transfer.recovery.unwrap().pending);
    assert!(!transfer.resume.unwrap().local_rejected);
    let mut late = record;
    late.state = EnvironmentState::Running;
    late.resources_held = true;
    late.runtime.ip = Some("10.0.0.4".parse().unwrap());
    late.runtime.id = "sleep-1-r4".into();
    late.revision = 4;
    late.last_operation = Some(adx_core::CompletedOperation {
        id: operation,
        expected_revision: 2,
        kind: adx_core::LifecycleKind::Resume,
    });
    assert_eq!(session.commit(late).await, Err(Error::Conflict));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn accepted_resume_survives_expiry_but_explicit_deletion_fences_it() {
    let (_rig, session, mut record) = paused_fixture().await;
    session.request_resume("sleep", 1).await.unwrap();
    record.revision += 1;
    record.checkpoint.as_mut().unwrap().expires_at_unix_seconds = Some(2);
    session.commit(record.clone()).await.unwrap();
    assert!(session.request_resume("sleep", 2).await.is_ok());
    let replacement = Assignment {
        node_id: "target".into(),
        generation: 2,
        ..record.assignment.clone()
    };
    session
        .reject_local_resume(
            &record.assignment,
            &session
                .get("sleep")
                .await
                .unwrap()
                .resume
                .unwrap()
                .operation_id,
            1,
        )
        .await
        .unwrap();
    record = session
        .reserve_recovery(&record.assignment, replacement, 2)
        .await
        .unwrap()
        .result
        .unwrap();
    record.state = EnvironmentState::Deleted;
    record.revision += 1;
    record.checkpoint = None;
    record
        .observation
        .get_or_insert_with(Default::default)
        .intent = Some(adx_core::observation::OperationIntent::User);
    session.commit(record).await.unwrap();
    assert_eq!(
        session.request_resume("sleep", 1).await,
        Err(Error::NotFound)
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn node_loss_preserves_dormancy_and_does_not_enqueue_restore() {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await.unwrap();
    session
        .register_session(
            node("source"),
            "source:1".into(),
            "source:2".into(),
            Some(adx_coordinator::storage::NodeSession {
                id: "boot".into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let assignment = Assignment {
        environment_id: "sleeper".into(),
        node_id: "source".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec("sleeper"), assignment.clone())
        .await
        .unwrap();
    let mut paused = running(spec("sleeper"), assignment);
    paused.state = EnvironmentState::Paused;
    paused.resources_held = false;
    paused.runtime.ip = None;
    paused.checkpoint = Some(adx_core::RestorePoint {
        recovery_profile: Default::default(),
        id: "pause".into(),
        origin: None,
        expires_at_unix_seconds: None,
        source_runtime_id: "sleeper-1".into(),
        artifact: adx_core::CheckpointArtifact {
            scope: String::new(),
            storage: "obs".into(),
            location: "artifact".into(),
            size_bytes: 8,
        },
    });
    session.commit(paused.clone()).await.unwrap();
    session.invalidate_node("source", "boot").await.unwrap();
    let stored = session.get("sleeper").await.unwrap();
    assert!(stored.invalidated);
    assert_eq!(
        stored.result.as_ref().unwrap().state,
        EnvironmentState::Paused
    );
    assert_eq!(
        stored.result.as_ref().unwrap().checkpoint,
        paused.checkpoint
    );
    assert!(
        stored.recovery_point(1).is_none(),
        "sleeping is not a request to run"
    );
    assert!(!stored.failed_collectable(u64::MAX, 1));
    let restarted = db.begin(1).await.unwrap();
    assert_eq!(restarted.get("sleeper").await.unwrap(), stored);
    let scheduler =
        Coordinator::restore(&restarted.snapshot().await.unwrap(), Placement::Pack).unwrap();
    assert!(!scheduler.snapshot().environments().contains_key("sleeper"));
    let mut late = paused;
    late.state = EnvironmentState::Running;
    late.resources_held = true;
    late.runtime.ip = Some("10.0.0.2".parse().unwrap());
    late.runtime.id = "sleeper-1-r4".into();
    late.revision = 4;
    late.last_operation = Some(adx_core::CompletedOperation {
        id: "late-resume".into(),
        expected_revision: 2,
        kind: adx_core::LifecycleKind::Resume,
    });
    assert_eq!(restarted.commit(late).await, Err(Error::Conflict));
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn capacity_retry_round_keeps_intent_identity_and_reconsiders_nodes() {
    let (_rig, session, record) = paused_fixture().await;
    let intent = session
        .request_resume("sleep", 1)
        .await
        .unwrap()
        .resume
        .unwrap();
    session
        .reject_local_resume(&record.assignment, &intent.operation_id, 1)
        .await
        .unwrap();
    let before = session
        .request_resume("sleep", 30)
        .await
        .unwrap()
        .resume
        .unwrap();
    assert!(before.local_rejected);
    assert!(before.rejected_nodes.contains("source"));
    let retry = session
        .request_resume("sleep", 31)
        .await
        .unwrap()
        .resume
        .unwrap();
    assert_eq!(retry.operation_id, intent.operation_id);
    assert!(!retry.local_rejected);
    assert!(retry.rejected_nodes.is_empty());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn failure_recovery_intermediate_pause_does_not_become_user_dormancy() {
    let (_rig, session, mut record) = paused_fixture().await;
    for id in ["source", "target"] {
        maintenance_register(&session, id, "boot", 1).await;
    }
    record.state = EnvironmentState::Failed;
    record.revision += 1;
    session.commit(record.clone()).await.unwrap();
    session.invalidate_node("source", "boot").await.unwrap();
    let replacement = Assignment {
        node_id: "target".into(),
        generation: 2,
        ..record.assignment.clone()
    };
    let recovering = session
        .reserve_recovery(&record.assignment, replacement, 1)
        .await
        .unwrap();
    assert!(recovering.recovery.unwrap().pending);
    assert!(recovering.resume.is_none());
    session.invalidate_node("target", "boot").await.unwrap();
    let interrupted = session.get("sleep").await.unwrap();
    assert_eq!(
        interrupted.result.as_ref().unwrap().state,
        EnvironmentState::Failed
    );
    assert!(interrupted.recovery_point(1).is_some());
}

async fn maintenance_register(
    session: &adx_coordinator::storage::Session,
    id: &str,
    sid: &str,
    sequence: u64,
) -> StoredNode {
    let mut candidate = node(id);
    candidate.labels = recovery_profile::qualify(&mut spec("profile"));
    candidate.labels.extend([
        ("ADX_CHECKPOINT_STORAGE".into(), "obs".into()),
        ("ADX_CHECKPOINT_SCOPE".into(), "test-scope".into()),
    ]);
    session
        .register_session_with_scopes(
            candidate,
            format!("{id}:1"),
            format!("{id}:2"),
            Some(adx_coordinator::storage::NodeSession {
                id: sid.into(),
                sequence,
                routable: true,
            }),
            ["test-scope".into()].into(),
        )
        .await
        .unwrap()
}

fn maintenance_task(admin_paused: bool) -> adx_coordinator::storage::UpgradeTask {
    use adx_coordinator::storage::{UpgradeNode, UpgradeTask};
    UpgradeTask {
        protocol_version: 3,
        task_id: "upgrade".into(),
        epoch: 1,
        namespace: "test".into(),
        daemonset_uid: "daemonset".into(),
        target_image: format!("node@sha256:{}", "a".repeat(64)),
        phase: "Active".into(),
        nodes: [(
            "source".into(),
            UpgradeNode {
                node_id: "source".into(),
                pod_uid: "source-pod".into(),
                node_session_id: "source-session".into(),
                original_pod_uid: "source-pod".into(),
                original_session_id: "source-session".into(),
                original_paused: admin_paused,
                phase: "evacuating".into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_admission_and_terminal_registration_matrix() {
    for admin in [false, true] {
        for retired in [false, true] {
            let (rig, session, _) = paused_fixture().await;
            session
                .set_node_scheduling("source", admin, !admin)
                .await
                .unwrap();
            if retired {
                maintenance_register(&session, "late", "old", 1).await;
                session
                    .invalidate_node_with_departure("late", "old", true)
                    .await
                    .unwrap();
                assert!(session
                    .retire_expired_node("late", "old", 1, 0)
                    .await
                    .unwrap());
            }
            let task = session
                .save_upgrade(maintenance_task(admin), None)
                .await
                .unwrap();
            assert!(session
                .set_upgrade_node_scheduling("upgrade", 2, "source", true, false)
                .await
                .is_err());
            session
                .set_upgrade_node_scheduling("upgrade", 1, "source", true, false)
                .await
                .unwrap();
            assert!(session.request_resume("sleep", 1).await.is_err());
            assert!(session.get("sleep").await.unwrap().resume.is_none());
            let heartbeat = maintenance_register(&session, "source", "source-session", 2).await;
            assert!(heartbeat.scheduling_paused && heartbeat.upgrade_pause.is_some());
            let released = session
                .set_upgrade_node_scheduling("upgrade", 1, "source", false, false)
                .await
                .unwrap();
            assert_eq!(released.scheduling_paused, admin);
            assert!(!released.node.available);
            let late = maintenance_register(&session, "late", "replacement", 1).await;
            assert!(late.scheduling_paused && late.upgrade_pause.is_some());
            let mut terminal = task.clone();
            terminal.phase = "Completed".into();
            terminal.nodes.get_mut("source").unwrap().phase = "verified".into();
            assert!(session
                .save_upgrade(terminal.clone(), Some(task.revision))
                .await
                .is_err());
            session
                .set_upgrade_node_scheduling("upgrade", 1, "late", false, true)
                .await
                .unwrap();
            session
                .save_upgrade(terminal, Some(task.revision))
                .await
                .unwrap();
            let current = rig.store().await.begin(1).await.unwrap();
            assert!(session
                .set_node_scheduling("source", false, true)
                .await
                .is_err());
            assert_eq!(
                current.upgrade_task().await.unwrap().unwrap().phase,
                "Completed"
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn scoped_retirement_requires_an_expired_session_with_task_proof() {
    for (scoped, phase, successor, corrupt_pause, eligible) in [
        (true, "pending", false, None, true),
        (true, "pending", true, None, true),
        (true, "quiescing", false, None, true),
        (true, "quiescing", true, None, true),
        (true, "verifying", false, None, true),
        (true, "verifying", true, None, true),
        (true, "verified", false, None, true),
        (true, "verified", true, None, true),
        (true, "pending", true, Some("absent"), false),
        (true, "quiescing", true, Some("wrong-task"), false),
        (false, "quiescing", false, None, false),
    ] {
        let rig = common::Redis::new().await;
        let session = rig.store().await.begin(1).await.unwrap();
        let id = "source";
        maintenance_register(&session, id, "source-session", 1).await;
        let mut task = maintenance_task(false);
        task.scoped_registration = scoped;
        task.nodes.get_mut(id).unwrap().phase = phase.into();
        let task = session.save_upgrade(task, None).await.unwrap();
        let sid = if successor {
            maintenance_register(&session, id, "new-session", 1).await;
            "new-session"
        } else {
            "source-session"
        };
        if matches!(phase, "quiescing" | "verifying") {
            session
                .set_upgrade_node_scheduling("upgrade", 1, id, true, false)
                .await
                .unwrap();
        }
        assert!(!session
            .retire_expired_node(id, sid, u64::MAX, 60)
            .await
            .unwrap());
        let offline = session.invalidate_node(id, sid).await.unwrap();
        let since = offline.nodes[id]
            .retirement
            .as_ref()
            .unwrap()
            .since_unix_seconds;
        if let Some(corrupt_pause) = corrupt_pause {
            let mut candidate = offline.nodes[id].clone();
            let pause = candidate.upgrade_pause.as_mut().unwrap();
            if corrupt_pause == "wrong-task" {
                pause.task_id = "other-upgrade".into();
            } else {
                candidate.upgrade_pause = None;
            }
            let client = redis::Client::open(rig.url.as_str()).unwrap();
            let mut connection = client.get_multiplexed_async_connection().await.unwrap();
            redis::cmd("HSET")
                .arg("adx:{test}:control:v1")
                .arg(format!("node:{id}"))
                .arg(serde_json::to_string(&candidate).unwrap())
                .query_async::<u64>(&mut connection)
                .await
                .unwrap();
        }
        assert!(!session
            .retire_expired_node(id, sid, since + 59, 60)
            .await
            .unwrap());
        assert!(!session
            .retire_expired_node(id, "wrong-session", since + 60, 60)
            .await
            .unwrap());
        assert_eq!(
            session
                .retire_expired_node(id, sid, since + 60, 60)
                .await
                .unwrap(),
            eligible,
            "{scoped} {phase}"
        );
        assert_eq!(
            session.snapshot().await.unwrap().nodes.contains_key(id),
            !eligible
        );
        assert_eq!(session.upgrade_task().await.unwrap().unwrap(), task);
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn scoped_retirement_keeps_a_worker_referenced_by_a_paused_sandbox() {
    for sid in ["source-session", "new-session"] {
        let (_rig, session, record) = paused_fixture().await;
        let mut task = maintenance_task(false);
        task.scoped_registration = true;
        task.nodes.get_mut("source").unwrap().phase = "pending".into();
        session.save_upgrade(task, None).await.unwrap();
        if sid == "new-session" {
            maintenance_register(&session, "source", sid, 1).await;
        }
        session.invalidate_node("source", sid).await.unwrap();
        assert!(!session
            .retire_expired_node("source", sid, u64::MAX, 60)
            .await
            .unwrap());
        assert_eq!(
            session.get("sleep").await.unwrap().assignment,
            record.assignment
        );
        assert!(session
            .snapshot()
            .await
            .unwrap()
            .nodes
            .contains_key("source"));
    }
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn scoped_upgrade_leaves_unenrolled_registration_and_retirement_alone() {
    let (_rig, session, _) = paused_fixture().await;
    maintenance_register(&session, "v1", "first", 1).await;
    session
        .set_node_scheduling("v1", true, false)
        .await
        .unwrap();
    maintenance_register(&session, "retired", "previous", 1).await;
    session
        .invalidate_node_with_departure("retired", "previous", true)
        .await
        .unwrap();
    assert!(session
        .retire_expired_node("retired", "previous", 1, 0)
        .await
        .unwrap());

    let mut task = maintenance_task(false);
    task.scoped_registration = true;
    let task = session.save_upgrade(task, None).await.unwrap();
    let paused = maintenance_register(&session, "v1", "restarted", 1).await;
    assert!(paused.scheduling_paused && paused.upgrade_pause.is_none());
    for id in ["retired", "unrelated"] {
        let outside = maintenance_register(&session, id, "new", 1).await;
        assert!(!outside.scheduling_paused && outside.upgrade_pause.is_none());
    }
    session
        .invalidate_node_with_departure("v1", "restarted", true)
        .await
        .unwrap();
    assert!(session
        .retire_expired_node("v1", "restarted", 1, 0)
        .await
        .unwrap());
    let member = maintenance_register(&session, "source", "next-session", 1).await;
    assert!(member.scheduling_paused && member.upgrade_pause.is_some());
    let mut finished = task.clone();
    finished.phase = "Completed".into();
    let binding = finished.nodes.get_mut("source").unwrap();
    binding.node_session_id = "next-session".into();
    binding.phase = "verified".into();
    assert!(session
        .save_upgrade(finished.clone(), Some(task.revision))
        .await
        .is_err());
    session
        .set_upgrade_node_scheduling("upgrade", 1, "source", false, true)
        .await
        .unwrap();
    session
        .save_upgrade(finished, Some(task.revision))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn maintenance_transfer_requires_stopped_owner_and_exact_sessions() {
    for resume in [false, true] {
        let (_rig, session, record) = paused_fixture().await;
        let replacement = Assignment {
            environment_id: "sleep".into(),
            node_id: "target".into(),
            generation: 2,
            shard_id: 0,
            devices: vec![],
        };
        let mut active = record.clone();
        active.state = EnvironmentState::Running;
        active.resources_held = true;
        active.runtime.ip = Some("10.0.0.2".parse().unwrap());
        active.runtime.id = format!("{}-r{}", record.runtime.id, record.revision + 1);
        active.last_operation = Some(adx_core::CompletedOperation {
            id: "resume".into(),
            kind: adx_core::LifecycleKind::Resume,
            expected_revision: record.revision,
        });
        active.revision += 1;
        session.commit(active.clone()).await.unwrap();
        let mut task = maintenance_task(false);
        task.operations.insert(
            "move".into(),
            adx_coordinator::storage::UpgradeOperation {
                environment_id: record.spec.id.clone(),
                source_node_id: "source".into(),
                target_node_id: "target".into(),
                automatic_target: false,
                source_generation: record.assignment.generation,
                source_stopped_revision: None,
                retry_target_admission: false,
                source_revision: active.revision,
                source_session_id: "source-session".into(),
                target_session_id: "target-session".into(),
                was_running: resume,
                phase: "Prepared".into(),
            },
        );
        let mut task = session.save_upgrade(task, None).await.unwrap();
        assert!(session
            .reserve_migration(
                &record.assignment,
                replacement.clone(),
                1,
                resume,
                "source-session",
                "target-session"
            )
            .await
            .is_err());
        let mut stopped = active.clone();
        stopped.state = EnvironmentState::Paused;
        stopped.resources_held = false;
        stopped.runtime.ip = None;
        stopped.revision += 1;
        let stopped_revision = stopped.revision;
        session.commit(stopped).await.unwrap();
        for evidence in [None, Some(stopped_revision - 1)] {
            let revision = task.revision;
            task.operations
                .get_mut("move")
                .unwrap()
                .source_stopped_revision = evidence;
            task = session.save_upgrade(task, Some(revision)).await.unwrap();
            assert!(session
                .reserve_migration(
                    &record.assignment,
                    replacement.clone(),
                    1,
                    resume,
                    "source-session",
                    "target-session",
                )
                .await
                .is_err());
        }
        let revision = task.revision;
        task.operations
            .get_mut("move")
            .unwrap()
            .source_stopped_revision = Some(stopped_revision);
        session.save_upgrade(task, Some(revision)).await.unwrap();
        for (source, target) in [("stale", "target-session"), ("source-session", "stale")] {
            assert!(session
                .reserve_migration(
                    &record.assignment,
                    replacement.clone(),
                    1,
                    resume,
                    source,
                    target,
                )
                .await
                .is_err());
            assert_eq!(
                session.get("sleep").await.unwrap().assignment,
                record.assignment
            );
        }
        let moved = session
            .reserve_migration(
                &record.assignment,
                replacement.clone(),
                1,
                resume,
                "source-session",
                "target-session",
            )
            .await
            .unwrap();
        assert_eq!(moved.assignment, replacement);
        let recovery = moved.recovery.unwrap();
        assert!(recovery.stopped_source);
        assert_eq!(recovery.pending, resume);
        let paused = moved.result.unwrap();
        assert_eq!(paused.state, EnvironmentState::Paused);
        assert!(!paused.resources_held);
        assert!(session.commit(active).await.is_err());
    }
}

#[test]
fn legacy_upgrade_tasks_require_settled_terminal_evidence() {
    use adx_coordinator::storage::UpgradeTask;
    let current = serde_json::to_value(maintenance_task(false)).unwrap();
    assert!(serde_json::from_value::<UpgradeTask>(current.clone()).is_ok());
    let mut legacy = current;
    legacy["protocol_version"] = 2.into();
    legacy["canaries"] = serde_json::json!({"old-probe":"target"});
    legacy["revoked_canaries"] = serde_json::json!(["old-probe"]);
    legacy["cleaned_canaries"] = serde_json::json!(["old-probe"]);
    assert!(serde_json::from_value::<UpgradeTask>(legacy.clone()).is_err());
    for phase in ["Completed", "Aborted"] {
        legacy["phase"] = phase.into();
        let decoded: UpgradeTask = serde_json::from_value(legacy.clone()).unwrap();
        assert!(decoded.fence("upgrade", 1).is_err());
        legacy["cleaned_canaries"] = serde_json::json!([]);
        assert!(serde_json::from_value::<UpgradeTask>(legacy.clone()).is_err());
        legacy["cleaned_canaries"] = serde_json::json!(["old-probe"]);
    }
}

mod paused_rebuild {
    use super::*;

    #[tokio::test]
    #[ignore = "requires dedicated real Redis"]
    async fn release_fences_late_enrollment_without_removing_its_gc_deadline() {
        use adx_core::environment_lifecycle::Availability;
        let (rig, session, _) = paused_fixture().await;
        session
            .observe_environment("tenant", "delayed", "binding-owner", 2, false)
            .await
            .unwrap();
        let client = redis::Client::open(rig.url.clone()).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        let ttl_before: i64 = redis::cmd("PTTL")
            .arg("adx:{test}:control:v1:observation:delayed")
            .query_async(&mut connection)
            .await
            .unwrap();
        let late = session
            .observe_environment("tenant", "delayed", "binding-owner", 1, true)
            .await
            .unwrap();
        assert_eq!(late.availability, Availability::Retired);
        assert!(!late.pause_retention_expired);
        let ttl_after: i64 = redis::cmd("PTTL")
            .arg("adx:{test}:control:v1:observation:delayed")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(ttl_before > 0 && ttl_after > 0 && ttl_after <= ttl_before);
    }

    #[tokio::test]
    #[ignore = "requires dedicated real Redis"]
    async fn retained_expiry_survives_short_receipt_and_fences_old_creation() {
        use adx_core::environment_lifecycle::Availability;
        let (rig, session, mut record) = paused_fixture().await;
        record.revision += 1;
        record.checkpoint.as_mut().unwrap().expires_at_unix_seconds = Some(2);
        session.commit(record.clone()).await.unwrap();
        let view = session
            .observe_environment("tenant", "sleep", "binding-owner", 1, false)
            .await
            .unwrap();
        assert_eq!(view.environment_id, "sleep");
        session.claim_pause_expiry(&record, 2).await.unwrap();
        let retiring = session
            .observe_environment("tenant", "sleep", "binding-owner", 0, false)
            .await
            .unwrap();
        assert_eq!(retiring.availability, Availability::Retiring);
        record
            .observation
            .get_or_insert_with(Default::default)
            .intent = Some(adx_core::observation::OperationIntent::Policy);
        assert!(matches!(
            session.request_resume("sleep", 1).await,
            Err(Error::Unavailable(_))
        ));
        record.state = EnvironmentState::Deleted;
        record.revision += 1;
        record.checkpoint = None;
        session.commit(record.clone()).await.unwrap();
        let client = redis::Client::open(rig.url.clone()).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        let _: () = redis::cmd("DEL")
            .arg("adx:{test}:control:v1:deleted:sleep")
            .query_async(&mut connection)
            .await
            .unwrap();
        let restarted = rig.store().await.begin(1).await.unwrap();
        let retired = restarted
            .observe_environment("tenant", "sleep", "binding-owner", 0, false)
            .await
            .unwrap();
        assert_eq!(retired.availability, Availability::Retired);
        assert!(retired.pause_retention_expired);
        assert_eq!(retired.generation, record.assignment.generation);
        assert!(restarted
            .observe_environment("other-tenant", "sleep", "binding-owner", 0, false)
            .await
            .is_err());
        assert!(restarted
            .observe_environment("tenant", "sleep", "wrong-owner", 0, false)
            .await
            .is_err());
        assert!(restarted
            .reserve(record.spec.clone(), record.assignment.clone())
            .await
            .is_err());
    }

    #[tokio::test]
    #[ignore = "requires dedicated real Redis"]
    async fn accepted_resume_wins_over_expiry_admission() {
        let (_rig, session, mut record) = paused_fixture().await;
        record.revision += 1;
        record.checkpoint.as_mut().unwrap().expires_at_unix_seconds = Some(2);
        session.commit(record.clone()).await.unwrap();
        session.request_resume("sleep", 1).await.unwrap();
        assert_eq!(
            session.claim_pause_expiry(&record, 2).await,
            Err(Error::Conflict)
        );
        // Retirement may have read the old Paused record before demand won.
        // Its later commit must still preserve the accepted resume intent.
        let mut expired = record.clone();
        expired.state = EnvironmentState::Deleted;
        expired.revision += 1;
        expired.checkpoint = None;
        expired
            .observation
            .get_or_insert_with(Default::default)
            .intent = Some(adx_core::observation::OperationIntent::Policy);
        assert_eq!(session.commit(expired).await, Err(Error::Conflict));
        let first = session
            .get("sleep")
            .await
            .unwrap()
            .resume
            .unwrap()
            .operation_id;
        let resumed = session.request_resume("sleep", 3).await.unwrap();
        assert_eq!(resumed.resume.as_ref().unwrap().operation_id, first);
        session
            .invalidate_node("source", "source-session")
            .await
            .unwrap();
        assert!(session
            .get("sleep")
            .await
            .unwrap()
            .resume_point(3)
            .is_some());
    }

    #[tokio::test]
    #[ignore = "requires dedicated real Redis"]
    async fn missing_environment_without_observation_does_not_authorize_rebuild() {
        let (_rig, session, _) = paused_fixture().await;
        assert_eq!(
            session
                .observe_environment("tenant", "unknown", "binding-owner", 1, false)
                .await,
            Err(Error::NotFound)
        );
        assert_eq!(
            session
                .observe_environment("tenant", "unknown", "binding-owner", 0, false)
                .await,
            Err(Error::NotFound)
        );
    }

    #[tokio::test]
    #[ignore = "requires dedicated real Redis"]
    async fn managed_create_requires_its_exact_retained_observation() {
        let (rig, session, _) = paused_fixture().await;
        let mut specification = spec("managed");
        specification.allocation_owner = Some("binding-owner".into());
        let assignment = Assignment {
            environment_id: "managed".into(),
            node_id: "source".into(),
            shard_id: 0,
            generation: 3,
            devices: vec![],
        };
        assert!(session
            .reserve(specification.clone(), assignment.clone())
            .await
            .is_err());
        session
            .observe_environment("tenant", "managed", "binding-owner", 1, true)
            .await
            .unwrap();
        let mut wrong = specification.clone();
        wrong.allocation_owner = Some("other-owner".into());
        assert!(session.reserve(wrong, assignment.clone()).await.is_err());
        // A request delayed past observation removal still cannot claim its old identity.
        let client = redis::Client::open(rig.url.clone()).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        let _: () = redis::cmd("DEL")
            .arg("adx:{test}:control:v1:observation:managed")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(session.reserve(specification, assignment).await.is_err());
    }
}
