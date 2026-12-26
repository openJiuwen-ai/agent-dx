use super::*;
use adxlet::upgrade::{ExecutionGrant, NodeControl};

async fn planned_fixture() -> (
    tempfile::TempDir,
    Arc<Backend>,
    Adxlet,
    adxlet::EnvironmentHandle,
    PauseRequest,
) {
    let (temp, backend, node, spec, assignment) = fixture();
    let node = node
        .with_upgrade_control(temp.path().join("upgrade.json"), "session".into())
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    let inspection = node
        .apply_upgrade_control(NodeControl {
            task_id: "task".into(),
            epoch: 1,
            revision: 1,
            node_session_id: "session".into(),
            phase: "evacuating".into(),
            grants: vec![ExecutionGrant {
                environment_id: "environment".into(),
                assignment_generation: 1,
                actions: vec!["pause".into(), "route".into()],
            }],
        })
        .await
        .unwrap();
    assert_eq!(inspection.protocol_version, 3);
    let mut request = pause(running.record.revision);
    request.operation_id = "task:task:migration".into();
    *backend.activity.lock().unwrap() = Some((1, 0));
    (temp, backend, node, handle, request)
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_waits_for_both_idle_observations_without_closing_admission() {
    let (_temp, backend, _node, handle, request) = planned_fixture().await;
    backend.proxy_activity.lock().unwrap().1 = 1;
    let pausing = tokio::spawn(async move { handle.pause(request).await });
    tokio::task::yield_now().await;
    {
        let mut proxy = backend.proxy_activity.lock().unwrap();
        assert!(!proxy.2, "long-lived stream must not close new admission");
        proxy.0 += 1;
        proxy.1 += 1; // A concurrent business request is still admitted.
    }
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(!pausing.is_finished());
    assert!(!backend.proxy_activity.lock().unwrap().2);
    assert!(backend.prepare_ids.lock().unwrap().is_empty());
    *backend.activity.lock().unwrap() = Some((2, 1));
    backend.proxy_activity.lock().unwrap().1 = 0;
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(
        !backend.proxy_activity.lock().unwrap().2,
        "direct runtime request is still busy"
    );
    *backend.activity.lock().unwrap() = Some((3, 0));
    assert_eq!(
        pausing.await.unwrap().unwrap().record.state,
        EnvironmentState::Paused
    );
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "checkpoint"));
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_busy_deadline_preserves_source_and_admission() {
    for proxy_busy in [false, true] {
        let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
        request.timeout_seconds = 1;
        if proxy_busy {
            backend.proxy_activity.lock().unwrap().1 = 1;
        } else {
            *backend.activity.lock().unwrap() = Some((2, 1));
        }
        assert_eq!(
            handle.pause(request).await.unwrap_err(),
            Error::Unavailable("upgrade execution did not become idle before deadline".into())
        );
        assert_eq!(
            handle.sync().await.unwrap().record.state,
            EnvironmentState::Running
        );
        assert!(!backend.proxy_activity.lock().unwrap().2);
        assert_eq!(backend.running.lock().unwrap().len(), 1);
        assert!(backend.prepare_ids.lock().unwrap().is_empty());
        assert!(!backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "retire" || event == "checkpoint"));
    }
}

#[tokio::test]
async fn upgrade_pause_revocation_stops_waiting_even_after_caller_disconnects() {
    for (forced, disconnect_caller) in [(false, false), (false, true), (true, false)] {
        let (_temp, backend, node, handle, mut request) = planned_fixture().await;
        request.timeout_seconds = 300;
        if forced {
            request.disconnect_streams_after_seconds = Some(0);
            *backend.suspend_keeps_streams.lock().unwrap() = true;
        }
        backend.proxy_activity.lock().unwrap().1 = 1;
        let pausing_handle = handle.clone();
        let pausing = tokio::spawn(async move { pausing_handle.pause(request).await });
        backend.proxy_activity_observed.notified().await;
        assert!(!pausing.is_finished());
        if disconnect_caller {
            pausing.abort();
        }
        let started = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_millis(500),
            node.apply_upgrade_control(NodeControl {
                task_id: "task".into(),
                epoch: 1,
                revision: 2,
                node_session_id: "session".into(),
                phase: "evacuating".into(),
                grants: vec![ExecutionGrant {
                    environment_id: "environment".into(),
                    assignment_generation: 1,
                    actions: vec!["route".into(), "resume".into()],
                }],
            }),
        )
        .await
        .expect("revocation must settle accepted pause within 500ms")
        .unwrap();
        assert!(started.elapsed() < Duration::from_millis(500));
        if disconnect_caller {
            assert!(pausing.await.unwrap_err().is_cancelled());
        } else {
            assert_eq!(pausing.await.unwrap().unwrap_err(), Error::Conflict);
        }
        assert_eq!(
            handle.sync().await.unwrap().record.state,
            EnvironmentState::Running
        );
        assert_eq!(backend.running.lock().unwrap().len(), 1);
        assert_eq!(backend.proxy_activity.lock().unwrap().1, 1);
        assert!(!backend.proxy_activity.lock().unwrap().2);
        assert!(backend.prepare_ids.lock().unwrap().is_empty());
        assert!(!backend.events.lock().unwrap().iter().any(|event| {
            event == "checkpoint" || event == "retire" || (!forced && event == "suspend")
        }));
        // The abandoned command cannot capture later when the PTY finally closes.
        backend.proxy_activity.lock().unwrap().1 = 0;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            handle.sync().await.unwrap().record.state,
            EnvironmentState::Running
        );
        assert!(backend.prepare_ids.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn upgrade_pause_checks_revocation_after_idle_barrier_before_checkpoint() {
    let (_temp, backend, node, handle, request) = planned_fixture().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.quiesce_gate.lock().unwrap() = Some(gate.clone());
    let pausing_handle = handle.clone();
    let pausing = tokio::spawn(async move { pausing_handle.pause(request).await });
    backend.quiesce_entered.notified().await;
    // Draining applies without waiting for accepted leases, exposing the last
    // authorization check between the idle observation and checkpoint entry.
    node.apply_upgrade_control(NodeControl {
        task_id: "task".into(),
        epoch: 1,
        revision: 2,
        node_session_id: "session".into(),
        phase: "draining".into(),
        grants: vec![ExecutionGrant {
            environment_id: "environment".into(),
            assignment_generation: 1,
            actions: vec!["route".into(), "resume".into()],
        }],
    })
    .await
    .unwrap();
    gate.notify_one();
    assert_eq!(pausing.await.unwrap().unwrap_err(), Error::Conflict);
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(!backend.proxy_activity.lock().unwrap().2);
    assert!(backend.prepare_ids.lock().unwrap().is_empty());
    assert_eq!(backend.running.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn upgrade_pause_caller_disconnect_alone_preserves_gentle_migration() {
    let (_temp, backend, _node, handle, request) = planned_fixture().await;
    backend.proxy_activity.lock().unwrap().1 = 1;
    let pausing_handle = handle.clone();
    let pausing = tokio::spawn(async move { pausing_handle.pause(request).await });
    backend.proxy_activity_observed.notified().await;
    pausing.abort();
    assert!(pausing.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(backend.prepare_ids.lock().unwrap().is_empty());
    assert_eq!(backend.proxy_activity.lock().unwrap().1, 1);
    assert!(!backend.proxy_activity.lock().unwrap().2);
    backend.proxy_activity.lock().unwrap().1 = 0;
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Paused
    );
}

#[tokio::test]
async fn upgrade_pause_revocation_waits_for_already_started_checkpoint() {
    let (_temp, backend, node, handle, request) = planned_fixture().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.checkpoint_gate.lock().unwrap() = Some(gate.clone());
    let pausing = tokio::spawn(async move { handle.pause(request).await });
    backend.checkpoint_entered.notified().await;
    let revoking = tokio::spawn(async move {
        node.apply_upgrade_control(NodeControl {
            task_id: "task".into(),
            epoch: 1,
            revision: 2,
            node_session_id: "session".into(),
            phase: "evacuating".into(),
            grants: vec![ExecutionGrant {
                environment_id: "environment".into(),
                assignment_generation: 1,
                actions: vec!["route".into(), "resume".into()],
            }],
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !revoking.is_finished(),
        "control must await accepted checkpoint settlement"
    );
    gate.notify_one();
    assert_eq!(
        pausing.await.unwrap().unwrap().record.state,
        EnvironmentState::Paused
    );
    revoking.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_disconnects_only_after_explicit_grace_and_uses_normal_prepare() {
    for grace in [0, 1] {
        let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
        request.disconnect_streams_after_seconds = Some(grace);
        backend.proxy_activity.lock().unwrap().1 = 1;
        *backend.activity.lock().unwrap() = Some((2, 1));
        let start = tokio::time::Instant::now();
        let mut pausing = Box::pin(handle.pause(request));
        if grace > 0 {
            assert_pending(&mut pausing).await;
            tokio::time::advance(Duration::from_millis(500)).await;
            assert_pending(&mut pausing).await;
            assert!(!backend
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == "suspend"));
            assert!(!backend.proxy_activity.lock().unwrap().2);
        }
        let result = pausing.await.unwrap();
        assert!(start.elapsed() >= Duration::from_secs(grace));
        assert_eq!(result.record.state, EnvironmentState::Paused);
        let events = backend.events.lock().unwrap();
        assert!(events.iter().any(|event| event == "suspend"));
        assert!(events.iter().any(|event| event == "checkpoint"));
        assert!(!events.iter().any(|event| event == "prepare-idle"));
        assert_eq!(backend.proxy_activity.lock().unwrap().1, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_waits_for_stream_cancellation_before_preparing() {
    let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
    request.disconnect_streams_after_seconds = Some(0);
    *backend.suspend_keeps_streams.lock().unwrap() = true;
    backend.proxy_activity.lock().unwrap().1 = 1;
    let mut pausing = Box::pin(handle.pause(request));
    // With zero grace, the first stream check follows suspension. Capture
    // preparation runs on a blocking worker, so yielding cannot synchronize it.
    tokio::select! {
        () = backend.proxy_activity_observed.notified() => {}
        _ = &mut pausing => panic!("pause completed before checking active streams"),
    }
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "suspend"));
    assert!(backend.proxy_activity.lock().unwrap().2);
    assert!(backend.prepare_ids.lock().unwrap().is_empty());
    assert_pending(&mut pausing).await;
    backend.proxy_activity.lock().unwrap().1 = 0;
    assert_eq!(
        pausing.await.unwrap().record.state,
        EnvironmentState::Paused
    );
}

#[tokio::test(start_paused = true)]
async fn coordinator_pause_rpc_forwards_explicit_disconnect_policy() {
    use adx_protocol::{auth::Peers, control as pb};
    use pb::node_service_server::NodeService;
    let (_temp, backend, node, handle, request) = planned_fixture().await;
    let record = handle.sync().await.unwrap().record;
    backend.proxy_activity.lock().unwrap().1 = 1;
    let rpc = adxlet::rpc::NodeRpc::new(Arc::new(node), Peers::network(), "session".into());
    let mut request = tonic::Request::new(pb::PauseEnvironmentRequest {
        mode: 0,
        operation_id: request.operation_id,
        expected_revision: record.revision,
        assignment: Some(record.assignment.try_into().unwrap()),
        caller: Some(pb::CallerContext {
            tenant_id: "tenant".into(),
            administrator: true,
        }),
        node_session_id: "session".into(),
        timeout_seconds: 60,
        retention: Some(adx_core::lifecycle::RetentionPolicy::Forever.into()),
        disconnect_streams_after_seconds: Some(0),
    });
    request
        .metadata_mut()
        .insert("adx-component", "coordinator".parse().unwrap());
    let result = rpc.pause_environment(request).await.unwrap().into_inner();
    assert_eq!(
        result.record.unwrap().state,
        pb::EnvironmentState::Paused as i32
    );
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "suspend"));
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_naturally_idle_during_grace_never_suspends() {
    let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
    request.disconnect_streams_after_seconds = Some(5);
    backend.proxy_activity.lock().unwrap().1 = 1;
    let mut pausing = Box::pin(handle.pause(request));
    assert_pending(&mut pausing).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    backend.proxy_activity.lock().unwrap().1 = 0;
    assert_eq!(
        pausing.await.unwrap().record.state,
        EnvironmentState::Paused
    );
    let events = backend.events.lock().unwrap();
    assert!(!events.iter().any(|event| event == "suspend"));
    assert!(events.iter().any(|event| event == "prepare-idle"));
}

#[tokio::test]
async fn upgrade_pause_dependency_failure_preserves_active_streams() {
    let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
    request.disconnect_streams_after_seconds = Some(0);
    backend.proxy_activity.lock().unwrap().1 = 1;
    let error = Error::Unavailable("Execd dependency unavailable".into());
    *backend.measurement_error.lock().unwrap() = Some(error.clone());
    backend.events.lock().unwrap().clear();

    assert_eq!(handle.pause(request).await.unwrap_err(), error);
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    let (_, streams, closed) = *backend.proxy_activity.lock().unwrap();
    assert_eq!(streams, 1);
    assert!(!closed);
    assert!(!backend.events.lock().unwrap().iter().any(|event| {
        matches!(
            event.as_str(),
            "suspend" | "prepare" | "checkpoint" | "abort"
        )
    }));
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_failed_checkpoint_reactivates_suspended_route() {
    let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
    request.disconnect_streams_after_seconds = Some(0);
    backend.proxy_activity.lock().unwrap().1 = 1;
    *backend.fail_prepare.lock().unwrap() = true;
    assert_eq!(
        handle.pause(request).await.unwrap_err(),
        Error::Unavailable("prepare reply lost".into())
    );
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    let events = backend.events.lock().unwrap();
    let suspend = events.iter().position(|event| event == "suspend").unwrap();
    assert!(events[suspend + 1..]
        .iter()
        .any(|event| event == "activate"));
    assert!(!backend.proxy_activity.lock().unwrap().2);
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_disconnect_timeout_reactivates_without_capture() {
    let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
    request.disconnect_streams_after_seconds = Some(0);
    request.timeout_seconds = 1;
    *backend.suspend_keeps_streams.lock().unwrap() = true;
    backend.proxy_activity.lock().unwrap().1 = 1;
    assert_eq!(
        handle.pause(request).await.unwrap_err(),
        Error::Unavailable("upgrade streams did not disconnect before deadline".into())
    );
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    let events = backend.events.lock().unwrap();
    let suspend = events.iter().position(|event| event == "suspend").unwrap();
    assert!(events[suspend + 1..]
        .iter()
        .any(|event| event == "activate"));
    assert!(!events
        .iter()
        .any(|event| event == "prepare" || event == "checkpoint"));
    assert!(!backend.proxy_activity.lock().unwrap().2);
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_activity_error_during_grace_reopens_without_disconnect() {
    let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
    request.disconnect_streams_after_seconds = Some(5);
    *backend.activity.lock().unwrap() = None;
    assert_eq!(
        handle.pause(request).await.unwrap_err(),
        Error::Unavailable("activity unknown".into())
    );
    assert!(!backend.proxy_activity.lock().unwrap().2);
    let events = backend.events.lock().unwrap();
    assert!(!events
        .iter()
        .any(|event| event == "suspend" || event == "checkpoint"));
}

#[tokio::test]
async fn direct_pause_rejects_invalid_disconnect_policy_without_panicking() {
    for (operation_id, grace) in [("pause", 0), ("task:task:migration", u64::MAX)] {
        let (_temp, backend, _node, handle, mut request) = planned_fixture().await;
        request.operation_id = operation_id.into();
        request.disconnect_streams_after_seconds = Some(grace);
        assert!(matches!(
            handle.pause(request).await,
            Err(Error::Invalid(_))
        ));
        assert!(!backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "suspend"));
    }
}

#[tokio::test]
async fn disconnect_pause_rpc_requires_coordinator_task_and_bounded_grace() {
    use adx_protocol::{auth::Peers, control as pb};
    use pb::node_service_server::NodeService;
    for (principal, operation, grace, code) in [
        ("apiserver", "pause", 0, tonic::Code::PermissionDenied),
        (
            "apiserver",
            "task:task:migration",
            0,
            tonic::Code::PermissionDenied,
        ),
        ("coordinator", "pause", 0, tonic::Code::InvalidArgument),
        (
            "coordinator",
            "task:task:migration",
            3601,
            tonic::Code::InvalidArgument,
        ),
    ] {
        let (_temp, _backend, node, _handle, _) = planned_fixture().await;
        let rpc = adxlet::rpc::NodeRpc::new(Arc::new(node), Peers::network(), "session".into());
        let mut request = tonic::Request::new(pb::PauseEnvironmentRequest {
            mode: 0,
            operation_id: operation.into(),
            disconnect_streams_after_seconds: Some(grace),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert("adx-component", principal.parse().unwrap());
        assert_eq!(
            rpc.pause_environment(request).await.unwrap_err().code(),
            code
        );
    }
}

#[tokio::test(start_paused = true)]
async fn upgrade_pause_idle_race_reopens_without_aborting_another_checkpoint() {
    let (_temp, backend, _node, handle, request) = planned_fixture().await;
    *backend.idle_race.lock().unwrap() = true;
    assert_eq!(handle.pause(request).await.unwrap_err(), Error::Conflict);
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(!backend.proxy_activity.lock().unwrap().2);
    assert!(backend.prepare_ids.lock().unwrap().is_empty());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "abort" || event == "checkpoint"));
}
