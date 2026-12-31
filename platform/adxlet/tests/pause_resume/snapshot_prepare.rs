use super::*;
use adx_core::runtime::{CheckpointPhase, CheckpointStatus, RuntimePhase, RuntimeStatus};
use adx_protocol::{
    runtime as pb,
    runtime_stream::{token_hash, ControlOperation},
};
use adxlet::{control_stream::RuntimeControlHub, runtime_control::RuntimeControlClient};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    NotAccepted,
    Reconnected,
    OtherPrepared,
    Unknown,
    RecoverOnReconnect,
    RecoverOnDeadline,
    RecoverOnTick,
    PreparingOnTick,
    PreparedOnTick,
    EnvdOnTick,
    ProbeOnTick(CheckpointPhase),
    FailedAfterUnknown,
    LostAbort,
    RolledBack,
    Prepared,
    RollbackFailed,
    RollbackFailedWithHealth,
}

impl Outcome {
    fn prepared_tick(self) -> bool {
        matches!(
            self,
            Self::PreparingOnTick | Self::PreparedOnTick | Self::EnvdOnTick | Self::ProbeOnTick(_)
        )
    }

    fn waits_for_recovery(self) -> bool {
        matches!(self, Self::PreparingOnTick | Self::ProbeOnTick(_))
    }
}

#[tokio::test]
async fn snapshot_prepare_failure_never_retires_the_runtime() {
    for outcome in [
        Outcome::NotAccepted,
        Outcome::Reconnected,
        Outcome::OtherPrepared,
        Outcome::Unknown,
        Outcome::LostAbort,
        Outcome::RolledBack,
        Outcome::Prepared,
        Outcome::RollbackFailed,
    ] {
        check_prepare_failure(outcome).await;
    }
}

#[tokio::test]
async fn snapshot_prepare_failure_leaves_restart_to_runtime_health() {
    for outcome in [
        Outcome::RollbackFailedWithHealth,
        Outcome::FailedAfterUnknown,
    ] {
        check_prepare_failure(outcome).await;
    }
}

#[tokio::test]
async fn snapshot_prepare_recovers_without_user_retry() {
    for outcome in [
        Outcome::RecoverOnReconnect,
        Outcome::RecoverOnDeadline,
        Outcome::RecoverOnTick,
        Outcome::PreparingOnTick,
        Outcome::PreparedOnTick,
        Outcome::EnvdOnTick,
        Outcome::ProbeOnTick(CheckpointPhase::Aborted),
        Outcome::ProbeOnTick(CheckpointPhase::Failed),
    ] {
        tokio::time::timeout(Duration::from_secs(10), check_prepare_failure(outcome))
            .await
            .unwrap_or_else(|_| panic!("recovery stalled: {outcome:?}"));
    }
}

async fn check_prepare_failure(outcome: Outcome) {
    let (temp, backend, _, mut spec, assignment) = fixture();
    let late_failure = outcome == Outcome::FailedAfterUnknown;
    let observe_health = late_failure || outcome == Outcome::RollbackFailedWithHealth;
    let prepared_tick = outcome.prepared_tick();
    if matches!(outcome, Outcome::ProbeOnTick(_)) {
        use adx_core::{
            execution::{Rootfs, StorageSource},
            probes::{ProbeAction, ProbeSpec},
        };
        spec.execution.inherit_entrypoint = true;
        spec.execution.rootfs = Some(Rootfs {
            readonly: false,
            source: StorageSource::Image("image".into()),
        });
        spec.execution.readiness_probe = Some(ProbeSpec {
            action: ProbeAction::TcpSocket { port: 8080 },
            initial_delay_seconds: 3,
            period_seconds: 1,
            timeout_seconds: 1,
            failure_threshold: 1,
        });
    }
    if outcome == Outcome::EnvdOnTick {
        spec.envd = Some(adx_core::envd::EnvdServiceConfig {
            version: "0.9.0".into(),
            access_token: Some("a".repeat(32)),
            gateway_auth: false,
            ingress_sources: Vec::new(),
        });
    }
    if observe_health {
        spec.lifecycle.restart = Some(adx_core::lifecycle::RestartPolicy {
            max_attempts: 1,
            initial_backoff_seconds: 60,
            max_backoff_seconds: 60,
        });
    }
    let timeout = Duration::from_secs(5);
    let hub = RuntimeControlHub::new(timeout).unwrap();
    let control = RuntimeControlClient::new(1, timeout)
        .unwrap()
        .with_stream(hub.clone());
    let automatic = prepared_tick
        || matches!(
            outcome,
            Outcome::RecoverOnReconnect | Outcome::RecoverOnDeadline | Outcome::RecoverOnTick
        );
    let node = shared_node_with_control(&temp, &backend, &spec, false, Arc::new(control.clone()));
    let node = if prepared_tick {
        // Use the production activity check, including its Running requirement.
        *backend.execd_readiness.lock().unwrap() = Some(Arc::new(
            adxlet::readiness::ExecdReadiness::with_client(
                Arc::new(Backend::default()),
                control.clone(),
                timeout,
                timeout,
                timeout,
            )
            .unwrap(),
        ));
        node.with_health_check(Some(if outcome == Outcome::EnvdOnTick { 3 } else { 1 }))
            .unwrap()
    } else {
        node
    };
    let node = if automatic || observe_health {
        node.with_runtime_control(control).unwrap()
    } else {
        node
    };
    let handle = node.environment(spec, assignment).unwrap();
    let source = handle.create().await.unwrap().record;
    let mut status = RuntimeStatus {
        supports_source_ip_control: false,
        identity: RuntimeControlClient::identity(&source),
        revision: 1,
        phase: RuntimePhase::Running,
        failure: None,
        termination: None,
        checkpoint: None,
        requested_checkpoint: None,
        requested_checkpoint_deadline_unix_millis: None,
        active_requests: 0,
        active_commands: 0,
        activity_revision: 1,
        required_services: Default::default(),
    };
    if outcome == Outcome::EnvdOnTick {
        status.required_services.insert(
            "envd".into(),
            adx_core::runtime::RequiredServiceStatus {
                phase: adx_core::runtime::RequiredServicePhase::Ready,
                version: Some("0.9.0".into()),
                error: None,
            },
        );
    }
    let token = "ab".repeat(32);
    hub.expect(&status.identity, token_hash(&token)).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { hub.serve(listener).await.unwrap() });
    let connect = |status: &RuntimeStatus| {
        let hello = pb::RuntimeHello {
            token: token.clone(),
            status_json: serde_json::to_vec(status).unwrap(),
        };
        let address = address.clone();
        async move {
            let mut client =
                pb::runtime_control_service_client::RuntimeControlServiceClient::connect(address)
                    .await
                    .unwrap();
            let (send, receive) = tokio::sync::mpsc::channel(8);
            send.send(pb::RuntimeEvent {
                event: Some(pb::runtime_event::Event::Hello(hello)),
            })
            .await
            .unwrap();
            let commands = client
                .open_control(tokio_stream::wrappers::ReceiverStream::new(receive))
                .await
                .unwrap()
                .into_inner();
            (send, commands)
        }
    };
    let (mut send, mut commands) = connect(&status).await;
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot".into(),
        expected_revision: source.revision,
        names: vec![],
        timeout_seconds: if prepared_tick { 2 } else { 30 },
    };
    // After status recovers, replay the original request and release its slot.
    let retry = (outcome == Outcome::Unknown).then_some(Outcome::NotAccepted);
    let initial = if automatic || late_failure {
        Outcome::Unknown
    } else if observe_health {
        Outcome::RollbackFailed
    } else {
        outcome
    };
    for (attempt, outcome) in std::iter::once(initial).chain(retry).enumerate() {
        let snapshot = handle.snapshot(request.clone());
        tokio::pin!(snapshot);
        let mut prepares = 0;
        let mut aborts = 0;
        let error = loop {
            let cmd = tokio::select! {
                result = &mut snapshot => break result.unwrap_err(),
                cmd = commands.message() => cmd.unwrap().unwrap(),
            };
            let mut reply = pb::RuntimeReply {
                request_id: cmd.request_id,
                ..Default::default()
            };
            match serde_json::from_slice(&cmd.operation_json).unwrap() {
                ControlOperation::Status => {
                    if outcome == Outcome::Unknown && prepares > 0 {
                        reply.error_code = "UNAVAILABLE".into();
                    }
                }
                ControlOperation::Prepare(op) => {
                    prepares += 1;
                    assert_eq!(op.expected_revision, status.revision);
                    if prepared_tick {
                        // Execd accepted the request but the reply was lost.
                        tokio::time::pause();
                        tokio::time::advance(Duration::from_secs(request.timeout_seconds)).await;
                        tokio::time::resume();
                        continue;
                    }
                    if outcome == Outcome::Reconnected {
                        // Replace the stream before either fenced attempt is accepted.
                        (send, commands) = connect(&status).await;
                        if prepares == 2 {
                            // Retries share the original deadline. Exhaust it after
                            // two replacements without waiting for wall time.
                            tokio::time::pause();
                            tokio::time::advance(Duration::from_secs(request.timeout_seconds))
                                .await;
                            tokio::time::resume();
                        }
                        continue;
                    }
                    if outcome != Outcome::RolledBack {
                        reply.error_code = "CONFLICT".into();
                    }
                    if !matches!(outcome, Outcome::NotAccepted | Outcome::Unknown) {
                        status.revision += 1;
                        let phase = if outcome == Outcome::RolledBack {
                            CheckpointPhase::Failed
                        } else {
                            status.phase = RuntimePhase::Prepared;
                            CheckpointPhase::Prepared
                        };
                        status.checkpoint = Some(CheckpointStatus {
                            operation_id: if outcome == Outcome::OtherPrepared {
                                "other".into()
                            } else {
                                op.operation_id
                            },
                            phase,
                            error: None,
                        });
                    }
                }
                ControlOperation::Abort(op) => {
                    aborts += 1;
                    assert!(op.abort_deadline_unix_millis.is_some());
                    assert_eq!(op.operation_id, "snapshot");
                    assert_eq!(op.expected_revision, status.revision);
                    if status.phase != RuntimePhase::Prepared {
                        reply.error_code = "CONFLICT".into();
                    } else {
                        status.revision += 1;
                        let failed = outcome == Outcome::RollbackFailed;
                        status.phase = if failed {
                            RuntimePhase::Failed
                        } else {
                            RuntimePhase::Running
                        };
                        status.checkpoint.as_mut().unwrap().phase = if failed {
                            CheckpointPhase::Failed
                        } else {
                            CheckpointPhase::Aborted
                        };
                        if outcome == Outcome::LostAbort {
                            reply.error_code = "CONFLICT".into();
                        }
                    }
                }
                other => panic!("unexpected command {other:?}"),
            }
            reply.status_json = serde_json::to_vec(&status).unwrap();
            send.send(pb::RuntimeEvent {
                event: Some(pb::runtime_event::Event::Reply(reply)),
            })
            .await
            .unwrap();
        };
        let pending = matches!(outcome, Outcome::Unknown | Outcome::OtherPrepared);
        assert_eq!(
            prepares,
            if outcome == Outcome::Reconnected {
                2
            } else {
                1
            }
        );
        match outcome {
            Outcome::RolledBack => {
                assert!(matches!(error, Error::Unavailable(s) if s.contains("preparation")))
            }
            Outcome::Reconnected => {
                assert_eq!(status.phase, RuntimePhase::Running);
                assert!(status.checkpoint.is_none());
                assert!(matches!(error, Error::Unavailable(s) if s.contains("deadline")))
            }
            _ if pending => {
                assert!(matches!(error, Error::Unavailable(s) if s.contains("unconfirmed")))
            }
            _ => assert_eq!(error, Error::Conflict),
        }
        let pending = pending && !late_failure;
        if late_failure {
            status.revision += 1;
            status.phase = RuntimePhase::Failed;
            send.send(pb::RuntimeEvent {
                event: Some(pb::runtime_event::Event::StatusJson(
                    serde_json::to_vec(&status).unwrap(),
                )),
            })
            .await
            .unwrap();
        }
        let after = if observe_health {
            // Wait for the health observer's commit, without driving the controller.
            wait_for_commit(&backend, |record| record.state == EnvironmentState::Failed).await
        } else if automatic {
            backend.committed_records.lock().unwrap()["environment"].clone()
        } else {
            handle.sync().await.unwrap().record
        };
        assert_eq!(
            aborts,
            usize::from(matches!(
                outcome,
                Outcome::Prepared | Outcome::LostAbort | Outcome::RollbackFailed
            ))
        );
        if observe_health {
            assert!(!after.resources_held);
            assert!(
                after.restart_pending,
                "snapshot bypassed the restart policy"
            );
            let interruption = after
                .observation
                .as_ref()
                .unwrap()
                .interruption
                .as_ref()
                .unwrap();
            assert_eq!(
                interruption.evidence_source,
                adx_core::observation::EvidenceSource::Control
            );
        } else {
            assert_eq!(after.state, EnvironmentState::Running, "{outcome:?}");
            assert_eq!(after.runtime, source.runtime);
            assert!(after.resources_held);
            assert_eq!(
                after.revision,
                source.revision + attempt as u64 + if pending { 1 } else { 2 }
            );
        }
        assert_eq!(after.execution_artifacts.len(), usize::from(pending));
        assert_eq!(
            after
                .observation
                .as_ref()
                .is_some_and(|o| o.capture.is_some()),
            pending
        );
        assert_eq!(
            std::fs::read_dir(temp.path()).unwrap().count(),
            usize::from(pending)
        );
        if pending && !automatic {
            let competing = SnapshotRequest {
                operation_id: "other-snapshot".into(),
                expected_revision: after.revision,
                ..request.clone()
            };
            assert_eq!(
                handle.snapshot(competing).await.unwrap_err(),
                Error::Conflict
            );
        }
        assert!(backend.snapshots.lock().unwrap().is_empty());
        let events = backend.events.lock().unwrap().clone();
        assert!(!events.iter().any(|e| e == "checkpoint-running"));
        for event in ["remove", "retire"] {
            assert_eq!(
                events.iter().filter(|e| *e == event).count(),
                usize::from(observe_health),
                "{event}: {outcome:?}"
            );
        }
    }
    if automatic {
        // Wait for the sink to observe release before issuing any more user operations.
        if prepared_tick || outcome == Outcome::RecoverOnReconnect {
            status.revision += 1;
            status.phase = RuntimePhase::Prepared;
            status.checkpoint = Some(CheckpointStatus {
                operation_id: request.operation_id.clone(),
                phase: CheckpointPhase::Prepared,
                error: None,
            });
            if outcome == Outcome::ProbeOnTick(CheckpointPhase::Failed) {
                // Execd rolled back locally after Prepare failed.
                status.phase = RuntimePhase::Initializing;
                status.checkpoint.as_mut().unwrap().phase = CheckpointPhase::Failed;
            }
            if !prepared_tick {
                (send, commands) = connect(&status).await;
            }
        } else if outcome == Outcome::RecoverOnDeadline {
            *backend.unavailable_commit.lock().unwrap() = true;
            // No new stream event. Trigger the controller's first retry deadline.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::time::resume();
        }
        backend
            .declare_running_inputs
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let recovered = async {
            if prepared_tick || outcome == Outcome::RecoverOnTick {
                let tick = handle.tick().await;
                if outcome.waits_for_recovery() {
                    assert!(
                        matches!(tick, Err(Error::Unavailable(reason)) if reason.contains("rollback unconfirmed"))
                    );
                } else {
                    tick.unwrap();
                }
                assert_eq!(
                    backend.committed_records.lock().unwrap()["environment"].state,
                    EnvironmentState::Running,
                    "{outcome:?}"
                );
            }
            if outcome == Outcome::RecoverOnDeadline {
                // The first commit fails after local release. Only the commit
                // may repeat, without another abort or revision increment.
                backend.commit_unavailable.notified().await;
                *backend.unavailable_commit.lock().unwrap() = false;
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(2)).await;
                tokio::time::resume();
            }
            wait_for_commit(&backend, |record| record.revision > source.revision + 1).await
        };
        let follow_up = async {
            let record = recovered.await;
            assert_eq!(record.revision, source.revision + 2);
            assert_eq!(record.runtime, source.runtime);
            assert_eq!(record.state, EnvironmentState::Running);
            assert!(record.resources_held && record.execution_artifacts.is_empty());
            assert!(record
                .observation
                .as_ref()
                .is_none_or(|o| o.capture.is_none()));
            assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
            let saved = handle
                .snapshot(SnapshotRequest {
                    operation_id: "new-snapshot".into(),
                    expected_revision: record.revision,
                    ..request.clone()
                })
                .await
                .unwrap();
            assert_eq!(saved.environment.record.runtime, source.runtime);
            let paused = handle
                .pause(pause(saved.environment.record.revision))
                .await
                .unwrap();
            assert_eq!(paused.record.state, EnvironmentState::Paused);
        };
        drive_recovery(&backend, outcome, status, send, commands, follow_up).await;
    }
    server.abort();
}

async fn wait_for_commit(
    backend: &Backend,
    ready: impl Fn(&EnvironmentRecord) -> bool,
) -> EnvironmentRecord {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            backend.committed.notified().await;
            let record = backend.committed_records.lock().unwrap()["environment"].clone();
            if ready(&record) {
                return record;
            }
        }
    })
    .await
    .expect("expected environment state was not committed")
}

async fn drive_recovery(
    backend: &Backend,
    outcome: Outcome,
    mut status: RuntimeStatus,
    send: tokio::sync::mpsc::Sender<pb::RuntimeEvent>,
    mut commands: tonic::Streaming<pb::RuntimeCommand>,
    follow_up: impl Future<Output = ()>,
) {
    tokio::pin!(follow_up);
    let mut prepared = Vec::new();
    let mut aborted = 0;
    let mut status_requests = 0;
    loop {
        let cmd = tokio::select! {
            () = &mut follow_up => break,
            _ = backend.checkpoint_entered.notified(), if prepared.len() == 1 => {
                status.revision += 1;
                status.phase = RuntimePhase::Running;
                status.checkpoint.as_mut().unwrap().phase = CheckpointPhase::Resumed;
                send.send(pb::RuntimeEvent {
                    event: Some(pb::runtime_event::Event::StatusJson(serde_json::to_vec(&status).unwrap())),
                }).await.unwrap();
                continue;
            }
            // A successful Pause retires its control stream before committing.
            Ok(Some(cmd)) = commands.message(), if prepared.len() < 2 => cmd,
        };
        match serde_json::from_slice(&cmd.operation_json).unwrap() {
            ControlOperation::Status => {
                status_requests += 1;
                if let Outcome::ProbeOnTick(phase) = outcome {
                    // Keep the probe pending for the health sample. The next
                    // reconciliation sees readiness succeed on this execution.
                    if status_requests == 2 || status_requests == 3 {
                        assert_eq!(status.phase, RuntimePhase::Initializing);
                        assert_eq!(status.checkpoint.as_ref().unwrap().phase, phase);
                        if status_requests == 3 {
                            status.revision += 1;
                            status.phase = RuntimePhase::Running;
                        }
                    }
                }
                if outcome == Outcome::PreparingOnTick && status_requests <= 3 {
                    // Both rollback and readiness see an active preparation.
                    // The next reconciliation can finally abort it.
                    if status_requests < 3 {
                        status.phase = RuntimePhase::Preparing;
                        status.checkpoint.as_mut().unwrap().phase = CheckpointPhase::Preparing;
                    } else {
                        status.revision += 1;
                        status.phase = RuntimePhase::Prepared;
                        status.checkpoint.as_mut().unwrap().phase = CheckpointPhase::Prepared;
                    }
                }
            }
            ControlOperation::Abort(op) => {
                assert_eq!(op.operation_id, "snapshot");
                assert_eq!(op.expected_revision, status.revision);
                aborted += 1;
                status.revision += 1;
                status.phase = if outcome == Outcome::ProbeOnTick(CheckpointPhase::Aborted) {
                    RuntimePhase::Initializing
                } else {
                    RuntimePhase::Running
                };
                status.checkpoint.as_mut().unwrap().phase = CheckpointPhase::Aborted;
            }
            ControlOperation::Prepare(op) => {
                prepared.push(op.operation_id.clone());
                status.revision += 1;
                status.phase = RuntimePhase::Prepared;
                status.checkpoint = Some(CheckpointStatus {
                    operation_id: op.operation_id,
                    phase: CheckpointPhase::Prepared,
                    error: None,
                });
            }
            other => panic!("unexpected command {other:?}"),
        }
        send.send(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
                request_id: cmd.request_id,
                status_json: serde_json::to_vec(&status).unwrap(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    }
    // One fresh status for rollback and one for each subsequent Prepare.
    let prepared_tick = outcome.prepared_tick();
    assert_eq!(
        status_requests,
        3 + usize::from(prepared_tick) + usize::from(outcome.waits_for_recovery())
    );
    assert_eq!(prepared, ["new-snapshot", "pause-a"]);
    assert_eq!(
        aborted,
        usize::from(
            (prepared_tick && outcome != Outcome::ProbeOnTick(CheckpointPhase::Failed))
                || outcome == Outcome::RecoverOnReconnect
        )
    );
}
