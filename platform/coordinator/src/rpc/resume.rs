//! One durable on-demand restore path for public resume and Ingress demand.
use super::*;
use crate::storage::ResumeAdmission;

#[derive(Debug)]
enum ResumeDrive {
    Running(Box<pb::GetEnvironmentResponse>),
    Idle,
}

impl CoordinatorRpc {
    fn resume_lock(&self, id: &str) -> Result<Arc<Mutex<()>>> {
        let mut locks = self
            .0
            .resume_locks
            .lock()
            .map_err(|_| Error::Unavailable("resume registry unavailable".into()))?;
        locks.retain(|_, lock| lock.strong_count() > 0);
        Ok(match locks.get(id).and_then(std::sync::Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(Mutex::new(()));
                locks.insert(id.into(), Arc::downgrade(&lock));
                lock
            }
        })
    }
    pub(super) async fn retire_dormant(
        &self,
        request: pb::GetEnvironmentRequest,
    ) -> std::result::Result<pb::EnvironmentResult, Status> {
        let mut state = self.0.state.lock().await;
        state.recover_authoritative_state().await.map_err(status)?;
        let stored = state
            .session
            .get(&request.environment_id)
            .await
            .map_err(status)?;
        tenant(request.caller.as_ref(), &stored.spec.tenant_id)?;
        state.needs_recovery = true;
        // A lost retirement reply must not requeue the removed durable record
        // as an in-memory creation that has not reached Redis yet.
        state.specs.remove(&request.environment_id);
        let deleted = state
            .session
            .retire_dormant(&stored)
            .await
            .map_err(status)?;
        if let Some(snapshot) = &stored.spec.snapshot_id {
            state
                .session
                .release_snapshot(
                    snapshot,
                    adx_core::snapshots::Reference::Restore {
                        environment_id: stored.spec.id.clone(),
                    },
                )
                .await
                .map_err(status)?;
        }
        state
            .scheduler
            .retire_claim(&request.environment_id)
            .map_err(status)?;
        state
            .scheduler
            .forget_deleted(&request.environment_id)
            .map_err(status)?;
        state.environments.remove(&request.environment_id);
        state.specs.remove(&request.environment_id);
        state.needs_recovery = false;
        self.0.changed.notify_waiters();
        Ok(pb::EnvironmentResult {
            newly_created: false,
            record: Some(deleted.try_into().map_err(status)?),
            durability: pb::Durability::Published as i32,
            ..Default::default()
        })
    }
    pub async fn expire_dormant(&self) -> Result<usize> {
        let mut state = self.0.state.lock().await;
        state.recover_authoritative_state().await?;
        let now = recovery::now()?;
        let candidates = state
            .environments
            .values()
            .filter(|s| {
                s.invalidated
                    && s.result.as_ref().is_some_and(|r| {
                        r.state == EnvironmentState::Paused
                            && r.checkpoint.as_ref().is_some_and(|cp| cp.expired(now))
                    })
            })
            .take(16)
            .cloned()
            .collect::<Vec<_>>();
        let mut completed = 0;
        for stored in candidates {
            state.needs_recovery = true;
            state.specs.remove(&stored.spec.id);
            match state.session.retire_dormant(&stored).await {
                Ok(_) => {
                    if let Some(snapshot) = &stored.spec.snapshot_id {
                        state
                            .session
                            .release_snapshot(
                                snapshot,
                                adx_core::snapshots::Reference::Restore {
                                    environment_id: stored.spec.id.clone(),
                                },
                            )
                            .await?;
                    }
                    state.scheduler.retire_claim(&stored.spec.id)?;
                    state.scheduler.forget_deleted(&stored.spec.id)?;
                    state.environments.remove(&stored.spec.id);
                    state.specs.remove(&stored.spec.id);
                    state.needs_recovery = false;
                    completed += 1;
                }
                Err(Error::Conflict | Error::NotFound) => (),
                Err(error) => return Err(error),
            }
        }
        Ok(completed)
    }
    pub(super) async fn ensure_running(
        &self,
        request: pb::EnsureRunningRequest,
    ) -> std::result::Result<pb::GetEnvironmentResponse, Status> {
        let seconds = if request.timeout_seconds == 0 {
            300
        } else {
            request.timeout_seconds
        };
        if seconds > 3600 {
            return Err(Status::invalid_argument(
                "resume timeout exceeds 3600 seconds",
            ));
        }
        let lock = self.resume_lock(&request.environment_id).map_err(status)?;
        // Keep the restore payload off the caller's poll frame: background
        // recovery also drives this path on the default Tokio test/thread stack.
        tokio::time::timeout(
            Duration::from_secs(seconds),
            Box::pin(async {
                let _guard = lock.lock().await;
                loop {
                    let waiting_for_upgrade = {
                        let mut state = self.0.state.lock().await;
                        state.recover_authoritative_state().await.map_err(status)?;
                        let stored = state
                            .session
                            .get(&request.environment_id)
                            .await
                            .map_err(status)?;
                        tenant(request.caller.as_ref(), &stored.spec.tenant_id)?;
                        // A cancelled/ambiguous CAS must reload. A known read-only
                        // upgrade fence must not poison the scheduler health gate.
                        state.needs_recovery = true;
                        let admission = state
                            .session
                            .admit_resume(
                                &request.environment_id,
                                recovery::now().map_err(status)?,
                                &request.expected_runtime_id,
                                request.run_timeout_seconds,
                            )
                            .await
                            .map_err(status)?;
                        state.needs_recovery = false;
                        match admission {
                            ResumeAdmission::Idle => {
                                return Err(Status::aborted("resume intent disappeared"))
                            }
                            ResumeAdmission::Upgrading => true,
                            ResumeAdmission::Running(stored) => {
                                let node = state
                                    .nodes
                                    .get(&stored.assignment.node_id)
                                    .ok_or_else(|| Status::unavailable("owner node missing"))?;
                                return Ok(pb::GetEnvironmentResponse {
                                    record: Some((&stored).try_into().map_err(status)?),
                                    node_address: node.address.clone(),
                                    relay_address: node.proxy_address.clone(),
                                });
                            }
                            ResumeAdmission::Demanded(stored) => {
                                state.remember_environment(stored);
                                false
                            }
                        }
                    };
                    if !waiting_for_upgrade {
                        break;
                    }
                    // Never hold the state mutex while migration/rollback needs it.
                    // Polling also covers durable task updates without a notification;
                    // the single outer deadline bounds every wait and lock acquisition.
                    tokio::select! {
                        _ = self.0.changed.notified() => {},
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {},
                    }
                }
                match self.drive_resume(&request.environment_id).await? {
                    ResumeDrive::Running(response) => Ok(*response),
                    ResumeDrive::Idle => Err(Status::aborted("resume intent disappeared")),
                }
            }),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded("resume remains pending; retry the same Environment")
        })?
    }

    async fn drive_resume(&self, id: &str) -> std::result::Result<ResumeDrive, Status> {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let mut waiting_for_volume = false;
            let work = {
                let mut state = self.0.state.lock().await;
                state.recover_authoritative_state().await.map_err(status)?;
                state.healthy().map_err(status)?;
                let coordinator_epoch = state.session.epoch();
                let mut stored = state.session.get(id).await.map_err(status)?;
                if stored.resume.is_none() {
                    state.remember_environment(stored.clone());
                    if !stored.invalidated
                        && stored.result.as_ref().is_some_and(|record| {
                            record.state == EnvironmentState::Running
                                && record.resources_held
                                && record.runtime.ip.is_some()
                                && !record.restart_pending
                        })
                    {
                        let node = state
                            .nodes
                            .get(&stored.assignment.node_id)
                            .ok_or_else(|| Status::unavailable("owner node missing"))?;
                        return Ok(ResumeDrive::Running(Box::new(pb::GetEnvironmentResponse {
                            record: Some((&stored).try_into().map_err(status)?),
                            node_address: node.address.clone(),
                            relay_address: node.proxy_address.clone(),
                        })));
                    }
                    return Ok(ResumeDrive::Idle);
                }
                if stored.resume.is_some() {
                    let was_rejected = stored.resume.as_ref().is_some_and(|r| r.local_rejected);
                    state.needs_recovery = true;
                    let admission = state
                        .session
                        .admit_existing_resume(id, recovery::now().map_err(status)?)
                        .await
                        .map_err(status)?;
                    state.needs_recovery = false;
                    stored = match admission {
                        ResumeAdmission::Idle => return Ok(ResumeDrive::Idle),
                        ResumeAdmission::Demanded(stored) | ResumeAdmission::Running(stored) => {
                            stored
                        }
                        ResumeAdmission::Upgrading => {
                            drop(state);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    if was_rejected && !stored.resume.as_ref().is_some_and(|r| r.local_rejected) {
                        state.scheduler.cancel_pending(id);
                    }
                }
                state.remember_environment(stored.clone());
                state.needs_recovery = false;
                if stored
                    .resume_point(recovery::now().map_err(status)?)
                    .is_some()
                {
                    // Only an absent execution or a definitive admission rejection
                    // permits transfer. An ambiguous RPC never enters this branch.
                    let domains = self.volume_domains(&state).map_err(status)?;
                    state
                        .prepare_volumes(&stored.spec, &domains)
                        .await
                        .map_err(status)?;
                    let point = stored
                        .result
                        .as_ref()
                        .and_then(|record| {
                            record
                                .checkpoint
                                .as_ref()
                                .or(record.snapshot_source.as_ref())
                        })
                        .ok_or_else(|| Status::failed_precondition("resume checkpoint missing"))?;
                    let point = state.session.ordinary_recovery_point(&stored.spec, point);
                    let excluded = stored
                        .resume
                        .as_ref()
                        .map(|intent| intent.rejected_nodes.clone())
                        .unwrap_or_default();
                    let source_id = &stored.assignment.node_id;
                    let source_available = stored.invalidated
                        && state.nodes.get(source_id).is_some_and(|node| {
                            node.node.available
                                && !node.scheduling_paused
                                && node.session.as_ref().is_some_and(|session| {
                                    state
                                        .live_claimant(
                                            source_id,
                                            &session.id,
                                            self.0.heartbeat_timeout,
                                        )
                                        .is_ok()
                                })
                                && state
                                    .live
                                    .get(source_id)
                                    .is_some_and(|live| !live.report.reconciling)
                                && crate::storage::validate_checkpoint_target(
                                    &stored.spec,
                                    &point,
                                    node,
                                )
                                .is_ok()
                        });
                    let spec = recovery::checkpoint_resume_spec(
                        &stored,
                        &point,
                        &excluded,
                        source_available,
                    )
                    .map_err(status)?;
                    if state
                        .scheduler
                        .requests
                        .get(id)
                        .is_none_or(|(_, queued)| queued != &spec)
                    {
                        state.scheduler.retire_claim(id).map_err(status)?;
                        state.scheduler.submit_recovery(spec).map_err(status)?;
                    }
                    for _ in 0..state.scheduler.shards.len() {
                        state.drive().await.map_err(status)?;
                    }
                    stored = state.session.get(id).await.map_err(status)?;
                    state.remember_environment(stored.clone());
                }
                if stored.resume.is_none()
                    && (stored.invalidated
                        || stored.result.as_ref().is_none_or(|record| {
                            record.state != EnvironmentState::Running
                                || !record.resources_held
                                || record.runtime.ip.is_none()
                                || record.restart_pending
                        }))
                {
                    return Ok(ResumeDrive::Idle);
                }
                let record = stored
                    .result
                    .clone()
                    .ok_or_else(|| Status::failed_precondition("execution is not resumable"))?;
                if record.state == EnvironmentState::Paused && !stored.resources_held() {
                    let domains = self.volume_domains(&state).map_err(status)?;
                    state
                        .prepare_volumes(&stored.spec, &domains)
                        .await
                        .map_err(status)?;
                    waiting_for_volume = state
                        .scheduler
                        .volume_placement
                        .get(id)
                        .is_some_and(|placement| placement.waiting_for.is_some());
                }
                if !matches!(
                    record.state,
                    EnvironmentState::Running | EnvironmentState::Paused
                ) {
                    return Err(Status::failed_precondition("execution is not resumable"));
                }
                let node = state
                    .nodes
                    .get(&stored.assignment.node_id)
                    .cloned()
                    .ok_or_else(|| Status::unavailable("owner node missing"))?;
                if record.state == EnvironmentState::Running
                    && stored.resume.is_none()
                    && !stored.invalidated
                {
                    return Ok(ResumeDrive::Running(Box::new(pb::GetEnvironmentResponse {
                        record: Some((&stored).try_into().map_err(status)?),
                        node_address: node.address,
                        relay_address: node.proxy_address,
                    })));
                }
                if stored.invalidated
                    && record
                        .checkpoint
                        .as_ref()
                        .is_some_and(|cp| cp.artifact.storage == "local")
                {
                    return Err(Status::failed_precondition(
                        "local restore point is unavailable on another node",
                    ));
                }
                let resume_allowed = !node.scheduling_paused && node.process_maintenance.is_none()
                    || state
                        .session
                        .upgrade_task()
                        .await
                        .map_err(status)?
                        .is_some_and(|task| task.allows_drain_resume(&node));
                let available = resume_allowed
                    && state.live.get(&node.node.id).is_some_and(|live| {
                        live.inspected
                            && !live.expired
                            && !live.report.reconciling
                            && live.last_seen.elapsed() < self.0.heartbeat_timeout
                    })
                    && node.session.as_ref().is_some_and(|s| s.routable);
                if available
                    && !stored.invalidated
                    && !stored.resume.as_ref().is_some_and(|r| r.local_rejected)
                    && !waiting_for_volume
                {
                    Some((stored, node, record, coordinator_epoch))
                } else {
                    None
                }
            };
            let Some((stored, node, record, coordinator_epoch)) = work else {
                if waiting_for_volume {
                    changed.await;
                } else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                continue;
            };
            let intent = stored.resume.clone().ok_or_else(|| {
                Status::failed_precondition("resume intent completed without a running execution")
            })?;
            let session = node
                .session
                .as_ref()
                .ok_or_else(|| Status::unavailable("node session missing"))?
                .id
                .clone();
            let endpoint = self
                .0
                .node_tls
                .endpoint(&node.address)
                .map_err(|_| Status::unavailable("invalid resume owner endpoint"))?
                .connect_timeout(self.0.timeout)
                .timeout(self.0.timeout);
            let channel = match endpoint.connect().await {
                Ok(channel) => channel,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let mut client =
                pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel));
            let transferred = stored.recovery.as_ref().is_some_and(|r| r.pending);
            let result = if transferred {
                client
                    .recover_environment(pb::RecoverEnvironmentRequest {
                        run_timeout_seconds: intent.run_timeout_seconds,
                        record: Some(record.try_into().map_err(status)?),
                        node_session_id: session.clone(),
                        coordinator_epoch,
                    })
                    .await
            } else {
                client
                    .ensure_environment_running(pb::EnsureEnvironmentRunningRequest {
                        run_timeout_seconds: intent.run_timeout_seconds,
                        assignment: Some(stored.assignment.clone().try_into().map_err(status)?),
                        operation_id: intent.operation_id.clone(),
                        node_session_id: session.clone(),
                        expected_revision: None,
                        coordinator_epoch,
                    })
                    .await
            };
            match result {
                Ok(result) => {
                    let result = result.into_inner();
                    if result.durability != pb::Durability::Published as i32 {
                        return Err(Status::unavailable("resume publication pending"));
                    }
                    let restored: EnvironmentRecord = result
                        .record
                        .ok_or_else(|| Status::data_loss("resume result missing"))?
                        .try_into()
                        .map_err(status)?;
                    self.commit(restored, session).await.map_err(status)?;
                }
                Err(error)
                    if matches!(
                        adx_protocol::dependency_status(error.clone()),
                        Error::VolumeBusy(_)
                    ) =>
                {
                    // A competing claimant won after the preflight. Keep the
                    // existing owner and recheck the same Volume wait condition.
                    continue;
                }
                Err(error)
                    if matches!(
                        error.code(),
                        tonic::Code::ResourceExhausted | tonic::Code::NotFound
                    ) =>
                {
                    let mut state = self.0.state.lock().await;
                    state.needs_recovery = true;
                    let rejected = state
                        .session
                        .reject_local_resume(
                            &stored.assignment,
                            &intent.operation_id,
                            recovery::now().map_err(status)?,
                        )
                        .await
                        .map_err(status)?;
                    state.remember_environment(rejected.clone());
                    state.needs_recovery = false;
                    if rejected
                        .result
                        .as_ref()
                        .and_then(|r| r.checkpoint.as_ref().or(r.snapshot_source.as_ref()))
                        .is_some_and(|cp| cp.artifact.storage == "local")
                    {
                        return Err(error);
                    }
                }
                // An owner RPC has a shorter budget than the whole restore.
                // Keep waiting on that owner after an ambiguous transport or
                // publication result; the caller's outer deadline bounds this loop.
                Err(error)
                    if matches!(
                        error.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Cancelled
                            | tonic::Code::Unknown
                    ) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn resume_pending(&self) -> Result<usize> {
        let pending = {
            let mut state = self.0.state.lock().await;
            state.recover_authoritative_state().await?;
            state.healthy()?;
            let cursor = state.resume_cursor.clone().unwrap_or_default();
            let pending = state
                .environments
                .values()
                .filter(|e| e.spec.id > cursor)
                .chain(state.environments.values().filter(|e| e.spec.id <= cursor))
                .filter(|e| e.resume.is_some())
                .take(16)
                .cloned()
                .collect::<Vec<_>>();
            state.resume_cursor = pending.last().map(|e| e.spec.id.clone());
            pending
        };
        let mut count = 0;
        for stored in pending {
            let lock = self.resume_lock(&stored.spec.id)?;
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                Box::pin(async {
                    let _guard = lock.lock().await;
                    self.drive_resume(&stored.spec.id).await
                }),
            )
            .await;
            if matches!(result, Ok(Ok(ResumeDrive::Running(_)))) {
                count += 1;
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (
        crate::rpc::cancellation_test_redis::Redis,
        Session,
        CoordinatorRpc,
    ) {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"resume", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
            "priority":0, "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        session
            .register_session(
                Node {
                    id: "node".into(),
                    capacity: spec.resources,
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
        let stored = session
            .reserve(
                spec,
                adx_core::Assignment {
                    environment_id: "resume".into(),
                    node_id: "node".into(),
                    shard_id: 0,
                    generation: 1,
                    devices: vec![],
                },
            )
            .await
            .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Paused;
        record.revision = 1;
        record.resources_held = false;
        record.checkpoint = Some(adx_core::RestorePoint {
            id: "point".into(),
            source_runtime_id: "resume-1".into(),
            artifact: adx_core::CheckpointArtifact {
                storage: "local".into(),
                scope: String::new(),
                location: "point".into(),
                size_bytes: 1,
            },
            expires_at_unix_seconds: None,
            recovery_profile: Default::default(),
            origin: None,
        });
        session.commit(record).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        (redis, session, rpc)
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_drive_without_intent_exits_immediately() {
        let (_redis, session, rpc) = fixture().await;
        let result =
            tokio::time::timeout(Duration::from_millis(100), rpc.drive_resume("resume")).await;
        assert!(
            matches!(result, Ok(Ok(ResumeDrive::Idle))),
            "absent intent must exit Idle, not wait or fail: {result:?}"
        );
        assert!(session.get("resume").await.unwrap().resume.is_none());
        assert!(!rpc.0.state.lock().await.needs_recovery);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_pending_stale_scan_does_not_create_demand() {
        let (_redis, session, rpc) = fixture().await;
        {
            let mut state = rpc.0.state.lock().await;
            state.environments.get_mut("resume").unwrap().resume =
                Some(crate::storage::ResumeIntent {
                    operation_id: "stale".into(),
                    run_timeout_seconds: None,
                    local_rejected: false,
                    rejected_nodes: Default::default(),
                    retry_after_unix_seconds: 0,
                });
        }
        assert_eq!(rpc.resume_pending().await.unwrap(), 0);
        assert!(
            session.get("resume").await.unwrap().resume.is_none(),
            "background scan created a new wake"
        );
        assert!(!rpc.0.state.lock().await.needs_recovery);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_admission_reread_missing_intent_is_idle_but_new_intent_is_joined() {
        let (_redis, session, rpc) = fixture().await;
        let old = session.request_resume("resume", 1).await.unwrap();
        let mut paused = old.result.clone().unwrap();
        let mut running = paused.clone();
        running.revision += 1;
        running.state = EnvironmentState::Running;
        running.resources_held = true;
        running.runtime.ip = Some("10.0.0.2".parse().unwrap());
        running.runtime.id = "resume-1-r2".into();
        running.last_operation = Some(adx_core::CompletedOperation {
            id: old.resume.as_ref().unwrap().operation_id.clone(),
            kind: adx_core::LifecycleKind::Resume,
            expected_revision: paused.revision,
        });
        session.commit(running).await.unwrap();
        paused.revision += 2;
        // A completed wake followed by pause makes the old driver snapshot stale.
        session.commit(paused).await.unwrap();
        assert!(session.get("resume").await.unwrap().resume.is_none());
        assert!(matches!(
            session.admit_existing_resume("resume", 2).await.unwrap(),
            ResumeAdmission::Idle
        ));
        assert!(session.get("resume").await.unwrap().resume.is_none());
        let new = session.request_resume("resume", 3).await.unwrap();
        assert_ne!(new.resume, old.resume);
        match session.admit_existing_resume("resume", 4).await.unwrap() {
            ResumeAdmission::Demanded(joined) => assert_eq!(joined.resume, new.resume),
            _ => panic!("new legitimate demand must remain admitted"),
        }
        rpc.0.state.lock().await.remember_environment(new.clone());
        let mut running = new.result.clone().unwrap();
        running.revision += 1;
        running.state = EnvironmentState::Running;
        running.resources_held = true;
        running.runtime.ip = Some("10.0.0.2".parse().unwrap());
        running.runtime.id = "resume-1-r4".into();
        running.last_operation = Some(adx_core::CompletedOperation {
            id: new.resume.as_ref().unwrap().operation_id.clone(),
            kind: adx_core::LifecycleKind::Resume,
            expected_revision: new.result.as_ref().unwrap().revision,
        });
        session.commit(running).await.unwrap();
        assert!(matches!(
            rpc.drive_resume("resume").await.unwrap(),
            ResumeDrive::Running(_)
        ));
        // A restart recovery reload must also retain the legitimate idle result.
        rpc.0.state.lock().await.needs_recovery = true;
        assert!(matches!(
            rpc.drive_resume("resume").await.unwrap(),
            ResumeDrive::Running(_)
        ));
        assert!(!rpc.0.state.lock().await.needs_recovery);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_external_ensure_still_creates_demand() {
        let (_redis, session, rpc) = fixture().await;
        let result = rpc
            .ensure_running(pb::EnsureRunningRequest {
                environment_id: "resume".into(),
                timeout_seconds: 1,
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
                ..Default::default()
            })
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert!(session.get("resume").await.unwrap().resume.is_some());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn resume_pending_lock_wait_is_bounded_and_keeps_rotation() {
        let (_redis, session, rpc) = fixture().await;
        let demanded = session.request_resume("resume", 1).await.unwrap();
        rpc.0
            .state
            .lock()
            .await
            .remember_environment(demanded.clone());
        let lock = rpc.resume_lock("resume").unwrap();
        assert!(Arc::ptr_eq(&lock, &rpc.resume_lock("resume").unwrap()));
        let _guard = lock.lock().await;
        let count = tokio::time::timeout(Duration::from_secs(2), rpc.resume_pending())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(count, 0);
        let state = rpc.0.state.lock().await;
        assert_eq!(state.resume_cursor.as_deref(), Some("resume"));
        assert!(!state.needs_recovery);
        assert_eq!(session.get("resume").await.unwrap().resume, demanded.resume);
    }
}
