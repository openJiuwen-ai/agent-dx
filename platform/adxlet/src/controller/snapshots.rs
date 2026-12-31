use super::capture_inputs::CaptureInputs;
use super::*;
use crate::checkpoint::{SnapshotRequest, SnapshotResult};
use crate::CaptureFailure;
use adx_core::{
    runtime::RuntimePhase,
    snapshots::{snapshot_id, Snapshot, SnapshotState},
    LifecycleKind,
};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    path::PathBuf,
    time::Duration,
};
use tokio::time::Instant;

// Only a failed preparation can arm this work. A persisted reservation alone
// cannot distinguish that case from a lost backend capture reply.
#[derive(Clone, Copy)]
pub(super) enum SnapshotRollback {
    Confirm(Option<(u64, u64)>),
    Discard,
    Publish,
}

#[derive(Clone)]
enum PublicationStage {
    AwaitingReply(crate::CapturePolicy, Error),
    RejectionRecorded(Error),
    AwaitingResume(crate::CapturePolicy),
    Captured(crate::CapturePolicy),
    CaptureRecorded(CaptureInputs),
    ReadyToSeal(CaptureInputs),
    Sealed(CaptureInputs),
    HoldRecorded(CaptureInputs),
    CatalogPublished(CaptureInputs),
    Completed,
}

// Retained by the live owner across RPC failures. Persisted execution-artifact
// holds protect the files; restart recovery still retires an unsealed capture.
#[derive(Clone)]
pub(super) struct SnapshotPublication {
    pub(super) request: SnapshotRequest,
    snapshot: Snapshot,
    staged: PathBuf,
    stage: PublicationStage,
}

// A release published in the background can still answer the original caller.
// It no longer owns an artifact or blocks a new lifecycle operation.
pub(super) struct SnapshotRejection {
    revision: u64,
    request: SnapshotRequest,
    error: Error,
}

fn same_request(a: &SnapshotRequest, b: &SnapshotRequest) -> bool {
    a.operation_id == b.operation_id
        && a.expected_revision == b.expected_revision
        && a.mode == b.mode
        && a.kind == b.kind
        && a.names == b.names
}

impl SnapshotPublication {
    pub(super) fn awaiting_confirmation(&self) -> bool {
        matches!(
            self.stage,
            PublicationStage::AwaitingReply(..) | PublicationStage::AwaitingResume(_)
        )
    }
}

fn publication_jitter_ms(environment_id: &str, generation: u64) -> u64 {
    let mut hasher = DefaultHasher::new();
    environment_id.hash(&mut hasher);
    generation.hash(&mut hasher);
    hasher.finish() % 17
}

impl Controller {
    pub(super) fn finish_rejected_snapshot(&mut self) {
        self.snapshot_publication
            .take_if(|p| matches!(p.stage, PublicationStage::RejectionRecorded(_)));
    }

    async fn publish_snapshot_state(&mut self, deadline: Instant) -> Result<OperationResult> {
        let mut delay_ms = 10_u64;
        let jitter_ms =
            publication_jitter_ms(&self.record.spec.id, self.record.assignment.generation);
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Unavailable(
                    "snapshot state publication timed out".into(),
                ));
            }
            let result = tokio::time::timeout_at(deadline, self.sync())
                .await
                .map_err(|_| Error::Unavailable("snapshot state publication timed out".into()))??;
            if result.durability == Durability::Published {
                return Ok(result);
            }
            // Journaled is durable locally, but cannot authorize a reusable
            // snapshot. Republish the same record; never repeat capture or
            // advance its revision while waiting for Coordinator acceptance.
            let delay = Duration::from_millis(delay_ms + jitter_ms);
            tokio::time::sleep_until(deadline.min(Instant::now() + delay)).await;
            delay_ms = (delay_ms * 2).min(250);
        }
    }

    pub(super) async fn reconcile_snapshot_rollback(&mut self) -> Result<()> {
        let Some(rollback) = self.events.snapshot_rollback else {
            return Ok(());
        };
        if let SnapshotRollback::Confirm(_) = rollback {
            // A disconnected stream will wake this actor on Hello. Do not
            // hold its command queue waiting for a connection on every tick.
            if self.control_stream_disconnected() {
                return Err(Error::Unavailable(
                    "snapshot preparation rollback unconfirmed".into(),
                ));
            }
            let services = self.services.checkpoint.clone().ok_or(Error::Conflict)?;
            let (op, _, _) = self.capture_preparation.clone().ok_or(Error::Conflict)?;
            let observed = self.services.runtime_control.as_ref().and_then(|control| {
                let session = control.connected_session(&self.record)?;
                let status = control.pending_checkpoint(&self.record).ok()??;
                Some((session, status.revision))
            });
            self.events.snapshot_rollback = Some(SnapshotRollback::Confirm(observed));
            match services
                .cooperation
                .rollback_snapshot_prepare(
                    &self.record,
                    &op.id,
                    crate::checkpoint::abort_deadline(self.services.operation_timeout),
                )
                .await
            {
                // No backend writer was started. Release only the snapshot's
                // reservation. Runtime health owns failure and restart policy.
                Ok(RuntimePhase::Running | RuntimePhase::Failed) => (),
                _ => {
                    return Err(Error::Unavailable(
                        "snapshot preparation rollback unconfirmed".into(),
                    ))
                }
            }
            self.events.snapshot_rollback = Some(SnapshotRollback::Discard);
        }
        if matches!(
            self.events.snapshot_rollback,
            Some(SnapshotRollback::Discard)
        ) {
            let services = self.services.checkpoint.clone().ok_or(Error::Conflict)?;
            let (_, staged, _) = self.capture_preparation.clone().ok_or(Error::Conflict)?;
            self.discard_unstarted_capture(services.store.as_ref(), &staged)
                .await?;
            self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            self.durability = None;
            // Retry only the commit if publication fails after local release.
            self.events.snapshot_rollback = Some(SnapshotRollback::Publish);
        }
        self.sync().await?;
        self.events.snapshot_rollback = None;
        Ok(())
    }

    pub(super) async fn snapshot(&mut self, request: SnapshotRequest) -> Result<SnapshotResult> {
        let id = snapshot_id(
            &self.record.spec.tenant_id,
            &self.record.spec.id,
            &request.operation_id,
        )?;
        if self.record.state != EnvironmentState::Running
            || request.timeout_seconds == 0
            || request.timeout_seconds > 3600
        {
            return Err(Error::Conflict);
        }
        let deadline = Instant::now() + Duration::from_secs(request.timeout_seconds);
        // A snapshot may outlive runtime capture while publishing its artifact.
        // Keep accepted work visible to quiescing through the final commit.
        let _execution = self.services.execution(&self.record, "pause").await?;
        let services = self
            .services
            .checkpoint
            .clone()
            .ok_or_else(|| Error::Unavailable("checkpoint storage not configured".into()))?;
        let catalog = self
            .services
            .snapshots
            .clone()
            .ok_or_else(|| Error::Unavailable("snapshot catalog not configured".into()))?;
        if let Some(pending) = &self.snapshot_publication {
            let original = &pending.request;
            if pending.awaiting_confirmation()
                && original.operation_id != request.operation_id
                && request.expected_revision == self.record.revision
            {
                return Err(Error::Unavailable(
                    "prior capture outcome unconfirmed".into(),
                ));
            }
            if !same_request(original, &request) {
                return Err(Error::Conflict);
            }
            return self.finish_snapshot_publication(deadline).await;
        }
        if let Some(rejected) = &self.snapshot_rejection {
            if rejected.revision != self.record.revision {
                self.snapshot_rejection = None;
            } else if rejected.request.operation_id == request.operation_id {
                if !same_request(&rejected.request, &request) {
                    return Err(Error::Conflict);
                }
                let error = rejected.error.clone();
                self.snapshot_rejection = None;
                return Err(error);
            }
        }
        // Probe before stopping the source; creating a cluster snapshot needs Coordinator.
        match catalog.get(&id).await {
            Ok(snapshot) => {
                if snapshot.kind != request.kind
                    || snapshot.mode != request.mode
                    || snapshot.names != request.names
                    || !snapshot.matches_template(&self.record.spec)
                    || snapshot.state != SnapshotState::Ready
                    || snapshot.source_node_id != self.record.assignment.node_id
                {
                    return Err(Error::Conflict);
                }
                let environment = self.publish_snapshot_state(deadline).await?;
                return Ok(SnapshotResult {
                    snapshot,
                    environment,
                });
            }
            Err(Error::NotFound) => (),
            Err(error) => return Err(error),
        }
        self.replay_operation(
            &request.operation_id,
            request.expected_revision,
            LifecycleKind::Snapshot,
        )?;

        // Validate names before any lifecycle mutation.
        let mut snapshot = Snapshot::new_with_kind(
            request.kind,
            id.clone(),
            request.names.clone(),
            self.record.spec.clone(),
            self.record.assignment.node_id.clone(),
            self.record.runtime.id.clone(),
            adx_core::CheckpointArtifact {
                storage: "pending".into(),
                scope: String::new(),
                location: "pending".into(),
                size_bytes: 1,
            },
        )?;
        snapshot.mode = request.mode;
        snapshot.validate()?;
        let filesystem = request.mode == adx_core::checkpoint::CaptureMode::Filesystem;
        let policy = if filesystem {
            self.services
                .runtime
                .checkpoint_mode_supported(&self.record.spec.runtime_class, request.mode)
                .await?;
            crate::CapturePolicy::Independent
        } else {
            self.services
                .runtime
                .running_capture_policy(&self.record.spec.runtime_class, &self.record.runtime.id)
                .await?
        };
        snapshot.recovery_profile = tokio::time::timeout_at(
            deadline,
            self.capture_profile(
                adx_core::lifecycle::CheckpointStorage::Configured,
                request.mode,
            ),
        )
        .await
        .map_err(|_| Error::Unavailable("snapshot timed out preparing Execd".into()))??;
        // Capture directly for the reusable Snapshot. It never owns an anonymous restore point.
        let staged = self
            .capture_directory(
                &services,
                &request.operation_id,
                request.expected_revision,
                LifecycleKind::Snapshot,
                request.mode,
            )
            .await?;
        self.reserve_running_inputs(&policy, services.store.as_ref(), &staged, false)
            .await?;
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.publish_snapshot_state(deadline).await?;
        let prepared = async {
            let prepared = if filesystem {
                tokio::time::timeout_at(deadline, self.confirm_filesystem_source(true))
                    .await
                    .map_err(|_| Error::Unavailable("snapshot preparation timed out".into()))??
            } else {
                services
                    .cooperation
                    .prepare_plan(
                        &self.record,
                        crate::checkpoint::PreparePlan {
                            operation_id: request.operation_id.clone(),
                            idle_revision: None,
                            hooks: None,
                            preparation_deadline_unix_millis: None,
                            deadline,
                        },
                    )
                    .await?
            };
            snapshot.supports_source_ip_control = prepared.supports_source_ip_control;
            super::workload_checkpoint::remaining_backend_timeout(Some(deadline))
        }
        .await;
        let timeout = match prepared {
            Ok(timeout) => timeout,
            Err(error) => {
                self.events.snapshot_rollback = Some(if filesystem {
                    SnapshotRollback::Discard
                } else {
                    SnapshotRollback::Confirm(None)
                });
                let rollback = self.reconcile_snapshot_rollback().await;
                adx_observability::warn!(
                    environment_id = %self.record.spec.id,
                    operation_id = %request.operation_id,
                    error = %error,
                    rollback = ?rollback,
                    "Reusable snapshot preparation failed"
                );
                if let Err(rollback_error) = rollback {
                    self.retry_lifecycle();
                    return Err(rollback_error);
                }
                return Err(error);
            }
        };
        // The original request may have reclaimed its own preparation slot.
        self.events.snapshot_rollback = None;
        let preparation = self.capture_preparation.take();
        // sandboxd takes whole seconds. The actor uses the original deadline even
        // when the wire timeout rounds up, including while waiting for the
        // runtime to confirm it resumed. An exited runtime may never confirm.
        let mut acknowledged = false;
        let mut checking_filesystem_source = false;
        let captured = tokio::time::timeout_at(deadline, async {
            if filesystem {
                let capture = self
                    .services
                    .runtime
                    .checkpoint_filesystem(&self.record.runtime.id, &staged, timeout, true)
                    .await;
                checking_filesystem_source = true;
                match capture {
                    Ok(()) => {
                        return self
                            .confirm_filesystem_source(false)
                            .await
                            .map(|_| ())
                            .map_err(CaptureFailure::Uncertain);
                    }
                    Err(failure) => {
                        return if failure.source_running
                            && self.confirm_filesystem_source(false).await.is_ok()
                        {
                            Err(CaptureFailure::NotStarted(failure.error))
                        } else {
                            Err(CaptureFailure::Uncertain(failure.error))
                        };
                    }
                }
            }
            self.services
                .runtime
                .checkpoint_running(&self.record.runtime.id, &staged, timeout)
                .await?;
            acknowledged = true;
            services
                .cooperation
                .resumed(&self.record, &request.operation_id)
                .await
                .map_err(CaptureFailure::Uncertain)
        })
        .await;
        let phase = if acknowledged {
            "runtime-resume-handoff"
        } else if checking_filesystem_source {
            "filesystem-source-status"
        } else {
            "runtime-capture"
        };
        let captured = captured.unwrap_or_else(|_| {
            Err(CaptureFailure::Uncertain(Error::Unavailable(format!(
                "snapshot timed out during {phase}"
            ))))
        });
        if let Err(failure) = captured {
            let error = match failure {
                CaptureFailure::NotStarted(error) if filesystem => {
                    self.capture_preparation = preparation;
                    self.events.snapshot_rollback = Some(SnapshotRollback::Discard);
                    if let Err(rollback) = self.reconcile_snapshot_rollback().await {
                        self.retry_lifecycle();
                        return Err(rollback);
                    }
                    return Err(error);
                }
                CaptureFailure::NotStarted(error) => {
                    self.abort_rejected_capture(&services, &request.operation_id, &staged)
                        .await?;
                    return Err(error);
                }
                CaptureFailure::Uncertain(error) => error,
            };
            adx_observability::warn!(
                environment_id = %self.record.spec.id,
                operation_id = %request.operation_id,
                phase,
                error = %error,
                "Reusable snapshot step failed"
            );
            if matches!(policy, crate::CapturePolicy::DeclaredV1 { .. })
                && !matches!(error, Error::ProbeFailed(_))
            {
                // Reservation advanced the revision. Match this exact retry before
                // checking the old revision, without ever reissuing the capture.
                self.snapshot_publication = Some(SnapshotPublication {
                    request,
                    snapshot,
                    staged,
                    stage: if acknowledged {
                        PublicationStage::AwaitingResume(policy)
                    } else {
                        PublicationStage::AwaitingReply(policy, error.clone())
                    },
                });
                return Err(error);
            }
            // Without a durable reservation, stop the writer before touching files.
            self.cleanup(EgressTeardown::Terminal).await?;
            self.transition(Event::Fail)?;
            self.sync().await?;
            services.store.discard_staged(&staged).await?;
            self.capture_preparation = None;
            return Err(error);
        }
        // Reading the runtime receipt is fallible. Retain the captured slot
        // first so a transient read error can never trigger another capture.
        self.snapshot_publication = Some(SnapshotPublication {
            request,
            snapshot,
            staged,
            stage: PublicationStage::Captured(policy),
        });
        self.finish_snapshot_publication(deadline).await
    }

    async fn finish_snapshot_publication(&mut self, deadline: Instant) -> Result<SnapshotResult> {
        let mut pending = self.snapshot_publication.clone().ok_or(Error::Conflict)?;
        let services = self
            .services
            .checkpoint
            .clone()
            .ok_or_else(|| Error::Unavailable("checkpoint storage not configured".into()))?;
        let catalog = self
            .services
            .snapshots
            .clone()
            .ok_or_else(|| Error::Unavailable("snapshot catalog not configured".into()))?;
        let source_environment_id = self.record.spec.id.clone();
        let operation_id = pending.request.operation_id.clone();
        let step_error = |phase: &'static str, error: Error| {
            adx_observability::warn!(
                environment_id = %source_environment_id,
                operation_id = %operation_id,
                phase,
                error = %error,
                "Reusable snapshot step failed"
            );
            error
        };
        loop {
            match pending.stage {
                PublicationStage::AwaitingReply(policy, original) => {
                    // A declaration may precede the final sync. Only the original
                    // RPC for this reservation can settle an ambiguous capture.
                    let reply = self
                        .services
                        .runtime
                        .running_capture_reply(&self.record.runtime.id, &pending.staged);
                    match tokio::time::timeout_at(deadline, reply).await {
                        Ok(Some(Ok(()))) => {
                            pending.stage = PublicationStage::AwaitingResume(policy)
                        }
                        Ok(Some(Err(CaptureFailure::NotStarted(error)))) => {
                            self.release_rejected_capture(
                                &services,
                                &operation_id,
                                &pending.staged,
                            )
                            .await?;
                            // The directory is gone. Retry only the release commit.
                            pending.stage = PublicationStage::RejectionRecorded(error);
                        }
                        _ => return Err(original),
                    }
                }
                PublicationStage::RejectionRecorded(error) => {
                    if let Err(failure) = self.publish_snapshot_state(deadline).await {
                        self.snapshot_rejection = Some(Box::new(SnapshotRejection {
                            revision: self.record.revision,
                            request: pending.request,
                            error,
                        }));
                        return Err(failure);
                    }
                    self.snapshot_rejection = None;
                    return Err(error);
                }
                PublicationStage::AwaitingResume(policy) => {
                    tokio::time::timeout_at(
                        deadline,
                        services.cooperation.resumed(&self.record, &operation_id),
                    )
                    .await
                    .map_err(|_| {
                        Error::Unavailable(
                            "snapshot timed out during runtime-resume-handoff".into(),
                        )
                    })??;
                    pending.stage = PublicationStage::Captured(policy);
                }
                PublicationStage::Captured(policy) => {
                    let inputs = self
                        .capture_inputs(&policy, services.store.as_ref(), &pending.staged)
                        .await
                        .map_err(|error| step_error("capture-inputs", error))?;
                    // Unknown drivers may keep captured files separately from the
                    // sealed artifact. Preserve existing restore inputs too.
                    if matches!(inputs, CaptureInputs::Keep) {
                        let captured = services.store.retain_staged(&pending.staged).await?;
                        let access = services.store.prepare_restore(&captured).await?;
                        self.hold_artifact(captured, access);
                    }
                    // A verified in-place shared capture is still protected by
                    // exactly the reservation published before entering the runtime.
                    // Nothing has changed until seal promotes the slot.
                    if matches!(inputs, CaptureInputs::Declared { .. }) {
                        pending.stage = PublicationStage::ReadyToSeal(inputs);
                    } else {
                        self.record.revision =
                            self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
                        pending.stage = PublicationStage::CaptureRecorded(inputs);
                    }
                }
                PublicationStage::CaptureRecorded(inputs) => {
                    self.publish_snapshot_state(deadline)
                        .await
                        .map_err(|error| step_error("capture-state-commit", error))?;
                    pending.stage = PublicationStage::ReadyToSeal(inputs);
                }
                PublicationStage::ReadyToSeal(inputs) => {
                    pending.snapshot.artifact = services
                        .store
                        .seal(&pending.staged)
                        .await
                        .map_err(|error| step_error("seal-artifact", error))?;
                    let deferred = inputs.validate_seal(&pending.snapshot.artifact)?;
                    pending.snapshot.deferred_reclamation = deferred
                        && pending.snapshot.kind == adx_core::snapshots::SnapshotKind::Regular;
                    pending.stage = PublicationStage::Sealed(inputs);
                }
                PublicationStage::Sealed(inputs) => {
                    // Even a runtime that does not retain output needs a
                    // published temporary hold before catalog publication.
                    let access = services
                        .store
                        .prepare_restore(&pending.snapshot.artifact)
                        .await
                        .map_err(|error| step_error("prepare-artifact-hold", error))?;
                    if pending.request.mode == adx_core::checkpoint::CaptureMode::Filesystem {
                        let artifact = pending.snapshot.artifact.clone();
                        let staged = services.store.capture_references(&pending.staged).await?;
                        self.record
                            .execution_artifacts
                            .retain(|reference| !staged.contains(reference));
                        if !self.record.execution_artifacts.contains(&artifact) {
                            self.record.execution_artifacts.push(artifact.clone());
                        }
                        self.execution_files.push(super::ExecutionInput {
                            artifact,
                            files: access,
                        });
                    } else {
                        self.hold_artifact(pending.snapshot.artifact.clone(), access);
                        self.rotate_inputs(&inputs);
                    }
                    self.clear_capture();
                    self.record.revision =
                        self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
                    pending.stage = PublicationStage::HoldRecorded(inputs);
                }
                PublicationStage::HoldRecorded(inputs) => {
                    self.publish_snapshot_state(deadline)
                        .await
                        .map_err(|error| step_error("artifact-hold-commit", error))?;
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Unavailable("snapshot publication timed out".into()));
                    }
                    // Keep the dependency even if the publication reply is lost.
                    if let Some(history) = self.services.runtime.execd_history() {
                        history.retain_snapshot(&pending.snapshot);
                    }
                    let published = tokio::time::timeout_at(
                        deadline,
                        catalog.publish(pending.snapshot.clone(), remaining),
                    )
                    .await
                    .map_err(|_| Error::Unavailable("snapshot publication timed out".into()))??;
                    if !published.matches_publication(&pending.snapshot) {
                        return Err(Error::Conflict);
                    }
                    pending.snapshot = published;
                    pending.stage = PublicationStage::CatalogPublished(inputs);
                }
                PublicationStage::CatalogPublished(inputs) => {
                    services.store.committed(&pending.snapshot.artifact).await?;
                    if !inputs.keep_output() {
                        self.record.execution_artifacts.retain(|artifact| {
                            artifact != &pending.snapshot.artifact
                                && artifact.location != pending.staged.to_string_lossy()
                        });
                        if pending.request.mode == adx_core::checkpoint::CaptureMode::Full {
                            self.recovery_files = None;
                        } else {
                            self.execution_files
                                .retain(|input| input.artifact != pending.snapshot.artifact);
                        }
                    }
                    self.record.revision =
                        self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
                    self.completed(
                        pending.request.operation_id.clone(),
                        pending.request.expected_revision,
                        LifecycleKind::Snapshot,
                    );
                    self.durability = None;
                    pending.stage = PublicationStage::Completed;
                }
                PublicationStage::Completed => {
                    let environment = self.publish_snapshot_state(deadline).await?;
                    self.snapshot_publication = None;
                    if pending.snapshot.state == SnapshotState::Deleting {
                        return Err(Error::NotFound);
                    }
                    return Ok(SnapshotResult {
                        snapshot: pending.snapshot,
                        environment,
                    });
                }
            }
            // Advance exactly once before the next fallible await. A retry of
            // the same operation resumes publication and never repeats capture.
            self.snapshot_publication = Some(pending.clone());
        }
    }
}

impl super::Controller {
    pub(super) async fn clone_snapshot(
        &mut self,
        snapshot: adx_core::snapshots::Snapshot,
    ) -> Result<OperationResult> {
        use adx_core::snapshots::{Reference, SnapshotState};
        snapshot.validate()?;
        let spec = &self.record.spec;
        if spec.snapshot_id.as_deref() != Some(snapshot.id.as_str())
            || spec.id == snapshot.template.id
            || spec.tenant_id != snapshot.template.tenant_id
            || spec.runtime_profile != snapshot.template.runtime_profile
            || spec.execution.rootfs != snapshot.template.execution.rootfs
            || spec.image != snapshot.template.image
            || spec.runtime_class != snapshot.template.runtime_class
            || snapshot.state == SnapshotState::Deleted
            || !snapshot.references.contains(&Reference::Restore {
                environment_id: spec.id.clone(),
            })
            || ((snapshot.artifact.storage == "local"
                || (snapshot.mode == adx_core::checkpoint::CaptureMode::Filesystem
                    && spec.runtime_class != "runsc"))
                && snapshot.source_node_id != self.record.assignment.node_id)
        {
            return Err(Error::Conflict);
        }
        let origin = snapshot.origin()?;
        if self.record.state != EnvironmentState::Pending || self.record.checkpoint.is_some() {
            return self.create().await;
        }
        let store = self
            .services
            .checkpoint
            .as_ref()
            .ok_or_else(|| Error::Unavailable("checkpoint storage unavailable".into()))?
            .store
            .clone();
        if let Err(error) = store.validate_artifact(&snapshot.artifact).await {
            self.record.state = EnvironmentState::Failed;
            self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            self.sync().await?;
            return Err(error);
        }
        self.record.snapshot_source = Some(adx_core::RestorePoint {
            supports_source_ip_control: snapshot.supports_source_ip_control,
            mode: snapshot.mode,
            recovery_profile: snapshot.recovery_profile,
            id: snapshot.id.clone(),
            artifact: snapshot.artifact.clone(),
            expires_at_unix_seconds: None,
            source_runtime_id: origin.runtime_id.clone(),
            origin: Some(origin),
        });
        self.create().await
    }
}

#[cfg(test)]
mod publication_tests {
    use super::*;

    #[test]
    fn publication_jitter_distinguishes_environments_with_the_same_generation() {
        let values: std::collections::BTreeSet<_> = (0..64)
            .map(|index| publication_jitter_ms(&format!("environment-{index}"), 1))
            .collect();
        assert!(values.len() > 1);
        assert!(values.iter().all(|value| *value < 17));
        assert_eq!(
            publication_jitter_ms("environment-a", 1),
            publication_jitter_ms("environment-a", 1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn capture_budget_rounds_up_without_reviving_an_expired_deadline() {
        use super::super::workload_checkpoint::remaining_backend_timeout;
        let now = Instant::now();
        assert_eq!(
            remaining_backend_timeout(Some(now + Duration::from_millis(1))).unwrap(),
            Duration::from_secs(1)
        );
        assert_eq!(
            remaining_backend_timeout(Some(now + Duration::from_millis(1500))).unwrap(),
            Duration::from_secs(2)
        );
        assert!(matches!(
            remaining_backend_timeout(Some(now)),
            Err(Error::Unavailable(_))
        ));
    }
}
