use super::capture_inputs::CaptureInputs;
use super::*;
use crate::checkpoint::{
    CheckpointAccess, RestoreAccess, SnapshotRequest, SnapshotResult, SyncedInventory,
};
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

// Only a failed Prepare can arm this work. A persisted reservation alone
// cannot distinguish that case from a lost backend capture reply.
#[derive(Clone, Copy)]
pub(super) enum SnapshotRollback {
    Confirm(Option<(u64, u64)>),
    Publish,
}

#[derive(Clone)]
enum PublicationStage {
    AwaitingReply(crate::CapturePolicy, Error),
    RejectionRecorded(Error),
    AwaitingResume(crate::CapturePolicy),
    // Only a direct success can enter Captured with an inventory. Neither
    // awaiting stage, nor any stage past seal, can retain that capability.
    Captured(crate::CapturePolicy, Option<crate::ReservedInventory>),
    CaptureRecorded(CaptureInputs),
    ReadyToSeal(CaptureInputs, Option<std::sync::Arc<SyncedInventory>>),
    Sealed(CaptureInputs),
    HoldRecorded(CaptureInputs),
    ConfirmPublication(CaptureInputs),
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

// Scoped to the live execution by LifecycleEvents. Only a failed initial
// publication can authorize replay across the reservation's own revisions.
pub(super) struct SnapshotRetry {
    request: SnapshotRequest,
    revision: u64,
    release_pending: bool,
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

async fn seal_output(
    store: &dyn CheckpointAccess,
    staged: &std::path::Path,
    tree: Option<&SyncedInventory>,
) -> Result<(adx_core::CheckpointArtifact, Option<RestoreAccess>)> {
    match tree {
        Some(tree) => {
            // A failed proof must not silently downgrade to a directory scan.
            let (artifact, access) = store.seal_inventory(staged, tree).await?;
            Ok((artifact, Some(access)))
        }
        None => Ok((store.seal(staged).await?, None)),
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
            let (op, staged) = self.capture_preparation.clone().ok_or(Error::Conflict)?;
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
        // A retry may beat the background release. Finish it first, then
        // validate at the released revision. Keep the caller's original
        // revision for the operation record and API Server acknowledgement.
        let expected = match self.events.snapshot_retry.as_deref() {
            Some(retry) if retry.request.operation_id == request.operation_id => {
                if retry.revision != self.record.revision || !same_request(&retry.request, &request)
                {
                    return Err(Error::Conflict);
                }
                if retry.release_pending {
                    // A blocking store can remove the directory even if its
                    // future is dropped. Finish local release before timing out.
                    self.discard_unpublished_snapshot().await?;
                    let timed_out =
                        || Error::Unavailable("snapshot reservation release timed out".into());
                    if Instant::now() >= deadline {
                        return Err(timed_out());
                    }
                    tokio::time::timeout_at(deadline, self.publish_snapshot_release())
                        .await
                        .map_err(|_| timed_out())??;
                }
                self.record.revision
            }
            _ => request.expected_revision,
        };
        self.replay_operation(&request.operation_id, expected, LifecycleKind::Snapshot)?;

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
        let policy = self
            .services
            .runtime
            .running_capture_policy(&self.record.spec.runtime_class, &self.record.runtime.id)
            .await?;
        snapshot.recovery_profile = tokio::time::timeout_at(
            deadline,
            self.capture_profile(adx_core::lifecycle::CheckpointStorage::Configured),
        )
        .await
        .map_err(|_| Error::Unavailable("snapshot timed out preparing Execd".into()))??;
        // A replay may already have sent Prepare. Publication failure only
        // proves the guest was untouched for a newly allocated slot.
        let fresh = self.capture_preparation.is_none();
        // Capture directly for the reusable Snapshot. It never owns an anonymous restore point.
        let staged = self
            .capture_directory(
                &services,
                &request.operation_id,
                request.expected_revision,
                LifecycleKind::Snapshot,
            )
            .await?;
        self.reserve_running_inputs(&policy, services.store.as_ref(), &staged, false)
            .await?;
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        if let Err(error) = self.publish_snapshot_state(deadline).await {
            if fresh {
                self.events.snapshot_retry = Some(Box::new(SnapshotRetry {
                    request,
                    revision: self.record.revision,
                    release_pending: true,
                }));
                self.retry_lifecycle();
            }
            return Err(error);
        }
        let prepared = services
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
            .await
            .and_then(|prepared| {
                snapshot.supports_source_ip_control = prepared.supports_source_ip_control;
                super::workload_checkpoint::remaining_backend_timeout(Some(deadline))
            });
        let timeout = match prepared {
            Ok(timeout) => timeout,
            Err(error) => {
                self.events.snapshot_rollback = Some(SnapshotRollback::Confirm(None));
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
        self.capture_preparation = None;
        // sandboxd takes whole seconds. The actor uses the original deadline even
        // when the wire timeout rounds up, including while waiting for the
        // runtime to confirm it resumed. An exited runtime may never confirm.
        let mut inventory = None;
        let mut acknowledged = false;
        let captured = tokio::time::timeout_at(deadline, async {
            let driver = &self.services.runtime;
            let runtime = &self.record.runtime.id;
            if matches!(policy, crate::CapturePolicy::DeclaredV1 { .. }) {
                inventory = driver
                    .checkpoint_reserved_snapshot(runtime, &staged, timeout)
                    .await?;
            } else {
                driver.checkpoint_running(runtime, &staged, timeout).await?;
            }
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
            stage: PublicationStage::Captured(policy, inventory),
        });
        self.finish_snapshot_publication(deadline).await
    }

    pub(super) fn snapshot_release_pending(&self) -> bool {
        self.events
            .snapshot_retry
            .as_ref()
            .is_some_and(|r| r.release_pending)
    }

    pub(super) async fn release_unpublished_snapshot(&mut self) -> Result<()> {
        self.discard_unpublished_snapshot().await?;
        self.publish_snapshot_release().await
    }

    async fn discard_unpublished_snapshot(&mut self) -> Result<()> {
        if let Some((_, staged)) = self.capture_preparation.clone() {
            let services = self.services.checkpoint.clone().ok_or(Error::Conflict)?;
            self.discard_unstarted_capture(services.store.as_ref(), &staged)
                .await?;
            // The reservation may already be journaled or accepted remotely.
            // Retry its removal at one newer revision even after a lost reply.
            let previous = self.record.revision;
            self.record.revision = previous.checked_add(1).ok_or(Error::Conflict)?;
            self.durability = None;
            if let Some(retry) = &mut self.events.snapshot_retry {
                if retry.revision == previous {
                    retry.revision = self.record.revision;
                }
            }
        }
        Ok(())
    }

    async fn publish_snapshot_release(&mut self) -> Result<()> {
        // The local journal can still contain the reservation. Keep capture
        // blocked until the Coordinator accepts the release at this revision.
        if self.replay_or_sync().await?.durability != Durability::Published {
            return Err(Error::Unavailable(
                "snapshot reservation release pending".into(),
            ));
        }
        if let Some(retry) = &mut self.events.snapshot_retry {
            retry.release_pending = false;
        }
        Ok(())
    }

    async fn finish_snapshot_publication(&mut self, deadline: Instant) -> Result<SnapshotResult> {
        let mut pending = self.snapshot_publication.clone().ok_or(Error::Conflict)?;
        let mut fresh_access = None;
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
                    // A declaration may precede final sync. Only a terminal
                    // result for this reservation can settle an ambiguous capture.
                    // A lookup never returns an inventory, even for success.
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
                    pending.stage = PublicationStage::Captured(policy, None);
                }
                PublicationStage::Captured(policy, inventory) => {
                    let inputs = self
                        .capture_inputs(
                            &policy,
                            services.store.as_ref(),
                            &pending.staged,
                            inventory.as_ref().map(|i| i.dependencies_sha256),
                        )
                        .await
                        .map_err(|error| step_error("capture-inputs", error))?;
                    if inventory.is_some() && !matches!(inputs, CaptureInputs::Declared { .. }) {
                        return Err(Error::Conflict);
                    }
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
                        pending.stage =
                            PublicationStage::ReadyToSeal(inputs, inventory.and_then(|i| i.tree));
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
                    pending.stage = PublicationStage::ReadyToSeal(inputs, None);
                }
                PublicationStage::ReadyToSeal(inputs, tree) => {
                    let phase = if tree.is_some() {
                        "seal-inventory"
                    } else {
                        "seal-artifact"
                    };
                    (pending.snapshot.artifact, fresh_access) =
                        seal_output(services.store.as_ref(), &pending.staged, tree.as_deref())
                            .await
                            .map_err(|error| step_error(phase, error))?;
                    let deferred = inputs.validate_seal(&pending.snapshot.artifact)?;
                    pending.snapshot.deferred_reclamation = deferred
                        && pending.snapshot.kind == adx_core::snapshots::SnapshotKind::Regular;
                    pending.stage = PublicationStage::Sealed(inputs);
                }
                PublicationStage::Sealed(inputs) => {
                    // Even a runtime that does not retain output needs a
                    // published temporary hold before catalog publication.
                    let access = match fresh_access.take() {
                        Some(access) => access,
                        None => services
                            .store
                            .prepare_restore(&pending.snapshot.artifact)
                            .await
                            .map_err(|error| step_error("prepare-artifact-hold", error))?,
                    };
                    self.hold_artifact(pending.snapshot.artifact.clone(), access);
                    self.clear_capture();
                    self.rotate_inputs(&inputs);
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
                    // Record the uncertain boundary before sending. If the reply
                    // is lost, look up this immutable ID before any retransmission.
                    pending.stage = PublicationStage::ConfirmPublication(inputs.clone());
                    self.snapshot_publication = Some(pending.clone());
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
                PublicationStage::ConfirmPublication(inputs) => {
                    match tokio::time::timeout_at(deadline, catalog.get(&pending.snapshot.id))
                        .await
                        .map_err(|_| Error::Unavailable("snapshot lookup timed out".into()))?
                    {
                        Ok(saved) if saved.matches_publication(&pending.snapshot) => {
                            pending.snapshot = saved;
                            pending.stage = PublicationStage::CatalogPublished(inputs);
                        }
                        Ok(_) => return Err(Error::Conflict),
                        // Retry the same idempotent CAS only on confirmed absence.
                        Err(Error::NotFound) => {
                            pending.stage = PublicationStage::HoldRecorded(inputs)
                        }
                        Err(error) => return Err(error),
                    }
                }
                PublicationStage::CatalogPublished(inputs) => {
                    services.store.committed(&pending.snapshot.artifact).await?;
                    if !inputs.keep_output() {
                        self.record.execution_artifacts.retain(|artifact| {
                            artifact != &pending.snapshot.artifact
                                && artifact.location != pending.staged.to_string_lossy()
                        });
                        self.recovery_files = None;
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
            || (snapshot.artifact.storage == "local"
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

    #[tokio::test]
    async fn only_inventory_seal_can_supply_a_fresh_hold() {
        use crate::checkpoint::LocalCheckpointStore;
        let dir = tempfile::tempdir().unwrap();
        let store = LocalCheckpointStore::new(dir.path().into()).unwrap();
        for direct in [true, false] {
            let path = store.begin_capture().await.unwrap();
            std::fs::write(path.join("memory"), b"saved").unwrap();
            // The default store implements seal_inventory with seal + prepare.
            // Real filesystem identity checks are exercised by checkpoint-storage.
            use std::os::unix::fs::MetadataExt;
            let tree = SyncedInventory {
                device: path.metadata().unwrap().dev(),
                size_bytes: 5,
                entries: ["", "memory"]
                    .into_iter()
                    .map(|name| {
                        let m = path.join(name).metadata().unwrap();
                        crate::checkpoint::SyncedEntry {
                            path: name.into(),
                            directory: m.is_dir(),
                            size_bytes: if m.is_dir() { 0 } else { m.len() },
                            inode: m.ino(),
                            mtime_ns: m.mtime() * 1_000_000_000 + m.mtime_nsec(),
                            ctime_ns: m.ctime() * 1_000_000_000 + m.ctime_nsec(),
                        }
                    })
                    .collect(),
            };
            tree.validate_layout().unwrap();
            let (artifact, fresh) = seal_output(&store, &path, direct.then_some(&tree))
                .await
                .unwrap();
            assert_eq!(artifact.size_bytes, 5);
            assert_eq!(fresh.as_deref(), direct.then_some(path.as_path()));
        }
    }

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
