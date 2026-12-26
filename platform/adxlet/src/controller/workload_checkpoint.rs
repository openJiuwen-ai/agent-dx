//! Runtime-originated recovery points; serialized with all lifecycle work.
use super::{capture_inputs::CaptureInputs, Controller, EgressTeardown};
use crate::{
    checkpoint::{CheckpointAccess, CheckpointServices},
    CaptureFailure, Durability,
};
use adx_core::{
    runtime::{CheckpointPhase, RuntimePhase, RuntimeStatus},
    Error, Event, RestorePoint, Result,
};
use std::{
    future::Future,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(super) const DEFAULT_BACKEND_CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(600);

// The failure acknowledgement can be lost after Execd has already rolled
// back. Retry the reply without stopping this confirmed running execution.
fn workload_aborted(status: &RuntimeStatus) -> bool {
    status.phase == RuntimePhase::Running
        && status.checkpoint.as_ref().is_some_and(|cp| {
            cp.phase == CheckpointPhase::Aborted
                && status.requested_checkpoint.as_ref() == Some(&cp.operation_id)
        })
}

impl Controller {
    // A resumed guest and the exact sealed input must agree on the same
    // operation. A prior hold must never cover a different failed capture.
    fn protected_handoff(&self, status: &RuntimeStatus) -> bool {
        let Some(capture) = self
            .record
            .observation
            .as_ref()
            .and_then(|o| o.capture.as_ref())
        else {
            return false;
        };
        !capture.stopping
            && capture.runtime_id == self.record.runtime.id
            && status.phase == RuntimePhase::Running
            && status.requested_checkpoint.as_ref() == Some(&capture.operation_id)
            && status.checkpoint.as_ref().is_some_and(|cp| {
                cp.phase == CheckpointPhase::Resumed && cp.operation_id == capture.operation_id
            })
            && capture
                .retained_input
                .as_ref()
                .is_some_and(|a| a.size_bytes > 0 && self.record.execution_artifacts.contains(a))
    }

    async fn retain_workload_input(
        &mut self,
        store: &dyn CheckpointAccess,
        staged: &Path,
    ) -> Result<()> {
        let artifact = store.retain_staged(staged).await?;
        let access = store.prepare_restore(&artifact).await?;
        let capture = self
            .record
            .observation
            .as_mut()
            .and_then(|o| o.capture.as_mut())
            .ok_or(Error::Conflict)?;
        capture.retained_input = Some(artifact.clone());
        self.hold_artifact(artifact, access);
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.sync().await?;
        Ok(())
    }

    // Stop a possibly active writer before releasing its reservation. A
    // failed stop keeps the previously published hold for reconciliation.
    async fn retire_unprotected_capture(
        &mut self,
        services: &CheckpointServices,
        staged: &Path,
        id: &str,
        error: Error,
    ) -> Result<bool> {
        if let Error::ProbeFailed(failure) = &error {
            self.record.failure = Some(failure.clone().into());
        }
        let _ = services
            .cooperation
            .finish_workload(&self.record, id, Some(error.to_string()))
            .await;
        self.cleanup(EgressTeardown::Terminal).await?;
        self.transition(Event::Fail)?;
        self.sync().await?;
        services.store.discard_staged(staged).await?;
        Err(error)
    }

    /// Reconciliation must not replay a capture whose metadata never committed.
    pub(super) async fn reconcile_workload_checkpoint(&mut self) -> Result<()> {
        let Some(services) = self.services.checkpoint.clone() else {
            return Ok(());
        };
        let Some(status) = self.observe_workload(&services).await? else {
            return Ok(());
        };
        let protected = self.protected_handoff(&status);
        let aborted = workload_aborted(&status);
        let Some(id) = status.requested_checkpoint else {
            return Ok(());
        };
        let committed = self
            .record
            .checkpoint
            .as_ref()
            .is_some_and(|cp| cp.id == id && cp.source_runtime_id == self.record.runtime.id);
        let capture_started = status.phase != RuntimePhase::Running
            || status
                .checkpoint
                .as_ref()
                .is_some_and(|cp| cp.operation_id == id);
        if capture_started && !committed {
            // Best effort reply; backend cleanup must also work when EXECD is unavailable.
            let _ = services
                .cooperation
                .finish_workload(
                    &self.record,
                    &id,
                    Some("uncommitted checkpoint cannot be recovered".into()),
                )
                .await;
            if aborted || protected || self.has_reservation() {
                return Ok(());
            }
            self.cleanup(EgressTeardown::Terminal).await?;
            self.transition(Event::Fail)?;
        }
        Ok(())
    }

    pub(super) async fn workload_checkpoint(&mut self) -> Result<bool> {
        // Runtime events and monitoring bypass lifecycle request replay. Defer
        // their capture too: preparation cleanup must not release a pending
        // reusable snapshot's staged reservation or retained input holds.
        if self.snapshot_publication.is_some() || self.events.snapshot_rollback.is_some() {
            return Ok(false);
        }
        let Some(services) = self.services.checkpoint.clone() else {
            return Ok(false);
        };
        let Some(status) = self.observe_workload(&services).await? else {
            return Ok(false);
        };
        let storage = self
            .record
            .spec
            .lifecycle
            .pause
            .clone()
            .unwrap_or_default()
            .storage;
        let protected = self.protected_handoff(&status);
        let aborted = workload_aborted(&status);
        let Some(id) = status.requested_checkpoint else {
            return Ok(false);
        };
        let _execution = self.services.execution(&self.record, "pause").await?;
        if let Err(error) = services.store.validate_capture_policy(storage).await {
            services
                .cooperation
                .finish_workload(&self.record, &id, Some(error.to_string()))
                .await?;
            return Err(error);
        }
        self.idle = None;
        let deadline = match checkpoint_deadline(status.requested_checkpoint_deadline_unix_millis)
            .and_then(|deadline| {
                let fixed = self.workload_deadline(&status.identity, &id);
                let deadline = match (deadline, fixed) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                    return Err(Error::Unavailable("workload checkpoint timed out".into()));
                }
                Ok(deadline)
            }) {
            Ok(deadline) => deadline,
            Err(error) => {
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                return Err(error);
            }
        };
        // A lost commit/ACK response must not execute the backend a second time.
        if self
            .record
            .checkpoint
            .as_ref()
            .is_some_and(|cp| cp.id == id && cp.source_runtime_id == self.record.runtime.id)
        {
            let result = before_deadline(deadline, "state publication", self.sync()).await?;
            if result.durability != Durability::Published {
                return Err(Error::Unavailable("checkpoint publication pending".into()));
            }
            before_deadline(
                deadline,
                "runtime acknowledgement",
                services
                    .cooperation
                    .finish_workload(&self.record, &id, None),
            )
            .await?;
            self.workload_finished();
            return Ok(true);
        }
        if status.phase != RuntimePhase::Running
            || status
                .checkpoint
                .as_ref()
                .is_some_and(|cp| cp.operation_id == id)
        {
            // Recovered controller cannot infer success from an uncommitted artifact,
            // nor repeat a possibly in-flight backend operation.
            services
                .cooperation
                .finish_workload(
                    &self.record,
                    &id,
                    Some("uncommitted checkpoint cannot be recovered".into()),
                )
                .await?;
            if aborted {
                return Err(Error::Unavailable("workload checkpoint aborted".into()));
            }
            if protected || self.has_reservation() {
                return Err(Error::Unavailable("capture outcome unconfirmed".into()));
            }
            self.cleanup(EgressTeardown::Terminal).await?;
            self.transition(Event::Fail)?;
            self.sync().await?;
            return Err(Error::Unavailable(
                "uncommitted checkpoint execution retired".into(),
            ));
        }
        let policy = match before_deadline(
            deadline,
            "runtime capability check",
            self.services
                .runtime
                .running_capture_policy(&self.record.spec.runtime_class, &self.record.runtime.id),
        )
        .await
        {
            Ok(policy) => policy,
            Err(error) => {
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                return Err(error);
            }
        };
        let recovery_profile = match before_deadline(
            deadline,
            "Execd archive",
            self.capture_profile(storage, adx_core::checkpoint::CaptureMode::Full),
        )
        .await
        {
            Ok(profile) => profile,
            Err(error) => {
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                return Err(error);
            }
        };
        let staged = match before_deadline(
            deadline,
            "checkpoint allocation",
            self.capture_directory(
                &services,
                &id,
                self.capture_preparation
                    .as_ref()
                    .map_or(self.record.revision, |(op, _, _)| op.expected_revision),
                adx_core::LifecycleKind::Snapshot,
                adx_core::checkpoint::CaptureMode::Full,
            ),
        )
        .await
        {
            Ok(path) => path,
            Err(error) => {
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                return Err(error);
            }
        };
        if let Err(error) = self
            .reserve_running_inputs(
                &policy,
                services.store.as_ref(),
                &staged,
                storage == adx_core::lifecycle::CheckpointStorage::Local,
            )
            .await
        {
            services
                .cooperation
                .finish_workload(&self.record, &id, Some(error.to_string()))
                .await?;
            return Err(error);
        }
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        let reserved = before_deadline(deadline, "capture input reservation", self.sync()).await?;
        if reserved.durability != Durability::Published {
            return Err(Error::Unavailable(
                "capture input reservation publication pending".into(),
            ));
        }
        let prepare_deadline = deadline
            .unwrap_or_else(|| tokio::time::Instant::now() + DEFAULT_BACKEND_CHECKPOINT_TIMEOUT);
        if let Err(error) = before_deadline(
            deadline,
            "runtime preparation",
            services.cooperation.prepare_plan(
                &self.record,
                crate::checkpoint::PreparePlan {
                    operation_id: id.clone(),
                    idle_revision: None,
                    hooks: None,
                    preparation_deadline_unix_millis: None,
                    deadline: prepare_deadline,
                },
            ),
        )
        .await
        {
            let abort = services
                .cooperation
                .abort_unstarted_until(
                    &self.record,
                    &id,
                    crate::checkpoint::abort_deadline(self.services.operation_timeout),
                )
                .await;
            let ack = services
                .cooperation
                .finish_workload(&self.record, &id, Some(error.to_string()))
                .await;
            services.store.discard_staged(&staged).await?;
            self.capture_preparation = None;
            if abort.is_err() {
                self.cleanup(EgressTeardown::Terminal).await?;
                self.transition(Event::Fail)?;
                self.sync().await?;
            }
            self.clear_capture();
            self.record
                .execution_artifacts
                .retain(|a| a.size_bytes != 0);
            self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            self.sync().await?;
            ack?;
            return Err(error);
        }
        self.capture_preparation = None;
        // Runtime-originated capture uses leave_running=true. It never retires routes,
        // releases admission, changes execution identity, or creates a reusable snapshot.
        let capture = match remaining_backend_timeout(deadline) {
            Ok(timeout) => {
                before_deadline(
                    deadline,
                    "sandboxd checkpoint",
                    self.services.runtime.checkpoint_running(
                        &self.record.runtime.id,
                        &staged,
                        timeout,
                    ),
                )
                .await
            }
            Err(error) => Err(CaptureFailure::NotStarted(error)),
        };
        let capture = match capture {
            Ok(()) => {
                before_deadline(
                    deadline,
                    "checkpoint handoff",
                    services.cooperation.resumed(&self.record, &id),
                )
                .await
            }
            Err(CaptureFailure::NotStarted(error)) => {
                let abort = self.abort_rejected_capture(&services, &id, &staged).await;
                let ack = services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await;
                abort?;
                ack?;
                return Err(error);
            }
            Err(CaptureFailure::Uncertain(error)) => Err(error),
        };
        if let Err(error) = capture {
            if matches!(policy, crate::CapturePolicy::DeclaredV1 { .. })
                && !matches!(error, Error::ProbeFailed(_))
            {
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                return Err(error);
            }
            return self
                .retire_unprotected_capture(&services, &staged, &id, error)
                .await;
        }
        let inputs = match self
            .capture_inputs(&policy, services.store.as_ref(), &staged)
            .await
        {
            Ok(inputs) => inputs,
            Err(error) => {
                // The handoff succeeded. The runtime may already use this
                // slot, but the receipt cannot authorize releasing any prior
                // input or advertising a new recovery point.
                if let Err(hold_error) = self
                    .retain_workload_input(services.store.as_ref(), &staged)
                    .await
                {
                    return self
                        .retire_unprotected_capture(&services, &staged, &id, hold_error)
                        .await;
                }
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                return Err(error);
            }
        };
        let retained = inputs.keep_output();
        if matches!(inputs, CaptureInputs::Keep) {
            self.retain_workload_input(services.store.as_ref(), &staged)
                .await?;
        }
        let artifact = match before_deadline(
            deadline,
            "checkpoint publication",
            services.store.publish_with_policy(&staged, storage),
        )
        .await
        {
            Ok(artifact) => artifact,
            Err(error) => {
                services
                    .cooperation
                    .finish_workload(&self.record, &id, Some(error.to_string()))
                    .await?;
                if !retained {
                    self.record
                        .execution_artifacts
                        .retain(|a| a.size_bytes != 0);
                    services.store.discard_staged(&staged).await?;
                }
                self.record.revision =
                    self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
                self.sync().await?;
                return Err(error);
            }
        };
        // Shared captures already have a published UUID reservation. Rotate
        // in the same revision as promotion of the sealed execution input.
        inputs.validate_seal(&artifact)?;
        if retained {
            self.hold_artifact(
                artifact.clone(),
                services.store.prepare_restore(&artifact).await?,
            );
        }
        self.clear_capture();
        self.rotate_inputs(&inputs);
        self.record
            .execution_artifacts
            .retain(|a| a.size_bytes != 0);
        if let Some(previous) = self.record.checkpoint.take() {
            // Publishing the reservation registered the previous point with
            // Coordinator. In-place captures have no node-private copy to
            // release. The registry and execution holds protect all readers
            // until publication of this revision, including on a lost reply.
            if !matches!(inputs, CaptureInputs::Declared { .. })
                || previous.artifact.storage != artifact.storage
                || previous.artifact.scope != artifact.scope
            {
                self.obsolete_checkpoints.push(previous.artifact);
            }
        }
        self.record.snapshot_source = None;
        self.record.checkpoint = Some(RestorePoint {
            supports_source_ip_control: status.supports_source_ip_control,
            mode: adx_core::checkpoint::CaptureMode::Full,
            recovery_profile,
            id: id.clone(),
            artifact,
            origin: None,
            source_runtime_id: self.record.runtime.id.clone(),
            // Anonymous recovery points follow their Environment's lifecycle.
            expires_at_unix_seconds: None,
        });
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.record.last_operation = None;
        self.durability = None;
        let result = before_deadline(deadline, "state publication", self.sync()).await?;
        if result.durability != Durability::Published {
            return Err(Error::Unavailable("checkpoint publication pending".into()));
        }
        before_deadline(
            deadline,
            "runtime acknowledgement",
            services
                .cooperation
                .finish_workload(&self.record, &id, None),
        )
        .await?;
        self.workload_finished();
        Ok(true)
    }
}

pub(super) fn checkpoint_deadline(
    deadline_unix_millis: Option<u64>,
) -> Result<Option<tokio::time::Instant>> {
    let Some(deadline_unix_millis) = deadline_unix_millis else {
        return Ok(None);
    };
    let now_millis: u64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unavailable("system clock before epoch".into()))?
        .as_millis()
        .try_into()
        .map_err(|_| Error::Unavailable("system clock overflow".into()))?;
    let remaining = deadline_unix_millis
        .checked_sub(now_millis)
        .filter(|remaining| *remaining > 0)
        .ok_or_else(|| Error::Unavailable("workload checkpoint timed out".into()))?;
    Ok(Some(
        tokio::time::Instant::now() + Duration::from_millis(remaining),
    ))
}

pub(super) fn remaining_backend_timeout(
    deadline: Option<tokio::time::Instant>,
) -> Result<Duration> {
    let Some(deadline) = deadline else {
        return Ok(DEFAULT_BACKEND_CHECKPOINT_TIMEOUT);
    };
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return Err(Error::Unavailable("workload checkpoint timed out".into()));
    }
    let seconds = remaining
        .as_secs()
        .checked_add(u64::from(remaining.subsec_nanos() != 0))
        .ok_or_else(|| Error::Invalid("checkpoint timeout overflow".into()))?;
    Ok(Duration::from_secs(seconds.max(1)))
}

async fn before_deadline<T, E: From<Error>>(
    deadline: Option<tokio::time::Instant>,
    stage: &str,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, operation)
            .await
            .map_err(|_| {
                Error::Unavailable(format!("workload checkpoint timed out during {stage}"))
            })?,
        None => operation.await,
    }
}
