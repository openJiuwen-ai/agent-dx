//! Runtime cooperation and lifecycle requests. Storage is shared with Coordinator.
pub use adx_checkpoint_storage::*;
use adx_core::{
    runtime::{CheckpointPhase, RuntimePhase},
    EnvironmentRecord, Error, Result,
};
use async_trait::async_trait;
use std::time::Duration;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseRequest {
    pub mode: adx_core::checkpoint::CaptureMode,
    /// Planned upgrades may disconnect streams after this explicit grace period.
    /// `None` waits for idle without disconnecting; `Some(0)` disconnects immediately.
    /// A value requires a `task:` operation and must be at most 3600 seconds.
    pub disconnect_streams_after_seconds: Option<u64>,
    pub operation_id: String,
    pub expected_revision: u64,
    pub retention: adx_core::lifecycle::RetentionPolicy,
    /// Base Pause budget; an explicit upgrade disconnect grace is added separately.
    pub timeout_seconds: u64,
    /// Single-shot storage override. `None` keeps the Spec's pause policy
    /// storage; only `Shared` may override, because an automatic pause must
    /// not weaken a Spec's stronger storage requirement.
    pub storage: Option<adx_core::lifecycle::CheckpointStorage>,
}
impl PauseRequest {
    /// Resolve the effective checkpoint storage against the Spec's pause
    /// policy storage. Explicit `Shared` overrides; anything other than
    /// `None` or `Shared` is rejected as an invalid override direction.
    pub fn resolve_storage(
        &self,
        spec_storage: adx_core::lifecycle::CheckpointStorage,
    ) -> Result<adx_core::lifecycle::CheckpointStorage> {
        match self.storage {
            None => Ok(spec_storage),
            Some(adx_core::lifecycle::CheckpointStorage::Shared) => {
                Ok(adx_core::lifecycle::CheckpointStorage::Shared)
            }
            Some(_) => Err(Error::Invalid(
                "pause storage override only allows shared".into(),
            )),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeRequest {
    /// Override only the runtime started by this resume; does not change Spec defaults.
    pub run_timeout_seconds: Option<u64>,
    pub operation_id: String,
    pub expected_revision: u64,
}

/// Capabilities confirmed by this Prepare reply survive a later disconnect.
#[derive(Default)]
pub struct PreparedCheckpoint {
    pub supports_source_ip_control: bool,
}

#[derive(Clone)]
pub struct PreparePlan {
    pub operation_id: String,
    pub idle_revision: Option<u64>,
    pub hooks: Option<adx_core::lifecycle::LifecycleHooks>,
    pub preparation_deadline_unix_millis: Option<u64>,
    pub deadline: tokio::time::Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRequest {
    pub mode: adx_core::checkpoint::CaptureMode,
    pub kind: adx_core::snapshots::SnapshotKind,
    pub operation_id: String,
    pub expected_revision: u64,
    pub names: Vec<String>,
    pub timeout_seconds: u64,
}
#[derive(Debug, Clone)]
pub struct SnapshotResult {
    pub snapshot: adx_core::snapshots::Snapshot,
    pub environment: crate::OperationResult,
}
#[async_trait]
pub trait SnapshotCatalog: Send + Sync {
    async fn get(&self, id: &str) -> Result<adx_core::snapshots::Snapshot>;
    /// Publish the same immutable capture within its remaining operation budget.
    /// A timeout does not prove that the catalog rejected the publication.
    async fn publish(
        &self,
        snapshot: adx_core::snapshots::Snapshot,
        timeout: Duration,
    ) -> Result<adx_core::snapshots::Snapshot>;
}

pub(crate) fn validate_operation(id: &str, revision: u64) -> Result<()> {
    if id.trim().is_empty() || id.len() > 128 || revision == 0 {
        return Err(Error::Invalid(
            "operation ID and positive expected revision required".into(),
        ));
    }
    Ok(())
}
// A sealed input can still belong to a workload waiting for its failure reply.
pub(crate) fn retained_workload(record: &EnvironmentRecord) -> Option<&str> {
    let capture = record.observation.as_ref()?.capture.as_ref()?;
    capture.retained_input.as_ref()?;
    Some(&capture.operation_id)
}

#[async_trait]
pub trait CheckpointCooperation: Send + Sync {
    async fn filesystem_status(
        &self,
        _record: &EnvironmentRecord,
        _preparing: bool,
    ) -> Result<PreparedCheckpoint> {
        Err(Error::Unavailable(
            "filesystem capture requires runtime control".into(),
        ))
    }
    async fn workload_status(
        &self,
        _record: &EnvironmentRecord,
    ) -> Result<Option<adx_core::runtime::RuntimeStatus>> {
        Ok(None)
    }
    async fn finish_workload(
        &self,
        _record: &EnvironmentRecord,
        _id: &str,
        _error: Option<String>,
    ) -> Result<()> {
        Err(Error::Unavailable(
            "workload checkpoint acknowledgement unsupported".into(),
        ))
    }
    async fn resumed(&self, _record: &EnvironmentRecord, _id: &str) -> Result<()> {
        Err(Error::Unavailable(
            "checkpoint handoff observation unsupported".into(),
        ))
    }
    /// Single checkpoint preparation entry with its fixed phase deadline.
    async fn prepare_plan(
        &self,
        record: &EnvironmentRecord,
        plan: PreparePlan,
    ) -> Result<PreparedCheckpoint>;
    /// Resolve a failed snapshot prepare before any backend dispatch. An error
    /// leaves the outcome unknown and the original reservation in place.
    async fn rollback_snapshot_prepare(
        &self,
        record: &EnvironmentRecord,
        id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimePhase> {
        self.abort_unstarted_until(record, id, deadline).await?;
        Ok(RuntimePhase::Running)
    }
    /// Caller guarantees the backend never started capture, either locally
    /// or via an explicit rejection from the backend before dispatch. Wait
    /// until the original execution is Running again, bounded by deadline.
    async fn abort_unstarted_until(
        &self,
        record: &EnvironmentRecord,
        operation_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<()>;
}

/// Abort runs after the preparation budget may already have elapsed; keep a
/// short independent recovery budget so an unstarted execution is not failed
/// solely because preparation reached its deadline.
pub(crate) fn abort_deadline(operation_timeout: std::time::Duration) -> tokio::time::Instant {
    tokio::time::Instant::now()
        + operation_timeout.min(std::time::Duration::from_millis(
            adx_core::runtime::MAX_ABORT_RECOVERY_BUDGET_MILLIS,
        ))
}
#[async_trait]
impl CheckpointCooperation for crate::runtime_control::RuntimeControlClient {
    async fn filesystem_status(
        &self,
        record: &EnvironmentRecord,
        preparing: bool,
    ) -> Result<PreparedCheckpoint> {
        let status = self.status(record).await?;
        if let Some(failure) = status.failure {
            return Err(Error::ProbeFailed(failure));
        }
        if status.phase != adx_core::runtime::RuntimePhase::Running
            || (preparing && status.requested_checkpoint.is_some())
        {
            return Err(Error::Conflict);
        }
        status.validate_required_services(record.spec.required_services())?;
        Ok(PreparedCheckpoint {
            supports_source_ip_control: status.supports_source_ip_control,
        })
    }
    async fn prepare_plan(
        &self,
        record: &EnvironmentRecord,
        plan: PreparePlan,
    ) -> Result<PreparedCheckpoint> {
        let status = self.status_until(record, plan.deadline).await?;
        let request = adx_core::runtime::PrepareCheckpoint {
            idle_revision: plan.idle_revision,
            hooks: plan.hooks,
            preparation_deadline_unix_millis: plan.preparation_deadline_unix_millis,
            identity: Self::identity(record),
            operation_id: plan.operation_id,
            expected_revision: status.revision,
        };
        self.prepare_request_until(record, request, plan.deadline)
            .await
            .map(|status| PreparedCheckpoint {
                supports_source_ip_control: status.supports_source_ip_control,
            })
    }
    async fn workload_status(
        &self,
        record: &EnvironmentRecord,
    ) -> Result<Option<adx_core::runtime::RuntimeStatus>> {
        let status = if self.uses_stream() {
            match self.pending_checkpoint(record)? {
                Some(status) => status,
                // No observation after a disconnect is not an acknowledgement.
                None if retained_workload(record).is_some() => {
                    return Err(Error::Unavailable(
                        "workload checkpoint status unknown".into(),
                    ))
                }
                None => return Ok(None),
            }
        } else {
            self.status(record).await?
        };
        Ok(status.requested_checkpoint.is_some().then_some(status))
    }
    async fn finish_workload(
        &self,
        record: &EnvironmentRecord,
        id: &str,
        error: Option<String>,
    ) -> Result<()> {
        self.finish_checkpoint(record, id, error).await.map(|_| ())
    }
    async fn resumed(&self, record: &EnvironmentRecord, id: &str) -> Result<()> {
        if self.wait_resume_notification(record, id).await? {
            return Ok(());
        }
        loop {
            let status = self.status(record).await?;
            if let Some(failure) = status.failure {
                return Err(Error::ProbeFailed(failure));
            }
            let cp = status.checkpoint.as_ref().ok_or(Error::Conflict)?;
            if cp.operation_id != id {
                return Err(Error::Conflict);
            }
            if status.phase == RuntimePhase::Running && cp.phase == CheckpointPhase::Resumed {
                return Ok(());
            }
            if status.phase == RuntimePhase::Failed || cp.phase == CheckpointPhase::Failed {
                return Err(Error::Unavailable("checkpoint handoff failed".into()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    async fn rollback_snapshot_prepare(
        &self,
        record: &EnvironmentRecord,
        id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimePhase> {
        // Status is a fresh, identity-checked request. A rejected prepare or a
        // successful guest-side rollback leaves no barrier for Abort to undo.
        let mut status = self.status_until(record, deadline).await?;
        if status.phase == RuntimePhase::Prepared
            && status
                .checkpoint
                .as_ref()
                .is_some_and(|cp| cp.operation_id == id && cp.phase == CheckpointPhase::Prepared)
        {
            // The abort reply itself may be lost after Execd released the guest.
            status = match self
                .abort_request_until(record, id, status.revision, Some(deadline))
                .await
            {
                Ok(aborted) => aborted,
                Err(_) => self.status_until(record, deadline).await?,
            };
        }
        if status.phase == RuntimePhase::Running
            && (status.failure.is_some()
                || status.checkpoint.as_ref().is_some_and(|cp| {
                    matches!(
                        cp.phase,
                        CheckpointPhase::Preparing | CheckpointPhase::Prepared
                    )
                }))
        {
            return Err(Error::Conflict);
        }
        Ok(status.phase)
    }
    async fn abort_unstarted_until(
        &self,
        record: &EnvironmentRecord,
        id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        self.abort_unstarted_before(record, id, deadline).await
    }
}

pub(crate) struct CheckpointServices {
    pub store: std::sync::Arc<dyn CheckpointAccess>,
    pub cooperation: std::sync::Arc<dyn CheckpointCooperation>,
}

#[cfg(test)]
mod pause_request_storage_tests {
    use super::*;
    use adx_core::lifecycle::{CheckpointStorage, RetentionPolicy};

    #[test]
    fn abort_deadline_is_bounded_for_sufficient_and_expired_preparation_budgets() {
        let now = tokio::time::Instant::now();
        let long = abort_deadline(std::time::Duration::from_secs(30));
        let after = tokio::time::Instant::now();
        assert!(long > now);
        assert!(long <= after + std::time::Duration::from_secs(5));
        let short = abort_deadline(std::time::Duration::from_millis(800));
        let after = tokio::time::Instant::now();
        assert!(short > now);
        assert!(short <= after + std::time::Duration::from_millis(800));
    }

    fn request(storage: Option<CheckpointStorage>) -> PauseRequest {
        PauseRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            disconnect_streams_after_seconds: None,
            operation_id: "pause-1".into(),
            expected_revision: 1,
            retention: RetentionPolicy::Ttl { ttl_seconds: 60 },
            timeout_seconds: 30,
            storage,
        }
    }

    #[test]
    fn no_override_keeps_the_spec_storage() {
        let request = request(None);
        for spec in [CheckpointStorage::Configured, CheckpointStorage::Local] {
            assert_eq!(request.resolve_storage(spec), Ok(spec));
        }
    }

    #[test]
    fn shared_override_wins_over_any_spec_storage() {
        let request = request(Some(CheckpointStorage::Shared));
        for spec in [CheckpointStorage::Configured, CheckpointStorage::Local] {
            assert_eq!(request.resolve_storage(spec), Ok(CheckpointStorage::Shared));
        }
    }

    #[test]
    fn weaker_override_directions_are_rejected() {
        for storage in [CheckpointStorage::Local, CheckpointStorage::Configured] {
            let request = request(Some(storage));
            for spec in [CheckpointStorage::Configured, CheckpointStorage::Local] {
                assert!(request.resolve_storage(spec).is_err());
            }
        }
    }
}
