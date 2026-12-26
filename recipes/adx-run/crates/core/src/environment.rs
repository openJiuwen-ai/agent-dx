//! General Environment capability boundary shared by Gateway adapters and Activator clients.
//! Preserves the canonical Platform SchedulingFailure diagnostic; contains no
//! Coordinator/Adxlet identities, Platform storage keys or business invoke protocol.
use crate::{Resources, Service, TemplateVersion, ValidationResult};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionSpec {
    pub image: String,
    pub isolation_runtime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
    /// Set from the published template only after selecting Golden for a new Environment.
    #[serde(
        default = "crate::default_true",
        skip_serializing_if = "crate::is_true"
    )]
    pub prefer_golden_snapshot_source: bool,
    /// Managed Agent execution inherits the captured or image process.
    #[serde(default)]
    pub inherit_entrypoint: bool,
    /// Empty for image inheritance or an idle environment.
    pub entrypoint: Vec<String>,
    pub working_dir: String,
    pub user: Option<String>,
    pub env: BTreeMap<String, String>,
    pub resources: Resources,
    #[serde(
        default,
        skip_serializing_if = "crate::lifecycle::LifecyclePolicy::is_default"
    )]
    pub lifecycle: crate::lifecycle::LifecyclePolicy,
    #[serde(deserialize_with = "crate::reject_ignored_fields")]
    pub service: Vec<Service>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network: Option<crate::network::TemplateNetwork>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::mounts::Mount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub init_timeout_seconds: Option<u64>,
    #[serde(
        default,
        deserialize_with = "crate::reject_ignored_fields",
        skip_serializing_if = "Option::is_none"
    )]
    pub readiness_probe: Option<crate::probes::ReadinessProbe>,
    #[serde(
        default,
        deserialize_with = "crate::probes::healthcheck_input",
        skip_serializing_if = "Option::is_none"
    )]
    pub healthcheck: Option<crate::probes::Healthcheck>,
}
impl From<&TemplateVersion> for ExecutionSpec {
    fn from(value: &TemplateVersion) -> Self {
        Self {
            image: value.image.clone(),
            isolation_runtime: value.isolation_runtime.clone(),
            snapshot_id: None,
            prefer_golden_snapshot_source: true,
            inherit_entrypoint: true,
            entrypoint: vec![],
            working_dir: String::new(),
            user: None,
            env: value.env.clone(),
            resources: value.resources.clone(),
            lifecycle: value.lifecycle.clone(),
            service: value.service.clone(),
            network: value.network.clone(),
            mounts: value.mounts.clone(),
            init_timeout_seconds: value.init_timeout_seconds,
            readiness_probe: value.readiness_probe.clone(),
            healthcheck: value.healthcheck.clone(),
        }
    }
}
impl ExecutionSpec {
    pub fn validate(&self) -> ValidationResult {
        let template = TemplateVersion {
            name: "execution".into(),
            shared_service: false,
            admission_wait_timeout_ms: None,
            version: "1".into(),
            image: self.image.clone(),
            isolation_runtime: self.isolation_runtime.clone(),
            prewarm_recipe: None,
            auto_prepare_snapshot: false,
            prefer_golden_snapshot_source: true,
            snapshot_preparation: None,
            env: self.env.clone(),
            resources: self.resources.clone(),
            lifecycle: self.lifecycle.clone(),
            service: self.service.clone(),
            network: self.network.clone(),
            mounts: self.mounts.clone(),
            volumes: vec![],
            init_timeout_seconds: self.init_timeout_seconds,
            readiness_probe: self.readiness_probe.clone(),
            healthcheck: self.healthcheck.clone(),
        };
        template.validate()?;
        for mount in &self.mounts {
            mount.validate()?;
        }
        if self.inherit_entrypoint {
            if !self.entrypoint.is_empty() || !self.working_dir.is_empty() || self.user.is_some() {
                return Err("image process inheritance cannot include startup overrides".into());
            }
        } else {
            if self
                .entrypoint
                .first()
                .is_some_and(|arg| arg.trim().is_empty())
                || self.entrypoint.iter().any(|arg| arg.contains('\0'))
            {
                return Err("entrypoint requires a nonempty executable and NUL-free argv".into());
            }
            if !self.working_dir.starts_with('/')
                || self.working_dir.contains('\0')
                || self.working_dir.split('/').any(|part| part == "..")
            {
                return Err(
                    "working_dir must be an absolute environment path without parent traversal"
                        .into(),
                );
            }
        }

        if self
            .user
            .as_ref()
            .is_some_and(|s| s.trim().is_empty() || s.contains('\0'))
        {
            return Err("invalid process user".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateEnvironment {
    pub id: String,
    pub tenant: String,
    // Preparation jobs also read ExecutionSpec. Keep resource and lifecycle inputs strict here.
    #[serde(deserialize_with = "crate::reject_ignored_fields")]
    pub execution: ExecutionSpec,
    /// Request metadata, not part of environment identity or execution specification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_unix_ms: Option<u64>,
    /// Transport attempt only; advances after confirmed cancellation before assignment.
    #[serde(default)]
    pub creation_attempt: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnvironmentPhase {
    Creating,
    Running,
    Pausing,
    Paused,
    Resuming,
    Failed,
    Deleted,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentObservation {
    pub id: String,
    pub tenant: String,
    pub phase: EnvironmentPhase,
    pub ready: bool,
    pub runtime_id: Option<String>,
    #[serde(default)]
    pub assignment_generation: Option<u64>,
    #[serde(default)]
    pub creation_generation: Option<u64>,
    pub message: Option<String>,
    /// Platform's terminal observation for the execution, when it recorded one.
    #[serde(default)]
    pub failure: Option<adx_core::RuntimeFailure>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "message", rename_all = "snake_case")]
pub enum EnvironmentError {
    /// Absent from the caller's scope. On delete, completes binding cleanup, not a physical-deletion guarantee.
    NotFound,
    Invalid(String),
    Unsupported(String),
    Conflict(String),
    Unavailable(String),
    OutcomeUnknown(String),
    SnapshotAdmissionStale,
    /// The platform returned a non-retryable terminal failure for this exact CREATE.
    CreationFailed,
    /// Coordinator confirmed cancellation before assignment, not an ambiguous RPC timeout.
    SchedulingCancelled(Box<adx_core::scheduling::SchedulingFailure>),
}
impl std::fmt::Display for EnvironmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for EnvironmentError {}

/// Platform-owned description; optional fields are unavailable, never synthesized state.
#[derive(Debug, Clone)]
pub struct EnvironmentInfo {
    pub observation: EnvironmentObservation,
    pub node_ip: Option<String>,
    pub environment_ip: Option<String>,
    pub execution: Option<ExecutionSpec>,
}
/// The Agent service owns template recipes and the Environment identities reserved by Bindings.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SnapshotOwner {
    Template {
        name: String,
        version: String,
    },
    Binding {
        binding_id: String,
        environment_id: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum SnapshotChange {
    Acquire { owner: SnapshotOwner },
    AcquireBinding { owner: SnapshotOwner, revision: u64 },
    CancelPending { owner: SnapshotOwner, revision: u64 },
    Release { owner: SnapshotOwner },
    Retire,
}
#[async_trait]
pub trait Environment: Send + Sync {
    async fn snapshot_revision(&self, _tenant: &str, _id: &str) -> Result<u64, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "snapshot revision unavailable".into(),
        ))
    }
    async fn update_snapshot_reference(
        &self,
        _tenant: &str,
        _snapshot_id: &str,
        _change: &SnapshotChange,
    ) -> Result<(), EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "snapshot reference management unavailable".into(),
        ))
    }
    fn freeze_preparation(
        &self,
        _tenant: &str,
        _job_id: &str,
        _seed: &crate::prewarm::SeedExecution,
    ) -> Result<Option<serde_json::Value>, EnvironmentError> {
        Ok(None)
    }
    async fn prepare_snapshot(
        &self,
        _tenant: &str,
        _job_id: &str,
        _seed: &crate::prewarm::SeedExecution,
        _deadline_unix_ms: u64,
    ) -> Result<crate::prewarm::SeedResult, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "snapshot preparation unavailable".into(),
        ))
    }
    /// Returns whether the tenant can currently use this fixed Golden input.
    async fn golden_available(
        &self,
        _tenant: &str,
        _snapshot_id: &str,
        _image: &str,
        _runtime: &str,
    ) -> Result<bool, EnvironmentError> {
        Ok(false)
    }
    async fn ensure_volume(
        &self,
        _tenant: &str,
        _owner_id: &str,
        _spec: &crate::volumes::VolumeSpec,
    ) -> Result<crate::volumes::VolumeRef, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "Volume management unavailable".into(),
        ))
    }
    /// Called after confirmed deletion/absence; implementations release only this lifecycle's associations.
    async fn release_volumes(
        &self,
        _tenant: &str,
        _owner_id: &str,
    ) -> Result<(), EnvironmentError> {
        Ok(())
    }
    async fn describe(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentInfo>, EnvironmentError> {
        Ok(self
            .get(tenant, id)
            .await?
            .map(|observation| EnvironmentInfo {
                observation,
                node_ip: None,
                environment_ip: None,
                execution: None,
            }))
    }
    /// A fresh, tenant-filtered Platform directory; no ADX instance index is maintained.
    async fn list(&self, _tenant: &str) -> Result<Vec<EnvironmentInfo>, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "Environment directory unavailable".into(),
        ))
    }
    /// Local admission validation only; implementations may reject deployment
    /// capabilities before any state or execution is created.
    fn validate_execution(&self, execution: &ExecutionSpec) -> Result<(), EnvironmentError> {
        execution.validate().map_err(EnvironmentError::Invalid)
    }
    /// Must be idempotent for a stable tenant/id/spec. Never regenerate id after an unknown response.
    async fn create(
        &self,
        request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError>;
    async fn get(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError>;
    /// Deleted is returned only with backend confirmation/fencing; absence alone may race a late create.
    /// Explicit NotFound permits binding cleanup; authentication and transport failures must
    /// use other errors so they cannot be mistaken for an absent environment.
    async fn delete(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError>;
    /// Pause a Running Environment. Returns only after the Platform durably publishes Paused;
    /// callers must not treat a transport timeout as success. Idempotent for a stable tenant/id:
    /// retries replay the authoritative result rather than conflict. `timeout_seconds` bounds
    /// checkpoint capture only; retention inherits the create-time template policy. A deployment
    /// that cannot pause returns `Unsupported` so the orchestrator blocks instead of degrading.
    async fn pause(
        &self,
        _tenant: &str,
        _id: &str,
        _timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "Environment pause unavailable".into(),
        ))
    }

    /// Replay the same candidate pause operation and arguments while its outcome is unknown.
    async fn pause_candidate(
        &self,
        tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.pause(tenant, id, timeout_seconds).await
    }

    /// Resume a paused Environment. Returns only after the Platform durably publishes
    /// Running; callers must not treat a transport timeout as success. Idempotent for a
    /// stable tenant/id: resuming a Running Environment returns its current observation.
    /// A deployment that cannot resume returns `Unsupported`.
    async fn resume(
        &self,
        _tenant: &str,
        _id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "Environment resume unavailable".into(),
        ))
    }

    /// Pause with an operation identity that is new for this call.
    ///
    /// The platform accepts an operation identity for one state transition. Repeating it
    /// is safe only while the pause it started is still the current state; after the
    /// Environment resumed, a pause that repeats an earlier identity is rejected. Each
    /// pause that follows a resume therefore needs a new identity. A retry of a finished
    /// pause never reaches the platform, because the caller observes the paused state first.
    /// Implementations that cannot vary the identity keep the behavior of [`Self::pause`].
    async fn pause_with_new_identity(
        &self,
        tenant: &str,
        id: &str,
        timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        self.pause(tenant, id, timeout_seconds).await
    }
}
