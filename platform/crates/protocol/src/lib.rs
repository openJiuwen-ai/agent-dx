//! Generated transport contracts and validated conversions, without services.
/// Validated conversions between the access-control wire types of
/// [`control`] and the core schema, and the node-side frame conversion.
pub mod access_control;
mod admission;
mod checkpoint_cleanup;
pub mod directory;
mod envd;
mod environment_control;
mod inline_access;
pub mod inspection;
pub use admission::{scheduling_deadline, scheduling_failure};
mod runtime_profile;
mod snapshots;
pub use snapshots::SnapshotDeletionAck;
mod volumes;
pub mod control {
    tonic::include_proto!("adx.control.v1");
}

pub use adx_core::valid_runtime_id;
use adx_core::{Error, Result};
mod execution;
mod observation;
mod probes;
pub use observation::create_status;
mod scheduling;

/// gRPC metadata key for a typed runtime capability rejection.
const UNSUPPORTED_CAPABILITY_METADATA: &str = "adx-unsupported-capability";

impl From<adx_core::Resources> for control::Resources {
    fn from(value: adx_core::Resources) -> Self {
        Self {
            cpu_millis: value.cpu_millis,
            memory_bytes: value.memory_bytes,
            disk_bytes: value.disk_bytes,
        }
    }
}

impl From<adx_core::oversubscription::Oversubscription> for control::ResourceOversubscription {
    fn from(value: adx_core::oversubscription::Oversubscription) -> Self {
        Self {
            cpu: value.cpu,
            memory: value.memory,
            disk: value.disk,
        }
    }
}

impl TryFrom<control::ResourceOversubscription> for adx_core::oversubscription::Oversubscription {
    type Error = Error;
    fn try_from(value: control::ResourceOversubscription) -> Result<Self> {
        let policy = Self {
            cpu: value.cpu,
            memory: value.memory,
            disk: value.disk,
        };
        policy
            .validate()
            .map_err(|message| Error::Invalid(message.into()))?;
        Ok(policy)
    }
}

impl TryFrom<control::EnvironmentSpec> for adx_core::EnvironmentSpec {
    type Error = Error;
    fn try_from(value: control::EnvironmentSpec) -> Result<Self> {
        if value.snapshot_oversubscription.is_some() {
            return Err(Error::Invalid(
                "snapshot resources must be normalized before admission".into(),
            ));
        }
        let resources = value
            .resources
            .ok_or_else(|| Error::Invalid("resources are required".into()))?;
        let spec = Self {
            run_policy: value.run_policy.map(TryInto::try_into).transpose()?,
            envd: value.envd.map(Into::into),
            access: value.access.map(TryInto::try_into).transpose()?,
            compatibility: value.compatibility.map(Into::into),
            runtime_profile: value.runtime_profile.map(TryInto::try_into).transpose()?,
            snapshot_id: value.snapshot_id,
            lifecycle: value
                .lifecycle
                .map(TryInto::try_into)
                .transpose()?
                .unwrap_or_default(),
            env: value.env.into_iter().collect(),
            id: value.id,
            tenant_id: value.tenant_id,
            image: value.image,
            runtime_class: value.runtime_class,
            resources: adx_core::Resources {
                cpu_millis: resources.cpu_millis,
                memory_bytes: resources.memory_bytes,
                disk_bytes: resources.disk_bytes,
            },
            priority: value.priority,
            scheduling: value
                .scheduling
                .map(TryInto::try_into)
                .transpose()?
                .unwrap_or_default(),
            execution: value
                .execution
                .map(TryInto::try_into)
                .transpose()?
                .unwrap_or_default(),
        };
        spec.validate()?;
        Ok(spec)
    }
}

impl From<adx_core::EnvironmentSpec> for control::EnvironmentSpec {
    fn from(value: adx_core::EnvironmentSpec) -> Self {
        Self {
            snapshot_oversubscription: None,
            run_policy: value.run_policy.map(Into::into),
            envd: value.envd.map(Into::into),
            access: value.access.map(Into::into),
            compatibility: value.compatibility.map(Into::into),
            runtime_profile: value.runtime_profile.map(Into::into),
            snapshot_id: value.snapshot_id,
            lifecycle: Some(value.lifecycle.into()),
            env: value.env.into_iter().collect(),
            id: value.id,
            tenant_id: value.tenant_id,
            image: value.image,
            runtime_class: value.runtime_class,
            resources: Some(value.resources.into()),
            priority: value.priority,
            scheduling: Some(value.scheduling.into()),
            execution: Some(value.execution.into()),
        }
    }
}

impl TryFrom<control::Assignment> for adx_core::Assignment {
    type Error = Error;
    fn try_from(value: control::Assignment) -> Result<Self> {
        if value.environment_id.trim().is_empty()
            || value.node_id.trim().is_empty()
            || value.generation == 0
        {
            return Err(Error::Invalid(
                "assignment requires environment, node and generation".into(),
            ));
        }
        let devices: Vec<adx_core::scheduling::DeviceAllocation> = value
            .devices
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<_>>()?;
        adx_core::scheduling::validate_allocations(&devices)?;
        Ok(Self {
            devices,
            environment_id: value.environment_id,
            node_id: value.node_id,
            shard_id: value.shard_id as usize,
            generation: value.generation,
        })
    }
}

impl TryFrom<adx_core::Assignment> for control::Assignment {
    type Error = Error;
    fn try_from(value: adx_core::Assignment) -> Result<Self> {
        adx_core::scheduling::validate_allocations(&value.devices)?;
        Ok(Self {
            devices: value.devices.into_iter().map(Into::into).collect(),
            environment_id: value.environment_id,
            node_id: value.node_id,
            shard_id: u32::try_from(value.shard_id)
                .map_err(|_| Error::Invalid("shard id overflow".into()))?,
            generation: value.generation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn missing_resources_and_zero_generation_are_rejected() {
        assert!(adx_core::EnvironmentSpec::try_from(control::EnvironmentSpec::default()).is_err());
        assert!(adx_core::Assignment::try_from(control::Assignment::default()).is_err());
    }

    #[test]
    fn environment_spec_round_trip_preserves_units_and_priority() {
        let value = adx_core::EnvironmentSpec {
            run_policy: Some(adx_core::environment_control::RunPolicy {
                timeout_seconds: 90_000,
                action: adx_core::environment_control::RunExpiryAction::Pause,
            }),
            envd: Some(adx_core::envd::EnvdServiceConfig {
                version: "0.9.0".into(),
                gateway_auth: false,
                access_token: Some("a".repeat(32)),
                ingress_sources: Vec::new(),
            }),
            access: Some(adx_core::inline_access::EnvironmentAccessConfig {
                inline_policy: Some(adx_core::inline_access::InlinePolicy {
                    rules: vec![adx_core::inline_access::EgressRule {
                        r#match: adx_core::inline_access::EgressMatch {
                            scheme: "http".into(),
                            host: "api.example.com".into(),
                            port: 80,
                            method: Some("POST".into()),
                            path_exact: Some("/api".into()),
                        },
                        set_request_headers: [("X-API-Key".to_string(), "secret".to_string())]
                            .into_iter()
                            .collect(),
                    }],
                }),
            }),
            compatibility: Some(adx_core::environment_control::EnvironmentCompatibility {
                template_id: "template-id".into(),
                envd_access_token: "a".repeat(32),
                traffic_access_token: "b".repeat(32),
                allow_public_traffic: false,
            }),
            runtime_profile: None,
            snapshot_id: None,
            lifecycle: adx_core::lifecycle::LifecyclePolicy {
                hooks: Some(adx_core::lifecycle::LifecycleHooks {
                    pre_pause: Some(adx_core::lifecycle::LifecycleHook {
                        exec: adx_core::lifecycle::HookExec {
                            command: vec!["/app/pre".into()],
                        },
                        timeout_seconds: 10,
                    }),
                    post_resume: Some(adx_core::lifecycle::LifecycleHook {
                        exec: adx_core::lifecycle::HookExec {
                            command: vec!["/app/post".into(), "--ready".into()],
                        },
                        timeout_seconds: 5,
                    }),
                }),
                termination_grace_period_seconds: 30,
                ..Default::default()
            },
            env: Default::default(),
            scheduling: Default::default(),
            id: "a".into(),
            tenant_id: "t".into(),
            image: "image".into(),
            runtime_class: "runtime".into(),
            resources: adx_core::Resources {
                cpu_millis: 1500,
                memory_bytes: 2 * 1024 * 1024 * 1024,
                disk_bytes: u64::MAX,
            },
            priority: -10,
            execution: Default::default(),
        };
        let bytes = control::EnvironmentSpec::from(value.clone()).encode_to_vec();
        let decoded = control::EnvironmentSpec::decode(bytes.as_slice()).unwrap();
        assert_eq!(adx_core::EnvironmentSpec::try_from(decoded).unwrap(), value);
    }

    #[test]
    fn run_policy_rejects_unspecified_action() {
        assert!(
            adx_core::environment_control::RunPolicy::try_from(control::RunPolicy {
                timeout_seconds: 60,
                action: 0,
            })
            .is_err()
        );
    }

    #[test]
    fn unsupported_capability_round_trips_through_grpc_status() {
        let node_status = status(adx_core::Error::UnsupportedCapability(
            adx_core::UnsupportedCapability::CheckpointRestore,
        ));

        assert_eq!(node_status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            node_status
                .metadata()
                .get(UNSUPPORTED_CAPABILITY_METADATA)
                .unwrap(),
            "checkpoint_restore",
        );
        let coordinator_status = status(dependency_status(node_status));
        assert_eq!(
            unsupported_capability(&coordinator_status),
            Some(adx_core::UnsupportedCapability::CheckpointRestore),
        );
    }

    #[test]
    fn capability_metadata_requires_a_known_capability_and_invalid_argument() {
        let mut unknown = tonic::Status::invalid_argument("unsupported capability");
        unknown.metadata_mut().insert(
            UNSUPPORTED_CAPABILITY_METADATA,
            tonic::metadata::MetadataValue::from_static("unknown"),
        );
        assert_eq!(unsupported_capability(&unknown), None);
        assert_eq!(
            dependency_status(unknown),
            adx_core::Error::Invalid("remote request rejected".into()),
        );

        let mut unavailable = tonic::Status::unavailable("backend unavailable");
        unavailable.metadata_mut().insert(
            UNSUPPORTED_CAPABILITY_METADATA,
            tonic::metadata::MetadataValue::from_static("checkpoint_restore"),
        );
        assert_eq!(unsupported_capability(&unavailable), None);
        assert_eq!(
            dependency_status(unavailable),
            adx_core::Error::Unavailable("control RPC unavailable".into()),
        );
    }

    #[test]
    fn dependency_status_preserves_auth_rejections_and_internal_diagnostics() {
        for (wire_code, code) in [
            (
                tonic::Code::PermissionDenied,
                adx_core::BackendFailureCode::PermissionDenied,
            ),
            (
                tonic::Code::Unauthenticated,
                adx_core::BackendFailureCode::Unauthenticated,
            ),
        ] {
            let error =
                dependency_status(tonic::Status::new(wire_code, "node credentials rejected"));
            assert_eq!(
                error,
                Error::BackendFailure {
                    code,
                    message: "control RPC: node credentials rejected".into(),
                }
            );
            let forwarded = status(error);
            assert_eq!(forwarded.code(), wire_code);
            assert_eq!(
                forwarded.message(),
                "control RPC: node credentials rejected"
            );
        }
        assert_eq!(
            dependency_status(tonic::Status::internal("volume catalog decode failed")),
            Error::Unavailable("control RPC Internal: volume catalog decode failed".into()),
        );
    }
}

/// Node-local binding and activity contracts.
pub mod relay {
    tonic::include_proto!("adx.node.v1");
}

pub mod auth;

impl TryFrom<control::EnvironmentRecord> for adx_core::EnvironmentRecord {
    type Error = Error;
    fn try_from(v: control::EnvironmentRecord) -> Result<Self> {
        let spec: adx_core::EnvironmentSpec = v
            .spec
            .ok_or_else(|| Error::Invalid("spec required".into()))?
            .try_into()?;
        let assignment: adx_core::Assignment = v
            .assignment
            .ok_or_else(|| Error::Invalid("assignment required".into()))?
            .try_into()?;
        if spec.id != assignment.environment_id {
            return Err(Error::Conflict);
        }
        adx_core::scheduling::validate_device_assignment(
            &spec.scheduling.devices,
            &assignment.devices,
        )?;
        let state = match control::EnvironmentState::try_from(v.state) {
            Ok(control::EnvironmentState::Pending) => adx_core::EnvironmentState::Pending,
            Ok(control::EnvironmentState::Starting) => adx_core::EnvironmentState::Starting,
            Ok(control::EnvironmentState::Running) => adx_core::EnvironmentState::Running,
            Ok(control::EnvironmentState::Deleting) => adx_core::EnvironmentState::Deleting,
            Ok(control::EnvironmentState::Deleted) => adx_core::EnvironmentState::Deleted,
            Ok(control::EnvironmentState::Pausing) => adx_core::EnvironmentState::Pausing,
            Ok(control::EnvironmentState::Paused) => adx_core::EnvironmentState::Paused,
            Ok(control::EnvironmentState::Resuming) => adx_core::EnvironmentState::Resuming,
            Ok(control::EnvironmentState::Failed) => adx_core::EnvironmentState::Failed,
            _ => return Err(Error::Invalid("unknown environment state".into())),
        };
        let runtime = v
            .runtime
            .ok_or_else(|| Error::Invalid("runtime required".into()))?;
        let runtime_ip = if runtime.ip.is_empty() {
            None
        } else {
            Some(
                runtime
                    .ip
                    .parse()
                    .map_err(|_| Error::Invalid("invalid runtime IP".into()))?,
            )
        };
        Ok(Self {
            spec,
            assignment,
            state,
            revision: v.revision,
            restart_attempts: v.restart_attempts,
            restart_pending: v.restart_pending,
            runtime: adx_core::Runtime {
                control_auth: match control::ControlAuthMode::try_from(runtime.control_auth)
                    .map_err(|_| {
                        Error::Invalid("unknown runtime control authentication mode".into())
                    })? {
                    control::ControlAuthMode::Token => adx_core::ControlAuthMode::Token,
                    control::ControlAuthMode::SourceIp => adx_core::ControlAuthMode::SourceIp,
                },
                control_token_hash: if runtime.control_token_hash.is_empty() {
                    None
                } else {
                    Some(runtime.control_token_hash.try_into().map_err(|_| {
                        Error::Invalid("invalid runtime control token hash length".into())
                    })?)
                },
                id: runtime.id,
                ip: runtime_ip,
            },
            resources_held: v.resources_held,
            snapshot_source: v.snapshot_source.map(TryInto::try_into).transpose()?,
            checkpoint: v.checkpoint.map(TryInto::try_into).transpose()?,
            execution_artifacts: v
                .execution_artifacts
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()?,
            last_operation: v.last_operation.map(TryInto::try_into).transpose()?,
            failure: v.failure.map(TryInto::try_into).transpose()?,
            observation: v.observation.map(TryInto::try_into).transpose()?,
        })
    }
}
impl TryFrom<adx_core::EnvironmentRecord> for control::EnvironmentRecord {
    type Error = Error;
    fn try_from(v: adx_core::EnvironmentRecord) -> Result<Self> {
        let state = match v.state {
            adx_core::EnvironmentState::Pending => control::EnvironmentState::Pending,
            adx_core::EnvironmentState::Starting => control::EnvironmentState::Starting,
            adx_core::EnvironmentState::Running => control::EnvironmentState::Running,
            adx_core::EnvironmentState::Deleting => control::EnvironmentState::Deleting,
            adx_core::EnvironmentState::Deleted => control::EnvironmentState::Deleted,
            adx_core::EnvironmentState::Pausing => control::EnvironmentState::Pausing,
            adx_core::EnvironmentState::Paused => control::EnvironmentState::Paused,
            adx_core::EnvironmentState::Resuming => control::EnvironmentState::Resuming,
            adx_core::EnvironmentState::Failed => control::EnvironmentState::Failed,
        };
        Ok(Self {
            // Filled from Coordinator-owned creation metadata on public reads/CREATE.
            creation_request_id: String::new(),
            creation_generation: 0,
            spec: Some(v.spec.into()),
            assignment: Some(v.assignment.try_into()?),
            state: state as i32,
            revision: v.revision,
            restart_attempts: v.restart_attempts,
            restart_pending: v.restart_pending,
            failure: v.failure.map(|failure| Box::new(failure.into())),
            observation: v.observation.map(Into::into),
            runtime: Some(control::Runtime {
                control_auth: match v.runtime.control_auth {
                    adx_core::ControlAuthMode::Token => control::ControlAuthMode::Token,
                    adx_core::ControlAuthMode::SourceIp => control::ControlAuthMode::SourceIp,
                } as i32,
                control_token_hash: v
                    .runtime
                    .control_token_hash
                    .map(Vec::from)
                    .unwrap_or_default(),
                id: v.runtime.id,
                ip: v.runtime.ip.map(|ip| ip.to_string()).unwrap_or_default(),
            }),
            resources_held: v.resources_held,
            snapshot_source: v.snapshot_source.map(Into::into),
            checkpoint: v.checkpoint.map(Into::into),
            execution_artifacts: v.execution_artifacts.into_iter().map(Into::into).collect(),
            last_operation: v.last_operation.map(Into::into),
        })
    }
}
/// Trailer metadata marking a rejection as "not accepted": the request was
/// refused before any effect, so the same request may be retried, against
/// another replica or the next primary, with the same identity. Callers must
/// distinguish this from an ordinary `Unavailable`, which may follow an
/// applied write (outcome unknown).
pub const NOT_ACCEPTED_METADATA: &str = "adx-not-accepted";

/// A structured "handover or drain in progress; not accepted" rejection.
/// Used by a coordinator draining for handover and by replicas rejecting
/// work while shutting down.
pub fn not_accepted(message: impl Into<String>) -> tonic::Status {
    let mut status = tonic::Status::unavailable(message);
    status.metadata_mut().insert(
        NOT_ACCEPTED_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

/// Whether a status is a structured "not accepted" rejection.
pub fn not_accepted_status(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get(NOT_ACCEPTED_METADATA)
        .is_some_and(|value| value.as_bytes() == b"true")
}

pub fn status(error: adx_core::Error) -> tonic::Status {
    match error {
        Error::UnsupportedCapability(capability) => {
            let mut status = tonic::Status::invalid_argument(format!(
                "capability not supported: {capability}"
            ));
            status.metadata_mut().insert(
                UNSUPPORTED_CAPABILITY_METADATA,
                tonic::metadata::MetadataValue::from_static(capability.wire_name()),
            );
            status
        }
        adx_core::Error::SnapshotInUse { sandbox_ids, template_ids } => tonic::Status::with_details(
            tonic::Code::FailedPrecondition, "snapshot is in use",
            serde_json::json!({"code":"SNAPSHOT_IN_USE", "sandbox_ids":sandbox_ids, "template_ids":template_ids}).to_string().into_bytes().into(),
        ),
        Error::BackendFailure { code, message } => {
            let mut status = tonic::Status::new(backend_wire_code(code), message);
            status.metadata_mut().insert(
                "adx-backend-failure",
                tonic::metadata::MetadataValue::from_static("true"),
            );
            status
        }
        Error::Invalid(message) => tonic::Status::invalid_argument(message),
        Error::Conflict => tonic::Status::failed_precondition("identity or version conflict"),
        Error::NotFound => tonic::Status::not_found("environment or node not found"),
        Error::NoCapacity => tonic::Status::resource_exhausted("capacity unavailable"),
        Error::VolumeBusy(uid) => tonic::Status::with_details(
            tonic::Code::ResourceExhausted, "waiting for Volume",
            serde_json::json!({"code":"WAITING_FOR_VOLUME", "volume_uid":uid}).to_string().into_bytes().into(),
        ),
        Error::SnapshotAdmissionStale => {
            let mut status = tonic::Status::unavailable("snapshot admission revision changed");
            status.metadata_mut().insert(
                adx_core::snapshots::ADMISSION_STALE_HEADER,
                tonic::metadata::MetadataValue::from_static("true"),
            );
            status
        }
        Error::Unavailable(message) => tonic::Status::unavailable(message),
        Error::ResponseTimeout(message) => tonic::Status::deadline_exceeded(message),
        Error::DeadlineExceeded(message) => {
            let failure = adx_core::RuntimeFailure {
                reason: adx_core::RuntimeFailureReason::DeadlineExceeded,
                message: message.clone(),
                exit_code: None,
                probe_failure: None,
                quota: None,
            };
            match serde_json::to_vec(&failure) {
                Ok(details) => tonic::Status::with_details(
                    tonic::Code::DeadlineExceeded,
                    message,
                    details.into(),
                ),
                Err(_) => tonic::Status::internal("deadline failure encoding failed"),
            }
        }
        Error::ProbeFailed(failure) => match serde_json::to_vec(&failure) {
            Ok(details) => tonic::Status::with_details(
                tonic::Code::FailedPrecondition,
                failure.message.clone(),
                details.into(),
            ),
            Err(_) => tonic::Status::internal("probe failure encoding failed"),
        },
    }
}
/// Preserve explicit authentication/permission rejections with existing failure
/// codes. Internal responses retain diagnostics without implying a terminal
/// execution; the caller still decides retries from its operation stage.
pub fn dependency_status(status: tonic::Status) -> Error {
    if let Some(capability) = unsupported_capability(&status) {
        return Error::UnsupportedCapability(capability);
    }
    if status.code() == tonic::Code::ResourceExhausted {
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(status.details()) {
            if value["code"] == "WAITING_FOR_VOLUME" {
                if let Some(uid) = value["volume_uid"].as_str() {
                    let reference = adx_core::volumes::VolumeRef {
                        id: uid.into(),
                        uid: None,
                    };
                    if reference.validate().is_ok() {
                        return Error::VolumeBusy(uid.into());
                    }
                }
            }
        }
    }
    if let Some(failure) = deadline_failure(&status) {
        return Error::DeadlineExceeded(failure.message);
    }
    if let Ok(failure) = serde_json::from_slice(status.details()) {
        return Error::ProbeFailed(failure);
    }
    match status.code() {
        tonic::Code::PermissionDenied => Error::BackendFailure {
            code: adx_core::BackendFailureCode::PermissionDenied,
            message: format!("control RPC: {}", status.message()),
        },
        tonic::Code::Unauthenticated => Error::BackendFailure {
            code: adx_core::BackendFailureCode::Unauthenticated,
            message: format!("control RPC: {}", status.message()),
        },
        tonic::Code::Internal => {
            Error::Unavailable(format!("control RPC Internal: {}", status.message()))
        }
        tonic::Code::FailedPrecondition => Error::Conflict,
        tonic::Code::NotFound => Error::NotFound,
        tonic::Code::ResourceExhausted => Error::NoCapacity,
        tonic::Code::InvalidArgument => Error::Invalid("remote request rejected".into()),
        _ => Error::Unavailable("control RPC unavailable".into()),
    }
}

/// Return the typed capability rejection encoded in a control-plane status.
pub fn unsupported_capability(status: &tonic::Status) -> Option<adx_core::UnsupportedCapability> {
    if status.code() != tonic::Code::InvalidArgument {
        return None;
    }
    status
        .metadata()
        .get(UNSUPPORTED_CAPABILITY_METADATA)
        .and_then(|value| value.to_str().ok())
        .and_then(adx_core::UnsupportedCapability::from_wire_name)
}

/// A node-confirmed failed create, distinct from a transport wait expiring.
pub fn deadline_failure(status: &tonic::Status) -> Option<adx_core::RuntimeFailure> {
    if status.code() != tonic::Code::DeadlineExceeded {
        return None;
    }
    serde_json::from_slice::<adx_core::RuntimeFailure>(status.details())
        .ok()
        .filter(|failure| failure.reason == adx_core::RuntimeFailureReason::DeadlineExceeded)
}

/// A recovery attempt against a quota-terminated Failed record: a terminal
/// rejection the caller must not retry or rebuild under a new identity.
pub fn quota_recovery_blocked(status: &tonic::Status) -> Option<adx_core::RuntimeFailure> {
    if status.code() != tonic::Code::FailedPrecondition {
        return None;
    }
    serde_json::from_slice::<adx_core::RuntimeFailure>(status.details())
        .ok()
        .filter(|failure| failure.reason == adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded)
}

impl From<adx_core::checkpoint::CaptureMode> for control::CaptureMode {
    fn from(value: adx_core::checkpoint::CaptureMode) -> Self {
        match value {
            adx_core::checkpoint::CaptureMode::Full => Self::Full,
            adx_core::checkpoint::CaptureMode::Filesystem => Self::Filesystem,
        }
    }
}

/// Decode capture mode at protobuf boundaries, including legacy zero values.
pub fn capture_mode(value: i32) -> Result<adx_core::checkpoint::CaptureMode> {
    match control::CaptureMode::try_from(value).ok() {
        Some(control::CaptureMode::Full) => Ok(adx_core::checkpoint::CaptureMode::Full),
        Some(control::CaptureMode::Filesystem) => Ok(adx_core::checkpoint::CaptureMode::Filesystem),
        None => Err(Error::Invalid("invalid capture mode".into())),
    }
}

impl From<adx_core::RestorePoint> for control::RestorePoint {
    fn from(v: adx_core::RestorePoint) -> Self {
        Self {
            mode: control::CaptureMode::from(v.mode) as i32,
            id: v.id,
            expires_at_unix_seconds: v.expires_at_unix_seconds,
            origin: v.origin.map(Into::into),
            source_runtime_id: v.source_runtime_id,
            supports_source_ip_control: v.supports_source_ip_control,
            recovery_profile: v.recovery_profile.into_iter().collect(),
            artifact: Some(control::CheckpointArtifact {
                storage: v.artifact.storage,
                scope: v.artifact.scope,
                location: v.artifact.location,
                size_bytes: v.artifact.size_bytes,
            }),
        }
    }
}
impl TryFrom<control::RestorePoint> for adx_core::RestorePoint {
    type Error = Error;
    fn try_from(v: control::RestorePoint) -> Result<Self> {
        let a = v
            .artifact
            .ok_or_else(|| Error::Invalid("checkpoint artifact required".into()))?;
        if v.id.is_empty()
            || v.source_runtime_id.is_empty()
            || v.expires_at_unix_seconds == Some(0)
            || a.storage.is_empty()
            || a.location.is_empty()
            || a.size_bytes == 0
        {
            return Err(Error::Invalid("invalid checkpoint metadata".into()));
        }
        Ok(Self {
            mode: capture_mode(v.mode)?,
            id: v.id,
            expires_at_unix_seconds: v.expires_at_unix_seconds,
            origin: v.origin.map(TryInto::try_into).transpose()?,
            source_runtime_id: v.source_runtime_id,
            supports_source_ip_control: v.supports_source_ip_control,
            recovery_profile: v.recovery_profile.into_iter().collect(),
            artifact: adx_core::CheckpointArtifact {
                storage: a.storage,
                scope: a.scope,
                location: a.location,
                size_bytes: a.size_bytes,
            },
        })
    }
}
impl From<adx_core::CompletedOperation> for control::CompletedOperation {
    fn from(v: adx_core::CompletedOperation) -> Self {
        Self {
            id: v.id,
            expected_revision: v.expected_revision,
            kind: match v.kind {
                adx_core::LifecycleKind::Pause => 1,
                adx_core::LifecycleKind::Resume => 2,
                adx_core::LifecycleKind::Snapshot => 3,
                adx_core::LifecycleKind::Network => 4,
                adx_core::LifecycleKind::Reload => 5,
            },
        }
    }
}
impl TryFrom<control::CompletedOperation> for adx_core::CompletedOperation {
    type Error = Error;
    fn try_from(v: control::CompletedOperation) -> Result<Self> {
        if v.id.trim().is_empty() || v.id.len() > 128 || v.expected_revision == 0 {
            return Err(Error::Invalid("invalid completed operation".into()));
        }
        Ok(Self {
            id: v.id,
            expected_revision: v.expected_revision,
            kind: match v.kind {
                1 => adx_core::LifecycleKind::Pause,
                2 => adx_core::LifecycleKind::Resume,
                3 => adx_core::LifecycleKind::Snapshot,
                4 => adx_core::LifecycleKind::Network,
                5 => adx_core::LifecycleKind::Reload,
                _ => return Err(Error::Invalid("invalid lifecycle kind".into())),
            },
        })
    }
}

impl TryFrom<control::LifecyclePolicy> for adx_core::lifecycle::LifecyclePolicy {
    type Error = Error;
    fn try_from(v: control::LifecyclePolicy) -> Result<Self> {
        use adx_core::lifecycle::{CheckpointStorage, IdleAction, PausePolicy};
        let policy = Self {
            idle_action: match v.idle_action {
                0 => IdleAction::Delete,
                1 => IdleAction::Pause,
                _ => return Err(Error::Invalid("invalid idle action".into())),
            },
            pause: v
                .pause
                .map(|p| {
                    Ok(PausePolicy {
                        retention: p
                            .retention
                            .ok_or_else(|| Error::Invalid("pause retention required".into()))?
                            .try_into()?,
                        timeout_seconds: p.timeout_seconds,
                        storage: match p.storage {
                            0 => CheckpointStorage::Configured,
                            1 => CheckpointStorage::Local,
                            2 => CheckpointStorage::Shared,
                            _ => return Err(Error::Invalid("invalid checkpoint storage".into())),
                        },
                    })
                })
                .transpose()?,
            idle_timeout_seconds: v.idle_timeout_seconds,
            restart: v.restart.map(|r| adx_core::lifecycle::RestartPolicy {
                max_attempts: r.max_attempts,
                initial_backoff_seconds: r.initial_backoff_seconds,
                max_backoff_seconds: r.max_backoff_seconds,
            }),
            hooks: v.hooks.map(TryInto::try_into).transpose()?,
            termination_grace_period_seconds: v.termination_grace_period_seconds,
        };
        policy.validate()?;
        Ok(policy)
    }
}
impl From<adx_core::lifecycle::LifecyclePolicy> for control::LifecyclePolicy {
    fn from(v: adx_core::lifecycle::LifecyclePolicy) -> Self {
        Self {
            idle_action: match v.idle_action {
                adx_core::lifecycle::IdleAction::Delete => 0,
                adx_core::lifecycle::IdleAction::Pause => 1,
            },
            pause: v.pause.map(|p| control::PausePolicy {
                retention: Some(p.retention.into()),
                timeout_seconds: p.timeout_seconds,
                storage: match p.storage {
                    adx_core::lifecycle::CheckpointStorage::Configured => 0,
                    adx_core::lifecycle::CheckpointStorage::Local => 1,
                    adx_core::lifecycle::CheckpointStorage::Shared => 2,
                },
            }),
            idle_timeout_seconds: v.idle_timeout_seconds,
            restart: v.restart.map(|r| control::RestartPolicy {
                max_attempts: r.max_attempts,
                initial_backoff_seconds: r.initial_backoff_seconds,
                max_backoff_seconds: r.max_backoff_seconds,
            }),
            hooks: v.hooks.map(Into::into),
            termination_grace_period_seconds: v.termination_grace_period_seconds,
        }
    }
}

impl TryFrom<control::LifecycleHooks> for adx_core::lifecycle::LifecycleHooks {
    type Error = Error;
    fn try_from(value: control::LifecycleHooks) -> Result<Self> {
        let convert = |hook: control::LifecycleHook| {
            let exec = hook
                .exec
                .ok_or_else(|| Error::Invalid("lifecycle hook exec required".into()))?;
            let hook = adx_core::lifecycle::LifecycleHook {
                exec: adx_core::lifecycle::HookExec {
                    command: exec.command,
                },
                timeout_seconds: hook.timeout_seconds,
            };
            hook.validate()?;
            Ok(hook)
        };
        let hooks = Self {
            pre_pause: value.pre_pause.map(convert).transpose()?,
            post_resume: value.post_resume.map(convert).transpose()?,
        };
        hooks.validate()?;
        Ok(hooks)
    }
}
impl From<adx_core::lifecycle::LifecycleHooks> for control::LifecycleHooks {
    fn from(value: adx_core::lifecycle::LifecycleHooks) -> Self {
        let convert = |hook: adx_core::lifecycle::LifecycleHook| control::LifecycleHook {
            exec: Some(control::HookExec {
                command: hook.exec.command,
            }),
            timeout_seconds: hook.timeout_seconds,
        };
        Self {
            pre_pause: value.pre_pause.map(convert),
            post_resume: value.post_resume.map(convert),
        }
    }
}

impl From<adx_core::runtime::RestorePurpose> for control::RestorePurpose {
    fn from(value: adx_core::runtime::RestorePurpose) -> Self {
        match value {
            adx_core::runtime::RestorePurpose::Other => Self::Other,
            adx_core::runtime::RestorePurpose::Pause => Self::Pause,
            adx_core::runtime::RestorePurpose::Reload => Self::Reload,
            adx_core::runtime::RestorePurpose::Clone => Self::Clone,
            adx_core::runtime::RestorePurpose::Snapshot => Self::Snapshot,
        }
    }
}

impl TryFrom<control::RestorePurpose> for adx_core::runtime::RestorePurpose {
    type Error = Error;
    fn try_from(value: control::RestorePurpose) -> Result<Self> {
        match value {
            control::RestorePurpose::Unspecified | control::RestorePurpose::Other => {
                Ok(Self::Other)
            }
            control::RestorePurpose::Pause => Ok(Self::Pause),
            control::RestorePurpose::Reload => Ok(Self::Reload),
            control::RestorePurpose::Clone => Ok(Self::Clone),
            control::RestorePurpose::Snapshot => Ok(Self::Snapshot),
        }
    }
}

impl From<adx_core::runtime::RuntimeIdentity> for control::RuntimeIdentity {
    fn from(v: adx_core::runtime::RuntimeIdentity) -> Self {
        Self {
            environment_id: v.environment_id,
            runtime_id: v.runtime_id,
            ownership_generation: v.ownership_generation,
        }
    }
}
impl TryFrom<control::RuntimeIdentity> for adx_core::runtime::RuntimeIdentity {
    type Error = Error;
    fn try_from(v: control::RuntimeIdentity) -> Result<Self> {
        let identity = Self {
            environment_id: v.environment_id,
            runtime_id: v.runtime_id,
            ownership_generation: v.ownership_generation,
        };
        identity.validate()?;
        Ok(identity)
    }
}

/// Execd-initiated node-local control streams.
pub mod runtime {
    tonic::include_proto!("adx.runtime.v1");
}
pub mod runtime_stream;

/// Node-local control contract of the Egress data plane
/// (`egress_control.proto`). The node control plane is the only client; the
/// server is the Egress data plane hosted by Relay.
pub mod egress_control {
    tonic::include_proto!("adx.egress.control.v1");
}

impl TryFrom<control::RetentionPolicy> for adx_core::lifecycle::RetentionPolicy {
    type Error = Error;
    fn try_from(value: control::RetentionPolicy) -> Result<Self> {
        use control::retention_policy::Policy;
        let retention = match value.policy {
            Some(Policy::TtlSeconds(ttl_seconds)) => Self::Ttl { ttl_seconds },
            Some(Policy::Forever(true)) => Self::Forever,
            _ => return Err(Error::Invalid("explicit retention policy required".into())),
        };
        retention.validate()?;
        Ok(retention)
    }
}
impl From<adx_core::lifecycle::RetentionPolicy> for control::RetentionPolicy {
    fn from(value: adx_core::lifecycle::RetentionPolicy) -> Self {
        use control::retention_policy::Policy;
        Self {
            policy: Some(match value {
                adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds } => {
                    Policy::TtlSeconds(ttl_seconds)
                }
                adx_core::lifecycle::RetentionPolicy::Forever => Policy::Forever(true),
            }),
        }
    }
}

impl TryFrom<control::RuntimeFailure> for adx_core::RuntimeFailure {
    type Error = Error;
    fn try_from(value: control::RuntimeFailure) -> Result<Self> {
        use adx_core::RuntimeFailureReason as Reason;
        use control::runtime_failure::Reason as Wire;
        let reason = match Wire::try_from(value.reason) {
            Ok(Wire::OomKilled) => Reason::OomKilled,
            Ok(Wire::Exited) => Reason::Exited,
            Ok(Wire::RuntimeStopped) => Reason::RuntimeStopped,
            Ok(Wire::Missing) => Reason::Missing,
            Ok(Wire::ProbeFailed) => Reason::ProbeFailed,
            Ok(Wire::DeadlineExceeded) => Reason::DeadlineExceeded,
            Ok(Wire::WorkspaceQuotaExceeded) => Reason::WorkspaceQuotaExceeded,
            _ => return Err(Error::Invalid("invalid runtime failure reason".into())),
        };
        let probe_failure = value.probe_failure.map(TryInto::try_into).transpose()?;
        if (reason == Reason::ProbeFailed) != probe_failure.is_some() {
            return Err(Error::Invalid(
                "runtime probe failure metadata does not match reason".into(),
            ));
        }
        let quota = value.quota.map(TryInto::try_into).transpose()?;
        if (reason == Reason::WorkspaceQuotaExceeded) != quota.is_some() {
            return Err(Error::Invalid(
                "workspace quota metadata does not match reason".into(),
            ));
        }
        Ok(Self {
            reason,
            exit_code: value.exit_code,
            message: value.message,
            probe_failure,
            quota,
        })
    }
}
impl From<adx_core::RuntimeFailure> for control::RuntimeFailure {
    fn from(value: adx_core::RuntimeFailure) -> Self {
        use adx_core::RuntimeFailureReason as Reason;
        use control::runtime_failure::Reason as Wire;
        let reason = match value.reason {
            Reason::OomKilled => Wire::OomKilled,
            Reason::Exited => Wire::Exited,
            Reason::RuntimeStopped => Wire::RuntimeStopped,
            Reason::Missing => Wire::Missing,
            Reason::ProbeFailed => Wire::ProbeFailed,
            Reason::DeadlineExceeded => Wire::DeadlineExceeded,
            Reason::WorkspaceQuotaExceeded => Wire::WorkspaceQuotaExceeded,
        };
        Self {
            reason: reason as i32,
            exit_code: value.exit_code,
            message: value.message,
            probe_failure: value.probe_failure.map(Into::into),
            quota: value.quota.map(Into::into),
        }
    }
}

impl TryFrom<control::WorkspaceQuota> for adx_core::WorkspaceQuota {
    type Error = Error;
    fn try_from(value: control::WorkspaceQuota) -> Result<Self> {
        Ok(Self {
            host_path: value.host_path,
            quota_bytes: value.quota_bytes,
            usage_bytes: value.usage_bytes,
            sampled_at_unix_millis: value.sampled_at_unix_millis,
        })
    }
}
impl From<adx_core::WorkspaceQuota> for control::WorkspaceQuota {
    fn from(value: adx_core::WorkspaceQuota) -> Self {
        Self {
            host_path: value.host_path,
            quota_bytes: value.quota_bytes,
            usage_bytes: value.usage_bytes,
            sampled_at_unix_millis: value.sampled_at_unix_millis,
        }
    }
}

impl TryFrom<control::Termination> for adx_core::RuntimeFailure {
    type Error = Error;
    fn try_from(value: control::Termination) -> Result<Self> {
        use control::termination::TerminationReason as Wire;
        let quota = match Wire::try_from(value.reason) {
            Ok(Wire::WorkspaceQuotaExceeded) => {
                let evidence = value
                    .quota
                    .ok_or_else(|| Error::Invalid("termination requires quota evidence".into()))?;
                let quota: adx_core::WorkspaceQuota = evidence.try_into()?;
                Some(quota)
            }
            _ => return Err(Error::Invalid("unknown termination reason".into())),
        };
        Ok(Self {
            reason: adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded,
            exit_code: None,
            probe_failure: None,
            quota,
            message: value.message,
        })
    }
}
impl TryFrom<Box<control::RuntimeFailure>> for adx_core::RuntimeFailure {
    type Error = Error;
    fn try_from(value: Box<control::RuntimeFailure>) -> Result<Self> {
        (*value).try_into()
    }
}

/// Preserve a backend application status without inferring a confirmed timeout.
/// Confirmed Start deadlines use the separate DeadlineExceeded failure contract.
pub fn backend_error(status: tonic::Status) -> adx_core::Error {
    let mut source = std::error::Error::source(&status);
    while let Some(error) = source {
        if error.is::<tonic::transport::Error>() {
            return Error::Unavailable(format!("sandboxd transport: {}", status.message()));
        }
        source = error.source();
    }
    let code = match status.code() {
        tonic::Code::Cancelled => adx_core::BackendFailureCode::Cancelled,
        tonic::Code::Unknown => adx_core::BackendFailureCode::Unknown,
        tonic::Code::InvalidArgument => adx_core::BackendFailureCode::InvalidArgument,
        tonic::Code::DeadlineExceeded => adx_core::BackendFailureCode::DeadlineExceeded,
        tonic::Code::NotFound => adx_core::BackendFailureCode::NotFound,
        tonic::Code::AlreadyExists => adx_core::BackendFailureCode::AlreadyExists,
        tonic::Code::PermissionDenied => adx_core::BackendFailureCode::PermissionDenied,
        tonic::Code::ResourceExhausted => adx_core::BackendFailureCode::ResourceExhausted,
        tonic::Code::FailedPrecondition => adx_core::BackendFailureCode::FailedPrecondition,
        tonic::Code::Aborted => adx_core::BackendFailureCode::Aborted,
        tonic::Code::OutOfRange => adx_core::BackendFailureCode::OutOfRange,
        tonic::Code::Unimplemented => adx_core::BackendFailureCode::Unimplemented,
        tonic::Code::Internal => adx_core::BackendFailureCode::Internal,
        tonic::Code::Unavailable => adx_core::BackendFailureCode::Unavailable,
        tonic::Code::DataLoss => adx_core::BackendFailureCode::DataLoss,
        tonic::Code::Unauthenticated => adx_core::BackendFailureCode::Unauthenticated,
        tonic::Code::Ok => adx_core::BackendFailureCode::Internal,
    };
    Error::BackendFailure {
        code,
        message: format!("sandboxd: {}", status.message()),
    }
}

fn backend_wire_code(code: adx_core::BackendFailureCode) -> tonic::Code {
    match code {
        adx_core::BackendFailureCode::Cancelled => tonic::Code::Cancelled,
        adx_core::BackendFailureCode::Unknown => tonic::Code::Unknown,
        adx_core::BackendFailureCode::InvalidArgument => tonic::Code::InvalidArgument,
        adx_core::BackendFailureCode::DeadlineExceeded => tonic::Code::DeadlineExceeded,
        adx_core::BackendFailureCode::NotFound => tonic::Code::NotFound,
        adx_core::BackendFailureCode::AlreadyExists => tonic::Code::AlreadyExists,
        adx_core::BackendFailureCode::PermissionDenied => tonic::Code::PermissionDenied,
        adx_core::BackendFailureCode::ResourceExhausted => tonic::Code::ResourceExhausted,
        adx_core::BackendFailureCode::FailedPrecondition => tonic::Code::FailedPrecondition,
        adx_core::BackendFailureCode::Aborted => tonic::Code::Aborted,
        adx_core::BackendFailureCode::OutOfRange => tonic::Code::OutOfRange,
        adx_core::BackendFailureCode::Unimplemented => tonic::Code::Unimplemented,
        adx_core::BackendFailureCode::Internal => tonic::Code::Internal,
        adx_core::BackendFailureCode::Unavailable => tonic::Code::Unavailable,
        adx_core::BackendFailureCode::DataLoss => tonic::Code::DataLoss,
        adx_core::BackendFailureCode::Unauthenticated => tonic::Code::Unauthenticated,
    }
}

/// Artifact references may reserve an incomplete capture with size zero. RestorePoint rejects it.
impl TryFrom<control::CheckpointArtifact> for adx_core::CheckpointArtifact {
    type Error = Error;
    fn try_from(a: control::CheckpointArtifact) -> Result<Self> {
        if a.storage.is_empty() || a.location.is_empty() {
            return Err(Error::Invalid("invalid artifact identity".into()));
        }
        Ok(Self {
            storage: a.storage,
            scope: a.scope,
            location: a.location,
            size_bytes: a.size_bytes,
        })
    }
}
impl From<adx_core::CheckpointArtifact> for control::CheckpointArtifact {
    fn from(a: adx_core::CheckpointArtifact) -> Self {
        Self {
            storage: a.storage,
            scope: a.scope,
            location: a.location,
            size_bytes: a.size_bytes,
        }
    }
}
