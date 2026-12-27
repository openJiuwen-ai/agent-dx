//! Node RPC adaptation; EnvironmentHandle remains the lifecycle owner.
use adx_transport::rpc::{authenticated_channel, RpcChannel};
mod local_create;
mod volumes;
use crate::{
    AccessAppliedReport, AccessConfigQuery, Adxlet, Durability, EpochFence, RetiredDeleteFence,
    StateSink,
};
use adx_core::{EnvironmentRecord, Error, Result};
use adx_protocol::{
    auth::{tenant, Peers, Principal},
    control as pb, dependency_status, status,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tonic::{transport::Channel, Request, Response, Status};

#[derive(Clone)]
pub struct NodeRpc {
    manager: Arc<Adxlet>,
    peers: Peers,
    session_id: String,
    coordinator: Option<CoordinatorStateSink>,
    local_retries:
        Arc<std::sync::Mutex<std::collections::BTreeMap<String, local_create::PendingLocalCreate>>>,
    entry_locks: Arc<
        std::sync::Mutex<
            std::collections::BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>,
        >,
    >,
}
impl NodeRpc {
    /// Reject commands from a Coordinator primary this node has already seen
    /// superseded by a higher epoch (late command from a deposed primary).
    #[allow(clippy::result_large_err)] // Preserve tonic Status at the RPC fencing boundary.
    fn fence_coordinator_epoch(&self, epoch: u64) -> std::result::Result<(), Status> {
        match self.manager.fence_coordinator_epoch(epoch) {
            EpochFence::Accepted(_) => Ok(()),
            EpochFence::Stale { command, observed } => Err(Status::failed_precondition(format!(
                "coordinator epoch {command} trails observed epoch {observed}: \
                 rejecting a late command from a deposed primary"
            ))),
        }
    }
    #[allow(clippy::result_large_err)] // tonic transport status is shared by all RPC adapters.
    fn owned_handle(
        &self,
        assignment: Option<pb::Assignment>,
        caller: Option<&pb::CallerContext>,
    ) -> std::result::Result<crate::EnvironmentHandle, Status> {
        let assignment: adx_core::Assignment = assignment
            .ok_or_else(|| Status::invalid_argument("assignment required"))?
            .try_into()
            .map_err(status)?;
        let (spec, owner, handle) = self
            .manager
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .get(&assignment.environment_id)
            .cloned()
            .ok_or_else(|| Status::not_found("environment not managed on this node"))?;
        tenant(caller, &spec.tenant_id)?;
        if owner != assignment {
            return Err(Status::failed_precondition("assignment changed"));
        }
        Ok(handle)
    }
    pub fn with_local_creation(mut self, coordinator: CoordinatorStateSink) -> Self {
        self.coordinator = Some(coordinator);
        self
    }
    pub fn new(manager: Arc<Adxlet>, peers: Peers, session_id: String) -> Self {
        Self {
            manager,
            peers,
            session_id,
            coordinator: None,
            entry_locks: Arc::default(),
            local_retries: Arc::default(),
        }
    }
}
/// Node-level certificates do not distinguish components. Resolve the caller's
/// configured role from the endpoint semantics and request shape: coordinator
/// requests carry coordinator fencing fields, API Server requests carry a
/// validated caller context. The node identity itself is already trusted.
fn effective_component_role(principal: Principal, coordinator: bool) -> Principal {
    match principal {
        Principal::Node(_) if coordinator => Principal::Coordinator,
        Principal::Node(_) => Principal::ApiServer,
        other => other,
    }
}

fn delete_fence(
    principal: Principal,
    failed_revision: Option<u64>,
    expected_revision: Option<u64>,
) -> adx_core::Result<Option<RetiredDeleteFence>> {
    match principal {
        Principal::ApiServer => {
            if failed_revision.is_some() || expected_revision.is_some() {
                return Err(Error::Invalid(
                    "Coordinator deletion fences are not accepted from API Server".into(),
                ));
            }
            Ok(None)
        }
        Principal::Coordinator => match (failed_revision, expected_revision) {
            (Some(failed), None) => Ok(Some(RetiredDeleteFence::Failed(failed))),
            (None, Some(revision)) => Ok(Some(RetiredDeleteFence::Revision(revision))),
            _ => Err(Error::Invalid(
                "Coordinator delete requires exactly one deletion revision".into(),
            )),
        },
        _ => Err(Error::BackendFailure {
            code: adx_core::BackendFailureCode::PermissionDenied,
            message: "Coordinator or API Server required".into(),
        }),
    }
}
/// Local rootfs preparation failure before execution starts is deterministic;
/// transient backend classifications stay on the existing retry path.
fn terminal_rootfs_failure(error: &Error) -> Option<String> {
    let Error::BackendFailure { code, message } = error else {
        return None;
    };
    if matches!(
        code,
        adx_core::BackendFailureCode::Unavailable
            | adx_core::BackendFailureCode::Cancelled
            | adx_core::BackendFailureCode::DeadlineExceeded
            | adx_core::BackendFailureCode::ResourceExhausted
            | adx_core::BackendFailureCode::Aborted
    ) {
        return None;
    }
    adx_error::local_rootfs_missing(message).then(|| message.clone())
}

fn creation_error(handle: &crate::EnvironmentHandle, error: Error) -> Status {
    let (record, durability) = handle.view();
    creation_failure_status(&record, durability, error)
}

fn creation_failure_status(
    record: &EnvironmentRecord,
    durability: Option<Durability>,
    error: Error,
) -> Status {
    let stage = record
        .observation
        .as_ref()
        .and_then(|o| o.create_stage)
        .unwrap_or(adx_core::observation::CreateStage::Unknown);
    let confirmed_terminal = durability == Some(Durability::Published)
        && record.state == adx_core::EnvironmentState::Failed
        && !record.restart_pending;
    let terminal_rootfs = if confirmed_terminal {
        terminal_rootfs_failure(&error)
    } else {
        None
    };
    let reason = match &error {
        Error::NoCapacity => "capacity",
        Error::Conflict => "conflict",
        Error::DeadlineExceeded(_) => "timeout",
        Error::ProbeFailed(_) => "probe_failed",
        Error::BackendFailure { .. } => "runtime_error",
        Error::Unavailable(_) => "dependency",
        Error::ResponseTimeout(_) => "transport",
        _ => "unknown",
    };
    let mut status = match terminal_rootfs.as_deref() {
        Some(message) => {
            let mut status = tonic::Status::failed_precondition(message.to_owned());
            status.metadata_mut().insert(
                "adx-backend-failure",
                tonic::metadata::MetadataValue::from_static("true"),
            );
            adx_protocol::create_status(status, stage)
        }
        None => adx_protocol::create_status(status(error), stage),
    };
    status.metadata_mut().insert(
        "adx-create-reason",
        tonic::metadata::MetadataValue::from_static(reason),
    );
    if confirmed_terminal {
        status.metadata_mut().insert(
            "adx-create-terminal",
            tonic::metadata::MetadataValue::from_static("true"),
        );
    }
    status
}
fn create_response(
    result: crate::OperationResult,
    creation_request_id: String,
    creation_generation: u64,
) -> Result<Response<pb::EnvironmentResult>> {
    let mut response = response(result)?;
    if let Some(record) = response.get_mut().record.as_mut() {
        record.creation_request_id = creation_request_id;
        record.creation_generation = creation_generation;
    }
    Ok(response)
}
fn response(result: crate::OperationResult) -> Result<Response<pb::EnvironmentResult>> {
    adx_observability::info!(event="environment_operation_completed", traceparent=?adx_observability::trace::traceparent(), environment_id=%result.record.spec.id,
        generation=result.record.assignment.generation, revision=result.record.revision,
        state=?result.record.state, "environment operation completed");
    Ok(Response::new(pb::EnvironmentResult {
        newly_created: result.newly_created,
        record: Some(result.record.try_into()?),
        durability: match result.durability {
            Durability::Published => pb::Durability::Published,
            Durability::Journaled => pb::Durability::Journaled,
        } as i32,
        ..Default::default()
    }))
}
#[tonic::async_trait]
impl pb::node_service_server::NodeService for NodeRpc {
    async fn apply_access_config(
        &self,
        request: Request<pb::ApplyAccessConfigRequest>,
    ) -> std::result::Result<Response<pb::ApplyAccessConfigResponse>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.apply_access_config", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::Coordinator)
                {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let r = request.into_inner();
                if self.session_id.is_empty() || r.node_session_id != self.session_id {
                    return Err(Status::failed_precondition("node process session changed"));
                }
                self.fence_coordinator_epoch(r.coordinator_epoch)?;
                let assignment: adx_core::Assignment = r
                    .assignment
                    .ok_or_else(|| Status::invalid_argument("assignment required"))?
                    .try_into()
                    .map_err(status)?;
                let config: adx_core::access_control::AccessConfigEnvironment = r
                    .config
                    .ok_or_else(|| Status::invalid_argument("access configuration required"))?
                    .try_into()
                    .map_err(status)?;
                if config.environment_id != assignment.environment_id
                    || config.creation_generation != r.creation_generation
                    || config.creation_request_id != r.creation_request_id
                    || r.ownership_generation != assignment.generation
                    || r.runtime_id.trim().is_empty()
                {
                    return Err(status(Error::Invalid(
                        "access configuration identity mismatch".into(),
                    )));
                }
                let controller = self
                    .manager
                    .environments
                    .lock()
                    .map_err(|_| Status::internal("environment registry unavailable"))?
                    .get(&assignment.environment_id)
                    .cloned();
                let (_, owner, handle) = controller.ok_or_else(|| {
                    self.manager.reconciliation_requested.notify_one();
                    Status::unavailable("environment controller awaiting reconciliation")
                })?;
                if owner != assignment {
                    return Err(status(Error::Conflict));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                drop(gate);
                let result = handle
                    .apply_access_config(crate::controller::AccessApplyRequest {
                        assignment,
                        creation_generation: r.creation_generation,
                        creation_request_id: r.creation_request_id,
                        runtime_id: r.runtime_id,
                        ownership_generation: r.ownership_generation,
                        config,
                    })
                    .await
                    .map_err(status)?;
                Ok(Response::new(pb::ApplyAccessConfigResponse {
                    applied_revision: result.applied_revision,
                    runtime_id: result.runtime_id,
                    ownership_generation: result.ownership_generation,
                }))
            })
            .await
    }

    async fn get_environment_control(
        &self,
        request: Request<pb::NodeGetEnvironmentControlRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentControlRecord>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator required"));
        }
        let request = request.into_inner();
        if self.manager.is_stopping() {
            return Err(Status::unavailable("node is exiting"));
        }
        let gate = self.manager.lifecycle_ready.read().await;
        if !*gate || self.manager.is_stopping() {
            return Err(Status::unavailable("node is reconciling"));
        }
        if self.session_id.is_empty() || request.node_session_id != self.session_id {
            return Err(Status::failed_precondition("node process session changed"));
        }
        self.fence_coordinator_epoch(request.coordinator_epoch)?;
        let handle = self.owned_handle(request.assignment, request.caller.as_ref())?;
        Ok(Response::new(
            handle.run_control().await.map_err(status)?.into(),
        ))
    }
    async fn batch_get_environment_control(
        &self,
        request: Request<pb::NodeBatchGetEnvironmentControlRequest>,
    ) -> std::result::Result<Response<pb::BatchGetEnvironmentControlResponse>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator required"));
        }
        if self.manager.is_stopping() {
            return Err(Status::unavailable("node is exiting"));
        }
        let gate = self.manager.lifecycle_ready.read().await;
        if !*gate || self.manager.is_stopping() {
            return Err(Status::unavailable("node is reconciling"));
        }
        let requests = request.into_inner().requests;
        if requests.len() > 1000 {
            return Err(Status::invalid_argument(
                "at most 1000 controls per request",
            ));
        }
        let mut records = Vec::with_capacity(requests.len());
        for request in requests {
            if self.session_id.is_empty() || request.node_session_id != self.session_id {
                return Err(Status::failed_precondition("node process session changed"));
            }
            self.fence_coordinator_epoch(request.coordinator_epoch)?;
            let handle = match self.owned_handle(request.assignment, request.caller.as_ref()) {
                Ok(handle) => handle,
                Err(error) if error.code() == tonic::Code::NotFound => continue,
                Err(error) => return Err(error),
            };
            match handle.run_control().await {
                Ok(control) => records.push(control.into()),
                Err(Error::NotFound) => continue,
                Err(error) => return Err(status(error)),
            }
        }
        Ok(Response::new(pb::BatchGetEnvironmentControlResponse {
            records,
        }))
    }
    async fn update_environment_control(
        &self,
        request: Request<pb::NodeUpdateEnvironmentControlRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentControlRecord>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator required"));
        }
        if self.manager.is_stopping() {
            return Err(Status::unavailable("node is exiting"));
        }
        let gate = self.manager.lifecycle_ready.read().await;
        if !*gate || self.manager.is_stopping() {
            return Err(Status::unavailable("node is reconciling"));
        }
        let request = request.into_inner();
        if self.session_id.is_empty() || request.node_session_id != self.session_id {
            return Err(Status::failed_precondition("node process session changed"));
        }
        self.fence_coordinator_epoch(request.coordinator_epoch)?;
        let handle = self.owned_handle(request.assignment, request.caller.as_ref())?;
        Ok(Response::new(
            handle
                .update_run_timeout(request.timeout_seconds, request.extend_only)
                .await
                .map_err(status)?
                .into(),
        ))
    }

    async fn apply_node_upgrade_control(
        &self,
        request: Request<pb::NodeUpgradeControl>,
    ) -> std::result::Result<Response<pb::NodeUpgradeInspection>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator identity required"));
        }
        if self.manager.is_stopping() {
            return Err(Status::unavailable("node is exiting"));
        }
        let control = request.into_inner();
        if control.node_session_id != self.session_id || self.session_id.is_empty() {
            return Err(Status::failed_precondition("node process session changed"));
        }
        let result = self
            .manager
            .apply_upgrade_control(control)
            .await
            .map_err(status)?;
        Ok(Response::new(result))
    }

    async fn inspect_node_upgrade(
        &self,
        request: Request<pb::NodeUpgradeInspectRequest>,
    ) -> std::result::Result<Response<pb::NodeUpgradeInspection>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator identity required"));
        }
        let request = request.into_inner();
        if request.node_session_id != self.session_id || self.session_id.is_empty() {
            return Err(Status::failed_precondition("node process session changed"));
        }
        let mut actual = self
            .manager
            .inspect_upgrade_environment(
                (!request.environment_id.is_empty()).then_some(request.environment_id.as_str()),
            )
            .await
            .map_err(status)?;
        let probe = request.task_id.is_empty() && request.epoch == 0;
        if !probe && (actual.task_id != request.task_id || actual.epoch != request.epoch) {
            return Err(Status::failed_precondition(
                "node upgrade authority changed",
            ));
        }
        if !request.environment_id.is_empty() {
            let lifecycle = self.manager.lifecycle_ready.read().await;
            actual.unknown |= !*lifecycle
                || self
                    .manager
                    .authority_reconciling
                    .load(std::sync::atomic::Ordering::Acquire);
            let view = self
                .manager
                .environments
                .lock()
                .map_err(|_| Status::internal("environment registry unavailable"))?
                .get(&request.environment_id)
                .map(|(_, _, handle)| handle.view());
            actual.environment = match view {
                Some((record, durability)) => Some(pb::EnvironmentResult {
                    record: Some(record.try_into().map_err(status)?),
                    durability: match durability {
                        Some(Durability::Published) => pb::Durability::Published,
                        Some(Durability::Journaled) => pb::Durability::Journaled,
                        None => pb::Durability::Unspecified,
                    } as i32,
                    ..Default::default()
                }),
                None => None,
            };
        }
        Ok(Response::new(actual))
    }

    async fn check_node_recovery_admission(
        &self,
        request: Request<pb::NodeRecoveryAdmissionRequest>,
    ) -> std::result::Result<Response<pb::NodeRecoveryAdmissionResponse>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator identity required"));
        }
        let request = request.into_inner();
        if self.session_id.is_empty() || request.node_session_id != self.session_id {
            return Err(Status::failed_precondition("node process session changed"));
        }
        self.manager
            .check_node_recovery_admission(request)
            .await
            .map_err(status)?;
        Ok(Response::new(pb::NodeRecoveryAdmissionResponse {}))
    }

    async fn wake_node_reconciliation(
        &self,
        request: Request<pb::WakeNodeReconciliationRequest>,
    ) -> std::result::Result<Response<pb::WakeNodeReconciliationResponse>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator identity required"));
        }
        if self.session_id.is_empty() || request.into_inner().node_session_id != self.session_id {
            return Err(Status::failed_precondition("node process session changed"));
        }
        self.manager.reconciliation_requested.notify_one();
        Ok(Response::new(pb::WakeNodeReconciliationResponse {}))
    }

    async fn ensure_environment_running(
        &self,
        request: Request<pb::EnsureEnvironmentRunningRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Coordinator)
        {
            return Err(Status::permission_denied("Coordinator identity required"));
        }
        let r = request.into_inner();
        if r.node_session_id != self.session_id || self.session_id.is_empty() {
            return Err(Status::failed_precondition("node process session changed"));
        }
        self.fence_coordinator_epoch(r.coordinator_epoch)?;
        let assignment: adx_core::Assignment = r
            .assignment
            .ok_or_else(|| Status::invalid_argument("assignment required"))?
            .try_into()
            .map_err(status)?;
        let controller = self
            .manager
            .environments
            .lock()
            .map_err(|_| Status::internal("environment registry unavailable"))?
            .get(&assignment.environment_id)
            .cloned();
        let (spec, owner, handle) = controller.ok_or_else(|| {
            // The Coordinator owns existence and assignment. A restarted
            // adxlet may not have adopted that assignment into its local catalog.
            self.manager.reconciliation_requested.notify_one();
            Status::unavailable("environment controller awaiting reconciliation")
        })?;
        if owner != assignment {
            return Err(Status::failed_precondition("assignment changed"));
        }
        let gate_started = Instant::now();
        if self.manager.is_stopping() {
            return Err(Status::unavailable("node is exiting"));
        }
        let gate = self.manager.lifecycle_ready.read().await;
        let gate_wait_ms = gate_started.elapsed().as_secs_f64() * 1_000.0;
        if !*gate || self.manager.is_draining() || self.manager.is_stopping() {
            return Err(Status::unavailable("node is reconciling or draining"));
        }
        // The resolved policy access configuration travels with every
        // start-class directive and is staged before the start chain consumes
        // it. Inline access travels in the spec and installs at the start gate.
        self.manager
            .stage_directive_access(
                &assignment.environment_id,
                spec.policy_access.is_some(),
                r.access_config,
            )
            .await
            .map_err(status)?;
        let controller_started = Instant::now();
        let result = if let Some(expected_revision) = r.expected_revision {
            handle
                .resume(crate::checkpoint::ResumeRequest {
                    operation_id: r.operation_id,
                    expected_revision,
                    run_timeout_seconds: r.run_timeout_seconds,
                })
                .await
        } else {
            handle
                .ensure_running_with_timeout(r.operation_id, r.run_timeout_seconds)
                .await
        };
        adx_observability::info!(
            event = "node_ensure_running_stages", environment_id = %assignment.environment_id,
            gate_wait_ms, controller_ms = controller_started.elapsed().as_secs_f64() * 1_000.0,
            success = result.is_ok(), "node ensure running stages completed"
        );
        response(result.map_err(status)?).map_err(status)
    }
    async fn create_local_environment(
        &self,
        request: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.create_local_environment", &request);
        if let Some(environment_id) = request
            .get_ref()
            .create
            .as_ref()
            .and_then(|create| create.spec.as_ref())
            .map(|spec| spec.id.clone())
        {
            trace.attribute("environment.id", environment_id);
        }
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::ApiServer)
        {
            return Err(Status::permission_denied("API Server required"));
        }
        if self.manager.is_stopping() {
            return Err(Status::unavailable("node is exiting"));
        }
        let service = self.clone();
        let mut request = request.into_inner();
        let timeout = request
            .create
            .as_ref()
            .map(|create| Duration::from_secs(create.create_timeout_seconds))
            .filter(|timeout| !timeout.is_zero())
            .or_else(|| service.coordinator.as_ref().map(|sink| sink.timeout))
            .unwrap_or(Duration::from_secs(90));
        let create = request
            .create
            .as_mut()
            .ok_or_else(|| Status::invalid_argument("create required"))?;
        let deadline = if create.create_deadline_unix_millis == 0 {
            adx_transport::deadline::Deadline::after(timeout)?
        } else {
            adx_transport::deadline::Deadline::from_unix_millis(create.create_deadline_unix_millis)?
        };
        create.create_deadline_unix_millis = deadline.unix_millis();
        tokio::spawn(trace.run_result(async move {
            let result = service.create_local(request, deadline.instant()).await;
            match &result {
                Ok(_) => adx_observability::trace::attribute("result", "success".into()),
                Err(error) => {
                    adx_observability::trace::attribute("result", "fail".into());
                    adx_observability::trace::attribute(
                        "error.code",
                        i32::from(error.code()).to_string(),
                    );
                    adx_observability::trace::attribute(
                        "error.message",
                        error.message().to_owned(),
                    );
                    adx_observability::trace::error_with(error.message().to_owned());
                }
            }
            result
        }))
        .await
        .map_err(|_| Status::internal("local creation task failed"))?
    }

    async fn recover_environment(
        &self,
        request: Request<pb::RecoverEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.recover_environment", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::Coordinator)
                {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                let r = request.into_inner();
                if r.node_session_id != self.session_id || self.session_id.is_empty() {
                    return Err(Status::failed_precondition("node process session changed"));
                }
                self.fence_coordinator_epoch(r.coordinator_epoch)?;
                let record: EnvironmentRecord = r
                    .record
                    .ok_or_else(|| Status::invalid_argument("recovery record required"))?
                    .try_into()
                    .map_err(status)?;
                self.manager
                    .stage_directive_access(
                        &record.spec.id,
                        record.spec.policy_access.is_some(),
                        r.access_config,
                    )
                    .await
                    .map_err(status)?;
                response(
                    self.manager
                        .recover_environment_with_timeout(record, r.run_timeout_seconds)
                        .await
                        .map_err(status)?,
                )
                .map_err(status)
            })
            .await
    }

    async fn get_session(
        &self,
        request: Request<pb::GetNodeSessionRequest>,
    ) -> std::result::Result<Response<pb::GetNodeSessionResponse>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.get_session", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::Coordinator)
                {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                Ok(Response::new(pb::GetNodeSessionResponse {
                    node_id: self.manager.node_id.clone(),
                    session_id: self.session_id.clone(),
                }))
            })
            .await
    }

    async fn create_snapshot(
        &self,
        request: Request<pb::CreateSnapshotRequest>,
    ) -> std::result::Result<Response<pb::CreateSnapshotResponse>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.create_snapshot", &request);
        trace
            .run_result(async {
                let principal = self.peers.authenticate(&request)?;
                if !matches!(
                    principal,
                    Principal::ApiServer | Principal::Coordinator | Principal::Node(_)
                ) {
                    return Err(Status::permission_denied(
                        "validated Frontend caller required",
                    ));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                let principal = effective_component_role(
                    principal,
                    r.coordinator_epoch != 0 || !r.node_session_id.is_empty(),
                );
                if principal == Principal::Coordinator
                    && (self.session_id.is_empty() || r.node_session_id != self.session_id)
                {
                    return Err(Status::failed_precondition("node process session changed"));
                }
                if principal == Principal::Coordinator {
                    self.fence_coordinator_epoch(r.coordinator_epoch)?;
                }
                let handle = self.owned_handle(r.assignment, r.caller.as_ref())?;
                let saved = handle
                    .snapshot(crate::checkpoint::SnapshotRequest {
                        kind: pb::SnapshotKind::try_from(r.kind)
                            .map_err(|_| Status::invalid_argument("invalid snapshot kind"))?
                            .into(),
                        operation_id: r.operation_id,
                        expected_revision: r.expected_revision,
                        names: r.names,
                        timeout_seconds: r.timeout_seconds,
                    })
                    .await
                    .map_err(status)?;
                Ok(Response::new(pb::CreateSnapshotResponse {
                    snapshot: Some(saved.snapshot.try_into().map_err(status)?),
                    environment: Some(response(saved.environment).map_err(status)?.into_inner()),
                }))
            })
            .await
    }
    async fn collect_snapshot(
        &self,
        request: Request<pb::CollectSnapshotRequest>,
    ) -> std::result::Result<Response<pb::CollectSnapshotResponse>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.collect_snapshot", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::Coordinator)
                {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                if self.session_id.is_empty() || r.node_session_id != self.session_id {
                    return Err(Status::failed_precondition("node process session changed"));
                }
                self.fence_coordinator_epoch(r.coordinator_epoch)?;
                let snapshot = r
                    .snapshot
                    .ok_or_else(|| Status::invalid_argument("snapshot required"))?
                    .try_into()
                    .map_err(status)?;
                self.manager
                    .collect_snapshot(&snapshot, r.delegated)
                    .await
                    .map_err(status)?;
                Ok(Response::new(pb::CollectSnapshotResponse {
                    snapshot_id: snapshot.id,
                    revision: snapshot.revision,
                }))
            })
            .await
    }
    async fn collect_checkpoint_cleanup(
        &self,
        request: Request<pb::CollectCheckpointCleanupRequest>,
    ) -> std::result::Result<Response<pb::CollectCheckpointCleanupResponse>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("node.collect_checkpoint_cleanup", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::Coordinator)
                {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let request = request.into_inner();
                if self.session_id.is_empty() || request.node_session_id != self.session_id {
                    return Err(Status::failed_precondition("node process session changed"));
                }
                self.fence_coordinator_epoch(request.coordinator_epoch)?;
                let cleanup: adx_core::CheckpointCleanup = request
                    .cleanup
                    .ok_or_else(|| Status::invalid_argument("checkpoint cleanup required"))?
                    .try_into()
                    .map_err(status)?;
                self.manager
                    .collect_checkpoint_cleanup(&cleanup, request.delegated)
                    .await
                    .map_err(status)?;
                Ok(Response::new(pb::CollectCheckpointCleanupResponse {
                    environment_id: cleanup.assignment.environment_id,
                    generation: cleanup.assignment.generation,
                    revision: cleanup.revision,
                }))
            })
            .await
    }
    async fn create_environment(
        &self,
        request: Request<pb::StartAssignedEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.create_environment", &request);
        if let Some(environment_id) = request.get_ref().spec.as_ref().map(|spec| spec.id.clone()) {
            trace.attribute("environment.id", environment_id);
        }
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::Coordinator)
                {
                    return Err(Status::permission_denied(
                        "only Coordinator may assign environments",
                    ));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                if self.session_id.is_empty() || r.node_session_id != self.session_id {
                    return Err(Status::failed_precondition("node process session changed"));
                }
                self.fence_coordinator_epoch(r.coordinator_epoch)?;
                let deadline = if r.create_deadline_unix_millis == 0 {
                    None
                } else {
                    Some(
                        adx_transport::deadline::Deadline::from_unix_millis(
                            r.create_deadline_unix_millis,
                        )?
                        .instant(),
                    )
                };
                let spec: adx_core::EnvironmentSpec = r
                    .spec
                    .ok_or_else(|| Status::invalid_argument("spec required"))?
                    .try_into()
                    .map_err(status)?;
                let assignment = r
                    .assignment
                    .ok_or_else(|| Status::invalid_argument("assignment required"))?
                    .try_into()
                    .map_err(status)?;
                self.manager
                    .stage_directive_access(&spec.id, spec.policy_access.is_some(), r.access_config)
                    .await
                    .map_err(status)?;
                let handle = self.manager.environment(spec, assignment).map_err(status)?;
                let result = match r.snapshot {
                    Some(snapshot) => match deadline {
                        Some(deadline) => {
                            handle
                                .create_from_snapshot_with_deadline(
                                    snapshot.try_into().map_err(status)?,
                                    deadline,
                                )
                                .await
                        }
                        None => {
                            handle
                                .create_from_snapshot(snapshot.try_into().map_err(status)?)
                                .await
                        }
                    },
                    None => match deadline {
                        Some(deadline) => handle.create_with_deadline(deadline).await,
                        None => handle.create().await,
                    },
                };
                create_response(
                    result.map_err(|error| creation_error(&handle, error))?,
                    r.creation_request_id,
                    // The central Coordinator fills its authoritative value on return.
                    0,
                )
                .map_err(status)
            })
            .await
    }
    async fn pause_environment(
        &self,
        request: Request<pb::PauseEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.pause_environment", &request);
        trace
            .run_result(async {
                let principal = self.peers.authenticate(&request)?;
                if !matches!(
                    principal,
                    Principal::ApiServer | Principal::Coordinator | Principal::Node(_)
                ) {
                    return Err(Status::permission_denied(
                        "API Server or Coordinator required",
                    ));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                let principal =
                    effective_component_role(principal, r.operation_id.starts_with("task:"));
                if let Some(seconds) = r.disconnect_streams_after_seconds {
                    if principal != Principal::Coordinator {
                        return Err(Status::permission_denied("Coordinator identity required"));
                    }
                    if !r.operation_id.starts_with("task:") || seconds > 3600 {
                        return Err(Status::invalid_argument(
                            "disconnect grace requires an upgrade task and at most 3600 seconds",
                        ));
                    }
                }
                if principal == Principal::Coordinator {
                    if !r.operation_id.starts_with("task:") {
                        return Err(Status::permission_denied(
                            "Coordinator pause requires an upgrade task",
                        ));
                    }
                    let assignment = r
                        .assignment
                        .as_ref()
                        .ok_or_else(|| Status::invalid_argument("assignment required"))?;
                    self.manager
                        .services
                        .upgrade
                        .management_grant(
                            &assignment.environment_id,
                            assignment.generation,
                            "pause",
                            &r.operation_id,
                        )
                        .map_err(status)?;
                } else if r.operation_id.starts_with("task:") {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                let handle = self.owned_handle(r.assignment, r.caller.as_ref())?;
                response(
                    handle
                        .pause(crate::checkpoint::PauseRequest {
                            disconnect_streams_after_seconds: r.disconnect_streams_after_seconds,
                            operation_id: r.operation_id,
                            expected_revision: r.expected_revision,
                            retention: r
                                .retention
                                .ok_or_else(|| {
                                    Status::invalid_argument("pause retention required")
                                })?
                                .try_into()
                                .map_err(status)?,
                            timeout_seconds: r.timeout_seconds,
                            storage: None,
                        })
                        .await
                        .map_err(status)?,
                )
                .map_err(status)
            })
            .await
    }
    async fn resume_environment(
        &self,
        request: Request<pb::ResumeEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.resume_environment", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::ApiServer)
                {
                    return Err(Status::permission_denied(
                        "validated Frontend caller required",
                    ));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                if r.operation_id.starts_with("task:") {
                    return Err(Status::permission_denied("Coordinator identity required"));
                }
                let handle = self.owned_handle(r.assignment, r.caller.as_ref())?;
                response(
                    handle
                        .resume(crate::checkpoint::ResumeRequest {
                            run_timeout_seconds: None,
                            operation_id: r.operation_id,
                            expected_revision: r.expected_revision,
                        })
                        .await
                        .map_err(status)?,
                )
                .map_err(status)
            })
            .await
    }
    async fn update_network_policy(
        &self,
        request: Request<pb::UpdateNetworkPolicyRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.update_network_policy", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::ApiServer)
                {
                    return Err(Status::permission_denied(
                        "validated API Server caller required",
                    ));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                let assignment = r.assignment.clone();
                let handle = self.owned_handle(assignment, r.caller.as_ref())?;
                let policy = r
                    .network
                    .map(TryInto::try_into)
                    .transpose()
                    .map_err(status)?;
                let result = handle
                    .update_network_policy(policy, r.operation_id, r.expected_revision)
                    .await
                    .map_err(status)?;
                {
                    let mut environments = self
                        .manager
                        .environments
                        .lock()
                        .expect("shared state lock poisoned");
                    if let Some((spec, owner, _)) = environments.get_mut(&result.record.spec.id) {
                        if *owner != result.record.assignment {
                            return Err(Status::failed_precondition("assignment changed"));
                        }
                        *spec = result.record.spec.clone();
                    }
                }
                response(result).map_err(status)
            })
            .await
    }
    async fn reload_environment(
        &self,
        request: Request<pb::ReloadEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.reload_environment", &request);
        trace
            .run_result(async {
                if !self
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::ApiServer)
                {
                    return Err(Status::permission_denied(
                        "validated API Server caller required",
                    ));
                }
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = self.manager.lifecycle_ready.read().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                let handle = self.owned_handle(r.assignment, r.caller.as_ref())?;
                response(
                    handle
                        .reload(r.operation_id, r.expected_revision)
                        .await
                        .map_err(status)?,
                )
                .map_err(status)
            })
            .await
    }
    async fn delete_environment(
        &self,
        request: Request<pb::DeleteEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("node.delete_environment", &request);
        trace
            .run_result(async {
                let principal = self.peers.authenticate(&request)?;
                if !matches!(
                    principal,
                    Principal::ApiServer | Principal::Coordinator | Principal::Node(_)
                ) {
                    return Err(Status::permission_denied(
                        "validated Frontend caller required",
                    ));
                }
                let lifecycle_ready = Arc::clone(&self.manager.lifecycle_ready);
                if self.manager.is_stopping() {
                    return Err(Status::unavailable("node is exiting"));
                }
                let gate = lifecycle_ready.read_owned().await;
                if !*gate || self.manager.is_stopping() {
                    return Err(Status::unavailable("node is reconciling"));
                }
                let r = request.into_inner();
                // Coordinator requests must carry coordinator fencing fields;
                // never infer the role from a missing caller context.
                let principal = effective_component_role(
                    principal,
                    r.coordinator_epoch != 0 || !r.node_session_id.is_empty(),
                );
                let fence = delete_fence(principal.clone(), r.failed_revision, r.expected_revision)
                    .map_err(status)?;
                if principal == Principal::Coordinator
                    && (self.session_id.is_empty() || r.node_session_id != self.session_id)
                {
                    return Err(Status::failed_precondition("node session changed"));
                }
                if principal == Principal::Coordinator {
                    self.fence_coordinator_epoch(r.coordinator_epoch)?;
                }
                let assignment: adx_core::Assignment = r
                    .assignment
                    .ok_or_else(|| Status::invalid_argument("assignment required"))?
                    .try_into()
                    .map_err(status)?;

                let managed = self
                    .manager
                    .environments
                    .lock()
                    .expect("shared state lock poisoned")
                    .get(&assignment.environment_id)
                    .cloned();
                let Some((spec, owner, handle)) = managed else {
                    let retired = self
                        .manager
                        .retired_environment(&assignment.environment_id)
                        .ok_or_else(|| Status::not_found("environment not managed on this node"))?;
                    let result = retired
                        .result
                        .ok_or_else(|| Status::not_found("environment not managed on this node"))?;
                    if principal == Principal::ApiServer || r.caller.is_some() {
                        tenant(r.caller.as_ref(), &result.record.spec.tenant_id)?;
                    }
                    if result.record.assignment != assignment {
                        return Err(Status::failed_precondition("assignment changed"));
                    }
                    if fence.is_some_and(|fence| retired.coordinator_delete_fence != Some(fence)) {
                        return Err(Status::failed_precondition(
                            "environment deletion fence changed",
                        ));
                    }
                    return response(result).map_err(status);
                };
                if principal == Principal::ApiServer || r.caller.is_some() {
                    tenant(r.caller.as_ref(), &spec.tenant_id)?;
                }
                if owner != assignment {
                    return Err(Status::failed_precondition("assignment changed"));
                }
                let result = if principal == Principal::Coordinator {
                    let manager = self.manager.clone();
                    tokio::spawn(adx_observability::trace::with_current_context(async move {
                        let _lifecycle_guard = gate;
                        let result = match fence {
                            Some(RetiredDeleteFence::Revision(revision)) => {
                                handle.delete_at_revision(revision).await
                            }
                            Some(RetiredDeleteFence::Failed(revision)) => {
                                handle.collect_failed(revision).await
                            }
                            None => handle.delete().await,
                        }?;
                        manager.release_published_controller_with_fence(&result, fence);
                        Ok::<_, Error>(result)
                    }))
                    .await
                    .map_err(|_| Status::internal("Coordinator deletion task failed"))?
                } else {
                    match r.termination.map(TryInto::try_into).transpose() {
                        Ok(Some(failure)) => handle.terminate(failure).await,
                        Ok(None) => handle.delete().await,
                        Err(error) => Err(error),
                    }
                }
                .map_err(status)?;
                if principal == Principal::ApiServer {
                    self.manager.release_published_controller(&result);
                }
                response(result).map_err(status)
            })
            .await
    }
}

#[derive(Clone)]
pub struct CoordinatorStateSink {
    volumes: Arc<
        std::sync::RwLock<
            pb::volume_execution_service_client::VolumeExecutionServiceClient<RpcChannel>,
        >,
    >,
    snapshots:
        Arc<std::sync::RwLock<pb::snapshot_service_client::SnapshotServiceClient<RpcChannel>>>,
    client: Arc<
        std::sync::RwLock<pb::coordinator_service_client::CoordinatorServiceClient<RpcChannel>>,
    >,
    access: Arc<
        std::sync::RwLock<
            pb::access_control_service_client::AccessControlServiceClient<RpcChannel>,
        >,
    >,
    inspection_version: Arc<std::sync::Mutex<String>>,
    session_id: String,
    timeout: Duration,
}
/// Largest encoded access-control message: one resolved configuration can
/// carry the complete policy and credential-binding definitions.
const ACCESS_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

fn access_client(
    channel: RpcChannel,
) -> pb::access_control_service_client::AccessControlServiceClient<RpcChannel> {
    pb::access_control_service_client::AccessControlServiceClient::new(channel)
        .max_decoding_message_size(ACCESS_MESSAGE_BYTES)
        .max_encoding_message_size(ACCESS_MESSAGE_BYTES)
}

impl CoordinatorStateSink {
    /// Channel carries the node's deployment-provided client certificate.
    pub fn new(channel: Channel, principal: Principal, timeout: Duration) -> Result<Self> {
        Self::with_rpc_channel(authenticated_channel(channel, principal), timeout)
    }
    pub fn with_rpc_channel(channel: RpcChannel, timeout: Duration) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::Invalid("RPC timeout must be positive".into()));
        }
        Ok(Self {
            volumes: Arc::new(std::sync::RwLock::new(
                pb::volume_execution_service_client::VolumeExecutionServiceClient::new(
                    channel.clone(),
                ),
            )),
            snapshots: Arc::new(std::sync::RwLock::new(
                pb::snapshot_service_client::SnapshotServiceClient::new(channel.clone()),
            )),
            client: Arc::new(std::sync::RwLock::new(
                pb::coordinator_service_client::CoordinatorServiceClient::new(channel.clone()),
            )),
            access: Arc::new(std::sync::RwLock::new(access_client(channel))),
            inspection_version: Arc::default(),
            session_id: String::new(),
            timeout,
        })
    }
    pub fn with_session(mut self, session_id: String) -> Self {
        self.session_id = session_id;
        self
    }
    pub fn reconnect(&self, channel: RpcChannel) -> Result<()> {
        *self
            .volumes
            .write()
            .map_err(|_| Error::Unavailable("Volume RPC client unavailable".into()))? =
            pb::volume_execution_service_client::VolumeExecutionServiceClient::new(channel.clone());
        *self
            .snapshots
            .write()
            .map_err(|_| Error::Unavailable("Snapshot RPC client unavailable".into()))? =
            pb::snapshot_service_client::SnapshotServiceClient::new(channel.clone());
        *self
            .client
            .write()
            .map_err(|_| Error::Unavailable("Coordinator RPC client unavailable".into()))? =
            pb::coordinator_service_client::CoordinatorServiceClient::new(channel.clone());
        *self
            .access
            .write()
            .map_err(|_| Error::Unavailable("Access RPC client unavailable".into()))? =
            access_client(channel);
        Ok(())
    }
}

impl CoordinatorStateSink {
    async fn batch_get_access_config_inner(
        &self,
        requests: Vec<AccessConfigQuery>,
    ) -> Result<Vec<adx_core::access_control::AccessConfigEnvironment>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let mut client = self
            .access
            .read()
            .expect("shared state lock poisoned")
            .clone();
        let mut request = Request::new(pb::BatchGetAccessConfigRequest {
            node_session_id: self.session_id.clone(),
            requests: requests
                .into_iter()
                .map(|request| pb::AccessConfigRequest {
                    environment_id: request.environment_id,
                    creation_generation: request.creation_generation,
                    creation_request_id: request.creation_request_id,
                    access_revision: request.access_revision,
                })
                .collect(),
        });
        adx_observability::trace::inject_metadata(request.metadata_mut());
        request.set_timeout(self.timeout);
        let response = tokio::time::timeout(self.timeout, client.batch_get_access_config(request))
            .await
            .map_err(|_| Error::Unavailable("access configuration lookup timed out".into()))?
            .map_err(dependency_status)?
            .into_inner();
        response
            .environments
            .into_iter()
            .map(TryInto::try_into)
            .collect()
    }

    async fn report_access_applied_inner(&self, reports: Vec<AccessAppliedReport>) -> Result<()> {
        if reports.is_empty() {
            return Ok(());
        }
        let mut client = self
            .access
            .read()
            .expect("shared state lock poisoned")
            .clone();
        let mut request = Request::new(pb::ReportAccessAppliedRequest {
            node_session_id: self.session_id.clone(),
            reports: reports
                .into_iter()
                .map(|report| pb::AccessAppliedReport {
                    environment_id: report.environment_id,
                    creation_generation: report.creation_generation,
                    creation_request_id: report.creation_request_id,
                    runtime_id: report.runtime_id,
                    ownership_generation: report.ownership_generation,
                    access_revision: report.access_revision,
                })
                .collect(),
        });
        adx_observability::trace::inject_metadata(request.metadata_mut());
        request.set_timeout(self.timeout);
        tokio::time::timeout(self.timeout, client.report_access_applied(request))
            .await
            .map_err(|_| Error::Unavailable("access applied report timed out".into()))?
            .map_err(dependency_status)?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl StateSink for CoordinatorStateSink {
    async fn batch_get_access_config(
        &self,
        requests: Vec<AccessConfigQuery>,
    ) -> Result<Vec<adx_core::access_control::AccessConfigEnvironment>> {
        self.batch_get_access_config_inner(requests).await
    }

    async fn report_access_applied(&self, reports: Vec<AccessAppliedReport>) -> Result<()> {
        self.report_access_applied_inner(reports).await
    }

    async fn has_current_assignment(&self, record: &EnvironmentRecord) -> Result<bool> {
        let mut client = self
            .client
            .read()
            .expect("shared state lock poisoned")
            .clone();
        let query = pb::InspectNodeRequest {
            node_id: record.assignment.node_id.clone(),
            session_id: self.session_id.clone(),
            references_version: self
                .inspection_version
                .lock()
                .map_err(|_| Error::Unavailable("inspection version poisoned".into()))?
                .clone(),
        };
        let mut request = Request::new(query);
        adx_observability::trace::inject_metadata(request.metadata_mut());
        let expected = record.assignment.clone();
        let (found, version) = tokio::time::timeout(self.timeout, async {
            let catalog =
                crate::node_reconciliation::references::fetch(&mut client, request, self.timeout)
                    .await
                    .map_err(dependency_status)?;
            crate::node_reconciliation::references::lookup_assignment(catalog, expected).await
        })
        .await
        .map_err(|_| Error::Unavailable("assignment lookup RPC timed out".into()))??;
        *self
            .inspection_version
            .lock()
            .map_err(|_| Error::Unavailable("inspection version poisoned".into()))? = version;
        Ok(found)
    }

    async fn prepare_execution(
        &self,
        record: &EnvironmentRecord,
        previous_runtime_id: &str,
    ) -> Result<adx_core::EnvironmentSpec> {
        self.prepare_volume_execution(record, previous_runtime_id)
            .await
    }
    async fn commit(&self, record: &EnvironmentRecord) -> Result<Durability> {
        self.commit_releasing(record, &[]).await
    }

    async fn commit_deleted(
        &self,
        record: &EnvironmentRecord,
        cleanup_artifacts: &[adx_core::CheckpointArtifact],
        stopped_runtime_ids: &[String],
    ) -> Result<Durability> {
        self.commit_with_details(record, stopped_runtime_ids, cleanup_artifacts)
            .await
    }

    async fn commit_releasing(
        &self,
        record: &EnvironmentRecord,
        stopped_runtime_ids: &[String],
    ) -> Result<Durability> {
        self.commit_with_details(record, stopped_runtime_ids, &[])
            .await
    }
}

impl CoordinatorStateSink {
    async fn commit_with_details(
        &self,
        record: &EnvironmentRecord,
        stopped_runtime_ids: &[String],
        cleanup_artifacts: &[adx_core::CheckpointArtifact],
    ) -> Result<Durability> {
        let mut request = Request::new(pb::CommitEnvironmentRequest {
            stopped_runtime_ids: stopped_runtime_ids.to_vec(),
            record: Some(record.clone().try_into()?),
            node_session_id: self.session_id.clone(),
            cleanup_artifacts: cleanup_artifacts.iter().cloned().map(Into::into).collect(),
        });
        adx_observability::trace::inject_metadata(request.metadata_mut());
        request.set_timeout(self.timeout);
        let mut client = self
            .client
            .read()
            .expect("shared state lock poisoned")
            .clone();
        let response = tokio::time::timeout(self.timeout, client.commit_environment(request))
            .await
            .map_err(|_| Error::Unavailable("state commit RPC timed out".into()))?
            .map_err(|status| {
                adx_observability::warn!(
                    environment_id = %record.spec.id,
                    expected_revision = record.revision,
                    grpc_code = ?status.code(),
                    reason = status.message(),
                    "Coordinator state commit rejected"
                );
                match status.code() {
                    tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => {
                        Error::Invalid("Coordinator rejected node credentials".into())
                    }
                    _ => dependency_status(status),
                }
            })?
            .into_inner();
        let accepted: EnvironmentRecord = response
            .record
            .ok_or_else(|| Error::Unavailable("commit response missing record".into()))?
            .try_into()?;
        if accepted != *record {
            adx_observability::warn!(
                environment_id = %record.spec.id,
                expected_revision = record.revision,
                accepted_revision = accepted.revision,
                expected_artifacts = record.execution_artifacts.len(),
                accepted_artifacts = accepted.execution_artifacts.len(),
                "Coordinator commit response differs from submitted record"
            );
            return Err(Error::Conflict);
        }
        Ok(Durability::Published)
    }
}

#[async_trait::async_trait]
impl crate::checkpoint::SnapshotCatalog for CoordinatorStateSink {
    async fn get(&self, id: &str) -> Result<adx_core::snapshots::Snapshot> {
        let mut client = self
            .snapshots
            .read()
            .expect("shared state lock poisoned")
            .clone();
        let mut request = Request::new(pb::GetSnapshotRequest {
            id: id.into(),
            caller: None,
            node_session_id: self.session_id.clone(),
        });
        adx_observability::trace::inject_metadata(request.metadata_mut());
        request.set_timeout(self.timeout);
        tokio::time::timeout(self.timeout, client.get_snapshot(request))
            .await
            .map_err(|_| Error::Unavailable("snapshot lookup timed out".into()))?
            .map_err(dependency_status)?
            .into_inner()
            .try_into()
    }
    async fn publish(
        &self,
        snapshot: adx_core::snapshots::Snapshot,
        timeout: Duration,
    ) -> Result<adx_core::snapshots::Snapshot> {
        if timeout.is_zero() {
            return Err(Error::Unavailable("snapshot publication timed out".into()));
        }
        let snapshot_id = snapshot.id.clone();
        let source_environment_id = snapshot.template.id.clone();
        let mut client = self
            .snapshots
            .read()
            .expect("shared state lock poisoned")
            .clone();
        let mut request = Request::new(pb::PublishSnapshotRequest {
            snapshot: Some(snapshot.try_into()?),
            node_session_id: self.session_id.clone(),
        });
        adx_observability::trace::inject_metadata(request.metadata_mut());
        request.set_timeout(timeout);
        tokio::time::timeout(timeout, client.publish_snapshot(request))
            .await
            .map_err(|_| Error::Unavailable("snapshot publication timed out".into()))?
            .map_err(|status| {
                adx_observability::warn!(
                    snapshot_id = %snapshot_id,
                    environment_id = %source_environment_id,
                    grpc_code = ?status.code(),
                    reason = status.message(),
                    "Coordinator snapshot publication rejected"
                );
                dependency_status(status)
            })?
            .into_inner()
            .try_into()
    }
}

#[cfg(test)]
mod preparation_authorization_tests {
    use super::*;
    #[test]
    fn coordinator_cleanup_requires_one_revision_fence() {
        assert!(delete_fence(Principal::Coordinator, None, None).is_err());
        assert!(delete_fence(Principal::Coordinator, Some(3), Some(3)).is_err());
        assert!(delete_fence(Principal::ApiServer, None, Some(3)).is_err());
        assert_eq!(
            delete_fence(Principal::Coordinator, None, Some(3)).unwrap(),
            Some(RetiredDeleteFence::Revision(3))
        );
    }
}

#[cfg(test)]
mod terminal_create_failure_tests {
    use super::*;

    #[test]
    fn missing_local_rootfs_is_a_deterministic_create_failure() {
        let missing = Error::BackendFailure {
            code: adx_core::BackendFailureCode::Unknown,
            message: "sandboxd: filesystem preparation: rootfs preparation: failed to create rootfs: failed to stat local rootfs path /x.img: no such file or directory".into(),
        };
        assert!(terminal_rootfs_failure(&missing).is_some());
        let transient = Error::BackendFailure {
            code: adx_core::BackendFailureCode::Unavailable,
            message: "sandboxd: backend temporarily unavailable".into(),
        };
        assert!(terminal_rootfs_failure(&transient).is_none());
        let helper_missing = Error::BackendFailure {
            code: adx_core::BackendFailureCode::Unknown,
            message: "sandboxd: rootfs preparation: helper socket not found".into(),
        };
        assert!(terminal_rootfs_failure(&helper_missing).is_none());
        let unavailable_local_rootfs = Error::BackendFailure {
            code: adx_core::BackendFailureCode::Unavailable,
            message:
                "sandboxd: rootfs preparation: local rootfs path /x.img: no such file or directory"
                    .into(),
        };
        assert!(terminal_rootfs_failure(&unavailable_local_rootfs).is_none());
        let unrelated = Error::Unavailable("connection reset by peer".into());
        assert!(terminal_rootfs_failure(&unrelated).is_none());
        let unavailable_rootfs = Error::Unavailable(
            "rootfs preparation: local rootfs path /x.img: no such file or directory".into(),
        );
        assert!(terminal_rootfs_failure(&unavailable_rootfs).is_none());
    }

    fn creation_record(
        state: adx_core::EnvironmentState,
        restart_pending: bool,
    ) -> EnvironmentRecord {
        serde_json::from_value(serde_json::json!({
            "spec":{"id":"env","tenant_id":"t","image":"image","runtime_class":"runc","priority":0,
                "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0},
                "run_policy":{"timeout_seconds":60,"action":"delete"}},
            "assignment":{"environment_id":"env","node_id":"n","shard_id":0,"generation":3,"devices":[]},
            "state": state,
            "revision":2,"runtime":{"id":"env-3","ip":"10.0.0.2"},"resources_held":true,
            "checkpoint":null,"last_operation":null,"restart_attempts":0,"restart_pending":restart_pending,
            "execution_artifacts":[],"snapshot_source":null,"failure":null
        }))
        .unwrap()
    }

    fn missing_rootfs_error() -> Error {
        Error::BackendFailure {
            code: adx_core::BackendFailureCode::Unknown,
            message: "sandboxd: failed to stat local rootfs path /x.img: no such file or directory"
                .into(),
        }
    }

    #[test]
    fn rootfs_failure_is_terminal_only_after_published_failed_record() {
        let failed = creation_record(adx_core::EnvironmentState::Failed, false);
        let status =
            creation_failure_status(&failed, Some(Durability::Published), missing_rootfs_error());
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status.metadata().get("adx-backend-failure").unwrap(),
            "true"
        );
        assert_eq!(
            status.metadata().get("adx-create-terminal").unwrap(),
            "true"
        );
        assert!(status.metadata().get("adx-create-generation").is_none());
        assert!(status.metadata().get("adx-create-cacheable").is_none());

        for durability in [None, Some(Durability::Journaled)] {
            let status = creation_failure_status(&failed, durability, missing_rootfs_error());
            assert_eq!(status.code(), tonic::Code::Unknown);
            assert_eq!(
                status.metadata().get("adx-backend-failure").unwrap(),
                "true"
            );
            assert!(status.metadata().get("adx-create-terminal").is_none());
            assert!(status.metadata().get("adx-create-generation").is_none());
            assert!(status.metadata().get("adx-create-cacheable").is_none());
        }

        let restarting = creation_record(adx_core::EnvironmentState::Failed, true);
        let status = creation_failure_status(
            &restarting,
            Some(Durability::Published),
            missing_rootfs_error(),
        );
        assert_eq!(status.code(), tonic::Code::Unknown);
        assert!(status.metadata().get("adx-create-terminal").is_none());

        let non_rootfs = creation_failure_status(
            &failed,
            Some(Durability::Published),
            Error::BackendFailure {
                code: adx_core::BackendFailureCode::Unknown,
                message: "sandboxd: runtime start failed".into(),
            },
        );
        assert_eq!(non_rootfs.code(), tonic::Code::Unknown);
        assert_eq!(
            non_rootfs.metadata().get("adx-create-terminal").unwrap(),
            "true"
        );
    }

    #[test]
    fn transient_failures_keep_original_grpc_classification() {
        let running = creation_record(adx_core::EnvironmentState::Running, false);
        let status = creation_failure_status(
            &running,
            Some(Durability::Published),
            Error::Unavailable("backend temporarily unavailable".into()),
        );
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(status.metadata().get("adx-create-terminal").is_none());
        assert!(status.metadata().get("adx-backend-failure").is_none());

        let failed = creation_record(adx_core::EnvironmentState::Failed, false);
        let status = creation_failure_status(
            &failed,
            Some(Durability::Journaled),
            Error::Unavailable("transport interrupted".into()),
        );
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(status.metadata().get("adx-create-terminal").is_none());

        let restarting = creation_record(adx_core::EnvironmentState::Failed, true);
        let status = creation_failure_status(
            &restarting,
            Some(Durability::Published),
            missing_rootfs_error(),
        );
        assert!(status.metadata().get("adx-create-terminal").is_none());
    }
}
