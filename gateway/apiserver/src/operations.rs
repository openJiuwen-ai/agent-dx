use crate::clients::{authorize, Clients};
use adx_observability::trace;
use adx_protocol::control as pb;
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tonic::{Code, Status};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Delete,
    Stop,
    Pause,
    Resume,
    Snapshot,
    Network,
    Reload,
}
impl Kind {
    fn code(self) -> i32 {
        (match self {
            Self::Pause => pb::LifecycleKind::Pause,
            Self::Resume => pb::LifecycleKind::Resume,
            Self::Snapshot => pb::LifecycleKind::Snapshot,
            Self::Network => pb::LifecycleKind::Network,
            Self::Reload => pb::LifecycleKind::Reload,
            Self::Delete | Self::Stop => pb::LifecycleKind::Unspecified,
        }) as i32
    }
    fn state(self) -> i32 {
        (match self {
            Self::Delete | Self::Stop => pb::EnvironmentState::Deleted,
            Self::Pause => pb::EnvironmentState::Paused,
            _ => pb::EnvironmentState::Running,
        }) as i32
    }
}
struct Operation {
    assignment: pb::Assignment,
    expected: u64,
    kind: Kind,
    mode: adx_core::checkpoint::CaptureMode,
    timeout: u64,
    retention: Option<adx_core::lifecycle::RetentionPolicy>,
    snapshot: Option<(String, pb::SnapshotKind)>,
    termination: Option<pb::Termination>,
    network: Option<pb::NetworkPolicy>,
}
struct OperationInput {
    body: Value,
    network: Option<pb::NetworkPolicy>,
}
type OperationKey = (String, String, String);
type PendingOperations = HashMap<OperationKey, Arc<Mutex<Operation>>>;
pub struct Operations {
    clients: Arc<Clients>,
    pending: Mutex<PendingOperations>,
}
impl Operations {
    pub fn new(clients: Arc<Clients>) -> Self {
        Self {
            clients,
            pending: Mutex::new(HashMap::new()),
        }
    }
    async fn forget_pending(&self, key: Option<&OperationKey>) {
        if let Some(key) = key {
            self.pending.lock().await.remove(key);
        }
    }

    /// Supply a one-run duration through the same native owner recovery path.
    pub async fn resume_with_run_timeout(
        &self,
        id: &str,
        caller: &pb::CallerContext,
        seconds: u64,
    ) -> Result<Value, Status> {
        self.resume(id, caller, Some(seconds), false).await
    }

    async fn resume(
        &self,
        id: &str,
        caller: &pb::CallerContext,
        run_timeout_seconds: Option<u64>,
        explicit_resume: bool,
    ) -> Result<Value, Status> {
        let observed = self.clients.owner(id, caller, false).await?;
        let expected_runtime_id = observed
            .record
            .as_ref()
            .and_then(|r| r.runtime.as_ref())
            .map_or_else(String::new, |r| r.id.clone());
        let mut coordinator = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.clients.coordinator().await?,
        );
        let owner = self
            .clients
            .rpc_with_timeout(
                "apiserver.ensure_running",
                Duration::from_secs(300),
                coordinator.ensure_running(trace::inject(pb::EnsureRunningRequest {
                    explicit_resume,
                    run_timeout_seconds,
                    expected_runtime_id,
                    environment_id: id.into(),
                    caller: Some(caller.clone()),
                    timeout_seconds: 300,
                })),
            )
            .await?;
        authorize(caller, owner.record.as_ref())?;
        if owner
            .record
            .as_ref()
            .is_none_or(|r| r.state != pb::EnvironmentState::Running as i32)
        {
            return Err(Status::unavailable("resume has not committed Running"));
        }
        if owner.relay_address.is_empty()
            || owner
                .record
                .as_ref()
                .and_then(|r| r.spec.as_ref())
                .is_none_or(|s| s.id != id)
        {
            return Err(Status::data_loss(
                "invalid resume route or Environment identity",
            ));
        }
        let node = owner
            .record
            .as_ref()
            .and_then(|r| r.assignment.as_ref())
            .ok_or_else(|| Status::data_loss("resume assignment missing"))?
            .node_id
            .clone();
        let value = json!({"environmentId": id, "state": "running", "routeAddress": owner.relay_address,
            "functionProxyId": node, "nodeId": node, "portMappings": {}});
        self.clients.put_owner(owner).await?;
        Ok(value)
    }

    pub async fn execute(
        &self,
        kind: Kind,
        id: &str,
        request_id: &str,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<Value, Status> {
        if kind == Kind::Resume {
            return self.resume(id, caller, None, true).await;
        }
        let network = if kind == Kind::Network {
            let Some(fields) = body.as_object() else {
                return Err(Status::invalid_argument("network policy must be an object"));
            };
            let policy = crate::contract::network_policy(body.clone())?;
            // None clears the policy on the node. Ignored fields cannot request a clear.
            if policy.is_none() && !fields.is_empty() {
                return Err(Status::invalid_argument("expected a network policy or {}"));
            }
            policy.map(Into::into)
        } else {
            None
        };
        // Keep the large lifecycle future out of the by-value tracing wrappers
        // and the caller's polling frame. It remains in this task for cancellation.
        let operation = Box::pin(self.execute_inner(
            kind,
            id,
            request_id,
            OperationInput { body, network },
            caller,
            None,
        ));
        if kind == Kind::Delete {
            let trace = trace::Trace::child("apiserver.delete_operation");
            trace.attribute("environment.id", id.to_owned());
            trace.run_result(operation).await
        } else {
            operation.await
        }
    }

    /// Update a typed policy only if a fresh lookup still has `required_revision`.
    pub async fn update_network_at_revision(
        &self,
        id: &str,
        request_id: &str,
        network: Option<adx_core::execution::NetworkPolicy>,
        caller: &pb::CallerContext,
        required_revision: u64,
    ) -> Result<Value, Status> {
        if let Some(network) = &network {
            network.validate().map_err(adx_protocol::status)?;
        }
        // Keep the same stack boundary as execute() for the revision-checked path.
        Box::pin(self.execute_inner(
            Kind::Network,
            id,
            request_id,
            OperationInput {
                body: Value::Null,
                network: network.map(Into::into),
            },
            caller,
            Some(required_revision),
        ))
        .await
    }

    async fn execute_inner(
        &self,
        kind: Kind,
        id: &str,
        request_id: &str,
        input: OperationInput,
        caller: &pb::CallerContext,
        required_revision: Option<u64>,
    ) -> Result<Value, Status> {
        let OperationInput { body, network } = input;
        let mode = if matches!(kind, Kind::Pause | Kind::Snapshot) {
            capture_mode(&body)?
        } else {
            adx_core::checkpoint::CaptureMode::Full
        };
        let termination = if kind == Kind::Delete {
            crate::contract::delete_termination(&body, caller)?
        } else {
            None
        };
        // Delete never forwards a stop budget to the node, so it keeps the fixed
        // default instead of accepting a field that would be silently dropped.
        let seconds = if kind == Kind::Delete {
            300
        } else {
            number(&body, "timeoutSeconds", 300, 3600)?
        };
        let name = body
            .get("name")
            .map(|n| {
                n.as_str()
                    .ok_or_else(|| Status::invalid_argument("invalid snapshot name"))
            })
            .transpose()?
            .unwrap_or("")
            .trim();
        if body
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty() && name.is_empty())
        {
            return Err(Status::invalid_argument("snapshot name cannot be blank"));
        }
        let snapshot_kind = if kind == Kind::Snapshot {
            capture_kind(&body)?
        } else {
            pb::SnapshotKind::Regular
        };
        if snapshot_kind == pb::SnapshotKind::Golden
            && mode == adx_core::checkpoint::CaptureMode::Filesystem
        {
            return Err(Status::invalid_argument(
                "golden snapshots require full capture",
            ));
        }
        let expected_generation = if kind == Kind::Stop {
            Some(
                body.get("generation")
                    .and_then(Value::as_u64)
                    .filter(|&v| v > 0)
                    .ok_or_else(|| {
                        Status::invalid_argument("a positive assignment generation is required")
                    })?,
            )
        } else {
            None
        };
        let clients = &self.clients;
        // Workload checkpoint acknowledges publication before the directory watch
        // necessarily catches up. Reload must start from the committed revision.
        let mut owner = if kind == Kind::Delete {
            Box::pin(clients.delete_owner(id, caller)).await?
        } else {
            Box::pin(clients.owner(
                id,
                caller,
                matches!(kind, Kind::Stop | Kind::Reload) || required_revision.is_some(),
            ))
            .await?
        };
        // Dormant records retire at the Coordinator: a Paused environment, or a
        // quota termination that already settled as Failed. The second shape
        // must still be releasable by a plain delete after its node is lost,
        // and its terminal commit released every hold, so the node has nothing
        // left to do. Terminating commands keep flowing to the node below.
        let dormant = owner.record.as_ref().is_some_and(|r| {
            r.state == pb::EnvironmentState::Paused as i32
                || (termination.is_none() && quota_failed_settled(r))
        });
        if kind == Kind::Delete && dormant {
            let mut coordinator = pb::coordinator_service_client::CoordinatorServiceClient::new(
                clients.coordinator().await?,
            );
            match clients
                .rpc(
                    "apiserver.retire_dormant",
                    coordinator.retire_dormant(trace::inject(pb::RetireDormantRequest {
                        environment_id: id.into(),
                        caller: Some(caller.clone()),
                        termination: termination.clone(),
                    })),
                )
                .await
            {
                Ok(deleted) => {
                    if termination.is_some() {
                        let record = deleted
                            .record
                            .as_ref()
                            .ok_or_else(|| Status::unavailable("retirement result missing"))?;
                        validate_termination(record)?;
                        let value = termination_result(id, record)?;
                        owner.record = deleted.record;
                        clients.put_owner(owner).await?;
                        return Ok(value);
                    }
                    owner.record = deleted.record;
                    clients.put_owner(owner).await?;
                    return Ok(Value::Null);
                }
                Err(error) if error.code() == Code::NotFound => return Ok(Value::Null),
                Err(error) if error.code() == Code::FailedPrecondition => {
                    owner = trace::Trace::child("apiserver.delete_owner_refresh")
                        .run_result(Box::pin(clients.owner(id, caller, true)))
                        .await?;
                }
                Err(error) => return Err(error),
            }
        }
        let record = owner
            .record
            .as_ref()
            .ok_or_else(|| Status::unavailable("environment directory returned no record"))?;
        if expected_generation.is_some_and(|generation| {
            record
                .assignment
                .as_ref()
                .is_none_or(|a| a.generation != generation || a.environment_id != id)
        }) {
            return Err(Status::failed_precondition(
                "environment assignment changed before stop",
            ));
        }
        let default_retention = record
            .spec
            .as_ref()
            .and_then(|s| s.lifecycle.as_ref())
            .and_then(|l| l.pause.as_ref())
            .map(|p| {
                p.retention
                    .ok_or_else(|| Status::data_loss("pause retention missing"))
            })
            .transpose()?
            .map(TryInto::try_into)
            .transpose()
            .map_err(adx_protocol::status)?
            .unwrap_or_default();
        let termination_grace_seconds = record
            .spec
            .as_ref()
            .and_then(|spec| spec.lifecycle.as_ref())
            .map_or(0, |lifecycle| lifecycle.termination_grace_period_seconds);
        let retention = if kind == Kind::Pause {
            crate::contract::pause_retention(&body, default_retention)?
        } else {
            default_retention
        };
        if required_revision.is_some_and(|required| required != record.revision) {
            return Err(Status::aborted("sandbox revision changed"));
        }
        if kind == Kind::Delete
            && record.state == pb::EnvironmentState::Deleted as i32
            && !record.resources_held
        {
            return Ok(Value::Null);
        }
        // A quota-terminated record already carries the requested terminal
        // state; replaying the stop is neither possible nor required. The
        // record is only replayable after cleanup released every hold and
        // dropped its checkpoint: a failed cleanup must fall through to the
        // node so it can retry instead of masking resources_held/checkpoint
        // behind an idempotent 200.
        if termination.is_some() && replayable_termination(record) {
            validate_termination(record)?;
            return termination_result(id, record);
        }
        // The caller fences every strict stop with the worker generation. Only
        // other lifecycle commands use the gateway's request replay cache.
        let key =
            (kind != Kind::Stop).then(|| (caller.tenant_id.clone(), id.into(), request_id.into()));
        // Compare only the arguments sent to the node. A retry may carry new hints.
        let pause = (kind == Kind::Pause).then_some(retention);
        let snapshot = (kind == Kind::Snapshot).then(|| (name.to_owned(), snapshot_kind));
        let make_operation = || -> Result<_, Status> {
            let expected = record
                .last_operation
                .as_ref()
                .filter(|last| last.id == request_id && last.kind == kind.code())
                .map_or(record.revision, |last| last.expected_revision);
            Ok(Arc::new(Mutex::new(Operation {
                assignment: record.assignment.clone().ok_or_else(|| {
                    Status::unavailable("environment record returned no assignment")
                })?,
                expected,
                kind,
                mode,
                timeout: seconds,
                retention: pause,
                snapshot: snapshot.clone(),
                termination: termination.clone(),
                network: network.clone(),
            })))
        };
        let operation = if let Some(key) = &key {
            use std::collections::hash_map::Entry;
            match self.pending.lock().await.entry(key.clone()) {
                Entry::Occupied(entry) => entry.get().clone(),
                Entry::Vacant(entry) => entry.insert(make_operation()?).clone(),
            }
        } else {
            make_operation()?
        };
        let operation = operation.lock().await;
        if operation.kind != kind
            || operation.mode != mode
            || operation.timeout != seconds
            || operation.retention != pause
            || operation.snapshot != snapshot
            || operation.termination != termination
            || operation.network != network
            || Some(&operation.assignment)
                != owner
                    .record
                    .as_ref()
                    .and_then(|record| record.assignment.as_ref())
        {
            return Err(Status::failed_precondition(
                "operation target or arguments changed",
            ));
        }
        for attempt in 0..2 {
            let mut node = pb::node_service_client::NodeServiceClient::new(
                clients.channel(&owner.node_address).await?,
            );
            let assignment = Some(operation.assignment.clone());
            let caller_context = Some(caller.clone());
            let mut snapshot = None;
            let result = match kind {
                Kind::Delete | Kind::Stop => {
                    let delete_timeout =
                        delete_rpc_timeout(clients.config.timeout(), termination_grace_seconds);
                    Box::pin(clients.rpc_with_timeout(
                        "apiserver.delete",
                        delete_timeout,
                        node.delete_environment(trace::inject(pb::DeleteEnvironmentRequest {
                            expected_revision: None,
                            failed_revision: None,
                            node_session_id: String::new(),
                            assignment,
                            caller: caller_context,
                            // API Server commands are not Coordinator-primary
                            // commands; the node fences only Coordinator calls.
                            coordinator_epoch: 0,
                            termination: termination.clone(),
                        })),
                    ))
                    .await
                }
                Kind::Pause => {
                    Box::pin(clients.rpc_with_timeout(
                        "apiserver.pause",
                        clients.config.timeout() + Duration::from_secs(seconds),
                        node.pause_environment(trace::inject(pb::PauseEnvironmentRequest {
                            mode: pb::CaptureMode::from(mode) as i32,
                            assignment,
                            caller: caller_context,
                            operation_id: request_id.into(),
                            expected_revision: operation.expected,
                            retention: Some(retention.into()),
                            timeout_seconds: seconds,
                            node_session_id: String::new(),
                            disconnect_streams_after_seconds: None,
                        })),
                    ))
                    .await
                }
                Kind::Resume => Err(Status::internal("resume requires the Coordinator entry")),
                Kind::Snapshot => {
                    match Box::pin(clients.rpc_with_timeout(
                        "apiserver.snapshot",
                        clients.config.timeout() + Duration::from_secs(seconds),
                        node.create_snapshot(trace::inject(pb::CreateSnapshotRequest {
                            mode: pb::CaptureMode::from(mode) as i32,
                            node_session_id: String::new(),
                            assignment,
                            caller: caller_context,
                            operation_id: request_id.into(),
                            expected_revision: operation.expected,
                            names: if name.is_empty() {
                                vec![]
                            } else {
                                vec![name.into()]
                            },
                            timeout_seconds: seconds,
                            kind: snapshot_kind as i32,
                            // API Server commands are not Coordinator-primary
                            // commands; the node fences only Coordinator calls.
                            coordinator_epoch: 0,
                        })),
                    ))
                    .await
                    {
                        Ok(result) => {
                            snapshot = result.snapshot;
                            result
                                .environment
                                .ok_or_else(|| Status::data_loss("missing snapshot result"))
                        }
                        Err(error) => Err(error),
                    }
                }
                Kind::Network => {
                    Box::pin(clients.rpc(
                        "apiserver.update_network_policy",
                        node.update_network_policy(trace::inject(pb::UpdateNetworkPolicyRequest {
                            assignment,
                            caller: caller_context,
                            operation_id: request_id.into(),
                            expected_revision: operation.expected,
                            network: operation.network.clone(),
                        })),
                    ))
                    .await
                }
                Kind::Reload => {
                    Box::pin(clients.rpc(
                        "apiserver.reload",
                        node.reload_environment(trace::inject(pb::ReloadEnvironmentRequest {
                            assignment,
                            caller: caller_context,
                            operation_id: request_id.into(),
                            expected_revision: operation.expected,
                        })),
                    ))
                    .await
                }
            };
            match result {
                Ok(result) => {
                    let record = result
                        .record
                        .as_ref()
                        .ok_or_else(|| Status::unavailable("operation result missing"))?;
                    authorize(caller, Some(record))?;
                    let expected_state = if kind == Kind::Delete && termination.is_some() {
                        pb::EnvironmentState::Failed as i32
                    } else {
                        kind.state()
                    };
                    if result.durability != pb::Durability::Published as i32
                        || record.assignment.as_ref() != Some(&operation.assignment)
                        || record.state != expected_state
                    {
                        return Err(Status::unavailable("operation is not durably confirmed"));
                    }
                    if matches!(kind, Kind::Delete | Kind::Stop) {
                        if record.resources_held {
                            return Err(Status::unavailable(
                                "deleted instance still holds resources",
                            ));
                        }
                        if termination.is_some() {
                            validate_termination(record)?;
                        }
                    } else if record.last_operation.as_ref().is_none_or(|last| {
                        last.id != request_id
                            || last.kind != kind.code()
                            || last.expected_revision != operation.expected
                    }) {
                        return Err(Status::unavailable("operation result version mismatch"));
                    }
                    let value = match kind {
                        Kind::Delete => {
                            if termination.is_some() {
                                termination_result(id, record)?
                            } else {
                                Value::Null
                            }
                        }
                        Kind::Stop => json!({
                            "environmentId": operation.assignment.environment_id,
                            "generation": operation.assignment.generation,
                            "requestId": request_id,
                            "state": "deleted",
                            "resourcesHeld": false,
                        }),
                        Kind::Pause => {
                            let checkpoint = record
                                .checkpoint
                                .as_ref()
                                .filter(|checkpoint| {
                                    checkpoint.id == request_id
                                        && checkpoint.mode == pb::CaptureMode::from(mode) as i32
                                        && checkpoint.expires_at_unix_seconds != Some(0)
                                })
                                .ok_or_else(|| Status::data_loss("invalid recovery point"))?;
                            let size = checkpoint
                                .artifact
                                .as_ref()
                                .filter(|artifact| {
                                    artifact.size_bytes > 0
                                        && artifact.size_bytes <= i64::MAX as u64
                                })
                                .ok_or_else(|| Status::data_loss("invalid checkpoint artifact"))?
                                .size_bytes;
                            json!({
                                "environmentId": id,
                                "snapshotId": checkpoint.id,
                                "mode": adx_protocol::capture_mode(checkpoint.mode).map_err(adx_protocol::status)?,
                                "size": size,
                                "state": "paused",
                                "expiresAt": checkpoint.expires_at_unix_seconds,
                            })
                        }
                        Kind::Resume => {
                            return Err(Status::internal("resume requires the Coordinator entry"))
                        }
                        Kind::Snapshot => {
                            let snapshot = snapshot
                                .as_ref()
                                .ok_or_else(|| Status::data_loss("invalid snapshot source"))?;
                            let saved: adx_core::snapshots::Snapshot =
                                snapshot.clone().try_into().map_err(adx_protocol::status)?;
                            let source: adx_core::EnvironmentSpec = record
                                .spec
                                .clone()
                                .ok_or_else(|| Status::data_loss("snapshot source missing"))?
                                .try_into()
                                .map_err(adx_protocol::status)?;
                            if saved.state != adx_core::snapshots::SnapshotState::Ready
                                || saved.mode != mode
                                || !saved.matches_template(&source)
                            {
                                return Err(Status::data_loss("invalid snapshot source"));
                            }
                            snapshot_value(snapshot, caller)?
                        }
                        Kind::Network => json!({"success": true}),
                        Kind::Reload => json!({"success": true}),
                    };
                    // The node owns execution state; creation identity remains
                    // Coordinator-owned metadata for this verified Assignment.
                    let mut record = result.record;
                    if let (Some(updated), Some(previous)) =
                        (record.as_mut(), owner.record.as_ref())
                    {
                        updated
                            .creation_request_id
                            .clone_from(&previous.creation_request_id);
                        updated.creation_generation = previous.creation_generation;
                    }
                    owner.record = record;
                    let update = clients.put_owner(owner);
                    if kind == Kind::Delete {
                        trace::Trace::child("apiserver.delete_directory_update")
                            .run_result(Box::pin(update))
                            .await?;
                    } else {
                        update.await?;
                    }
                    self.forget_pending(key.as_ref()).await;
                    return Ok(value);
                }
                Err(error) => {
                    let retryable =
                        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded)
                            || (kind == Kind::Delete
                                && matches!(
                                    error.code(),
                                    Code::NotFound | Code::FailedPrecondition
                                ));
                    if !retryable {
                        self.forget_pending(key.as_ref()).await;
                        return Err(error);
                    }
                    if attempt == 1 {
                        return Err(error);
                    }
                    let lookup = clients.owner(id, caller, true);
                    owner = if kind == Kind::Delete {
                        trace::Trace::child("apiserver.delete_owner_refresh")
                            .run_result(Box::pin(lookup))
                            .await?
                    } else {
                        lookup.await?
                    };
                    if owner
                        .record
                        .as_ref()
                        .and_then(|record| record.assignment.as_ref())
                        != Some(&operation.assignment)
                    {
                        self.forget_pending(key.as_ref()).await;
                        return Err(Status::failed_precondition(
                            "ownership changed; original operation cannot be replayed",
                        ));
                    }
                }
            }
        }
        unreachable!()
    }
}

fn delete_rpc_timeout(base: Duration, termination_grace_seconds: u64) -> Duration {
    base + Duration::from_secs(termination_grace_seconds)
}

#[cfg(test)]
mod timeout_tests {
    use super::delete_rpc_timeout;
    use std::time::Duration;

    #[test]
    fn delete_rpc_timeout_includes_termination_grace() {
        assert_eq!(
            delete_rpc_timeout(Duration::from_secs(90), 0),
            Duration::from_secs(90)
        );
        assert_eq!(
            delete_rpc_timeout(Duration::from_secs(90), 300),
            Duration::from_secs(390)
        );
    }
}
pub fn number(value: &Value, key: &str, default: u64, max: u64) -> Result<u64, Status> {
    let value = match value.get(key) {
        None | Some(Value::Null) => default,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| Status::invalid_argument(format!("invalid {key}")))?,
    };
    let value = if value == 0 { default } else { value };
    if value > max {
        return Err(Status::invalid_argument(format!("invalid {key}")));
    }
    Ok(value)
}

pub fn snapshot_value(
    s: &pb::ReusableSnapshot,
    caller: &pb::CallerContext,
) -> Result<Value, Status> {
    let spec = s
        .template
        .as_ref()
        .ok_or_else(|| Status::data_loss("invalid snapshot metadata"))?;
    if s.id.is_empty() || spec.tenant_id.is_empty() {
        return Err(Status::data_loss("invalid snapshot identity"));
    }
    if !caller.administrator && spec.tenant_id != caller.tenant_id {
        return Err(Status::permission_denied(
            "snapshot belongs to another tenant",
        ));
    }
    let kind = match pb::SnapshotKind::try_from(s.kind) {
        Ok(pb::SnapshotKind::Regular) => "regular",
        Ok(pb::SnapshotKind::Golden) => "golden",
        Err(_) => return Err(Status::data_loss("invalid snapshot kind")),
    };
    let state = match pb::SnapshotState::try_from(s.state) {
        Ok(pb::SnapshotState::Ready) => "ready",
        Ok(pb::SnapshotState::Deleting) => "deleting",
        Ok(pb::SnapshotState::Deleted) => "deleted",
        _ => return Err(Status::data_loss("invalid snapshot state")),
    };
    let created_at = i64::try_from(s.created_at_unix_ms)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .ok_or_else(|| Status::data_loss("invalid snapshot creation time"))?;
    Ok(json!({
        "revision":s.revision, "snapshotId": s.id, "names": s.names, "kind": kind, "state": state,
        "mode": adx_protocol::capture_mode(s.mode).map_err(adx_protocol::status)?,
        "createdAt": created_at.to_rfc3339_opts(SecondsFormat::Millis, true),
        "image": spec.image, "runtime": spec.runtime_class
    }))
}

fn capture_mode(body: &Value) -> Result<adx_core::checkpoint::CaptureMode, Status> {
    body.get("mode").cloned().map_or_else(
        || Ok(Default::default()),
        |value| {
            serde_json::from_value(value)
                .map_err(|_| Status::invalid_argument("invalid capture mode"))
        },
    )
}

fn capture_kind(body: &Value) -> Result<pb::SnapshotKind, Status> {
    match body.get("kind").map(Value::as_str) {
        None | Some(Some("regular")) => Ok(pb::SnapshotKind::Regular),
        Some(Some("golden")) => Ok(pb::SnapshotKind::Golden),
        _ => Err(Status::invalid_argument("invalid snapshot kind")),
    }
}

fn quota_failure(failure: &pb::RuntimeFailure) -> bool {
    failure.reason == pb::runtime_failure::Reason::WorkspaceQuotaExceeded as i32
}

/// A retained quota failure is only replayable after cleanup succeeded. Any
/// remaining hold or checkpoint must go back to the node for another cleanup
/// attempt rather than be reported as a completed termination.
fn replayable_termination(record: &pb::EnvironmentRecord) -> bool {
    record.state == pb::EnvironmentState::Failed as i32
        && record
            .failure
            .as_ref()
            .is_some_and(|failure| quota_failure(failure))
        && !record.resources_held
        && record.checkpoint.is_none()
}

/// A quota termination that fully settled and therefore needs no node to finish
/// a plain delete. The Coordinator refuses to retire it while a restart is
/// still pending, so the gateway must not route that shape away from the node.
fn quota_failed_settled(record: &pb::EnvironmentRecord) -> bool {
    replayable_termination(record) && !record.restart_pending
}

/// The terminated delete contract: Failed with the quota failure retained and
/// every hold released.
fn validate_termination(record: &pb::EnvironmentRecord) -> Result<(), Status> {
    if record.resources_held {
        return Err(Status::unavailable(
            "terminated record still holds resources",
        ));
    }
    if record.checkpoint.is_some() {
        return Err(Status::unavailable(
            "terminated record still holds a checkpoint",
        ));
    }
    if record.state != pb::EnvironmentState::Failed as i32
        || !record
            .failure
            .as_ref()
            .is_some_and(|failure| quota_failure(failure) && failure.quota.is_some())
    {
        return Err(Status::unavailable("terminated record is not Failed"));
    }
    Ok(())
}

fn termination_result(id: &str, record: &pb::EnvironmentRecord) -> Result<Value, Status> {
    let spec = record
        .spec
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment record returned no spec"))?;
    let assignment = record
        .assignment
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment record returned no assignment"))?;
    let failure = record
        .failure
        .clone()
        .ok_or_else(|| Status::data_loss("terminated record returned no failure"))?;
    let failure: adx_core::RuntimeFailure = failure.try_into().map_err(adx_protocol::status)?;
    Ok(json!({
        "environmentId": id,
        "status": "failed",
        "failure": failure,
        "recoveryBlocked": true,
        "revision": record.revision,
        "generation": assignment.generation,
        "nodeId": assignment.node_id,
        "tenantId": spec.tenant_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capture_mode_is_exact_and_defaults_to_full() {
        let full = adx_core::checkpoint::CaptureMode::Full;
        let filesystem = adx_core::checkpoint::CaptureMode::Filesystem;
        assert_eq!(capture_mode(&json!({})).unwrap(), full);
        assert_eq!(capture_mode(&json!({"mode": "full"})).unwrap(), full);
        assert_eq!(
            capture_mode(&json!({"mode": "filesystem"})).unwrap(),
            filesystem
        );
        for value in [Value::Null, json!(""), json!("Filesystem"), json!(1)] {
            assert!(capture_mode(&json!({"mode": value})).is_err());
        }
    }

    #[test]
    fn named_capture_kind_defaults_to_regular_and_rejects_invalid_values() {
        assert_eq!(capture_kind(&json!({})).unwrap(), pb::SnapshotKind::Regular);
        assert_eq!(
            capture_kind(&json!({"kind":"golden"})).unwrap(),
            pb::SnapshotKind::Golden
        );
        for kind in [json!(null), json!(true), json!("unknown")] {
            assert_eq!(
                capture_kind(&json!({"kind":kind})).unwrap_err().code(),
                Code::InvalidArgument
            );
        }
    }

    fn terminated_record() -> pb::EnvironmentRecord {
        pb::EnvironmentRecord {
            state: pb::EnvironmentState::Failed as i32,
            failure: Some(Box::new(pb::RuntimeFailure {
                reason: pb::runtime_failure::Reason::WorkspaceQuotaExceeded as i32,
                quota: Some(pb::WorkspaceQuota::default()),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[test]
    fn termination_replay_requires_released_resources_and_no_checkpoint() {
        let record = terminated_record();
        assert!(replayable_termination(&record));
        assert!(validate_termination(&record).is_ok());

        let mut held = record.clone();
        held.resources_held = true;
        assert!(!replayable_termination(&held));
        assert_eq!(
            validate_termination(&held).unwrap_err().code(),
            Code::Unavailable
        );

        let mut checkpoint = record.clone();
        checkpoint.checkpoint = Some(pb::RestorePoint::default());
        assert!(!replayable_termination(&checkpoint));
        assert_eq!(
            validate_termination(&checkpoint).unwrap_err().code(),
            Code::Unavailable
        );

        let mut other = record;
        other.failure.as_mut().unwrap().reason = pb::runtime_failure::Reason::OomKilled as i32;
        assert!(!replayable_termination(&other));
    }

    #[test]
    fn snapshot_summary_exposes_metadata_without_private_capture_inputs() {
        let caller = pb::CallerContext {
            tenant_id: "tenant".into(),
            ..Default::default()
        };
        let snapshot = pb::ReusableSnapshot {
            mode: 0,
            id: "snapshot".into(),
            names: vec!["base".into()],
            kind: pb::SnapshotKind::Golden as i32,
            state: pb::SnapshotState::Ready as i32,
            created_at_unix_ms: 1_730_000_000_123,
            template: Some(pb::EnvironmentSpec {
                tenant_id: "tenant".into(),
                image: "image".into(),
                runtime_class: "firecracker".into(),
                env: std::collections::HashMap::from([("TOKEN".into(), "private-env".into())]),
                ..Default::default()
            }),
            artifact: Some(pb::CheckpointArtifact {
                location: "private-artifact".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            snapshot_value(&snapshot, &caller).unwrap(),
            json!({
                "revision":0, "snapshotId":"snapshot", "names":["base"], "kind":"golden", "state":"ready",
                "mode":"full", "createdAt":"2024-10-27T03:33:20.123Z", "image":"image", "runtime":"firecracker"
            })
        );
        let mut invalid = snapshot.clone();
        invalid.kind = 42;
        assert_eq!(
            snapshot_value(&invalid, &caller).unwrap_err().code(),
            Code::DataLoss
        );
        invalid = snapshot.clone();
        invalid.state = 0;
        assert_eq!(
            snapshot_value(&invalid, &caller).unwrap_err().code(),
            Code::DataLoss
        );
        invalid = snapshot.clone();
        invalid.created_at_unix_ms = u64::MAX;
        assert_eq!(
            snapshot_value(&invalid, &caller).unwrap_err().code(),
            Code::DataLoss
        );
        let foreign = pb::CallerContext {
            tenant_id: "other".into(),
            ..Default::default()
        };
        assert_eq!(
            snapshot_value(&snapshot, &foreign).unwrap_err().code(),
            Code::PermissionDenied
        );
    }
}

#[cfg(test)]
mod dormant_routing_tests {
    use super::*;

    fn record(
        state: pb::EnvironmentState,
        failure: Option<pb::RuntimeFailure>,
    ) -> pb::EnvironmentRecord {
        pb::EnvironmentRecord {
            state: state as i32,
            resources_held: false,
            checkpoint: None,
            restart_pending: false,
            failure: failure.map(Box::new),
            ..Default::default()
        }
    }

    fn quota_failure() -> pb::RuntimeFailure {
        pb::RuntimeFailure {
            reason: pb::runtime_failure::Reason::WorkspaceQuotaExceeded as i32,
            exit_code: None,
            message: "workspace usage exceeds quota".into(),
            probe_failure: None,
            quota: Some(pb::WorkspaceQuota {
                host_path: "/mnt/sfs/workspaces/tenant-a".into(),
                quota_bytes: 1,
                usage_bytes: 2,
                sampled_at_unix_millis: 3,
            }),
        }
    }

    #[test]
    fn a_settled_quota_failure_is_routable_to_the_coordinator() {
        let settled = record(pb::EnvironmentState::Failed, Some(quota_failure()));
        assert!(quota_failed_settled(&settled));
    }

    #[test]
    fn an_ordinary_failure_is_not_routable_to_the_coordinator() {
        let ordinary = record(
            pb::EnvironmentState::Failed,
            Some(pb::RuntimeFailure {
                reason: pb::runtime_failure::Reason::OomKilled as i32,
                ..quota_failure()
            }),
        );
        assert!(!quota_failed_settled(&ordinary));
    }

    #[test]
    fn a_quota_failure_that_still_holds_something_stays_on_the_node() {
        // A pending restart, a retained resource or a checkpoint all mean the
        // node still has work to do, so the Coordinator must not take over.
        for mutate in [
            |r: &mut pb::EnvironmentRecord| r.restart_pending = true,
            |r: &mut pb::EnvironmentRecord| r.resources_held = true,
            |r: &mut pb::EnvironmentRecord| {
                r.checkpoint = Some(Default::default());
            },
            |r: &mut pb::EnvironmentRecord| r.state = pb::EnvironmentState::Running as i32,
        ] {
            let mut blocked = record(pb::EnvironmentState::Failed, Some(quota_failure()));
            mutate(&mut blocked);
            assert!(!quota_failed_settled(&blocked));
        }
    }
}
