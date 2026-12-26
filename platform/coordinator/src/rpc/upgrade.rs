//! Operator-only upgrade orchestration; execution remains owned by adxlet.
use super::*;
use crate::storage::{ScopedRetirement, UpgradeNode, UpgradeOperation, UpgradeTask};
use serde::Deserialize;
use serde_json::{json, Value};

pub(super) type PauseFlights = StdMutex<BTreeMap<(String, String), watch::Receiver<bool>>>;

/// Tracks the source RPC until its result is published under upgrade_lock.
/// Dropping a request must release its registration too, even without a reply.
struct SourcePause<'a> {
    flights: &'a PauseFlights,
    key: (String, String),
    completed: watch::Sender<bool>,
}

impl<'a> SourcePause<'a> {
    fn register(flights: &'a PauseFlights, key: (String, String)) -> Result<Self> {
        let mut pending = flights
            .lock()
            .map_err(|_| Error::Unavailable("upgrade pause registry unavailable".into()))?;
        if pending.contains_key(&key) {
            return Err(Error::Unavailable("source pause in progress".into()));
        }
        let (completed, completion) = watch::channel(false);
        pending.insert(key.clone(), completion);
        Ok(Self {
            flights,
            key,
            completed,
        })
    }
}

impl Drop for SourcePause<'_> {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.flights.lock() {
            pending.remove(&self.key);
        }
        self.completed.send_replace(true);
    }
}

enum MigrationStep<'a> {
    Finished(Value),
    Deferred(
        Box<(UpgradeTask, String, UpgradeOperation)>,
        tokio::sync::MutexGuard<'a, ()>,
    ),
}

#[derive(Deserialize)]
struct Begin {
    #[serde(default)]
    disconnect_streams_after_seconds: Option<u64>,
    task_id: String,
    epoch: u64,
    namespace: String,
    daemonset_uid: String,
    #[serde(default)]
    source_daemonset_uid: String,
    target_image: String,
    #[serde(default)]
    scoped_registration: bool,
    #[serde(deserialize_with = "adx_core::reject_ignored_fields")]
    nodes: Vec<UpgradeNode>,
}
#[derive(Clone, Default, Deserialize)]
#[serde(default)]
struct Action {
    task_id: String,
    epoch: u64,
    operation_id: String,
    node_id: String,
    pod_uid: String,
    node_session_id: String,
    environment_id: String,
    expected_source_generation: Option<u64>,
    expected_source_revision: Option<u64>,
    expected_target_control_revision: Option<u64>,
    target_node_id: String,
    defer_on_capacity: bool,
    rebind_source: bool,
    permit_id: String,
    delete_intent: bool,
    rollback: bool,
    register_source: bool,
    source_daemonset_uid: String,
    migration_target: bool,
    pod_resource_version: String,
    expected_delete_resource_version: String,
    stage: String,
    template_restored: bool,
    target_pod_uid: String,
    environment_namespace: String,
    checkpoint_storage_alias: String,
}

impl Action {
    fn retirement(&self) -> ScopedRetirement {
        ScopedRetirement {
            operation_id: self.operation_id.clone(),
            pod_uid: self.pod_uid.clone(),
            node_session_id: self.node_session_id.clone(),
            target_node_id: self.target_node_id.clone(),
        }
    }
}

fn parse<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| Error::Invalid("invalid upgrade request".into()))
}

fn require_bootstrap_session(
    view: &pb::NodeUpgradeInspection,
    expected_session: &str,
) -> Result<()> {
    if view.node_session_id != expected_session
        || view.protocol_version != 3
        || !view.guarded_resume
        || view.phase != "isolated"
        || !view.task_id.is_empty()
        || view.epoch != 0
        || view.unknown
        || view.may_have_executed
        || !view.grants.is_empty()
        || view.controllers != 0
        || view.holds != 0
        || view.backends != 0
        || view.authority_tasks != 0
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

fn replacement_binding(
    task: &UpgradeTask,
    request: &Action,
    current: &StoredNode,
    observation: &pb::NodeUpgradeInspection,
) -> Result<bool> {
    let session = &current.session.as_ref().ok_or(Error::Conflict)?.id;
    let previous = task.nodes.get(&request.node_id);
    if previous
        .is_some_and(|node| node.pod_uid == request.pod_uid && node.node_session_id == *session)
    {
        return Ok(false);
    }
    if request.delete_intent
        || request.pod_uid.is_empty()
        || request.node_session_id != *session
        || observation.protocol_version != 3
        || observation.node_session_id != *session
        || observation.task_id != task.task_id
        || observation.epoch != task.epoch
        || observation.phase != "isolated"
        || observation.unknown
        || !observation.strict_empty
        || !current.scheduling_paused
        || current
            .upgrade_pause
            .as_ref()
            .is_none_or(|owner| owner.task_id != task.task_id || owner.epoch != task.epoch)
        || task.operations.values().any(|operation| {
            !operation.settled()
                && (operation.source_node_id == request.node_id
                    || operation.target_node_id == request.node_id)
        })
        || previous.is_some_and(|node| {
            node.phase != "quiescing"
                || node.permit_id.is_none()
                || node.delete_resource_version.is_none()
                || node.pod_uid == request.pod_uid
                || node.node_session_id == *session
                || observation.revision < node.control_revision
        })
    {
        return Err(Error::Conflict);
    }
    Ok(true)
}

// Return false for an acknowledged current-session gate. Return true for a
// fresh isolated session or a crash after persisting its control intent.
fn session_rebind_needed(
    task: &UpgradeTask,
    request: &Action,
    current: &StoredNode,
    view: &pb::NodeUpgradeInspection,
) -> Result<bool> {
    let id = &request.node_id;
    let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
    let session = current.session.as_ref().ok_or(Error::Conflict)?;
    let verified = binding.phase == "verified"
        && (task.scoped_registration || binding.pod_uid != binding.original_pod_uid);
    let source = (matches!(binding.phase.as_str(), "evacuating" | "draining")
        || (binding.v1 && binding.phase == "pending"))
        && binding.pod_uid == binding.original_pod_uid;
    let owned_pause = current.scheduling_paused
        && current
            .upgrade_pause
            .as_ref()
            .is_some_and(|owner| owner.task_id == task.task_id && owner.epoch == task.epoch);
    let same_session = session.id == binding.node_session_id;
    // An isolated V1 process cannot adopt its assigned controllers until
    // rebind gives it durable current-generation authority. Its normal
    // reconciliation still has to finish before it can serve traffic.
    let reconciling_v1 = binding.v1
        && source
        && !session.routable
        && (view.phase == "isolated"
            || (same_session
                && view.phase == binding.phase
                && view.revision == binding.control_revision));
    if !matches!(task.phase.as_str(), "Active" | "Aborting")
        || (!verified && !source)
        || request.pod_uid.is_empty()
        || request.pod_uid != binding.pod_uid
        || request.node_session_id != session.id
        || (!session.routable && !reconciling_v1)
        || binding.permit_id.is_some()
        || binding.delete_resource_version.is_some()
        || view.protocol_version != 3
        || !view.guarded_resume
        || view.node_session_id != session.id
        || view.task_id != task.task_id
        || view.epoch != task.epoch
        || (view.unknown && !reconciling_v1)
        || task.operations.values().any(|op| {
            if binding.v1 {
                let involved = op.source_node_id == *id || op.target_node_id == *id;
                let replays = matches!(op.phase.as_str(), "Prepared" | "Assigned" | "Deferring")
                    && (op.source_node_id == *id || binding.migration_target);
                return involved && !op.settled() && !replays;
            }
            (source
                && op.source_node_id == *id
                && op.phase != "Completed"
                && !(task.phase == "Aborting" && op.phase == "Cancelled"))
                || (!op.settled() && (op.source_node_id == *id || op.target_node_id == *id))
        })
    {
        return Err(Error::Conflict);
    }
    if same_session
        && view.revision == binding.control_revision
        && ((view.phase == binding.phase && (verified || owned_pause))
            || (verified && view.phase == "released"))
    {
        return Ok(false);
    }
    if !owned_pause
        || view.phase != "isolated"
        || !view.grants.is_empty()
        || (if same_session {
            view.revision >= binding.control_revision
        } else {
            view.revision <= binding.control_revision
        })
    {
        return Err(Error::Conflict);
    }
    Ok(true)
}

fn require_verified_node(node: &StoredNode, inspection: &pb::NodeUpgradeInspection) -> Result<()> {
    let scope = node.node.labels.get("ADX_CHECKPOINT_SCOPE");
    if inspection.unknown
        || node
            .session
            .as_ref()
            .is_none_or(|session| !session.routable)
        || node.checkpoint_gc_fenced
        || scope.is_none_or(|scope| scope.is_empty() || !node.checkpoint_scopes.contains(scope))
        || node.node.labels.get("ADX_RECOVERY_ROOTFS_SHA256")
            != Some(&inspection.runtime_rootfs_sha256)
        || node.node.labels.get("ADX_RECOVERY_ROOTFS_PATH") != Some(&inspection.runtime_rootfs_path)
        || !node.node.runtime_classes.iter().any(|runtime| {
            crate::storage::recovery_profile_requirements(runtime, &node.node.labels).is_ok()
        })
    {
        return Err(Error::Invalid(
            "node recovery capabilities are unavailable or unverified".into(),
        ));
    }
    Ok(())
}

fn evidence(i: &pb::NodeUpgradeInspection, node: Option<&UpgradeNode>, id: &str) -> Value {
    json!({"task_id":i.task_id,"epoch":i.epoch,"node_id":id,
        "observed_pod_uid":i.observed_pod_uid,
        "node_session_id":i.node_session_id,"pod_uid":node.map(|n| &n.pod_uid),"revision":i.revision,
        "phase":if i.phase=="quiescing" {"Quiescing"} else {i.phase.as_str()},
        "controllers":i.controllers,"holds":i.holds,"backends":i.backends,
        "authority_tasks":i.authority_tasks,"unknown":i.unknown,"strict_empty":node.is_some() && i.strict_empty,
        "may_have_executed":i.may_have_executed,"permit_id":node.and_then(|n| n.permit_id.as_ref()),
        "runtime_rootfs_sha256":i.runtime_rootfs_sha256,"runtime_rootfs_path":i.runtime_rootfs_path,
        "protocol_version":i.protocol_version,"guarded_resume":i.guarded_resume})
}

async fn wake_reconciliation(
    client: &mut pb::node_service_client::NodeServiceClient<adx_transport::rpc::RpcChannel>,
    session: &str,
    ready: bool,
    deadline: tokio::time::Instant,
) {
    if ready {
        return;
    }
    let mut request = Request::new(pb::WakeNodeReconciliationRequest {
        node_session_id: session.into(),
    });
    request.set_timeout(deadline.saturating_duration_since(tokio::time::Instant::now()));
    // The periodic comparison remains authoritative if an old or busy node cannot be woken.
    let _ = tokio::time::timeout_at(deadline, client.wake_node_reconciliation(request)).await;
}

impl CoordinatorRpc {
    async fn upgrade_session(&self) -> Session {
        self.0.state.lock().await.session.clone()
    }

    pub(super) async fn node_rpc_client(
        &self,
        node: &StoredNode,
        timeout: Duration,
    ) -> Result<pb::node_service_client::NodeServiceClient<adx_transport::rpc::RpcChannel>> {
        let channel = self
            .0
            .node_tls
            .endpoint(&node.address)
            .map_err(|_| Error::Conflict)?
            .connect_timeout(self.0.timeout)
            .timeout(timeout)
            .connect()
            .await
            .map_err(|_| {
                Error::Unavailable("upgrade node unavailable; query before retry".into())
            })?;
        Ok(pb::node_service_client::NodeServiceClient::new(
            self.0.node_tls.wrap(channel),
        ))
    }

    async fn checked_node(
        &self,
        node: &StoredNode,
        environment: &str,
        timeout_seconds: u64,
    ) -> Result<(
        pb::node_service_client::NodeServiceClient<adx_transport::rpc::RpcChannel>,
        pb::NodeUpgradeInspection,
    )> {
        let mut client = self
            .node_rpc_client(node, Duration::from_secs(timeout_seconds))
            .await?;
        let session = &node.session.as_ref().ok_or(Error::Conflict)?.id;
        let view = client
            .inspect_node_upgrade(pb::NodeUpgradeInspectRequest {
                node_session_id: session.clone(),
                environment_id: environment.into(),
                ..Default::default()
            })
            .await
            .map_err(adx_protocol::dependency_status)?
            .into_inner();
        if view.protocol_version != 3 || &view.node_session_id != session {
            return Err(Error::Invalid(
                "node upgrade protocol version 3 and matching process session required".into(),
            ));
        }
        Ok((client, view))
    }

    pub(super) async fn check_migration_admission(
        &self,
        target: &StoredNode,
        task: &UpgradeTask,
        operation: &UpgradeOperation,
        spec: &EnvironmentSpec,
    ) -> Result<bool> {
        let binding = task
            .nodes
            .get(&operation.target_node_id)
            .ok_or(Error::Conflict)?;
        tokio::time::timeout(self.0.timeout, async {
            let mut client = match self.node_rpc_client(target, Duration::from_secs(600)).await {
                Ok(client) => client,
                Err(Error::Unavailable(_)) => return Ok(false),
                Err(error) => return Err(error),
            };
            let request = pb::NodeRecoveryAdmissionRequest {
                task_id: task.task_id.clone(),
                epoch: task.epoch,
                node_session_id: operation.target_session_id.clone(),
                control_revision: binding.control_revision,
                runtime_class: spec.runtime_class.clone(),
                resources: Some(spec.resources.into()),
            };
            match client.check_node_recovery_admission(request).await {
                Ok(_) => Ok(true),
                // An older adxlet or changed receiver cannot authorize this
                // transfer. The source still owns the Sandbox.
                Err(error)
                    if matches!(
                        error.code(),
                        tonic::Code::Unimplemented | tonic::Code::FailedPrecondition
                    ) =>
                {
                    Err(Error::NoCapacity)
                }
                Err(error) => match adx_protocol::dependency_status(error) {
                    Error::NoCapacity | Error::Unavailable(_) | Error::DeadlineExceeded(_) => {
                        Ok(false)
                    }
                    error => Err(error),
                },
            }
        })
        .await
        .unwrap_or(Ok(false))
    }

    async fn node_view(
        &self,
        node: &StoredNode,
        environment: &str,
    ) -> Result<pb::NodeUpgradeInspection> {
        Ok(self.checked_node(node, environment, 600).await?.1)
    }

    async fn upgrade_node(&self, id: &str) -> Result<StoredNode> {
        let state = self.0.state.lock().await;
        let node = state.nodes.get(id).ok_or(Error::NotFound)?.clone();
        let session = &node.session.as_ref().ok_or(Error::Conflict)?.id;
        if state.live.get(id).is_none_or(|live| {
            live.expired
                || &live.session != session
                || live.last_seen.elapsed() >= self.0.heartbeat_timeout
        }) {
            return Err(Error::Unavailable(
                "node process session is not live".into(),
            ));
        }
        Ok(node)
    }
    async fn save_task(&self, task: UpgradeTask) -> Result<UpgradeTask> {
        let revision = task.revision;
        self.upgrade_session()
            .await
            .save_upgrade(task, Some(revision))
            .await
    }
    async fn control(
        &self,
        task: &mut UpgradeTask,
        id: &str,
        phase: &str,
        grants: Vec<pb::NodeUpgradeGrant>,
    ) -> Result<pb::NodeUpgradeInspection> {
        self.control_with_phase(task, id, phase, phase, grants)
            .await
    }
    async fn control_with_phase(
        &self,
        task: &mut UpgradeTask,
        id: &str,
        phase: &str,
        workflow_phase: &str,
        grants: Vec<pb::NodeUpgradeGrant>,
    ) -> Result<pb::NodeUpgradeInspection> {
        let saved = self.upgrade_node(id).await?;
        // Compatibility must be confirmed before persisting any control intent.
        let (mut client, _) = self.checked_node(&saved, "", 600).await?;
        let current = saved.session.as_ref().ok_or(Error::Conflict)?;
        let session = current.id.clone();
        let entry = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
        if entry.node_session_id != session || entry.delete_resource_version.is_some() {
            return Err(Error::Conflict);
        }
        // Persist revocation/authorization intent before it can affect execution.
        if workflow_phase != "verifying" || entry.phase != "verifying" {
            entry.control_revision = entry
                .control_revision
                .checked_add(1)
                .ok_or(Error::Conflict)?;
            entry.phase = workflow_phase.into();
            entry.permit_id = None;
            *task = self.save_task(task.clone()).await?;
        }
        let entry = task.nodes.get(id).ok_or(Error::Conflict)?;
        let reconciling_v1 = entry.v1 && workflow_phase == "draining" && !current.routable;
        let control = pb::NodeUpgradeControl {
            task_id: task.task_id.clone(),
            epoch: task.epoch,
            node_session_id: session,
            revision: entry.control_revision,
            phase: phase.into(),
            grants,
        };
        let response = client
            .apply_node_upgrade_control(control.clone())
            .await
            .map_err(adx_protocol::dependency_status)?
            .into_inner();
        if response.task_id != control.task_id
            || response.epoch != control.epoch
            || response.node_session_id != control.node_session_id
            || response.revision != control.revision
            || response.phase != control.phase
            || (response.unknown
                && (task.scoped_registration || workflow_phase == "RestoredOriginal")
                && !reconciling_v1)
        {
            return Err(Error::Conflict);
        }
        Ok(response)
    }
    async fn inspect_upgrade(&self, id: &str) -> Result<Value> {
        let node = self.upgrade_node(id).await?;
        let session = node.session.as_ref().ok_or(Error::Conflict)?.id.clone();
        let task = self.upgrade_session().await.upgrade_task().await?;
        let inspection = self.node_view(&node, "").await?;
        let bound = task
            .as_ref()
            .filter(|task| {
                task.active()
                    && task.task_id == inspection.task_id
                    && task.epoch == inspection.epoch
            })
            .and_then(|task| task.nodes.get(id))
            .filter(|entry| {
                entry.node_session_id == session && entry.control_revision == inspection.revision
            });
        let mut result = evidence(&inspection, bound, id);
        let state = self.0.state.lock().await;
        let (capacity, available) = state.scheduler.node_resources(id).ok_or(Error::Conflict)?;
        result["resources"] = json!({"capacity":capacity,"allocatable":available});
        Ok(result)
    }
    pub(crate) async fn upgrade_http(
        &self,
        method: &hyper::Method,
        path: &str,
        body: Value,
    ) -> Result<Value> {
        // Management dispatch contains several independent gRPC workflows. Keep
        // its future off caller/runtime worker stacks as these paths grow.
        self.upgrade_http_owned(method, path, body).await
    }

    fn upgrade_http_owned<'a>(
        &'a self,
        method: &'a hyper::Method,
        path: &'a str,
        body: Value,
    ) -> RpcFuture<'a, Value> {
        // Construct the large dispatch future outside the caller's poll frame.
        Box::pin(async move {
            let suffix = path
                .strip_prefix("/v1/node-upgrades/")
                .ok_or(Error::NotFound)?;
            if method == hyper::Method::GET && suffix == "capabilities" {
                return Ok(
                    json!({"version":2,"node_protocol_version":3,"planned_migration":true,"paused_transfer":true,
                "quiesce":true,"drain":true,"guarded_resume":true,"migrate_deferral":true,
                "session_isolation":true,"session_rebind":true,"scoped_registration":true,"scoped_retirement":true,"dual_pool_v1_migration":true,"recovery_compatibility":true,"runtime_rootfs_identity":true}),
                );
            }
            if method == hyper::Method::GET {
                if let Some(id) = suffix
                    .strip_prefix("nodes/")
                    .and_then(|s| s.strip_suffix("/inspect"))
                {
                    return self.inspect_upgrade(id).await;
                }
                if let Some(id) = suffix.strip_prefix("tasks/") {
                    let task = self
                        .upgrade_session()
                        .await
                        .upgrade_task()
                        .await?
                        .ok_or(Error::NotFound)?;
                    if task.task_id != id {
                        return Err(Error::NotFound);
                    }
                    return serde_json::to_value(task).map_err(|_| Error::Conflict);
                }
            }
            if method != hyper::Method::POST {
                return Err(Error::NotFound);
            }
            // Upgrade-task mutation is new work: the handover drain rejects
            // it so the operator retries against the next primary (the
            // persisted task record is the resumption fence).
            if *self.0.draining.borrow() {
                return Err(Error::Unavailable(
                    "Coordinator handover in progress; operation not accepted".into(),
                ));
            }
            let owner = self.0.upgrade_lock.lock().await;
            if suffix == "tasks" {
                return self.begin_upgrade(parse(body)?).await;
            }
            let (id, action) = suffix
                .strip_prefix("tasks/")
                .and_then(|s| s.split_once('/'))
                .ok_or(Error::NotFound)?;
            let request: Action = parse(body)?;
            if request.task_id != id || request.operation_id.trim().is_empty() {
                return Err(Error::Conflict);
            }
            let mut task = self
                .upgrade_session()
                .await
                .upgrade_task()
                .await?
                .ok_or(Error::NotFound)?;
            task.require_protocol()?;
            if action == "retire-node"
                && task.scoped_registration
                && task.task_id == id
                && task.epoch == request.epoch
            {
                if let Some(receipt) = task.retired_nodes.get(&request.node_id) {
                    if *receipt != request.retirement() {
                        return Err(Error::Conflict);
                    }
                    return serde_json::to_value(task).map_err(|_| Error::Conflict);
                }
            }
            if action == "confirm-retire-v1"
                && task.task_id == id
                && task.epoch == request.epoch
                && task
                    .nodes
                    .get(&request.node_id)
                    .is_some_and(|node| node.phase == "retired")
            {
                let node = &task.nodes[&request.node_id];
                if request.pod_uid != node.pod_uid
                    || request.node_session_id != node.node_session_id
                    || node.retirement_operation_id.as_deref() != Some(&request.operation_id)
                {
                    return Err(Error::Conflict);
                }
                return serde_json::to_value(task).map_err(|_| Error::Conflict);
            }
            if !task.active()
                && task.task_id == id
                && task.epoch == request.epoch
                && matches!(
                    (task.phase.as_str(), action),
                    ("Completed", "complete") | ("Aborted", "abort")
                )
            {
                return serde_json::to_value(task).map_err(|_| Error::Conflict);
            }
            task.fence(id, request.epoch)?;
            if task.scoped_registration {
                let binding = task.nodes.get(&request.node_id);
                let v1 = binding.is_some_and(|node| node.v1);
                let allowed = match action {
                    "complete" => true,
                    "enroll-node" => !v1,
                    "retire-node" | "quiesce" | "verify-node" => binding.is_some() && !v1,
                    "rebind-session" => binding.is_some(),
                    "drain-node" | "migrate" | "prepare-retire-v1" | "confirm-retire-v1"
                        if !task.source_daemonset_uid.is_empty() =>
                    {
                        (action == "drain-node"
                            && request.register_source
                            && request.source_daemonset_uid == task.source_daemonset_uid
                            && (binding.is_none() || v1))
                            || (v1 && action != "drain-node")
                    }
                    _ => false,
                };
                if request.delete_intent || !allowed {
                    return Err(Error::Conflict);
                }
            }
            self.observe_upgrade_operations(&mut task).await?;
            if task.phase == "Aborting"
                && !matches!(action, "abort" | "revoke-delete")
                && !request.rollback
            {
                return Err(Error::Conflict);
            }
            self.upgrade_action(task, request, action, owner).await
        })
    }

    fn upgrade_action<'a>(
        &'a self,
        mut task: UpgradeTask,
        request: Action,
        action: &'a str,
        owner: tokio::sync::MutexGuard<'a, ()>,
    ) -> RpcFuture<'a, Value> {
        // Select the workflow before constructing the other action branches.
        // Migration and freeze must not poll below their large debug dispatch frame.
        if action == "migrate" {
            return self.migrate_upgrade(task, request, owner);
        }
        if action == "abort" && request.stage == "freeze" {
            return self.freeze_upgrade(task, owner);
        }
        Box::pin(async move {
            let _owner = owner;
            match action {
                "retire-node" => self.retire_scoped_node(&mut task, &request).await?,
                "enroll-node" => self.enroll_scoped_node(&mut task, &request).await?,
                "prepare-retire-v1" => self.prepare_v1_retirement(&mut task, &request).await?,
                "confirm-retire-v1" => self.confirm_v1_retirement(&mut task, &request).await?,
                "rebind-session" => self.rebind_node_session(&mut task, &request).await?,
                "prepare-node" | "drain-node" => {
                    let drain = action == "drain-node";
                    let phase = if drain { "draining" } else { "evacuating" };
                    if request.register_source {
                        self.register_upgrade_source(&mut task, &request, false)
                            .await?;
                    }
                    self.bind_node(&mut task, &request, false).await?;
                    if task
                        .nodes
                        .get(&request.node_id)
                        .is_none_or(|n| n.phase != "pending" && n.phase != phase)
                    {
                        return Err(Error::Conflict);
                    }
                    if drain {
                        let node = self.upgrade_node(&request.node_id).await?;
                        self.require_guarded_drain(&node).await?;
                    }
                    let scoped_v1 = task.nodes[&request.node_id].v1;
                    if scoped_v1 {
                        self.set_upgrade_scheduling(&task, &request.node_id, true)
                            .await?;
                    }
                    // Evacuation fences new wakes. Draining keeps local Resume open;
                    // individual migrations still fence their own Sandbox.
                    if task.nodes[&request.node_id].phase == "pending" {
                        task.nodes
                            .get_mut(&request.node_id)
                            .ok_or(Error::Conflict)?
                            .phase = phase.into();
                        task = self.save_task(task).await?;
                    }
                    if !scoped_v1 {
                        self.set_upgrade_scheduling(&task, &request.node_id, true)
                            .await?;
                    }
                    let snapshot = self.upgrade_session().await.snapshot().await?;
                    let grants = snapshot
                        .environments
                        .values()
                        .filter(|e| e.assignment.node_id == request.node_id)
                        .map(|e| pb::NodeUpgradeGrant {
                            environment_id: e.spec.id.clone(),
                            assignment_generation: e.assignment.generation,
                            // Evacuating still rejects non-task Resume.
                            actions: vec!["pause".into(), "route".into(), "resume".into()],
                        })
                        .collect();
                    self.control(&mut task, &request.node_id, phase, grants)
                        .await?;
                }
                "quiesce" => {
                    if (task.scoped_registration
                        && task.nodes.get(&request.node_id).is_some_and(|node| {
                            matches!(node.phase.as_str(), "verifying" | "verified")
                        }))
                        || (request.rollback && task.phase != "Aborting")
                    {
                        return Err(Error::Conflict);
                    }
                    if request.delete_intent {
                        return self.confirm_upgrade_delete(task, &request).await;
                    }
                    if task.nodes.get(&request.node_id).is_some_and(|node| {
                        node.pod_uid == request.pod_uid && node.delete_resource_version.is_some()
                    }) {
                        return Err(Error::Conflict);
                    }
                    let current = self.upgrade_node(&request.node_id).await?;
                    let observation = self.node_view(&current, "").await?;
                    if !self
                        .rebind_restarted_source(&mut task, &request, &current, &observation, false)
                        .await?
                    {
                        let replacement =
                            replacement_binding(&task, &request, &current, &observation)?;
                        self.bind_node(&mut task, &request, replacement).await?;
                    }
                    self.set_upgrade_scheduling(&task, &request.node_id, true)
                        .await?;
                    return self.quiesce_upgrade(&mut task, &request.node_id).await;
                }
                "revoke-delete" => {
                    if request.expected_delete_resource_version.is_empty()
                        || request.pod_resource_version.is_empty()
                        || request.pod_resource_version == request.expected_delete_resource_version
                    {
                        return Err(Error::Conflict);
                    }
                    let current = self.upgrade_node(&request.node_id).await?;
                    let session = current.session.as_ref().ok_or(Error::Conflict)?;
                    let observation = self.node_view(&current, "").await?;
                    let entry = task
                        .nodes
                        .get_mut(&request.node_id)
                        .ok_or(Error::Conflict)?;
                    if request.pod_uid.is_empty()
                        || request.pod_uid != entry.pod_uid
                        || (!request.node_session_id.is_empty()
                            && request.node_session_id != session.id)
                    {
                        return Err(Error::Conflict);
                    }
                    // A restart on the same Pod may withdraw the obsolete intent.
                    // It cannot rebind or get a new permit here.
                    if session.id != entry.node_session_id
                        && ((entry.pod_uid != entry.original_pod_uid
                            && !(task.phase == "Aborting" && request.rollback))
                            || entry.phase != "quiescing"
                            || request.node_session_id != session.id
                            || !session.routable
                            || !current.scheduling_paused
                            || current.upgrade_pause.as_ref().is_none_or(|owner| {
                                owner.task_id != task.task_id || owner.epoch != task.epoch
                            })
                            || observation.task_id != task.task_id
                            || observation.epoch != task.epoch
                            || observation.revision <= entry.control_revision
                            || observation.phase != "isolated"
                            || observation.unknown
                            || !observation.grants.is_empty())
                    {
                        return Err(Error::Conflict);
                    }
                    if let Some(old) = &entry.delete_resource_version {
                        if old != &request.expected_delete_resource_version {
                            return Err(Error::Conflict);
                        }
                        // The caller has CAS-patched this Pod to invalidate exactly
                        // the old DELETE. Replays cannot revoke a newer intent.
                        entry.delete_resource_version = None;
                        entry.permit_id = None;
                        task = self.save_task(task).await?;
                    }
                    // An already cleared intent is a no-op. In
                    // particular, retain any new permit not yet confirmed for DELETE.
                }
                "verify-node" => {
                    self.bind_node(&mut task, &request, false).await?;
                    let target = self.upgrade_node(&request.node_id).await?;
                    let inspection = self.node_view(&target, "").await?;
                    require_verified_node(&target, &inspection)?;
                    let node = task.nodes.get(&request.node_id).ok_or(Error::Conflict)?;
                    let scoped_verification = task.scoped_registration && node.phase != "verified";
                    if scoped_verification && !task.owns_upgrade_pause(&target) {
                        return Err(Error::Conflict);
                    }
                    if scoped_verification && node.phase == "verifying" {
                        // The first attempt consumed the permit before sending its control.
                        // Replay exactly that revision, whether it reached this session or not.
                        if inspection.task_id != task.task_id
                            || inspection.epoch != task.epoch
                            || !inspection.guarded_resume
                            || !inspection.grants.is_empty()
                            || !((inspection.phase == "verified"
                                && inspection.revision == node.control_revision)
                                || (inspection.phase == "quiescing"
                                    && inspection.strict_empty
                                    && inspection.revision.checked_add(1)
                                        == Some(node.control_revision)))
                        {
                            return Err(Error::Conflict);
                        }
                    } else if node.phase != "verified" {
                        if node.permit_id.as_deref() != Some(&request.permit_id)
                            || node.phase != "quiescing"
                        {
                            return Err(Error::Conflict);
                        }
                        let inspection = self.inspect_upgrade(&request.node_id).await?;
                        if inspection["strict_empty"] != true {
                            return Err(Error::Conflict);
                        }
                    }
                    if scoped_verification {
                        self.control_with_phase(
                            &mut task,
                            &request.node_id,
                            "verified",
                            "verifying",
                            vec![],
                        )
                        .await?;
                        let session = self.upgrade_session().await;
                        let transport = session.transport_generation();
                        let result = session
                            .confirm_scoped_node(&task, &request.node_id, None)
                            .await;
                        let mut state = self.0.state.lock().await;
                        let (confirmed, _) = result.inspect_err(|error| {
                            if matches!(error, Error::Unavailable(_)) {
                                state.set_recovery(true);
                            }
                        })?;
                        if state.session.epoch() != session.epoch()
                            || session.transport_generation() != transport
                        {
                            state.set_recovery(true);
                            return Err(Error::Unavailable(
                                "verification publication changed; retry".into(),
                            ));
                        }
                        state.healthy()?;
                        let id = &request.node_id;
                        let expected = &confirmed.nodes[id].node_session_id;
                        let current = state.nodes.get(id).ok_or(Error::Conflict)?;
                        let mut node = session.observed_node(id).ok_or(Error::Conflict)?;
                        let same_session = |node: &StoredNode| {
                            node.session
                                .as_ref()
                                .is_some_and(|s| s.routable && &s.id == expected)
                        };
                        if !same_session(current) || !same_session(&node) {
                            return Err(Error::Conflict);
                        }
                        // Keep any newer heartbeat and the pause returned by the CAS.
                        if current.session.as_ref().map(|s| s.sequence)
                            > node.session.as_ref().map(|s| s.sequence)
                        {
                            let mut refreshed = current.clone();
                            refreshed.upgrade_pause = node.upgrade_pause;
                            refreshed.scheduling_paused = node.scheduling_paused;
                            node = refreshed;
                        }
                        node.node.available = !node.scheduling_paused
                            && state.live.get(id).is_some_and(|live| {
                                live.confirms_admission(&node, self.0.heartbeat_timeout)
                            });
                        state.session.observe_node(node.clone());
                        self.publish_upgrade_scheduling(&mut state, id, node)?;
                        task = confirmed;
                    } else {
                        self.control(&mut task, &request.node_id, "verified", vec![])
                            .await?;
                        self.set_upgrade_scheduling(&task, &request.node_id, false)
                            .await?;
                    }
                }
                "complete" => {
                    if task.phase != "Active"
                        || task
                            .operations
                            .values()
                            .any(|op| !matches!(op.phase.as_str(), "Completed" | "Deferred"))
                        || task
                            .nodes
                            .values()
                            .any(|n| n.phase != if n.v1 { "retired" } else { "verified" })
                    {
                        return Err(Error::Conflict);
                    }
                    task = self.finish_upgrade(task, "Completed").await?;
                }
                "abort" if request.stage == "restore-original" => {
                    return self.restore_original(task, &request).await;
                }
                "abort" if request.stage == "finalize" => {
                    // A Job must independently verify old template/generation and fresh Pod inventory.
                    if !request.template_restored
                        || task.operations.values().any(|op| !op.settled())
                        || task.nodes.values().any(|n| {
                            !matches!(
                                n.phase.as_str(),
                                "verified" | "pending" | "RestoredOriginal"
                            )
                        })
                    {
                        return Err(Error::Conflict);
                    }
                    task = self.finish_upgrade(task, "Aborted").await?;
                }
                _ => return Err(Error::Invalid("unknown upgrade action".into())),
            }
            serde_json::to_value(task).map_err(|_| Error::Conflict)
        })
    }

    async fn rebind_node_session(&self, task: &mut UpgradeTask, request: &Action) -> Result<()> {
        let id = &request.node_id;
        let current = self.upgrade_node(id).await?;
        let (mut client, view) = self.checked_node(&current, "", 600).await?;
        let needs_control = session_rebind_needed(task, request, &current, &view)?;
        let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
        let phase = if binding.v1 && binding.phase == "pending" {
            "draining".into()
        } else {
            binding.phase.clone()
        };
        let verified = phase == "verified";
        if verified {
            // The Pod may already own new workloads. Revalidate recovery and
            // admission on its known UID without requiring it to appear empty.
            require_verified_node(&current, &view)?;
        }
        if needs_control {
            let grants = if verified {
                Vec::new()
            } else {
                let session = self.upgrade_session().await;
                let snapshot = session.snapshot().await?;
                // Freeze cancels a Prepared migration only on its original owner.
                // Reopen that generation only after confirming it still owns the record.
                for op in task
                    .operations
                    .values()
                    .filter(|op| op.source_node_id == *id && op.phase == "Cancelled")
                {
                    match snapshot.environments.get(&op.environment_id) {
                        Some(stored)
                            if stored.result.as_ref().is_some_and(|record| {
                                (record.state == EnvironmentState::Deleted
                                    && !record.resources_held
                                    && stored.assignment.generation >= op.source_generation)
                                    || (record.state != EnvironmentState::Deleted
                                        && !stored.invalidated
                                        && record.assignment == stored.assignment
                                        && stored.assignment.node_id == *id
                                        && stored.assignment.generation == op.source_generation)
                            }) => {}
                        None if session
                            .confirmed_deletion(&op.environment_id, op.source_generation)
                            .await? => {}
                        _ => return Err(Error::Conflict),
                    }
                }
                if task.nodes[id].v1 {
                    for op in task.operations.values_mut().filter(|op| {
                        (op.source_node_id == *id || op.target_node_id == *id)
                            && matches!(op.phase.as_str(), "Prepared" | "Assigned" | "Deferring")
                    }) {
                        let stored = snapshot
                            .environments
                            .get(&op.environment_id)
                            .ok_or(Error::Conflict)?;
                        if op.phase != "Deferring"
                            && op.owns_transfer(stored)
                            && stored
                                .recovery
                                .as_ref()
                                .is_some_and(|recovery| recovery.stopped_source)
                        {
                            if op.target_node_id == *id {
                                op.target_session_id.clone_from(&view.node_session_id);
                                op.phase = "Assigned".into();
                            }
                        } else if matches!(op.phase.as_str(), "Prepared" | "Deferring")
                            && stored.assignment.node_id == op.source_node_id
                            && stored.assignment.generation == op.source_generation
                            && !stored.invalidated
                            && stored.resume.is_none()
                        {
                            if op.source_node_id == *id && op.phase == "Prepared" {
                                op.source_session_id.clone_from(&view.node_session_id);
                            }
                            // A Prepared operation still owned by its source keeps
                            // the old target session. Its next replay defers safely.
                        } else {
                            return Err(Error::Conflict);
                        }
                    }
                }
                // A completed transfer fences the old generation. Never reopen
                // it if the durable receipt and the ownership snapshot disagree.
                if task.operations.values().any(|op| {
                    op.phase == "Completed"
                        && op.source_node_id == *id
                        && snapshot
                            .environments
                            .get(&op.environment_id)
                            .is_some_and(|stored| {
                                stored.assignment.generation <= op.source_generation
                                    && stored.result.as_ref().is_none_or(|r| {
                                        r.state != EnvironmentState::Deleted || r.resources_held
                                    })
                            })
                }) {
                    return Err(Error::Conflict);
                }
                snapshot
                    .environments
                    .values()
                    .filter(|stored| {
                        stored.assignment.node_id == *id
                            && !stored.invalidated
                            && stored
                                .result
                                .as_ref()
                                .is_some_and(|record| record.state != EnvironmentState::Deleted)
                    })
                    .map(|stored| {
                        let mut actions = vec!["route".into(), "adopt".into()];
                        if task.phase == "Active" {
                            actions.extend(["pause".into(), "resume".into()]);
                        }
                        pb::NodeUpgradeGrant {
                            environment_id: stored.spec.id.clone(),
                            assignment_generation: stored.assignment.generation,
                            actions,
                        }
                    })
                    .collect()
            };
            let binding = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
            binding.node_session_id.clone_from(&view.node_session_id);
            binding.control_revision = binding.control_revision.max(view.revision);
            let response = self.control(task, id, &phase, grants).await?;
            if response.unknown
                && (current.session.as_ref().is_some_and(|s| s.routable) || !task.nodes[id].v1)
            {
                return Err(Error::Unavailable(
                    "rebound node admission is not yet confirmed".into(),
                ));
            }
        }
        if verified {
            self.set_upgrade_scheduling(task, id, false).await?;
        }
        wake_reconciliation(
            &mut client,
            &request.node_session_id,
            false,
            tokio::time::Instant::now() + self.0.timeout.min(Duration::from_millis(250)),
        )
        .await;
        Ok(())
    }

    fn freeze_upgrade<'a>(
        &'a self,
        mut task: UpgradeTask,
        mut owner: tokio::sync::MutexGuard<'a, ()>,
    ) -> RpcFuture<'a, Value> {
        // Keep this RPC workflow off the management dispatch future's frame.
        Box::pin(async move {
            task.phase = "Aborting".into();
            task = self.save_task(task).await?;
            let deferring: Vec<_> = task
                .operations
                .iter()
                .filter(|(_, op)| op.phase == "Deferring")
                .map(|(id, op)| (id.clone(), op.clone()))
                .collect();
            for (id, op) in deferring {
                self.finish_migration_deferral(&mut task, &id, &op, None)
                    .await?;
            }
            self.revoke_prepared_pauses(&mut task).await?;
            let flights: Vec<_> = self
                .0
                .upgrade_pauses
                .lock()
                .map_err(|_| Error::Unavailable("upgrade pause registry unavailable".into()))?
                .iter()
                .filter(|((id, _), _)| id == &task.task_id)
                .map(|(_, completion)| completion.clone())
                .collect();
            if !flights.is_empty() {
                // Node control fences queued/accepted Pause even after a lost RPC.
                // Let surviving migrate requests publish their final source record
                // before cancellation inspects it, without deadlocking on this lock.
                drop(owner);
                let settled = tokio::time::timeout(Duration::from_secs(10), async {
                    for mut completion in flights {
                        let _ = completion.wait_for(|done| *done).await;
                    }
                })
                .await;
                owner = self.0.upgrade_lock.lock().await;
                let fresh = self
                    .upgrade_session()
                    .await
                    .upgrade_task()
                    .await?
                    .ok_or(Error::NotFound)?;
                fresh.fence(&task.task_id, task.epoch)?;
                task = fresh;
                if task.phase != "Aborting" {
                    return Err(Error::Conflict);
                }
                settled.map_err(|_| {
                    Error::Unavailable("source pause settlement pending; retry abort freeze".into())
                })?;
            }
            let _owner = owner;
            self.cancel_prepared_operations(&mut task).await?;
            serde_json::to_value(task).map_err(|_| Error::Conflict)
        })
    }

    async fn observe_upgrade_operations(&self, task: &mut UpgradeTask) -> Result<()> {
        let session = self.upgrade_session().await;
        let mut changed = false;
        for operation in task.operations.values_mut().filter(|op| !op.settled()) {
            let stored = match session.get(&operation.environment_id).await {
                Ok(stored) => stored,
                Err(Error::NotFound)
                    if session
                        .confirmed_deletion(&operation.environment_id, operation.source_generation)
                        .await? =>
                {
                    operation.phase = "Completed".into();
                    changed = true;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if stored.invalidated {
                continue;
            }
            let Some(record) = &stored.result else {
                continue;
            };
            if record.state == EnvironmentState::Deleted && !record.resources_held {
                operation.phase = "Completed".into();
                changed = true;
                continue;
            }
            let complete = if operation.was_running {
                record.state == EnvironmentState::Running
                    && record.resources_held
                    && record.runtime.ip.is_some()
            } else {
                record.state == EnvironmentState::Paused && !record.resources_held
            };
            if complete
                && operation.owns_transfer(&stored)
                && self
                    .await_migration_adoption(operation, &stored, operation.was_running, false)
                    .await
                    .is_ok()
            {
                operation.phase = "Completed".into();
                changed = true;
            }
        }
        if changed {
            *task = self.save_task(task.clone()).await?;
        }
        Ok(())
    }
    async fn restore_original(&self, mut task: UpgradeTask, request: &Action) -> Result<Value> {
        if task.phase != "Aborting" || request.pod_uid.is_empty() {
            return Err(Error::Conflict);
        }
        let id = &request.node_id;
        if request.register_source
            && task
                .nodes
                .get(id)
                .is_none_or(|node| !matches!(node.phase.as_str(), "verified" | "RestoredOriginal"))
        {
            self.register_upgrade_source(&mut task, request, true)
                .await?;
        }
        let current = self.upgrade_node(id).await?;
        let session = current.session.as_ref().ok_or(Error::Conflict)?;
        let rebound = task.has_rebound_source(id);
        let node = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
        let release_recorded = matches!(node.phase.as_str(), "verified" | "RestoredOriginal");
        if node.pod_uid != request.pod_uid
            || node.pod_uid != node.original_pod_uid
            || (!request.node_session_id.is_empty() && request.node_session_id != session.id)
            || (node.node_session_id != node.original_session_id
                && !release_recorded
                && !(rebound
                    && node.node_session_id == session.id
                    && request.node_session_id == session.id))
            || node.delete_resource_version.is_some()
            || task
                .operations
                .values()
                .any(|op| (op.source_node_id == *id || op.target_node_id == *id) && !op.settled())
        {
            return Err(Error::Conflict);
        }
        if node.node_session_id != session.id {
            // The existing Pod may still own Sandboxes. Prove current isolation
            // and reconciliation before replaying release on its new session.
            let view = self.node_view(&current, "").await?;
            if !release_recorded
                || request.node_session_id != session.id
                || !session.routable
                || !current.scheduling_paused
                || current
                    .upgrade_pause
                    .as_ref()
                    .is_none_or(|owner| owner.task_id != task.task_id || owner.epoch != task.epoch)
                || view.task_id != task.task_id
                || view.epoch != task.epoch
                || view.revision <= node.control_revision
                || view.phase != "isolated"
                || view.unknown
                || !view.grants.is_empty()
            {
                return Err(Error::Conflict);
            }
            node.node_session_id.clone_from(&session.id);
            node.control_revision = view.revision;
            // Persist the release intent and fence the new binding against registration
            // before contacting the node. It might restart again before acknowledging.
            node.phase = "RestoredOriginal".into();
            task = self.save_task(task).await?;
        }
        self.control_with_phase(&mut task, id, "released", "RestoredOriginal", vec![])
            .await?;
        self.set_upgrade_scheduling(&task, id, false).await?;
        Ok(
            json!({"restored_original":true,"node_id":id,"pod_uid":request.pod_uid,"node_session_id":session.id}),
        )
    }

    async fn finish_upgrade(&self, mut task: UpgradeTask, phase: &str) -> Result<UpgradeTask> {
        let nodes: Vec<_> = task
            .nodes
            .values()
            .filter(|node| !node.v1)
            .map(|node| node.node_id.clone())
            .collect();
        for id in nodes {
            let workflow = task.nodes[&id].phase.clone();
            self.control_with_phase(&mut task, &id, "released", &workflow, vec![])
                .await?;
            self.set_upgrade_scheduling(&task, &id, false).await?;
        }
        task.phase = phase.into();
        self.save_task(task).await
    }

    async fn revoke_prepared_pauses(&self, task: &mut UpgradeTask) -> Result<()> {
        if task.phase != "Aborting" {
            return Err(Error::Conflict);
        }
        let session = self.upgrade_session().await;
        let sources: Vec<_> = task
            .nodes
            .values()
            .filter(|node| matches!(node.phase.as_str(), "evacuating" | "draining"))
            .map(|node| node.node_id.clone())
            .collect();
        let pending: Vec<_> = task
            .operations
            .iter()
            .filter(|(_, op)| op.phase == "Prepared" && sources.contains(&op.source_node_id))
            .map(|(id, op)| (id.clone(), op.clone()))
            .collect();
        for id in &sources {
            let node = &task.nodes[id];
            let rebound = task.has_rebound_source(id);
            if node.pod_uid != node.original_pod_uid
                || (node.node_session_id != node.original_session_id && !rebound)
            {
                return Err(Error::Conflict);
            }
            let snapshot = session.snapshot().await?;
            let restore: BTreeSet<_> = pending
                .iter()
                .filter(|(_, op)| {
                    op.was_running
                        && op.source_node_id == *id
                        && op.source_session_id == node.node_session_id
                })
                .map(|(_, op)| (op.environment_id.as_str(), op.source_generation))
                .collect();
            let grants: Vec<_> = snapshot
                .environments
                .values()
                .filter(|stored| {
                    stored.assignment.node_id == *id
                        && stored.result.as_ref().is_none_or(|record| {
                            record.state != EnvironmentState::Deleted || record.resources_held
                        })
                })
                .map(|stored| {
                    let generation = stored.assignment.generation;
                    let mut actions = vec!["route".into()];
                    if rebound {
                        actions.push("adopt".into());
                    }
                    if restore.contains(&(stored.spec.id.as_str(), generation)) {
                        actions.push("resume".into());
                    }
                    pb::NodeUpgradeGrant {
                        environment_id: stored.spec.id.clone(),
                        assignment_generation: generation,
                        actions,
                    }
                })
                .collect();
            // Close delayed/queued task Pause calls while admitted work settles.
            // Routes remain available for a successful rollback on this source.
            // Evacuating also waits for accepted execution leases on adxlet.
            // This barrier covers a checkpoint whose RPC waiter was dropped.
            if !grants.is_empty() || pending.iter().any(|(_, op)| op.source_node_id == *id) {
                self.control(task, id, "evacuating", grants).await?;
            }
        }
        Ok(())
    }

    async fn cancel_prepared_operations(&self, task: &mut UpgradeTask) -> Result<()> {
        if task.phase != "Aborting" {
            return Err(Error::Conflict);
        }
        let session = self.upgrade_session().await;
        let pending: Vec<_> = task
            .operations
            .iter()
            .filter(|(_, op)| {
                op.phase == "Prepared"
                    && task.nodes.get(&op.source_node_id).is_some_and(|node| {
                        matches!(node.phase.as_str(), "evacuating" | "draining")
                    })
            })
            .map(|(id, op)| (id.clone(), op.clone()))
            .collect();
        let mut changed = false;
        for (id, op) in pending {
            let stored = session.get(&op.environment_id).await?;
            if op.owns_transfer(&stored) {
                continue;
            }
            let node = self.upgrade_node(&op.source_node_id).await?;
            let binding = &task.nodes[&op.source_node_id];
            if binding.node_session_id != op.source_session_id
                || node
                    .session
                    .as_ref()
                    .is_none_or(|session| session.id != op.source_session_id)
            {
                return Err(Error::Conflict);
            }
            let Some(record) = stored.result.as_ref() else {
                continue;
            };
            let paused = record.state == EnvironmentState::Paused && !record.resources_held;
            let user_paused = paused
                && checkpoint_pause(record).is_some_and(|receipt| {
                    !receipt.id.starts_with("task:")
                        && receipt.expected_revision >= op.source_revision
                });
            let original_state = if op.was_running {
                user_paused
                    || (record.state == EnvironmentState::Running
                        && record.resources_held
                        && record.runtime.ip.is_some())
            } else {
                paused
            };
            let restore_source = op.was_running
                && paused
                && migration_pause_matches(record, &task.task_id, &id, op.source_revision);
            if stored.assignment.node_id != op.source_node_id
                || stored.assignment.generation != op.source_generation
                || stored.invalidated
                || stored.resume.is_some()
                || stored
                    .recovery
                    .as_ref()
                    .is_some_and(|recovery| recovery.pending)
                || record.restart_pending
                || record.revision < op.source_revision
                || (!original_state && !restore_source)
            {
                continue;
            }
            let (mut client, view) = self.checked_node(&node, &op.environment_id, 600).await?;
            if view.unknown
                || view.task_id != task.task_id
                || view.epoch != task.epoch
                || view.node_session_id != op.source_session_id
                || view.revision != binding.control_revision
            {
                continue;
            }
            let Some(local) = view.environment else {
                continue;
            };
            let published = local.durability == pb::Durability::Published as i32;
            let Some(local) = local.record else {
                continue;
            };
            let local: EnvironmentRecord = local.try_into()?;
            let restore_id = format!("task:{}:abort:{id}", task.task_id);
            let resumed_here = |record: &EnvironmentRecord| {
                record.assignment == stored.assignment
                    && record.state == EnvironmentState::Running
                    && record.resources_held
                    && record.runtime.ip.is_some()
                    && record.last_operation.as_ref().is_some_and(|receipt| {
                        receipt.kind == adx_core::LifecycleKind::Resume && receipt.id == restore_id
                    })
            };
            // A retry may find the previous restore journaled locally while its
            // publication is pending. EnsureRunning will resync that execution.
            let exact = published && &local == record && (!paused || view.backends == 0);
            if !(exact || restore_source && resumed_here(&local))
                || session.get(&op.environment_id).await? != stored
            {
                continue;
            }
            if restore_source {
                // Access travels with the directive: assembled at directive
                // time so the restored source node receives the freshest
                // configuration.
                let start_access = super::access_control::assemble_start_access(
                    &session,
                    &stored.spec.id,
                    &stored.spec.tenant_id,
                    stored.creation_generation,
                    stored
                        .creation
                        .as_ref()
                        .map(|creation| creation.request_id.as_str())
                        .unwrap_or(""),
                    stored.access.as_ref(),
                )
                .await
                .map_err(adx_protocol::dependency_status)?;
                let result = client
                    .ensure_environment_running(pb::EnsureEnvironmentRunningRequest {
                        assignment: Some(stored.assignment.clone().try_into()?),
                        operation_id: restore_id.clone(),
                        node_session_id: op.source_session_id.clone(),
                        run_timeout_seconds: None,
                        expected_revision: None,
                        coordinator_epoch: session.epoch(),
                        access_config: start_access,
                    })
                    .await
                    .map_err(adx_protocol::dependency_status)?
                    .into_inner();
                let restored = result.record.ok_or(Error::Conflict)?.try_into()?;
                if result.durability != pb::Durability::Published as i32 || !resumed_here(&restored)
                {
                    return Err(Error::Unavailable(
                        "rollback source restore not published".into(),
                    ));
                }
                self.commit(restored, op.source_session_id.clone()).await?;
            }
            task.operations.get_mut(&id).ok_or(Error::Conflict)?.phase = "Cancelled".into();
            changed = true;
        }
        if changed {
            *task = self.save_task(task.clone()).await?;
        }
        Ok(())
    }
    async fn begin_upgrade(&self, request: Begin) -> Result<Value> {
        if request
            .disconnect_streams_after_seconds
            .is_some_and(|seconds| seconds > 3600)
        {
            return Err(Error::Invalid(
                "disconnect grace must be at most 3600 seconds".into(),
            ));
        }
        let session = self.upgrade_session().await;
        if let Some(old) = session
            .upgrade_task()
            .await?
            .filter(|t| t.active() || t.task_id == request.task_id)
        {
            old.require_protocol()?;
            if old.task_id != request.task_id
                || old.epoch != request.epoch
                || old.daemonset_uid != request.daemonset_uid
                || old.source_daemonset_uid != request.source_daemonset_uid
                || old.target_image != request.target_image
                || old.scoped_registration != request.scoped_registration
                || old.namespace != request.namespace
                || old.disconnect_streams_after_seconds != request.disconnect_streams_after_seconds
            {
                return Err(Error::Conflict);
            }
            return serde_json::to_value(old).map_err(|_| Error::Conflict);
        }
        let mut nodes = BTreeMap::new();
        for mut item in request.nodes {
            if item.v1
                || item.migration_target
                || item.retirement_operation_id.is_some()
                || item.retirement_authorized_session_id.is_some()
            {
                return Err(Error::Conflict);
            }
            let node = self.upgrade_node(&item.node_id).await?;
            if node.upgrade_pause.is_some()
                || node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != item.node_session_id)
            {
                return Err(Error::Conflict);
            }
            if request.scoped_registration {
                require_bootstrap_session(
                    &self.node_view(&node, "").await?,
                    &item.node_session_id,
                )?;
            } else {
                self.inspect_upgrade(&item.node_id).await?;
            }
            item.original_pod_uid = item.pod_uid.clone();
            item.original_session_id = item.node_session_id.clone();
            item.original_paused = node.scheduling_paused;
            item.phase = "pending".into();
            item.control_revision = 0;
            item.permit_id = None;
            item.delete_resource_version = None;
            if nodes.insert(item.node_id.clone(), item).is_some() {
                return Err(Error::Invalid("duplicate node".into()));
            }
        }
        let task = UpgradeTask {
            disconnect_streams_after_seconds: request.disconnect_streams_after_seconds,
            protocol_version: 3,
            task_id: request.task_id,
            epoch: request.epoch,
            namespace: request.namespace,
            daemonset_uid: request.daemonset_uid,
            source_daemonset_uid: request.source_daemonset_uid,
            target_image: request.target_image,
            revision: 0,
            phase: "Active".into(),
            scoped_registration: request.scoped_registration,
            nodes,
            retired_nodes: BTreeMap::new(),
            operations: BTreeMap::new(),
        };
        serde_json::to_value(session.save_upgrade(task, None).await?).map_err(|_| Error::Conflict)
    }
    async fn retire_scoped_node(&self, task: &mut UpgradeTask, r: &Action) -> Result<()> {
        let id = &r.node_id;
        let target = task.nodes.get(&r.target_node_id).ok_or(Error::Conflict)?;
        if !task.may_retire_scoped_member(id, &r.node_session_id)
            || task
                .nodes
                .get(id)
                .is_none_or(|binding| binding.pod_uid != r.pod_uid)
            || task
                .operations
                .values()
                .any(|op| op.source_node_id == *id || op.target_node_id == *id)
            || r.target_node_id == *id
            || target.v1
            || target.phase != "verified"
            || task.retired_nodes.values().any(|receipt| {
                receipt.target_node_id == r.target_node_id || receipt.operation_id == r.operation_id
            })
        {
            return Err(Error::Conflict);
        }
        let current = self.upgrade_node(&r.target_node_id).await?;
        let view = self.node_view(&current, "").await?;
        if view.task_id != task.task_id
            || view.epoch != task.epoch
            || view.phase != "verified"
            || view.unknown
            || view.revision != target.control_revision
            || view.node_session_id != target.node_session_id
        {
            return Err(Error::Conflict);
        }
        let eligible = |state: &State| {
            state.live.get(&r.target_node_id).is_some_and(|live| {
                live.session == target.node_session_id
                    && !live.expired
                    && live.inspected
                    && !live.report.reconciling
                    && live.report.accepting_allocations
                    && live.last_seen.elapsed() < self.0.heartbeat_timeout
            }) && !state.nodes.contains_key(id)
                && !state.claims_by_node.contains_key(id)
        };
        let session = {
            let state = self.0.state.lock().await;
            state.healthy()?;
            if !eligible(&state) {
                return Err(Error::Conflict);
            }
            state.session.clone()
        };
        let transport = session.transport_generation();
        if !session.inspection_ready().await {
            return Err(Error::Unavailable(
                "retirement inventory requires recovery".into(),
            ));
        }
        let result = session
            .withdraw_retired_worker(task, id, r.retirement())
            .await;
        let mut state = self.0.state.lock().await;
        let (confirmed, offline_session) = result.inspect_err(|error| {
            if matches!(error, Error::Unavailable(_)) {
                state.set_recovery(true);
            }
        })?;
        if state.session.epoch() != session.epoch() {
            return Err(Error::Conflict);
        }
        state
            .retired_sessions
            .insert((id.clone(), r.node_session_id.clone()));
        state.retired_sessions.insert((id.clone(), offline_session));
        if session.transport_generation() != transport || !eligible(&state) {
            // Storage may already have committed the receipt. Reconcile before
            // acknowledging or accepting a claim on a changed binding.
            state.set_recovery(true);
            return Err(Error::Unavailable(
                "retirement publication changed; retry".into(),
            ));
        }
        state.healthy()?;
        *task = confirmed;
        Ok(())
    }
    async fn prepare_v1_retirement(&self, task: &mut UpgradeTask, r: &Action) -> Result<()> {
        let id = &r.node_id;
        let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
        let node = self.upgrade_node(id).await?;
        let inspection = self.node_view(&node, "").await?;
        if !binding.v1
            || binding.pod_uid != r.pod_uid
            || !matches!(
                binding.phase.as_str(),
                "draining" | "retiring" | "retirement_ready"
            )
            || !task.owns_upgrade_pause(&node)
            || inspection.node_session_id != r.node_session_id
            || inspection.task_id != task.task_id
            || inspection.epoch != task.epoch
        {
            return Err(Error::Conflict);
        }
        self.require_empty_upgrade_node(task, id).await?;
        // A prior empty acknowledgement may already have authorized a cloud
        // removal. Keep it while rechecking a new session on the same Pod.
        let workflow = if binding.phase == "retirement_ready" {
            "retirement_ready"
        } else {
            "retiring"
        };
        // A newly enrolled session on the same Pod is still isolated. Obtain a
        // new empty proof and acknowledgement before using it as a retirement fence.
        if binding.node_session_id != inspection.node_session_id {
            if inspection.phase != "isolated"
                || !inspection.strict_empty
                || !inspection.grants.is_empty()
                || inspection.revision <= binding.control_revision
            {
                return Err(Error::Conflict);
            }
            let entry = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
            if workflow == "retirement_ready" && entry.retirement_authorized_session_id.is_none() {
                entry.retirement_authorized_session_id = Some(entry.node_session_id.clone());
            }
            entry
                .node_session_id
                .clone_from(&inspection.node_session_id);
            entry.control_revision = inspection.revision;
            entry.phase = workflow.into();
            *task = self.save_task(task.clone()).await?;
        }
        let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
        let released = if binding.control_revision == inspection.revision
            && inspection.phase == "released"
            && matches!(binding.phase.as_str(), "retiring" | "retirement_ready")
        {
            inspection
        } else {
            let empty = self
                .control_with_phase(task, id, "quiescing", workflow, vec![])
                .await?;
            if !empty.strict_empty || empty.unknown {
                return Err(Error::Unavailable("V1 worker is not strictly empty".into()));
            }
            self.require_empty_upgrade_node(task, id).await?;
            self.control_with_phase(task, id, "released", workflow, vec![])
                .await?
        };
        if released.unknown
            || released.controllers != 0
            || released.holds != 0
            || released.backends != 0
            || released.authority_tasks != 0
            || !released.grants.is_empty()
        {
            return Err(Error::Conflict);
        }
        self.require_empty_upgrade_node(task, id).await?;
        if task.nodes[id].phase != "retirement_ready" {
            let entry = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
            entry.retirement_authorized_session_id = Some(entry.node_session_id.clone());
            entry.phase = "retirement_ready".into();
            *task = self.save_task(task.clone()).await?;
        }
        Ok(())
    }

    async fn confirm_v1_retirement(&self, task: &mut UpgradeTask, r: &Action) -> Result<()> {
        let id = &r.node_id;
        let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
        if !binding.v1
            || binding.phase != "retirement_ready"
            || binding.pod_uid != r.pod_uid
            || binding.node_session_id != r.node_session_id
        {
            return Err(Error::Conflict);
        }
        self.require_empty_upgrade_node(task, id).await?;
        let offline = |state: &State| {
            state.nodes.get(id).is_none_or(|node| {
                node.session
                    .as_ref()
                    .is_none_or(|session| !session.routable)
            }) && state.live.get(id).is_none_or(|live| {
                live.expired || live.last_seen.elapsed() >= self.0.heartbeat_timeout
            })
        };
        let (session, transport, recovery_generation) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            if !offline(&state) {
                return Err(Error::Unavailable(
                    "V1 worker session has not gone offline; retry retirement confirmation".into(),
                ));
            }
            (
                state.session.clone(),
                state.session.transport_generation(),
                state.recovery_generation,
            )
        };
        let result = session
            .confirm_scoped_node(task, id, Some(&r.operation_id))
            .await;
        let mut state = self.0.state.lock().await;
        if state.session.epoch() != session.epoch() {
            return Err(Error::Conflict);
        }
        let (confirmed, node) = result.inspect_err(|error| {
            if matches!(error, Error::Unavailable(_)) {
                state.set_recovery(true);
            }
        })?;
        let current_session = &node.session.as_ref().ok_or(Error::Conflict)?.id;
        if state.recovery_generation != recovery_generation
            || session.transport_generation() != transport
            || !offline(&state)
            || state
                .nodes
                .get(id)
                .and_then(|current| current.session.as_ref())
                .is_none_or(|current| &current.id != current_session)
            || session.observed_node(id).as_ref() != Some(&node)
        {
            // The receipt may have committed even if the local view changed.
            // Rebuild instead of publishing a stale or already collected node.
            state.set_recovery(true);
            return Err(Error::Unavailable(
                "V1 retirement publication changed; retry".into(),
            ));
        }
        state.healthy()?;
        state
            .retired_sessions
            .insert((id.clone(), current_session.clone()));
        state
            .retired_sessions
            .insert((id.clone(), r.node_session_id.clone()));
        if let Some(authorized) = &binding.retirement_authorized_session_id {
            state
                .retired_sessions
                .insert((id.clone(), authorized.clone()));
        }
        self.publish_upgrade_scheduling(&mut state, id, node)?;
        *task = confirmed;
        Ok(())
    }

    /// The operator has checked the Kubernetes/ACK identity. Only bind its
    /// current isolated adxlet; a rebuilt worker must prove it is empty.
    async fn enroll_scoped_node(&self, task: &mut UpgradeTask, r: &Action) -> Result<()> {
        if task.retired_nodes.contains_key(&r.node_id)
            || !task.scoped_registration
            || task.phase != "Active"
            || r.pod_uid.is_empty()
            || r.node_session_id.is_empty()
        {
            return Err(Error::Conflict);
        }
        let current = self.upgrade_node(&r.node_id).await?;
        let session = current.session.as_ref().ok_or(Error::Conflict)?;
        if session.id != r.node_session_id || !session.routable {
            return Err(Error::Conflict);
        }
        if let Some(entry) = task.nodes.get(&r.node_id) {
            if entry.node_session_id == session.id {
                return if entry.pod_uid == r.pod_uid {
                    Ok(())
                } else {
                    Err(Error::Conflict)
                };
            }
            let observation = self.node_view(&current, "").await?;
            if !self
                .rebind_restarted_source(task, r, &current, &observation, true)
                .await?
            {
                return Err(Error::Conflict);
            }
            return Ok(());
        }
        if current.upgrade_pause.is_some() {
            return Err(Error::Conflict);
        }
        let view = self.node_view(&current, "").await?;
        require_bootstrap_session(&view, &session.id)?;
        task.nodes.insert(
            r.node_id.clone(),
            UpgradeNode {
                node_id: r.node_id.clone(),
                pod_uid: r.pod_uid.clone(),
                original_pod_uid: r.pod_uid.clone(),
                node_session_id: session.id.clone(),
                original_session_id: session.id.clone(),
                original_paused: current.scheduling_paused,
                phase: "pending".into(),
                ..UpgradeNode::default()
            },
        );
        *task = self.save_task(task.clone()).await?;
        Ok(())
    }
    async fn bind_node(&self, task: &mut UpgradeTask, r: &Action, replacement: bool) -> Result<()> {
        let current = self.upgrade_node(&r.node_id).await?;
        let observation = self.node_view(&current, "").await?;
        let session = current.session.as_ref().ok_or(Error::Conflict)?.id.clone();
        if r.pod_uid.is_empty() {
            return Err(Error::Invalid("Pod UID required".into()));
        }
        if !r.node_session_id.is_empty() && r.node_session_id != session {
            return Err(Error::Conflict);
        }
        if let Some(entry) = task.nodes.get_mut(&r.node_id) {
            if entry.pod_uid != r.pod_uid || entry.node_session_id != session {
                if task.scoped_registration
                    || !replacement
                    || entry.phase != "quiescing"
                    || entry.permit_id.is_none()
                {
                    return Err(Error::Conflict);
                }
                if entry.pod_uid == r.pod_uid {
                    return Err(Error::Conflict);
                }
                entry.pod_uid = r.pod_uid.clone();
                entry.node_session_id = session;
                entry.permit_id = None;
                entry.delete_resource_version = None;

                entry.control_revision = entry.control_revision.max(observation.revision);
            }
        } else if replacement {
            task.nodes.insert(
                r.node_id.clone(),
                UpgradeNode {
                    node_id: r.node_id.clone(),
                    pod_uid: r.pod_uid.clone(),
                    original_pod_uid: String::new(),
                    original_session_id: String::new(),
                    node_session_id: session,
                    original_paused: self
                        .upgrade_session()
                        .await
                        .upgrade_original_paused(&task.task_id, task.epoch, &r.node_id)
                        .await?,
                    phase: "pending".into(),
                    control_revision: observation.revision,
                    ..UpgradeNode::default()
                },
            );
        } else {
            return Err(Error::Conflict);
        }
        *task = self.save_task(task.clone()).await?;
        Ok(())
    }
    async fn rebind_restarted_source(
        &self,
        task: &mut UpgradeTask,
        request: &Action,
        current: &StoredNode,
        observation: &pb::NodeUpgradeInspection,
        scoped_enrollment: bool,
    ) -> Result<bool> {
        let Some(previous) = task.nodes.get(&request.node_id) else {
            return Ok(false);
        };
        let session = current.session.as_ref().ok_or(Error::Conflict)?;
        let new_pod = request.pod_uid != previous.pod_uid;
        if session.id == previous.node_session_id
            || (new_pod
                && !(scoped_enrollment
                    && task.scoped_registration
                    && matches!(
                        previous.phase.as_str(),
                        "pending" | "quiescing" | "verifying" | "verified"
                    )))
        {
            return Ok(false);
        }
        let original_pod = previous.pod_uid == previous.original_pod_uid;
        let rollback = task.phase == "Aborting" && request.rollback;
        // A late original source can be registered before its first release.
        // If it restarts in that window, require the same strict-empty proof.
        let eligible = match previous.phase.as_str() {
            "pending" => (rollback || task.scoped_registration) && original_pod,
            "evacuating" | "draining" => original_pod,
            "quiescing" => original_pod || rollback,
            "verifying" => task.scoped_registration && scoped_enrollment && original_pod,
            "verified" => task.scoped_registration && scoped_enrollment && new_pod,
            _ => false,
        };
        if !eligible
            || request.delete_intent
            || previous.delete_resource_version.is_some()
            || request.node_session_id != session.id
            || !session.routable
            || !current.scheduling_paused
            || current
                .upgrade_pause
                .as_ref()
                .is_none_or(|owner| owner.task_id != task.task_id || owner.epoch != task.epoch)
            || observation.node_session_id != session.id
            || observation.task_id != task.task_id
            || observation.epoch != task.epoch
            || observation.revision <= previous.control_revision
            || observation.phase != "isolated"
            || observation.unknown
            || !observation.strict_empty
            || !observation.grants.is_empty()
            || task.operations.values().any(|operation| {
                !operation.settled()
                    && (operation.source_node_id == request.node_id
                        || operation.target_node_id == request.node_id)
            })
        {
            return Err(Error::Conflict);
        }
        if new_pod || previous.phase == "verifying" {
            // Local strict-empty evidence cannot see an unpublished Coordinator claim.
            let inventory = self
                .scaling_instances(crate::autoscaling::InstanceQuery {
                    node_id: Some(request.node_id.clone()),
                    tenant_id: None,
                    instance_id: None,
                    offset: 0,
                    page_size: 1,
                })
                .await?;
            if !observation.guarded_resume
                || observation.may_have_executed
                || inventory.count != 0
                || inventory.node.is_none_or(|node| !node.scheduling_paused)
            {
                return Err(Error::Conflict);
            }
        }
        let snapshot = self.upgrade_session().await.snapshot().await?;
        if snapshot.environments.values().any(|stored| {
            stored.assignment.node_id == request.node_id
                && stored.result.as_ref().is_none_or(|record| {
                    record.state != EnvironmentState::Deleted || record.resources_held
                })
        }) {
            return Err(Error::Conflict);
        }
        let entry = task
            .nodes
            .get_mut(&request.node_id)
            .ok_or(Error::Conflict)?;
        if new_pod {
            entry.pod_uid.clone_from(&request.pod_uid);
            entry.original_pod_uid.clone_from(&request.pod_uid);
            entry.original_session_id.clone_from(&session.id);
        }
        entry.node_session_id.clone_from(&session.id);
        entry.control_revision = observation.revision;
        entry.phase = "quiescing".into();
        entry.permit_id = None;
        *task = self.save_task(task.clone()).await?;
        Ok(true)
    }
    async fn register_upgrade_source(
        &self,
        task: &mut UpgradeTask,
        r: &Action,
        restore_only: bool,
    ) -> Result<()> {
        if !matches!(
            (task.phase.as_str(), restore_only),
            ("Active", false) | ("Aborting", true)
        ) || r.pod_uid.is_empty()
            || r.node_session_id.is_empty()
        {
            return Err(Error::Conflict);
        }
        let v1 = !task.source_daemonset_uid.is_empty();
        let node = self.upgrade_node(&r.node_id).await?;
        if node
            .session
            .as_ref()
            .is_none_or(|session| session.id != r.node_session_id || (v1 && !session.routable))
        {
            return Err(Error::Conflict);
        }
        if let Some(entry) = task.nodes.get(&r.node_id) {
            if entry.pod_uid != r.pod_uid
                || entry.node_session_id != r.node_session_id
                || entry.v1 != v1
                || (v1 && entry.migration_target != r.migration_target)
            {
                return Err(Error::Conflict);
            }
            if !entry.original_pod_uid.is_empty() {
                return if entry.original_pod_uid == r.pod_uid
                    && (v1 || entry.original_session_id == r.node_session_id)
                {
                    Ok(())
                } else {
                    Err(Error::Conflict)
                };
            }
            if entry.phase != "pending"
                || !entry.original_session_id.is_empty()
                || entry.permit_id.is_some()
                || entry.delete_resource_version.is_some()
            {
                return Err(Error::Conflict);
            }
        }
        let observation = self.node_view(&node, "").await?;
        if observation.node_session_id != r.node_session_id || (v1 && !observation.guarded_resume) {
            return Err(Error::Conflict);
        }
        let original_paused = self
            .upgrade_session()
            .await
            .upgrade_original_paused(&task.task_id, task.epoch, &r.node_id)
            .await?;
        if v1 && r.migration_target && original_paused {
            return Err(Error::Conflict);
        }
        let revision = task
            .nodes
            .get(&r.node_id)
            .map_or(observation.revision, |entry| {
                entry.control_revision.max(observation.revision)
            });
        task.nodes.insert(
            r.node_id.clone(),
            UpgradeNode {
                node_id: r.node_id.clone(),
                pod_uid: r.pod_uid.clone(),
                original_pod_uid: r.pod_uid.clone(),
                original_session_id: r.node_session_id.clone(),
                node_session_id: r.node_session_id.clone(),
                original_paused,
                phase: "pending".into(),
                control_revision: revision,
                v1,
                migration_target: v1 && r.migration_target,
                ..UpgradeNode::default()
            },
        );
        *task = self.save_task(task.clone()).await?;
        Ok(())
    }
    async fn set_upgrade_scheduling(
        &self,
        task: &UpgradeTask,
        id: &str,
        closed: bool,
    ) -> Result<()> {
        let mut state = self.0.recovered_state().await?;
        state.healthy()?;
        let available = if closed {
            false
        } else {
            let expected = &task.nodes.get(id).ok_or(Error::Conflict)?.node_session_id;
            // Registration also holds this state lock. Do not release a pause
            // acquired by a successor after the previous adxlet acknowledged.
            let node = state.nodes.get(id).ok_or(Error::Conflict)?;
            if node
                .session
                .as_ref()
                .is_none_or(|session| &session.id != expected)
            {
                return Err(Error::Conflict);
            }
            state
                .live
                .get(id)
                .is_some_and(|live| live.confirms_admission(node, self.0.heartbeat_timeout))
        };
        let node = state
            .session
            .set_upgrade_node_scheduling(&task.task_id, task.epoch, id, closed, available)
            .await?;
        // Discard optional ownership commands admitted before the durable node gate.
        // The current claim path compares this token in the same write as ownership.
        if closed {
            state.session.claim_barrier().await?;
        }
        self.publish_upgrade_scheduling(&mut state, id, node)
    }
    fn publish_upgrade_scheduling(
        &self,
        state: &mut State,
        id: &str,
        node: StoredNode,
    ) -> Result<()> {
        state.scheduler.register(node.node.clone())?;
        state.nodes.insert(id.into(), node);
        state.observe_metric_node(id);
        self.0.changed.notify_waiters();
        Ok(())
    }
    async fn confirm_upgrade_delete(
        &self,
        mut task: UpgradeTask,
        request: &Action,
    ) -> Result<Value> {
        let node = task
            .nodes
            .get_mut(&request.node_id)
            .ok_or(Error::Conflict)?;
        if node.pod_uid != request.pod_uid
            || (!request.node_session_id.is_empty()
                && request.node_session_id != node.node_session_id)
            || node.phase != "quiescing"
            || node.permit_id.as_deref() != Some(&request.permit_id)
            || request.pod_resource_version.is_empty()
            || node
                .delete_resource_version
                .as_ref()
                .is_some_and(|rv| rv != &request.pod_resource_version)
        {
            return Err(Error::Conflict);
        }
        let inspection = self.inspect_upgrade(&request.node_id).await?;
        if inspection["strict_empty"] != true || inspection["phase"] != "Quiescing" {
            return Err(Error::Conflict);
        }
        // Replays of the same confirmation must not modify the permit or its RV.
        if node.delete_resource_version.is_none() {
            node.delete_resource_version = Some(request.pod_resource_version.clone());
            self.save_task(task).await?;
        }
        Ok(inspection)
    }
    async fn require_empty_upgrade_node(&self, task: &UpgradeTask, id: &str) -> Result<()> {
        if task.operations.values().any(|operation| {
            !operation.settled()
                && (operation.source_node_id == id || operation.target_node_id == id)
        }) {
            return Err(Error::Unavailable(
                "migration outcome is unresolved; keep isolation".into(),
            ));
        }
        let state = self.0.state.lock().await;
        if state
            .claims_in_flight
            .values()
            .any(|nodes| nodes.contains_key(id))
        {
            return Err(Error::Unavailable(
                "node claims are unresolved; keep isolation".into(),
            ));
        }
        let session = state.session.clone();
        drop(state);
        let snapshot = session.snapshot().await?;
        if snapshot.environments.values().any(|e| {
            e.assignment.node_id == id
                && e.result
                    .as_ref()
                    .is_none_or(|r| r.state != EnvironmentState::Deleted || r.resources_held)
        }) {
            return Err(Error::Unavailable(
                "node has remaining ownership; keep isolation".into(),
            ));
        }
        Ok(())
    }

    async fn quiesce_upgrade(&self, task: &mut UpgradeTask, id: &str) -> Result<Value> {
        if task.operations.values().any(|operation| {
            !operation.settled()
                && (operation.source_node_id == id || operation.target_node_id == id)
        }) {
            return Err(Error::Unavailable(
                "migration outcome is unresolved; keep isolation".into(),
            ));
        }
        let inspection = self.control(task, id, "quiescing", vec![]).await?;
        self.require_empty_upgrade_node(task, id).await?;
        if !inspection.strict_empty || inspection.unknown {
            return Err(Error::Unavailable(
                "node is not strictly empty; keep isolation".into(),
            ));
        }
        let node = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
        node.permit_id = Some(uuid::Uuid::new_v4().to_string());
        *task = self.save_task(task.clone()).await?;
        Ok(evidence(&inspection, task.nodes.get(id), id))
    }
}

impl CoordinatorRpc {
    async fn migration_source_node(&self, task: &UpgradeTask, r: &Action) -> Result<StoredNode> {
        let binding = task.nodes.get(&r.node_id).ok_or(Error::Conflict)?;
        let source = self.upgrade_node(&r.node_id).await?;
        if r.pod_uid != binding.pod_uid
            || r.node_session_id != binding.node_session_id
            || source
                .session
                .as_ref()
                .is_none_or(|session| session.id != binding.node_session_id)
        {
            return Err(Error::Conflict);
        }
        Ok(source)
    }

    async fn require_rebound_source_adoption(
        &self,
        task: &UpgradeTask,
        source: &StoredNode,
        stored: &StoredEnvironment,
    ) -> Result<()> {
        let binding = task.nodes.get(&source.node.id).ok_or(Error::Conflict)?;
        let expected = stored.result.as_ref().ok_or(Error::Conflict)?;
        let (mut client, mut view) = self.checked_node(source, &stored.spec.id, 600).await?;
        let reconciled = |view: &pb::NodeUpgradeInspection| -> Result<bool> {
            if view.unknown
                || view.task_id != task.task_id
                || view.epoch != task.epoch
                || view.node_session_id != binding.node_session_id
                || view.phase != binding.phase
                || view.revision != binding.control_revision
                || view.backends != u64::from(expected.resources_held)
            {
                return Ok(false);
            }
            let Some(record) = view
                .environment
                .as_ref()
                .filter(|result| result.durability == pb::Durability::Published as i32)
                .and_then(|result| result.record.clone())
            else {
                return Ok(false);
            };
            let local: EnvironmentRecord = record.try_into()?;
            Ok(&local == expected)
        };
        if reconciled(&view)? {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + self.0.timeout.min(Duration::from_secs(3));
        wake_reconciliation(&mut client, &binding.node_session_id, false, deadline).await;
        while tokio::time::Instant::now() < deadline {
            (_, view) = self.checked_node(source, &stored.spec.id, 600).await?;
            if reconciled(&view)? {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(Error::Unavailable(
            "rebound migration source controller adoption pending".into(),
        ))
    }

    async fn require_matching_rootfs(
        &self,
        source: &StoredNode,
        target: &StoredNode,
        spec: Option<&EnvironmentSpec>,
    ) -> Result<()> {
        let (source, target) =
            tokio::try_join!(self.node_view(source, ""), self.node_view(target, ""))?;
        matching_rootfs(&source, &target, spec)
    }

    async fn migration_target_node(&self, op: &UpgradeOperation) -> Result<StoredNode> {
        let target = self.upgrade_node(&op.target_node_id).await?;
        if target
            .session
            .as_ref()
            .is_none_or(|session| session.id != op.target_session_id)
        {
            return Err(Error::Conflict);
        }
        Ok(target)
    }

    async fn prove_migration_source_stopped(
        &self,
        task: &mut UpgradeTask,
        operation_id: &str,
        source: &StoredNode,
        stored: &StoredEnvironment,
    ) -> Result<()> {
        let paused = stored.result.as_ref().ok_or(Error::Conflict)?;
        let view = self.node_view(source, &stored.spec.id).await?;
        let binding = task
            .nodes
            .get(&stored.assignment.node_id)
            .ok_or(Error::Conflict)?;
        let stopped = view.environment.is_some_and(|result| {
            result.durability == pb::Durability::Published as i32
                && result.record.is_some_and(|record| {
                    record.state == pb::EnvironmentState::Paused as i32
                        && !record.resources_held
                        && record.revision == paused.revision
                        && record.assignment.as_ref().is_some_and(|assignment| {
                            assignment.node_id == stored.assignment.node_id
                                && assignment.generation == stored.assignment.generation
                        })
                })
        });
        if view.unknown
            || view.backends != 0
            || !stopped
            || view.task_id != task.task_id
            || view.epoch != task.epoch
            || view.revision != binding.control_revision
        {
            return Err(Error::Unavailable(
                "source checkpoint or stop evidence is not ready".into(),
            ));
        }
        let operation = task
            .operations
            .get_mut(operation_id)
            .ok_or(Error::Conflict)?;
        if operation.source_stopped_revision != Some(paused.revision) {
            operation.source_stopped_revision = Some(paused.revision);
            *task = self.save_task(task.clone()).await?;
        }
        Ok(())
    }

    async fn require_guarded_drain(&self, source: &StoredNode) -> Result<()> {
        if !self.node_view(source, "").await?.guarded_resume {
            return Err(Error::Invalid(
                "drain requires node support for revision-guarded resume".into(),
            ));
        }
        Ok(())
    }

    async fn require_evacuation_deferral(
        &self,
        source: &StoredNode,
        assignment: &adx_core::Assignment,
    ) -> Result<()> {
        let view = self.node_view(source, "").await?;
        if !view.guarded_resume
            || view.phase != "evacuating"
            || !view.grants.iter().any(|grant| {
                grant.environment_id == assignment.environment_id
                    && grant.assignment_generation == assignment.generation
                    && grant.actions.iter().any(|action| action == "resume")
            })
        {
            return Err(Error::Invalid(
                "migration deferral requires guarded Resume on a prepared source".into(),
            ));
        }
        Ok(())
    }

    async fn migration_handoff_source(
        &self,
        op: &UpgradeOperation,
        stored: &StoredEnvironment,
    ) -> Result<Option<StoredNode>> {
        let state = self.0.state.lock().await;
        state.healthy()?;
        let source = state.nodes.get(&op.source_node_id).ok_or(Error::NotFound)?;
        let session = source.session.as_ref().ok_or(Error::Conflict)?;
        if state.live.get(&op.source_node_id).is_some_and(|live| {
            !live.expired
                && live.session == session.id
                && live.last_seen.elapsed() < self.0.heartbeat_timeout
        }) {
            return Ok(Some(source.clone()));
        }
        let fenced = session.id != op.source_session_id
            || (!session.routable && source.retirement.is_some());
        if fenced && stored.recovery.as_ref().is_some_and(|r| r.stopped_source) {
            return Ok(None);
        }
        Err(Error::Unavailable(
            "source has no live inspection or durably fenced stop evidence".into(),
        ))
    }

    fn begin_migration_deferral<'a>(
        &'a self,
        task: &'a mut UpgradeTask,
        id: &'a str,
        retry_target_admission: bool,
        unchanged_running: Option<&'a EnvironmentRecord>,
    ) -> RpcFuture<'a, ()> {
        Box::pin(async move {
            let operation = task.operations.get_mut(id).ok_or(Error::Conflict)?;
            operation.phase = "Deferring".into();
            operation.retry_target_admission = retry_target_admission;
            *task = self
                .upgrade_session()
                .await
                .save_upgrade_with_result(task.clone(), Some(task.revision), unchanged_running)
                .await?;
            Ok(())
        })
    }

    fn defer_running_migration<'a>(
        &'a self,
        task: &'a mut UpgradeTask,
        operation_id: &'a str,
        source: &'a StoredNode,
        previous: &'a adx_core::Assignment,
        expected_revision: Option<u64>,
        retry_target_admission: bool,
    ) -> RpcFuture<'a, Value> {
        Box::pin(async move {
            // Require a published original execution with no pending capture.
            let op = task
                .operations
                .get(operation_id)
                .ok_or(Error::Conflict)?
                .clone();
            let current = self.upgrade_session().await.get(&op.environment_id).await?;
            if current.assignment != *previous {
                return Err(Error::Conflict);
            }
            let running = current.result.as_ref().ok_or(Error::Conflict)?;
            if expected_revision.is_some_and(|revision| revision != running.revision)
                || running
                    .observation
                    .as_ref()
                    .is_some_and(|observation| observation.intent.is_some())
            {
                return Err(Error::Conflict);
            }
            self.require_rebound_source_adoption(task, source, &current)
                .await?;
            self.begin_migration_deferral(
                task,
                operation_id,
                retry_target_admission,
                Some(running),
            )
            .await?;
            Box::pin(self.finish_migration_deferral(task, operation_id, &op, None)).await
        })
    }

    // Keep deferral's large future off the pause/transfer poll frame, which also
    // carries the source RPC result while reacquiring the upgrade lock.
    fn finish_migration_deferral<'a>(
        &'a self,
        task: &'a mut UpgradeTask,
        id: &'a str,
        op: &'a UpgradeOperation,
        requested_session: Option<&'a str>,
    ) -> RpcFuture<'a, Value> {
        Box::pin(self.finish_migration_deferral_inner(task, id, op, requested_session))
    }

    // Deferring already fences transfer in Redis. Retire its queued claim
    // without releasing an original execution that was already restored.
    async fn finish_migration_deferral_inner(
        &self,
        task: &mut UpgradeTask,
        id: &str,
        op: &UpgradeOperation,
        requested_session: Option<&str>,
    ) -> Result<Value> {
        let binding = task.nodes.get(&op.source_node_id).ok_or(Error::Conflict)?;
        if !matches!(binding.phase.as_str(), "draining" | "evacuating")
            || binding.pod_uid != binding.original_pod_uid
            || binding.delete_resource_version.is_some()
        {
            return Err(Error::Conflict);
        }
        let environment_id = &op.environment_id;
        let (session, generation, queued, owner) = {
            let state = self.0.recovered_state().await?;
            (
                state.session.clone(),
                state.recovery_generation,
                state.scheduler.recovery_requests.contains(environment_id),
                state.lifecycle.environments.get(environment_id),
            )
        };
        let stored = session.get(environment_id).await?;
        if stored.assignment.node_id != op.source_node_id
            || stored.assignment.generation != op.source_generation
            || stored.invalidated
            || stored.resume.is_some()
            || stored.recovery.as_ref().is_some_and(|r| r.pending)
        {
            return Err(Error::Conflict);
        }
        {
            let mut state = self.0.state.lock().await;
            state.healthy()?;
            if state.scheduler.recovery_requests.contains(environment_id) {
                // A recovery or a new publication can replace the queued claim
                // while Redis is answering. Leave that claim to its owner.
                let current = state.lifecycle.environments.get(environment_id);
                let same_owner = match (&owner, &current) {
                    (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                    (None, None) => true,
                    _ => false,
                };
                if !queued
                    || state.recovery_generation != generation
                    || state.session.epoch() != session.epoch()
                    || !same_owner
                {
                    return Err(Error::Conflict);
                }
                state.scheduler.retire_claim(environment_id)?;
            }
        }
        let node = self.upgrade_node(&op.source_node_id).await?;
        let source = node.session.as_ref().ok_or(Error::Conflict)?;
        if !source.routable || source.id != requested_session.unwrap_or(&binding.node_session_id) {
            return Err(Error::Conflict);
        }
        let (mut client, mut view) = self.checked_node(&node, &op.environment_id, 600).await?;
        let operation_id = format!("task:{}:{id}", task.task_id);
        if source.id != binding.node_session_id
            || (view.phase == "isolated" && task.has_rebound_source(&op.source_node_id))
        {
            self.rebind_deferral_source(task, op, &node, &stored, &view, &operation_id)
                .await?;
            (client, view) = self.checked_node(&node, &op.environment_id, 600).await?;
        }
        let rebound = task.has_rebound_source(&op.source_node_id);
        let ready = |view: &pb::NodeUpgradeInspection| {
            !view.unknown
                && view
                    .environment
                    .as_ref()
                    .and_then(|local| local.record.as_ref())
                    .is_some_and(|record| {
                        if record.state == pb::EnvironmentState::Running as i32 {
                            view.backends == 1
                        } else {
                            view.backends == 0
                        }
                    })
        };
        if rebound && !ready(&view) {
            let deadline = tokio::time::Instant::now() + self.0.timeout.min(Duration::from_secs(3));
            wake_reconciliation(&mut client, &source.id, false, deadline).await;
            loop {
                if tokio::time::Instant::now() >= deadline {
                    return Err(Error::Unavailable(
                        "deferral source controller adoption pending".into(),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                (client, view) = self.checked_node(&node, &op.environment_id, 600).await?;
                if ready(&view) {
                    break;
                }
            }
        }
        if rebound && session.get(&op.environment_id).await? != stored {
            return Err(Error::Unavailable(
                "deferral source publication changed during adoption; retry the same operation"
                    .into(),
            ));
        }
        let binding = &task.nodes[&op.source_node_id];
        if view.unknown
            || !view.guarded_resume
            || view.node_session_id != binding.node_session_id
            || view.phase != binding.phase
            || view.task_id != task.task_id
            || view.epoch != task.epoch
            || view.revision != binding.control_revision
        {
            return Err(Error::Conflict);
        }
        let record = stored.result.as_ref().ok_or(Error::Conflict)?;
        let local = view.environment.ok_or(Error::Conflict)?;
        let published = local.durability == pb::Durability::Published as i32;
        let local: EnvironmentRecord = local.record.ok_or(Error::Conflict)?.try_into()?;
        let running = |r: &EnvironmentRecord| {
            r.assignment == stored.assignment
                && r.state == EnvironmentState::Running
                && r.resources_held
                && r.runtime.ip.is_some()
                && !r.restart_pending
        };
        let resumed = |r: &EnvironmentRecord| {
            running(r)
                && r.last_operation.as_ref().is_some_and(|receipt| {
                    receipt.id == operation_id && receipt.kind == adx_core::LifecycleKind::Resume
                })
        };
        let stopped = |r: &EnvironmentRecord| {
            r.assignment == stored.assignment
                && r.state == EnvironmentState::Paused
                && !r.resources_held
                && !r.restart_pending
                && view.backends == 0
        };
        let exact_pause = published && &local == record && stopped(record);
        let user_paused = exact_pause && user_pause_matches(record, op.source_revision);
        let confirmed = if !op.was_running || user_paused {
            if !exact_pause {
                return Err(Error::Conflict);
            }
            record.clone()
        } else if published
            && &local == record
            && running(record)
            && (!rebound || view.backends == 1)
        {
            // A later user operation may have already replaced the Resume
            // receipt. The original execution is serving and transfer is fenced.
            record.clone()
        } else {
            // A same-operation restore may pin its checkpoint before the
            // result of that publication reaches either side. Permit replay
            // against the observed local revision even if it is Journaled.
            let task_pause = stopped(record)
                && stopped(&local)
                && local.revision >= record.revision
                && record.checkpoint == local.checkpoint
                && local
                    .checkpoint
                    .as_ref()
                    .is_some_and(|point| point.id == operation_id);
            if !(resumed(&local) || task_pause) || session.get(&op.environment_id).await? != stored
            {
                return Err(Error::Conflict);
            }
            let expected_revision = if resumed(&local) {
                local
                    .last_operation
                    .as_ref()
                    .ok_or(Error::Conflict)?
                    .expected_revision
            } else {
                local.revision
            };
            // Access travels with the directive: assembled at directive
            // time so the deferred source node receives the freshest
            // configuration.
            let start_access = super::access_control::assemble_start_access(
                &session,
                &stored.spec.id,
                &stored.spec.tenant_id,
                stored.creation_generation,
                stored
                    .creation
                    .as_ref()
                    .map(|creation| creation.request_id.as_str())
                    .unwrap_or(""),
                stored.access.as_ref(),
            )
            .await
            .map_err(adx_protocol::dependency_status)?;
            let result = client
                .ensure_environment_running(pb::EnsureEnvironmentRunningRequest {
                    assignment: Some(stored.assignment.clone().try_into()?),
                    operation_id: operation_id.clone(),
                    node_session_id: source.id.clone(),
                    run_timeout_seconds: None,
                    expected_revision: Some(expected_revision),
                    coordinator_epoch: session.epoch(),
                    access_config: start_access,
                })
                .await
                .map_err(adx_protocol::dependency_status)?
                .into_inner();
            let restored = result.record.ok_or(Error::Conflict)?.try_into()?;
            if result.durability != pb::Durability::Published as i32 || !resumed(&restored) {
                return Err(Error::Unavailable(
                    "deferred migration source restore not published".into(),
                ));
            }
            self.commit(restored, source.id.clone()).await?
        };
        task.operations.get_mut(id).ok_or(Error::Conflict)?.phase = "Deferred".into();
        *task = session
            .save_upgrade_with_result(task.clone(), Some(task.revision), Some(&confirmed))
            .await?;
        Ok(deferred_receipt(
            task.operations.get(id).ok_or(Error::Conflict)?,
        ))
    }

    async fn rebind_deferral_source(
        &self,
        task: &mut UpgradeTask,
        op: &UpgradeOperation,
        node: &StoredNode,
        stored: &StoredEnvironment,
        view: &pb::NodeUpgradeInspection,
        operation_id: &str,
    ) -> Result<()> {
        let record = stored.result.as_ref().ok_or(Error::Conflict)?;
        // Isolation blocks controller adoption. Prove the durable source
        // state before granting adoption; inspect the controller again after.
        let pinned_restore = view.backends == 1
            && op.was_running
            && op
                .source_stopped_revision
                .is_some_and(|rev| record.revision > rev)
            && record.checkpoint.as_ref().is_some_and(|point| {
                point.id == operation_id && record.execution_artifacts.contains(&point.artifact)
            });
        let paused = record.state == EnvironmentState::Paused
            && !record.resources_held
            && (view.backends == 0 || pinned_restore)
            && (!op.was_running
                || checkpoint_pause(record).is_some_and(|receipt| {
                    receipt.id == operation_id
                        || !receipt.id.starts_with("task:")
                            && receipt.expected_revision >= op.source_revision
                }));
        let restored = op.was_running
            && record.state == EnvironmentState::Running
            && record.resources_held
            && record.runtime.ip.is_some()
            && view.backends == 1
            && record.last_operation.as_ref().is_some_and(|receipt| {
                receipt.id == operation_id && receipt.kind == adx_core::LifecycleKind::Resume
            });
        if record.assignment != stored.assignment || record.restart_pending || !(paused || restored)
        {
            return Err(Error::Conflict);
        }
        self.apply_deferral_source_rebind(task, op, node, view)
            .await
    }

    async fn apply_deferral_source_rebind(
        &self,
        task: &mut UpgradeTask,
        op: &UpgradeOperation,
        node: &StoredNode,
        view: &pb::NodeUpgradeInspection,
    ) -> Result<()> {
        let id = &op.source_node_id;
        let binding = task.nodes.get(id).ok_or(Error::Conflict)?;
        let fresh = binding.node_session_id != view.node_session_id;
        if view.unknown
            || !view.guarded_resume
            || view.phase != "isolated"
            || view.task_id != task.task_id
            || view.epoch != task.epoch
            || (fresh && view.revision <= binding.control_revision)
            || !view.grants.is_empty()
            || !node.scheduling_paused
            || node
                .upgrade_pause
                .as_ref()
                .is_none_or(|owner| owner.task_id != task.task_id || owner.epoch != task.epoch)
            || task.operations.values().any(|other| {
                !other.settled()
                    && ((other.source_node_id == *id
                        && (op.settled() || other.phase != "Deferring"))
                        || other.target_node_id == *id)
            })
        {
            return Err(Error::Conflict);
        }
        let snapshot = self.upgrade_session().await.snapshot().await?;
        let grants = snapshot
            .environments
            .values()
            .filter(|e| {
                e.assignment.node_id == *id
                    && !e.invalidated
                    && e.result
                        .as_ref()
                        .is_some_and(|r| r.state != EnvironmentState::Deleted)
            })
            .map(|e| {
                let mut actions = vec!["route".into(), "adopt".into()];
                if task.phase == "Active" {
                    actions.extend(["pause".into(), "resume".into()]);
                } else if task.operations.values().any(|pending| {
                    pending.phase == "Deferring"
                        && pending.source_node_id == *id
                        && pending.environment_id == e.spec.id
                        && pending.source_generation == e.assignment.generation
                }) {
                    actions.push("resume".into());
                }
                pb::NodeUpgradeGrant {
                    environment_id: e.spec.id.clone(),
                    assignment_generation: e.assignment.generation,
                    actions,
                }
            })
            .collect();
        let binding = task.nodes.get_mut(id).ok_or(Error::Conflict)?;
        let phase = binding.phase.clone();
        binding.node_session_id.clone_from(&view.node_session_id);
        binding.control_revision = binding.control_revision.max(view.revision);
        self.control(task, id, &phase, grants).await?;
        Ok(())
    }

    async fn rebind_settled_deferral_source(
        &self,
        task: &mut UpgradeTask,
        op: &UpgradeOperation,
        request: &Action,
    ) -> Result<()> {
        let binding = task.nodes.get(&op.source_node_id).ok_or(Error::Conflict)?;
        let node = self.upgrade_node(&op.source_node_id).await?;
        let session = node.session.as_ref().ok_or(Error::Conflict)?;
        if binding.pod_uid != binding.original_pod_uid
            || !matches!(binding.phase.as_str(), "draining" | "evacuating")
            || binding.permit_id.is_some()
            || binding.delete_resource_version.is_some()
            || !session.routable
            || request.node_session_id != session.id
        {
            return Err(Error::Conflict);
        }
        let (mut client, view) = self.checked_node(&node, "", 600).await?;
        if view.phase == "isolated" {
            self.apply_deferral_source_rebind(task, op, &node, &view)
                .await?;
        } else if view.unknown
            || !view.guarded_resume
            || view.node_session_id != binding.node_session_id
            || view.task_id != task.task_id
            || view.epoch != task.epoch
            || view.phase != binding.phase
            || view.revision != binding.control_revision
        {
            return Err(Error::Conflict);
        }
        wake_reconciliation(
            &mut client,
            &session.id,
            false,
            tokio::time::Instant::now() + self.0.timeout.min(Duration::from_millis(250)),
        )
        .await;
        Ok(())
    }

    fn migrate_upgrade<'a>(
        &'a self,
        mut task: UpgradeTask,
        r: Action,
        owner: tokio::sync::MutexGuard<'a, ()>,
    ) -> RpcFuture<'a, Value> {
        Box::pin(async move {
            if r.environment_id.is_empty() {
                return Err(Error::Invalid("environment_id required".into()));
            }
            let scoped = !task.source_daemonset_uid.is_empty();
            if scoped
                && task
                    .nodes
                    .get(&r.node_id)
                    .is_none_or(|node| !node.v1 || node.migration_target)
            {
                return Err(Error::Conflict);
            }
            if self
                .0
                .upgrade_pauses
                .lock()
                .map_err(|_| Error::Unavailable("upgrade pause registry unavailable".into()))?
                .contains_key(&(task.task_id.clone(), r.operation_id.clone()))
            {
                return Err(Error::Unavailable("source pause in progress".into()));
            }
            let session = self.upgrade_session().await;
            // A Deferred receipt describes a settled attempt and also replays
            // after the original Sandbox has naturally exited.
            if let Some(op) = task
                .operations
                .get(&r.operation_id)
                .filter(|op| op.phase == "Deferred")
            {
                let binding = task.nodes.get(&op.source_node_id).ok_or(Error::Conflict)?;
                if op.environment_id != r.environment_id
                    || op.source_node_id != r.node_id
                    || r.pod_uid != binding.original_pod_uid
                    || (!r.rebind_source
                        && r.node_session_id != op.source_session_id
                        && r.node_session_id != binding.node_session_id)
                    || (!op.automatic_target
                        && !r.target_node_id.is_empty()
                        && r.target_node_id != op.target_node_id)
                {
                    return Err(Error::Conflict);
                }
                let receipt = deferred_receipt(op);
                if r.rebind_source {
                    let op = op.clone();
                    self.rebind_settled_deferral_source(&mut task, &op, &r)
                        .await?;
                }
                return Ok(receipt);
            }
            if r.rebind_source {
                return Err(Error::Conflict);
            }
            let stored = session.get(&r.environment_id).await?;
            let replaying = task.operations.contains_key(&r.operation_id);
            if !replaying {
                if (scoped
                    && (r.target_node_id.is_empty()
                        || r.expected_source_generation.is_none()
                        || r.expected_source_revision.is_none()))
                    || task.phase != "Active"
                    || task.operations.values().any(|operation| {
                        operation.environment_id == r.environment_id && !operation.settled()
                    })
                {
                    return Err(Error::Conflict);
                }
                let source_node = self.migration_source_node(&task, &r).await?;
                if stored.assignment.node_id != r.node_id
                    || stored.invalidated
                    || stored.resume.is_some()
                    || stored.recovery.as_ref().is_some_and(|op| op.pending)
                {
                    return Err(Error::Conflict);
                }
                if task
                    .nodes
                    .get(&r.node_id)
                    .is_none_or(|n| !matches!(n.phase.as_str(), "evacuating" | "draining"))
                {
                    return Err(Error::Conflict);
                }
                if task.nodes[&r.node_id].phase == "draining" {
                    self.require_guarded_drain(&source_node).await?;
                }
                let source = stored.result.as_ref().ok_or(Error::Conflict)?;
                if r.expected_source_generation
                    .is_some_and(|generation| generation != stored.assignment.generation)
                    || r.expected_source_revision
                        .is_some_and(|revision| revision != source.revision)
                {
                    return Err(Error::Conflict);
                }
                if !matches!(
                    source.state,
                    EnvironmentState::Running | EnvironmentState::Paused
                ) || source.restart_pending
                {
                    return Err(Error::Conflict);
                }
                if r.defer_on_capacity && task.nodes[&r.node_id].phase == "evacuating" {
                    self.require_evacuation_deferral(&source_node, &stored.assignment)
                        .await?;
                }
                if task.has_rebound_source(&r.node_id) {
                    self.require_rebound_source_adoption(&task, &source_node, &stored)
                        .await?;
                }
                let requested_target =
                    (!r.target_node_id.is_empty()).then_some(r.target_node_id.as_str());
                let target = self
                    .migration_target(
                        &task,
                        &stored,
                        requested_target,
                        &r.checkpoint_storage_alias,
                    )
                    .await?;
                let target_node = self.upgrade_node(&target).await?;
                self.require_matching_rootfs(&source_node, &target_node, Some(&stored.spec))
                    .await?;
                let was_running = source.state == EnvironmentState::Running;
                task.operations.insert(
                    r.operation_id.clone(),
                    UpgradeOperation {
                        environment_id: r.environment_id.clone(),
                        source_node_id: r.node_id.clone(),
                        target_node_id: target,
                        automatic_target: requested_target.is_none(),
                        source_generation: stored.assignment.generation,
                        source_revision: source.revision,
                        source_stopped_revision: None,
                        retry_target_admission: false,
                        source_session_id: source_node
                            .session
                            .as_ref()
                            .ok_or(Error::Conflict)?
                            .id
                            .clone(),
                        target_session_id: target_node
                            .session
                            .as_ref()
                            .ok_or(Error::Conflict)?
                            .id
                            .clone(),
                        was_running,
                        phase: "Prepared".into(),
                    },
                );
                if scoped && was_running {
                    // Probe before publishing Prepared. Replays must assume a
                    // previously published Prepared may have dispatched Pause.
                    let op = &task.operations[&r.operation_id];
                    let retry = match self
                        .check_migration_admission(&target_node, &task, op, &stored.spec)
                        .await
                    {
                        Ok(true) => None,
                        Ok(false) => Some(true),
                        Err(Error::NoCapacity) => Some(false),
                        Err(error) => return Err(error),
                    };
                    if let Some(retry) = retry {
                        return self
                            .defer_running_migration(
                                &mut task,
                                &r.operation_id,
                                &source_node,
                                &stored.assignment,
                                Some(source.revision),
                                retry,
                            )
                            .await;
                    }
                }
                task = self.save_task(task).await?;
            }
            let op = task
                .operations
                .get(&r.operation_id)
                .ok_or(Error::Conflict)?
                .clone();
            if op.environment_id != r.environment_id
                || op.source_node_id != r.node_id
                || (!op.automatic_target
                    && !r.target_node_id.is_empty()
                    && r.target_node_id != op.target_node_id)
            {
                return Err(Error::Conflict);
            }
            if op.phase == "Completed" && !scoped {
                return self.migration_result(&stored).await;
            }
            let binding = task.nodes.get(&op.source_node_id).ok_or(Error::Conflict)?;
            if r.pod_uid != binding.pod_uid {
                return Err(Error::Conflict);
            }
            if op.phase == "Completed" {
                return self.migration_result(&stored).await;
            }
            if op.phase == "Cancelled" {
                return Err(Error::Conflict);
            }
            if op.phase == "Deferring" {
                return self
                    .finish_migration_deferral(
                        &mut task,
                        &r.operation_id,
                        &op,
                        Some(&r.node_session_id),
                    )
                    .await;
            }
            if r.node_session_id != op.source_session_id {
                return Err(Error::Conflict);
            }
            match self
                .continue_migration((task, op), r, session, stored, replaying, owner)
                .await?
            {
                MigrationStep::Finished(value) => Ok(value),
                MigrationStep::Deferred(pending, _owner) => {
                    let (mut task, id, op) = *pending;
                    self.finish_migration_deferral(&mut task, &id, &op, None)
                        .await
                }
            }
        })
    }

    // Deferral replay commits the restored execution. Keep the separate
    // pause and transfer workflow off that nested RPC's poll stack.
    fn continue_migration<'a>(
        &'a self,
        (mut task, mut op): (UpgradeTask, UpgradeOperation),
        r: Action,
        session: Session,
        mut stored: StoredEnvironment,
        replaying: bool,
        mut owner: tokio::sync::MutexGuard<'a, ()>,
    ) -> RpcFuture<'a, MigrationStep<'a>> {
        Box::pin(async move {
            let scoped = !task.source_daemonset_uid.is_empty();
            if stored.assignment.node_id == op.source_node_id {
                if task.phase != "Active" || op.phase != "Prepared" {
                    return Err(Error::Conflict);
                }
                let source_node = self.migration_source_node(&task, &r).await?;
                if scoped && replaying && task.has_rebound_source(&r.node_id) {
                    self.require_rebound_source_adoption(&task, &source_node, &stored)
                        .await?;
                }
                let draining = task.nodes[&op.source_node_id].phase == "draining";
                if draining && replaying {
                    self.require_guarded_drain(&source_node).await?;
                }
                if !draining && r.defer_on_capacity && replaying {
                    self.require_evacuation_deferral(&source_node, &stored.assignment)
                        .await?;
                }
                let defer_on_capacity = draining || r.defer_on_capacity;
                if !scoped && !op.automatic_target {
                    if draining
                        && !task.drain_target_eligible(&op.target_node_id, &op.target_session_id)
                    {
                        return Err(Error::Conflict);
                    }
                    let target_node = self.migration_target_node(&op).await?;
                    self.require_matching_rootfs(&source_node, &target_node, Some(&stored.spec))
                        .await?;
                }
                let source = stored.result.clone().ok_or(Error::Conflict)?;
                if stored.assignment.generation != op.source_generation {
                    return Err(Error::Conflict);
                }
                // Checkpoint expiry or a completed user mutation invalidates the old Pause revision.
                // Settle only on the same generation and exact live record.
                if scoped
                    && op.phase == "Prepared"
                    && source.state == EnvironmentState::Running
                    && source.revision > op.source_revision
                    && match &source.last_operation {
                        None => source.checkpoint.is_none(),
                        Some(receipt) => {
                            matches!(
                                receipt.kind,
                                adx_core::LifecycleKind::Network
                                    | adx_core::LifecycleKind::Reload
                                    | adx_core::LifecycleKind::Snapshot
                            ) && !receipt.id.starts_with("task:")
                                && receipt.expected_revision >= op.source_revision
                        }
                    }
                {
                    return self
                        .defer_running_migration(
                            &mut task,
                            &r.operation_id,
                            &source_node,
                            &stored.assignment,
                            Some(source.revision),
                            false,
                        )
                        .await
                        .map(MigrationStep::Finished);
                }
                if source.state == EnvironmentState::Running {
                    let grace = task.disconnect_streams_after_seconds.unwrap_or(0);
                    let mut client = self.checked_node(&source_node, "", 600 + grace).await?.0;
                    let request = pb::PauseEnvironmentRequest {
                        disconnect_streams_after_seconds: task.disconnect_streams_after_seconds,
                        assignment: Some(stored.assignment.clone().try_into()?),
                        caller: Some(pb::CallerContext {
                            tenant_id: stored.spec.tenant_id.clone(),
                            administrator: true,
                        }),
                        operation_id: format!("task:{}:{}", task.task_id, r.operation_id),
                        expected_revision: op.source_revision,
                        node_session_id: op.source_session_id.clone(),
                        timeout_seconds: 300,
                        retention: Some(adx_core::lifecycle::RetentionPolicy::Forever.into()),
                    };
                    let flight = SourcePause::register(
                        &self.0.upgrade_pauses,
                        (task.task_id.clone(), r.operation_id.clone()),
                    )?;
                    drop(owner);
                    let paused = Box::pin(client.pause_environment(request)).await;
                    owner = self.0.upgrade_lock.lock().await;
                    // All task mutations after the unlocked RPC use Redis's
                    // current task, including concurrent abort/control revisions.
                    task = Box::pin(self.upgrade_session().await.upgrade_task())
                        .await?
                        .ok_or(Error::NotFound)?;
                    let paused = paused.map_err(adx_protocol::dependency_status);
                    let paused = match paused {
                        Ok(response) => response.into_inner(),
                        Err(Error::UnsupportedCapability(
                            adx_core::UnsupportedCapability::CheckpointRestore,
                        )) if scoped => {
                            return self
                                .defer_running_migration(
                                    &mut task,
                                    &r.operation_id,
                                    &source_node,
                                    &stored.assignment,
                                    None,
                                    false,
                                )
                                .await
                                .map(MigrationStep::Finished);
                        }
                        Err(error) => return Err(error),
                    };
                    if paused.durability != pb::Durability::Published as i32 {
                        return Err(Error::Unavailable(
                            "source pause publication pending".into(),
                        ));
                    }
                    let record: EnvironmentRecord =
                        paused.record.ok_or(Error::Conflict)?.try_into()?;
                    if record.state != EnvironmentState::Paused || record.resources_held {
                        return Err(Error::Conflict);
                    }
                    self.commit(record, op.source_session_id.clone()).await?;
                    // A successful pause still belongs in durable source state
                    // after freeze; rollback must see it, never transfer it.
                    task.fence(&r.task_id, r.epoch)?;
                    if task.phase != "Active"
                        || task.operations.get(&r.operation_id) != Some(&op)
                        || op.phase != "Prepared"
                    {
                        return Err(Error::Conflict);
                    }
                    stored = session.get(&r.environment_id).await?;
                    drop(flight);
                }
                let paused = stored.result.as_ref().ok_or(Error::Conflict)?;
                if paused.state != EnvironmentState::Paused || paused.resources_held {
                    return Err(Error::Conflict);
                }
                let user_paused =
                    scoped && op.was_running && user_pause_matches(paused, op.source_revision);
                if op.was_running
                    && !user_paused
                    && !migration_pause_matches(
                        paused,
                        &task.task_id,
                        &r.operation_id,
                        op.source_revision,
                    )
                {
                    return Err(Error::Conflict);
                }
                self.prove_migration_source_stopped(
                    &mut task,
                    &r.operation_id,
                    &source_node,
                    &stored,
                )
                .await?;
                op = task
                    .operations
                    .get(&r.operation_id)
                    .ok_or(Error::Conflict)?
                    .clone();
                let mut defer = user_paused;
                let mut retry_target_admission = false;
                let candidate = if scoped {
                    None
                } else if op.automatic_target {
                    match self.migration_target(&task, &stored, None, "").await {
                        Ok(target) => {
                            let node = self.upgrade_node(&target).await?;
                            self.require_matching_rootfs(&source_node, &node, Some(&stored.spec))
                                .await?;
                            Some((target, node.session.ok_or(Error::Conflict)?.id))
                        }
                        Err(Error::NoCapacity) if defer_on_capacity => {
                            defer = true;
                            None
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    self.migration_target_node(&op).await?;
                    None
                };
                let mut publication = Some(
                    self.create_guard(format!("publication:{}", r.environment_id))
                        .await,
                );
                let (coordinator_epoch, recovery_generation, previous) = {
                    let state = self.0.state.lock().await;
                    state.healthy()?;
                    (
                        state.session.epoch(),
                        state.recovery_generation,
                        state
                            .lifecycle
                            .environments
                            .get(&r.environment_id)
                            .ok_or(Error::Conflict)?,
                    )
                };
                let unchanged = |state: &State, previous: &Arc<StoredEnvironment>| {
                    !state.needs_recovery
                        && state.session.epoch() == coordinator_epoch
                        && state.recovery_generation == recovery_generation
                        && state
                            .lifecycle
                            .environments
                            .get(&r.environment_id)
                            .is_some_and(|current| Arc::ptr_eq(previous, &current))
                };
                let creation_generation = stored.creation_generation;
                // A queued old choice may have won while its replacement was
                // checked. Read authority without blocking unrelated heartbeats.
                stored = session.get(&r.environment_id).await?;
                if session.epoch() != coordinator_epoch
                    || stored.creation_generation != creation_generation
                    || session.upgrade_task().await?.as_ref() != Some(&task)
                {
                    return Err(Error::Conflict);
                }
                let mut state = self.0.state.lock().await;
                if !unchanged(&state, &previous) || previous.as_ref() != &stored {
                    return Err(Error::Conflict);
                }
                if !defer && stored.assignment.node_id == op.source_node_id {
                    if op.phase != "Prepared"
                        || stored.assignment.generation != op.source_generation
                    {
                        return Err(Error::Conflict);
                    }
                    if let Some((target, target_session)) = candidate.filter(|(target, session)| {
                        target != &op.target_node_id || session != &op.target_session_id
                    }) {
                        let operation = task
                            .operations
                            .get_mut(&r.operation_id)
                            .ok_or(Error::Conflict)?;
                        operation.target_node_id = target;
                        operation.target_session_id = target_session;
                        op = operation.clone();
                        drop(state);
                        task = session
                            .save_upgrade(task.clone(), Some(task.revision))
                            .await?;
                        state = self.0.state.lock().await;
                        if !unchanged(&state, &previous) {
                            return Err(Error::Conflict);
                        }
                    }
                    let point = stored
                        .result
                        .as_ref()
                        .and_then(|record| {
                            record
                                .checkpoint
                                .as_ref()
                                .or(record.snapshot_source.as_ref())
                        })
                        .ok_or(Error::Conflict)?;
                    let spec = recovery::checkpoint_spec(
                        &stored,
                        Some(point),
                        None,
                        &BTreeSet::new(),
                        Some(&op.target_node_id),
                    );
                    if scoped {
                        match spec {
                            Ok(spec) => {
                                match self
                                    .reserve_scoped_migration(state, &task, &op, &stored, &spec)
                                    .await
                                {
                                    Ok(Some(assigned)) => stored = assigned,
                                    Ok(None) => retry_target_admission = true,
                                    Err(Error::NoCapacity) => {}
                                    Err(error) => return Err(error),
                                }
                            }
                            // Capture can lack the cross-node evidence that the
                            // worker advertised. Keep this generation and use
                            // the exact stopped-source proof to defer locally.
                            Err(Error::Invalid(_)) => drop(state),
                            Err(error) => return Err(error),
                        }
                    } else {
                        let spec = spec?;
                        if state
                            .scheduler
                            .requests
                            .get(&stored.spec.id)
                            .is_none_or(|(_, queued)| queued != &spec)
                        {
                            state.scheduler.retire_claim(&stored.spec.id)?;
                            state.scheduler.submit_recovery(spec)?;
                        }
                        let rounds = state.scheduler.shards.len();
                        drop(state);
                        // Publication completion takes this same per-Environment
                        // guard. Do not wait for the driver while retaining it.
                        drop(publication.take());
                        for _ in 0..rounds {
                            self.drive_scheduling().await?;
                        }
                        publication = Some(
                            self.create_guard(format!("publication:{}", r.environment_id))
                                .await,
                        );
                        let current = {
                            let state = self.0.state.lock().await;
                            state.healthy()?;
                            state
                                .lifecycle
                                .environments
                                .get(&r.environment_id)
                                .ok_or(Error::Conflict)?
                        };
                        stored = session.get(&r.environment_id).await?;
                        let current_task = session.upgrade_task().await?.ok_or(Error::Conflict)?;
                        state = self.0.state.lock().await;
                        if !unchanged(&state, &current)
                            || current.as_ref() != &stored
                            || stored.creation_generation != creation_generation
                            || current_task != task
                            || current_task.operations.get(&r.operation_id) != Some(&op)
                        {
                            return Err(Error::Conflict);
                        }
                        drop(state);
                    }
                } else {
                    drop(state);
                }
                if stored.assignment.node_id == op.source_node_id {
                    if !defer_on_capacity {
                        return Err(Error::NoCapacity);
                    }
                    self.begin_migration_deferral(
                        &mut task,
                        &r.operation_id,
                        retry_target_admission,
                        None,
                    )
                    .await?;
                    drop(publication);
                    // Keep the upgrade serialized until the caller finishes deferral.
                    return Ok(MigrationStep::Deferred(
                        Box::new((task, r.operation_id, op)),
                        owner,
                    ));
                }
            }
            if !op.owns_transfer(&stored) {
                return Err(Error::Conflict);
            }
            if op.phase == "Prepared" {
                task.operations
                    .get_mut(&r.operation_id)
                    .ok_or(Error::Conflict)?
                    .phase = "Assigned".into();
                task = session
                    .save_upgrade(task.clone(), Some(task.revision))
                    .await?;
            }
            if op.was_running
                && stored
                    .result
                    .as_ref()
                    .is_some_and(|record| record.state == EnvironmentState::Paused)
            {
                self.await_migration_adoption(&op, &stored, false, true)
                    .await?;
                let node = self.migration_target_node(&op).await?;
                self.node_view(&node, "").await?;
                // Access travels with the directive: assembled at directive
                // time so the migration target receives the freshest
                // configuration.
                let start_access = super::access_control::assemble_start_access(
                    &session,
                    &stored.spec.id,
                    &stored.spec.tenant_id,
                    stored.creation_generation,
                    stored
                        .creation
                        .as_ref()
                        .map(|creation| creation.request_id.as_str())
                        .unwrap_or(""),
                    stored.access.as_ref(),
                )
                .await
                .map_err(adx_protocol::dependency_status)?;
                self.recover_record(
                    node,
                    stored.result.clone().ok_or(Error::Conflict)?,
                    stored
                        .resume
                        .as_ref()
                        .and_then(|intent| intent.run_timeout_seconds),
                    Duration::from_secs(600),
                    true,
                    session.epoch(),
                    start_access,
                )
                .await?;
                stored = session.get(&r.environment_id).await?;
            }
            if !op.owns_transfer(&stored) {
                return Err(Error::Conflict);
            }
            self.await_migration_adoption(&op, &stored, op.was_running, !op.was_running)
                .await?;
            let result = stored.result.as_ref().ok_or(Error::Conflict)?;
            if (op.was_running
                && (result.state != EnvironmentState::Running
                    || !result.resources_held
                    || result.runtime.ip.is_none()))
                || (!op.was_running
                    && (result.state != EnvironmentState::Paused || result.resources_held))
            {
                return Err(Error::Unavailable(
                    "migration target has not reached the expected durable state".into(),
                ));
            }
            task.operations
                .get_mut(&r.operation_id)
                .ok_or(Error::Conflict)?
                .phase = "Completed".into();
            self.save_task(task).await?;
            self.0.changed.notify_waiters();
            self.migration_result(&stored)
                .await
                .map(MigrationStep::Finished)
        })
    }

    async fn await_migration_adoption(
        &self,
        op: &UpgradeOperation,
        stored: &StoredEnvironment,
        running: bool,
        mut wake_nodes: bool,
    ) -> Result<()> {
        let assignment = &stored.assignment;
        let started = tokio::time::Instant::now();
        let deadline = started + self.0.timeout;
        let mut source_retired_ms = None;
        let mut target_adopted_ms = None;
        loop {
            let source = self.migration_handoff_source(op, stored).await?;
            let target = self.migration_target_node(op).await?;
            let (mut source, (mut target_client, target)) = tokio::try_join!(
                async {
                    match source {
                        Some(source) => self
                            .checked_node(&source, &assignment.environment_id, 600)
                            .await
                            .map(Some),
                        None => Ok(None),
                    }
                },
                self.checked_node(&target, &assignment.environment_id, 600),
            )?;
            let source_ready = source.as_ref().is_none_or(|(_, view)| {
                !view.unknown
                    && view.backends == 0
                    && view
                        .environment
                        .as_ref()
                        .and_then(|r| r.record.as_ref())
                        .is_none_or(|record| {
                            record
                                .assignment
                                .as_ref()
                                .is_some_and(|a| a.generation != op.source_generation)
                        })
            });
            let adopted = target.environment.as_ref().is_some_and(|result| {
                result.durability == pb::Durability::Published as i32
                    && result.record.as_ref().is_some_and(|record| {
                        record.assignment.as_ref().is_some_and(|a| {
                            a.generation == assignment.generation && a.node_id == assignment.node_id
                        }) && record.state
                            == if running {
                                pb::EnvironmentState::Running as i32
                            } else {
                                pb::EnvironmentState::Paused as i32
                            }
                            && record.resources_held == running
                    })
            });
            let target_ready = adopted && !target.unknown && (running || target.backends == 0);
            let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
            if source_ready {
                source_retired_ms.get_or_insert(elapsed_ms);
            }
            if target_ready {
                target_adopted_ms.get_or_insert(elapsed_ms);
            }
            let complete = source_ready && target_ready;
            if complete || tokio::time::Instant::now() >= deadline {
                adx_observability::info!(event = "environment_migration_handoff",
                    environment_id = %assignment.environment_id, generation = assignment.generation,
                    source_node_id = %op.source_node_id, target_node_id = %op.target_node_id,
                    running, complete, ?source_retired_ms, ?target_adopted_ms,
                    total_ms = elapsed_ms, "observed migration handoff");
                return if complete {
                    Ok(())
                } else {
                    Err(Error::Unavailable(
                        "ownership transferred; local adoption or source retirement pending".into(),
                    ))
                };
            }
            if wake_nodes {
                wake_nodes = false;
                let wake_deadline =
                    deadline.min(tokio::time::Instant::now() + Duration::from_millis(250));
                tokio::join!(
                    async {
                        if let Some((client, view)) = source.as_mut() {
                            wake_reconciliation(
                                client,
                                &view.node_session_id,
                                source_ready,
                                wake_deadline,
                            )
                            .await;
                        }
                    },
                    wake_reconciliation(
                        &mut target_client,
                        &op.target_session_id,
                        target_ready,
                        wake_deadline
                    ),
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    async fn migration_result(&self, stored: &StoredEnvironment) -> Result<Value> {
        Ok(
            json!({"environment_id":stored.spec.id,"node_id":stored.assignment.node_id,
            "generation":stored.assignment.generation,"state":stored.result.as_ref().map(|r|format!("{:?}",r.state)),
            "durability":"Published","resources_held":stored.resources_held(),"outcome":"completed","completed":true}),
        )
    }
    async fn migration_target(
        &self,
        task: &UpgradeTask,
        stored: &StoredEnvironment,
        target: Option<&str>,
        checkpoint_storage_alias: &str,
    ) -> Result<String> {
        // Device and node-local external mounts need an explicit transferable contract.
        let local = |source: &adx_core::execution::StorageSource| {
            matches!(source, adx_core::execution::StorageSource::Local(_))
        };
        if crate::storage::has_volumes(&stored.spec)
            || !stored.spec.scheduling.devices.is_empty()
            || stored
                .spec
                .execution
                .rootfs
                .as_ref()
                .is_some_and(|root| local(&root.source))
            || stored
                .spec
                .execution
                .mounts
                .iter()
                .any(|mount| mount.source.inline().is_ok_and(local))
            || stored
                .spec
                .lifecycle
                .pause
                .as_ref()
                .is_some_and(|p| p.storage == adx_core::lifecycle::CheckpointStorage::Local)
        {
            return Err(Error::Invalid(
                "migration requires transferable runtime resources and shared checkpoints".into(),
            ));
        }
        let mut state = self.0.state.lock().await;
        let source = state
            .nodes
            .get(&stored.assignment.node_id)
            .ok_or(Error::Conflict)?;
        if !checkpoint_storage_alias.is_empty()
            && source
                .node
                .labels
                .get("ADX_CHECKPOINT_STORAGE")
                .map(String::as_str)
                != Some(checkpoint_storage_alias)
        {
            return Err(Error::Conflict);
        }
        let point = stored
            .result
            .as_ref()
            .filter(|record| record.state == EnvironmentState::Paused)
            .and_then(|record| {
                record
                    .checkpoint
                    .as_ref()
                    .or(record.snapshot_source.as_ref())
            });
        if !task.source_daemonset_uid.is_empty() {
            let id = target.ok_or(Error::Conflict)?;
            let spec =
                recovery::checkpoint_spec(stored, point, Some(source), &BTreeSet::new(), Some(id))?;
            if state.nodes.get(id).is_none_or(|node| {
                !crate::storage::scoped_migration_receiver(task, node)
                    || state.live.get(id).is_none_or(|live| {
                        live.expired
                            || !live.inspected
                            || live.report.reconciling
                            || live.last_seen.elapsed() >= self.0.heartbeat_timeout
                    })
            }) || !state.scheduler.migration_candidate(&spec, id)?
            {
                return Err(Error::NoCapacity);
            }
            return Ok(id.into());
        }
        let excluded = if task
            .nodes
            .get(&stored.assignment.node_id)
            .is_some_and(|node| node.phase == "draining")
        {
            state
                .nodes
                .values()
                .filter(|node| {
                    node.session.as_ref().is_none_or(|session| {
                        !task.drain_target_eligible(&node.node.id, &session.id)
                    })
                })
                .map(|node| node.node.id.clone())
                .collect()
        } else {
            BTreeSet::new()
        };
        let spec = recovery::checkpoint_spec(stored, point, Some(source), &excluded, target)?;
        state
            .scheduler
            .recovery_candidate(&spec)?
            .ok_or(Error::NoCapacity)
    }
}

fn checkpoint_pause(record: &EnvironmentRecord) -> Option<&adx_core::CompletedOperation> {
    record.last_operation.as_ref().filter(|receipt| {
        receipt.kind == adx_core::LifecycleKind::Pause
            && record
                .checkpoint
                .as_ref()
                .is_some_and(|point| point.id == receipt.id)
    })
}

fn deferred_receipt(op: &UpgradeOperation) -> Value {
    let mut receipt = json!({"environment_id":op.environment_id,"node_id":op.source_node_id,
        "generation":op.source_generation,"outcome":"deferred","completed":false});
    if op.retry_target_admission {
        receipt["retry_target_admission"] = true.into();
    }
    receipt
}

fn user_pause_matches(record: &EnvironmentRecord, revision: u64) -> bool {
    checkpoint_pause(record).is_some_and(|receipt| {
        !receipt.id.starts_with("task:") && receipt.expected_revision >= revision
    })
}

fn migration_pause_matches(
    record: &EnvironmentRecord,
    task_id: &str,
    operation_id: &str,
    revision: u64,
) -> bool {
    checkpoint_pause(record).is_some_and(|receipt| {
        receipt.id == format!("task:{task_id}:{operation_id}")
            && receipt.expected_revision == revision
    })
}

// This admission check covers the deployment-owned local EROFS root only.
// Other roots need their own artifact compatibility contract before planned migration.
fn matching_rootfs(
    source: &pb::NodeUpgradeInspection,
    target: &pb::NodeUpgradeInspection,
    spec: Option<&EnvironmentSpec>,
) -> Result<()> {
    let digest = &source.runtime_rootfs_sha256;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || digest != &target.runtime_rootfs_sha256
        || !std::path::Path::new(&source.runtime_rootfs_path).is_absolute()
        || source.runtime_rootfs_path != target.runtime_rootfs_path
    {
        return Err(Error::Invalid(
            "migration requires matching verified default runtime rootfs bytes and paths".into(),
        ));
    }
    if spec.is_some_and(|spec| {
        !spec.image.is_empty()
            || spec.execution.rootfs.is_some()
            || spec.runtime_profile.as_ref().is_some_and(|profile| {
                profile.rootfs.r#type != "local"
                    || profile.rootfs.path != source.runtime_rootfs_path
                    || profile.validate().is_err()
            })
    }) {
        return Err(Error::Invalid(
            "planned migration rootfs preflight supports only the deployment default local rootfs"
                .into(),
        ));
    }
    Ok(())
}

/// A fresh process must persist closed admission before its first catalog apply.
pub(super) fn registration_control(
    task: Option<&UpgradeTask>,
    request: &pb::RegisterNodeRequest,
) -> Result<Option<pb::NodeUpgradeControl>> {
    let Some(task) = task.filter(|task| task.isolates_registration(&request.node_id)) else {
        return Ok(None);
    };
    let previous = task.nodes.get(&request.node_id);
    if previous.is_some_and(|node| node.node_session_id == request.session_id) {
        return Ok(None);
    }
    Ok(Some(pb::NodeUpgradeControl {
        task_id: task.task_id.clone(),
        epoch: task.epoch,
        node_session_id: request.session_id.clone(),
        revision: previous
            .map_or(0, |node| node.control_revision)
            .checked_add(1)
            .ok_or(Error::Conflict)?,
        phase: "isolated".into(),
        grants: vec![],
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bind_default_migration_checks_root_identity_and_excludes_custom_images() {
        let mut spec: EnvironmentSpec = serde_json::from_value(json!({
            "id":"default", "tenant_id":"t","image":"","runtime_class":"runsc","priority":0,
            "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0},
            "runtime_profile":{
                "rootfs":{"type":"local","runtime_class":"runsc","path":"/root.img"},
                "bootstrap":{"type":"bind","root":format!("/runtime/execd/{}", "a".repeat(64)),
                    "target":"/__adx","entrypoint":["/__adx_init/adx-init"]}
            }
        }))
        .unwrap();
        let source = pb::NodeUpgradeInspection {
            runtime_rootfs_path: "/root.img".into(),
            runtime_rootfs_sha256: "b".repeat(64),
            ..Default::default()
        };
        matching_rootfs(&source, &source, Some(&spec)).unwrap();
        let mut target = source.clone();
        target.runtime_rootfs_sha256 = "c".repeat(64);
        assert!(matching_rootfs(&source, &target, Some(&spec)).is_err());
        spec.image = format!("app@sha256:{}", "c".repeat(64));
        assert!(matching_rootfs(&source, &source, Some(&spec)).is_err());
    }

    #[tokio::test]
    async fn dropped_source_pause_cleans_registration_and_notifies_late_waiters() {
        let flights = PauseFlights::default();
        let key = ("task".into(), "pause".into());
        let flight = SourcePause::register(&flights, key.clone()).unwrap();
        assert!(matches!(SourcePause::register(&flights, key.clone()),
            Err(Error::Unavailable(message)) if message == "source pause in progress"));
        let mut completion = flights.lock().unwrap()[&key].clone();
        drop(flight);
        // No lost notification if cancellation precedes the abort waiter.
        tokio::time::timeout(
            Duration::from_millis(100),
            completion.wait_for(|done| *done),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(flights.lock().unwrap().is_empty());
        let retry = SourcePause::register(&flights, key).unwrap();
        drop(retry);
    }

    #[tokio::test]
    async fn cancelled_migrate_future_drops_source_pause_registration() {
        let flights = Arc::new(PauseFlights::default());
        let pending = flights.clone();
        let (registered, registration) = oneshot::channel();
        let request = tokio::spawn(async move {
            let _flight = SourcePause::register(&pending, ("task".into(), "pause".into())).unwrap();
            registered.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        registration.await.unwrap();
        let mut completion = flights.lock().unwrap().values().next().unwrap().clone();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        completion.wait_for(|done| *done).await.unwrap();
        assert!(flights.lock().unwrap().is_empty());
    }

    #[test]
    fn evidence_reports_observed_pod_uid_independently_of_task_binding() {
        let inspection = pb::NodeUpgradeInspection {
            observed_pod_uid: "pod-current".into(),
            ..Default::default()
        };
        let unbound = evidence(&inspection, None, "node");
        assert_eq!(unbound["observed_pod_uid"], "pod-current");
        assert!(unbound["pod_uid"].is_null());

        let binding = UpgradeNode {
            pod_uid: "pod-bound".into(),
            ..Default::default()
        };
        let bound = evidence(&inspection, Some(&binding), "node");
        assert_eq!(bound["observed_pod_uid"], "pod-current");
        assert_eq!(bound["pod_uid"], "pod-bound");

        let missing = evidence(&pb::NodeUpgradeInspection::default(), None, "node");
        assert_eq!(missing.get("observed_pod_uid"), Some(&json!("")));
        assert!(missing["pod_uid"].is_null());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis"]
    async fn maintenance_deferral_allows_state_progress_and_preserves_new_claim() {
        use crate::rpc::node_failure_tests::{redis_proxy::Proxy, report};
        let rig = cancellation_test_redis::Redis::new().await;
        let proxy = Proxy::new(&rig.url).await;
        let store =
            crate::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(10))
                .await
                .unwrap();
        let session = store.begin(1).await.unwrap();
        session
            .register_session(
                Node::try_from(report("node")).unwrap(),
                "127.0.0.1:9000".into(),
                "127.0.0.1:9001".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"deferral-probe","tenant_id":"tenant","image":"image","runtime_class":"runc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        let assignment = adx_core::Assignment {
            environment_id: spec.id.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: session.next_generation().unwrap(),
            devices: vec![],
        };
        let stored = session.reserve(spec, assignment).await.unwrap();

        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let task = UpgradeTask {
            nodes: [(
                "node".into(),
                UpgradeNode {
                    node_id: "node".into(),
                    phase: "evacuating".into(),
                    pod_uid: "pod".into(),
                    original_pod_uid: "pod".into(),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let op = UpgradeOperation {
            environment_id: "deferral-probe".into(),
            source_node_id: "node".into(),
            target_node_id: "target".into(),
            automatic_target: false,
            source_generation: stored.assignment.generation,
            source_revision: 1,
            source_stopped_revision: None,
            retry_target_admission: false,
            source_session_id: "boot".into(),
            target_session_id: "other".into(),
            was_running: true,
            phase: "Deferring".into(),
        };
        for race in ["new-claim", "recovery", "publication"] {
            proxy.stall(1);
            let pending = tokio::spawn({
                let rpc = rpc.clone();
                let mut task = task.clone();
                let op = op.clone();
                async move {
                    rpc.finish_migration_deferral(&mut task, "migration", &op, None)
                        .await
                }
            });
            tokio::time::timeout(Duration::from_secs(3), proxy.gate.reached.notified())
                .await
                .unwrap();
            assert_eq!(
                proxy.gate.commands.lock().unwrap().last().unwrap(),
                b"HMGET"
            );
            let start = std::time::Instant::now();
            let state = tokio::time::timeout(Duration::from_millis(200), rpc.0.state.lock()).await;
            println!(
                "maintenance_deferral race={race} state_wait_us={} blocked={}",
                start.elapsed().as_micros(),
                state.is_err()
            );
            if let Ok(mut state) = state {
                match race {
                    "new-claim" => {
                        state
                            .scheduler
                            .recovery_requests
                            .insert("deferral-probe".into());
                    }
                    "recovery" => {
                        state.set_recovery(true);
                        state.set_recovery(false);
                    }
                    _ => {
                        let mut replacement = stored.clone();
                        replacement.assignment.generation += 1;
                        state
                            .lifecycle
                            .environments
                            .insert("deferral-probe".into(), replacement);
                    }
                }
            } else {
                proxy.release();
                panic!("deferral held State across the Redis read");
            }
            proxy.release();
            assert!(matches!(pending.await.unwrap(), Err(Error::Conflict)));
            assert!(rpc
                .0
                .state
                .lock()
                .await
                .scheduler
                .recovery_requests
                .contains("deferral-probe"));
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn abort_freeze_can_replay_after_source_rebind_is_persisted() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let mut task = session
            .save_upgrade(
                UpgradeTask {
                    protocol_version: 3,
                    task_id: "task".into(),
                    epoch: 1,
                    namespace: "test".into(),
                    daemonset_uid: "daemonset".into(),
                    target_image: format!("node@sha256:{}", "a".repeat(64)),
                    phase: "Aborting".into(),
                    nodes: [(
                        "n".into(),
                        UpgradeNode {
                            node_id: "n".into(),
                            pod_uid: "old".into(),
                            original_pod_uid: "old".into(),
                            node_session_id: "old-session".into(),
                            original_session_id: "old-session".into(),
                            phase: "evacuating".into(),
                            permit_id: Some("stale".into()),
                            ..Default::default()
                        },
                    )]
                    .into(),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let current: StoredNode = serde_json::from_value(json!({
            "node":{"id":"n","capacity":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},"available":false,
                "labels":{},"devices":[],"runtime_classes":["runsc"]},"shard_id":0,"address":"n:1","proxy_address":"n:2",
            "session":{"id":"new-session","sequence":1,"routable":true},"scheduling_paused":true,
            "upgrade_pause":{"task_id":"task","epoch":1,"original_paused":false}
        })).unwrap();
        let request = Action {
            node_id: "n".into(),
            pod_uid: "old".into(),
            node_session_id: "new-session".into(),
            ..Default::default()
        };
        let observation = pb::NodeUpgradeInspection {
            protocol_version: 3,
            task_id: "task".into(),
            epoch: 1,
            node_session_id: "new-session".into(),
            revision: 1,
            phase: "isolated".into(),
            strict_empty: true,
            ..Default::default()
        };
        let delete_request = Action {
            delete_intent: true,
            ..request.clone()
        };
        assert_eq!(
            rpc.rebind_restarted_source(&mut task, &delete_request, &current, &observation, false)
                .await,
            Err(Error::Conflict)
        );
        let mut confirmed = task.clone();
        confirmed
            .nodes
            .get_mut("n")
            .unwrap()
            .delete_resource_version = Some("rv".into());
        assert_eq!(
            rpc.rebind_restarted_source(&mut confirmed, &request, &current, &observation, false)
                .await,
            Err(Error::Conflict)
        );
        assert!(rpc
            .rebind_restarted_source(&mut task, &request, &current, &observation, false)
            .await
            .unwrap());

        // Stop after committing the rebind, before sending node control.
        rpc.upgrade_http(
            &hyper::Method::POST,
            "/v1/node-upgrades/tasks/task/abort",
            json!({"task_id":"task","epoch":1,"operation_id":"freeze","stage":"freeze"}),
        )
        .await
        .unwrap();
        let persisted = session.upgrade_task().await.unwrap().unwrap();
        let node = &persisted.nodes["n"];
        assert_eq!(node.node_session_id, "new-session");
        assert_eq!(node.original_session_id, "old-session");
        assert_eq!(node.phase, "quiescing");
        assert!(node.permit_id.is_none());
        assert!(node.delete_resource_version.is_none());
    }

    #[test]
    fn requests_session_rebind_only_for_known_sources_and_verified_replacements() {
        let mut task = UpgradeTask {
            protocol_version: 3,
            task_id: "task".into(),
            epoch: 1,
            phase: "Active".into(),
            nodes: [(
                "n".into(),
                UpgradeNode {
                    node_id: "n".into(),
                    pod_uid: "pod".into(),
                    original_pod_uid: "pod".into(),
                    node_session_id: "old-session".into(),
                    original_session_id: "old-session".into(),
                    phase: "draining".into(),
                    control_revision: 1,
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let current: StoredNode = serde_json::from_value(json!({
            "node":{"id":"n","capacity":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},"available":false,
                "labels":{},"devices":[],"runtime_classes":["runsc"]},"shard_id":0,"address":"n:1","proxy_address":"n:2",
            "session":{"id":"new-session","sequence":1,"routable":true},"scheduling_paused":true,
            "upgrade_pause":{"task_id":"task","epoch":1,"original_paused":false}
        })).unwrap();
        let request = Action {
            node_id: "n".into(),
            pod_uid: "pod".into(),
            node_session_id: "new-session".into(),
            ..Default::default()
        };
        let isolated = pb::NodeUpgradeInspection {
            protocol_version: 3,
            guarded_resume: true,
            task_id: "task".into(),
            epoch: 1,
            node_session_id: "new-session".into(),
            revision: 2,
            phase: "isolated".into(),
            backends: 1,
            strict_empty: false,
            ..Default::default()
        };
        for phase in ["Active", "Aborting"] {
            task.phase = phase.into();
            for workflow in ["draining", "evacuating", "verified"] {
                let binding = task.nodes.get_mut("n").unwrap();
                binding.phase = workflow.into();
                binding.original_pod_uid = if workflow == "verified" {
                    "original"
                } else {
                    "pod"
                }
                .into();
                binding.node_session_id = "old-session".into();
                binding.control_revision = 1;
                assert!(session_rebind_needed(&task, &request, &current, &isolated).unwrap());

                // A save before the activation RPC must remain retryable.
                let binding = task.nodes.get_mut("n").unwrap();
                binding.node_session_id = "new-session".into();
                binding.control_revision = 3;
                assert!(session_rebind_needed(&task, &request, &current, &isolated).unwrap());
                let acknowledged = pb::NodeUpgradeInspection {
                    phase: workflow.into(),
                    revision: 3,
                    ..isolated.clone()
                };
                assert!(!session_rebind_needed(&task, &request, &current, &acknowledged).unwrap());
                if workflow == "verified" {
                    let mut released = acknowledged.clone();
                    released.phase = "released".into();
                    let mut open = current.clone();
                    open.upgrade_pause = None;
                    open.scheduling_paused = false;
                    assert!(!session_rebind_needed(&task, &request, &open, &released).unwrap());
                }
            }
        }

        let denied = [
            Action {
                pod_uid: "stale-pod".into(),
                ..request.clone()
            },
            Action {
                node_session_id: "old-session".into(),
                ..request.clone()
            },
        ];
        for request in denied {
            assert_eq!(
                session_rebind_needed(&task, &request, &current, &isolated),
                Err(Error::Conflict)
            );
        }
        let mut unknown = isolated.clone();
        unknown.unknown = true;
        assert_eq!(
            session_rebind_needed(&task, &request, &current, &unknown),
            Err(Error::Conflict)
        );
        task.nodes.get_mut("n").unwrap().delete_resource_version = Some("rv".into());
        assert_eq!(
            session_rebind_needed(&task, &request, &current, &isolated),
            Err(Error::Conflict)
        );
        task.nodes.get_mut("n").unwrap().delete_resource_version = None;
        let operation = UpgradeOperation {
            environment_id: "env".into(),
            source_node_id: "peer".into(),
            target_node_id: "n".into(),
            automatic_target: false,
            source_generation: 1,
            source_revision: 1,
            source_stopped_revision: None,
            retry_target_admission: false,
            source_session_id: "peer-session".into(),
            target_session_id: "old-session".into(),
            was_running: true,
            phase: "Assigned".into(),
        };
        task.operations.insert("op".into(), operation);
        assert_eq!(
            session_rebind_needed(&task, &request, &current, &isolated),
            Err(Error::Conflict)
        );
        let op = task.operations.get_mut("op").unwrap();
        op.phase = "Completed".into();
        assert!(session_rebind_needed(&task, &request, &current, &isolated).unwrap());
        let binding = task.nodes.get_mut("n").unwrap();
        binding.phase = "draining".into();
        binding.original_pod_uid = "pod".into();
        let op = task.operations.get_mut("op").unwrap();
        op.source_node_id = "n".into();
        op.target_node_id = "peer".into();
        for task_phase in ["Active", "Aborting"] {
            task.phase = task_phase.into();
            task.operations.get_mut("op").unwrap().phase = "Completed".into();
            assert!(session_rebind_needed(&task, &request, &current, &isolated).unwrap());
            for pending in ["Prepared", "Assigned", "Deferring", "Deferred"] {
                task.operations.get_mut("op").unwrap().phase = pending.into();
                assert_eq!(
                    session_rebind_needed(&task, &request, &current, &isolated),
                    Err(Error::Conflict)
                );
            }
        }
    }

    #[test]
    fn replacement_binding_requires_a_fresh_isolated_empty_session_and_old_delete_intent() {
        let task = UpgradeTask {
            protocol_version: 3,
            task_id: "task".into(),
            epoch: 1,
            phase: "Active".into(),
            nodes: [(
                "n".into(),
                UpgradeNode {
                    node_id: "n".into(),
                    pod_uid: "old".into(),
                    node_session_id: "old-session".into(),
                    phase: "quiescing".into(),
                    permit_id: Some("permit".into()),
                    delete_resource_version: Some("rv".into()),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let current: StoredNode = serde_json::from_value(json!({
            "node":{"id":"n","capacity":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},"available":false,
                "labels":{},"devices":[],"runtime_classes":["runsc"]},"shard_id":0,"address":"n:1","proxy_address":"n:2",
            "session":{"id":"new-session","sequence":1,"routable":true},"scheduling_paused":true,
            "upgrade_pause":{"task_id":"task","epoch":1,"original_paused":false}
        })).unwrap();
        let request = Action {
            node_id: "n".into(),
            pod_uid: "new".into(),
            node_session_id: "new-session".into(),
            ..Default::default()
        };
        let observation = pb::NodeUpgradeInspection {
            protocol_version: 3,
            task_id: "task".into(),
            epoch: 1,
            node_session_id: "new-session".into(),
            phase: "isolated".into(),
            strict_empty: true,
            ..Default::default()
        };
        assert!(replacement_binding(&task, &request, &current, &observation).unwrap());
        for fault in [
            "delete", "permit", "busy", "unknown", "gate", "owner", "session", "uid", "phase",
        ] {
            let (mut task, mut request, mut current, mut observation) = (
                task.clone(),
                request.clone(),
                current.clone(),
                observation.clone(),
            );
            match fault {
                "delete" => task.nodes.get_mut("n").unwrap().delete_resource_version = None,
                "permit" => task.nodes.get_mut("n").unwrap().permit_id = None,
                "busy" => observation.strict_empty = false,
                "unknown" => observation.unknown = true,
                "gate" => current.scheduling_paused = false,
                "owner" => current.upgrade_pause = None,
                "session" => request.node_session_id = "stale".into(),
                "uid" => request.pod_uid = "old".into(),
                _ => observation.phase = "verified".into(),
            }
            assert!(
                replacement_binding(&task, &request, &current, &observation).is_err(),
                "{fault}"
            );
        }
        let mut added = task.clone();
        added.nodes.clear();
        assert!(replacement_binding(&added, &request, &current, &observation).unwrap());
    }
}
