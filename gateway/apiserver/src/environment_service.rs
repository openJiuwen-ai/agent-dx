//! Environment application service shared by HTTP and in-process callers.
use crate::{
    clients::{authorize, Clients},
    contract,
    errors::{DenialDetail, ErrorDetail},
    metrics::Attempt,
    operations::{Kind, Operations},
    ownership::Cache,
    workspace_affinity,
};
use adx_observability::trace;
use adx_protocol::control as pb;
use adx_transport::deadline::Deadline;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

use tonic::{Code, Status};

type CreateKey = (String, String);

struct CreateOperation {
    spec: pb::EnvironmentSpec,
    result: Option<Result<Value, Status>>,
    created_at: Instant,
    deadline: Deadline,
    assignment: Option<pb::Assignment>,
    unknown_since: Option<Instant>,
}

type SharedCreate = Arc<Mutex<CreateOperation>>;

struct CreateReplays {
    pending: HashMap<CreateKey, SharedCreate>,
    completed: Cache<CreateKey, SharedCreate>,
}

impl CreateReplays {
    fn expire_pending(&mut self, now: Instant, retention: Duration) -> Vec<(String, CreateKey)> {
        let mut expired = Vec::new();
        self.pending.retain(|key, shared| {
            // A caller may already have obtained this identity and be waiting
            // for its operation lock. Keep that identity until callers finish.
            if Arc::strong_count(shared) > 1 {
                return true;
            }
            let Ok(operation) = shared.try_lock() else {
                return true;
            };
            let since = operation.unknown_since.unwrap_or(operation.created_at);
            if now.saturating_duration_since(since) < retention {
                return true;
            }
            // created_at also bounds contexts abandoned by a cancelled caller,
            // whose future never reached finish_create. No backend state changes.
            expired.push((operation.spec.id.clone(), key.clone()));
            false
        });
        expired
    }
}

/// Owns Environment lifecycle semantics independently of any transport adapter.
pub struct EnvironmentService {
    pub(crate) creation_metrics: crate::metrics::CreationMetrics,
    pub(crate) clients: Arc<Clients>,
    /// Same cache the Coordinator watch fills; read on every create admission.
    host_path_policy: Arc<crate::host_path_policy::HostPathPolicy>,
    operations: Operations,
    creates: Mutex<CreateReplays>,
    names: Mutex<HashMap<String, CreateKey>>,
    #[cfg(test)]
    cleanup_started: [tokio::sync::Notify; 2],
}

impl EnvironmentService {
    pub fn new(clients: Arc<Clients>) -> Arc<Self> {
        let retention = Duration::from_secs(clients.config.create_unknown_retention_seconds);
        let period = retention.min(Duration::from_secs(60));
        let service = Arc::new(Self {
            creation_metrics: Default::default(),
            operations: Operations::new(clients.clone()),
            creates: Mutex::new(CreateReplays {
                pending: HashMap::new(),
                completed: Cache::new(clients.config.cache_entries),
            }),
            host_path_policy: clients.host_path_policy.clone(),
            clients,
            names: Mutex::default(),
            #[cfg(test)]
            cleanup_started: Default::default(),
        });
        let weak = Arc::downgrade(&service);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(period).await;
                let Some(service) = weak.upgrade() else {
                    break;
                };
                let mut creates = service.creates.lock().await;
                let now = Instant::now();
                let retired = creates.completed.expire(now);
                let expired = creates.expire_pending(now, retention);
                let mut names = service.names.lock().await;
                for (id, key) in expired {
                    if names.get(&id) == Some(&key) {
                        names.remove(&id);
                    }
                }
                drop(names);
                drop(creates);
                for (index, value) in retired.into_iter().enumerate() {
                    drop(value);
                    // Let other tasks run between batches of payload destructors.
                    if index % 64 == 63 {
                        tokio::task::yield_now().await;
                    }
                }
            }
        });
        service
    }

    pub async fn execute(
        &self,
        kind: Kind,
        id: &str,
        request_id: &str,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<Value, Status> {
        self.operations
            .execute(kind, id, request_id, body, caller)
            .await
    }

    /// Resume with the duration of the newly started run, preserving Spec defaults.
    pub async fn resume_with_run_timeout(
        &self,
        id: &str,
        caller: &pb::CallerContext,
        seconds: u64,
    ) -> Result<Value, Status> {
        self.operations
            .resume_with_run_timeout(id, caller, seconds)
            .await
    }

    /// Execute a read-merge-write operation only at the inspected revision.
    pub async fn update_network_at_revision(
        &self,
        id: &str,
        request_id: &str,
        network: Option<adx_core::execution::NetworkPolicy>,
        caller: &pb::CallerContext,
        required_revision: u64,
    ) -> Result<Value, Status> {
        self.operations
            .update_network_at_revision(id, request_id, network, caller, required_revision)
            .await
    }

    pub fn metrics(&self) -> String {
        let mut output = self.creation_metrics.render();
        self.clients.render_oversubscription_metrics(&mut output);
        output.push_str(&self.clients.environment_directory_metrics());
        // Revision of the frame admission currently follows; 0 means no frame has
        // arrived yet, so the create gate is failing open.
        output.push_str(&format!(
            "# TYPE adx_apiserver_host_path_policy_revision gauge\nadx_apiserver_host_path_policy_revision {}\n",
            self.host_path_policy.revision()
        ));
        output
    }

    /// The admission policy cache the Coordinator watch fills.
    pub fn host_path_policy(&self) -> &crate::host_path_policy::HostPathPolicy {
        &self.host_path_policy
    }

    /// Inspect the caller-visible Environment through the same versioned
    /// ownership directory used by REST lifecycle requests.
    pub async fn inspect(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<pb::GetEnvironmentResponse>, Status> {
        let caller = pb::CallerContext {
            tenant_id: tenant.to_owned(),
            administrator: false,
        };
        match self.clients.owner(id, &caller, false).await {
            Ok(owner) => Ok(Some(owner)),
            Err(error) if error.code() == Code::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Build a Platform specification from the public Environment request contract.
    pub fn prepare_create(
        &self,
        input: Value,
        caller: &pb::CallerContext,
    ) -> Result<pb::EnvironmentSpec, Status> {
        let spec = contract::create_spec_with_oversubscription(
            input,
            caller,
            self.clients.config.runtime_profile.as_ref(),
            self.clients.oversubscription().as_ref(),
        )?;
        let source = spec
            .execution
            .as_ref()
            .and_then(|options| options.rootfs.as_ref())
            .and_then(|rootfs| rootfs.source.as_ref())
            .and_then(|source| source.source.as_ref());
        if let Some(pb::storage_source::Source::Local(path)) = source {
            let path = Path::new(path);
            if !self
                .clients
                .config
                .allowed_local_rootfs_dirs
                .iter()
                .any(|parent| {
                    path.strip_prefix(parent)
                        .is_ok_and(|suffix| !suffix.as_os_str().is_empty())
                })
            {
                return Err(Status::permission_denied(
                    "local rootfs path must be beneath an allowed directory",
                ));
            }
        }
        self.validate_host_mounts(&spec)?;
        Ok(spec)
    }

    fn validate_host_mounts(&self, spec: &pb::EnvironmentSpec) -> Result<(), Status> {
        for mount in spec
            .execution
            .iter()
            .flat_map(|execution| &execution.mounts)
        {
            let Some(pb::mount_spec::MountSource::Source(source)) = &mount.mount_source else {
                continue;
            };
            let Some(pb::storage_source::Source::Local(path)) = &source.source else {
                continue;
            };
            if !contract::canonical_local_path(path) {
                return Err(Status::invalid_argument(
                    "host_path must be an absolute path without traversal",
                ));
            }
            // Denial precedes the allowlist: a path on the denied set stays denied
            // even when an allowlist wildcard would otherwise admit it. While no
            // policy frame has arrived the decision is absent and admission fails
            // open, so an unsynchronized Coordinator cannot block all creates.
            if let Some(decision) = self.host_path_policy.decision(path) {
                if decision.denied {
                    self.creation_metrics.host_path_denied();
                    adx_observability::warn!(
                        host_path = %path,
                        policy_revision = decision.revision,
                        "host_path denied by the Coordinator policy"
                    );
                    if let Some(denial) = decision.denial {
                        return Err(denial_status(denial));
                    }
                    return Err(Status::permission_denied(
                        "host_path is denied by denied_host_paths",
                    ));
                }
            }
            if !self
                .clients
                .config
                .allowed_host_paths
                .iter()
                .any(|allowed| allowed == "*" || Path::new(path).starts_with(allowed))
            {
                return Err(Status::permission_denied(
                    "host_path is not permitted by allowed_host_paths",
                ));
            }
        }
        Ok(())
    }

    /// Shared admission for HTTP and in-process callers; accepts no Agent-specific types.
    /// Preserve the public request identity before optimistic local admission.
    pub fn prepare_create_with_request(
        &self,
        mut input: Value,
        caller: &pb::CallerContext,
        request_id: &str,
    ) -> Result<pb::EnvironmentSpec, Status> {
        if request_id.is_empty() || request_id.len() > 256 {
            return Err(Status::invalid_argument(
                "request ID must contain 1 to 256 bytes",
            ));
        }
        if input
            .get("name")
            .is_none_or(|name| name.as_str().is_some_and(str::is_empty))
        {
            if let Some(object) = input.as_object_mut() {
                let identity = serde_json::to_vec(&(caller.tenant_id.as_str(), request_id))
                    .map_err(|_| Status::internal("request identity encoding failed"))?;
                object.insert(
                    "name".into(),
                    Value::String(format!("environment-{:x}", Sha256::digest(identity))),
                );
            }
        }
        self.prepare_create(input, caller)
    }

    /// Create admission with the Workspace owner as a soft node preference.
    /// When no public path matches, try one best-effort batch of Local sources.
    pub async fn prepare_create_with_workspace_affinity(
        &self,
        input: Value,
        caller: &pb::CallerContext,
        request_id: &str,
    ) -> Result<pb::EnvironmentSpec, Status> {
        let mut spec = self.prepare_create_with_request(input, caller, request_id)?;
        let Some(resolver) = &self.clients.workspace else {
            return Ok(spec);
        };
        let mounts = spec
            .execution
            .as_ref()
            .map(|execution| execution.mounts.as_slice())
            .unwrap_or_default();
        let owner = match workspace_affinity::derive_owner(resolver.root(), mounts) {
            Ok(Some(owner)) => owner,
            Ok(None) => {
                let paths: Vec<_> = workspace_affinity::local_paths(mounts).collect();
                if !paths.is_empty() {
                    use workspace_affinity::ResolutionFailure;
                    // A path outside the public root could be any ordinary bind mount.
                    // This branch must never turn a previously valid create into a rejection.
                    let result =
                        resolver
                            .resolve_paths(&paths, request_id)
                            .await
                            .and_then(|node| {
                                workspace_affinity::prefer_node(
                                    spec.scheduling.get_or_insert_with(Default::default),
                                    &node,
                                )
                                .map_err(|_| ResolutionFailure::Conflict)
                            });
                    let outcome = match result {
                        Ok(()) => "hit",
                        Err(error) => {
                            if !matches!(
                                error,
                                ResolutionFailure::Miss | ResolutionFailure::Unsupported
                            ) {
                                adx_observability::warn!(
                                    request_id = request_id,
                                    reason = error.label(),
                                    "Workspace path resolution skipped"
                                );
                            }
                            error.label()
                        }
                    };
                    self.creation_metrics.workspace_resolution(outcome);
                }
                return Ok(spec);
            }
            Err(error) => return self.fall_back_without_affinity(spec, resolver, None, error),
        };
        let node_id = match resolver.node_id(&owner).await {
            Ok(node_id) => node_id,
            Err(error) => {
                return self.fall_back_without_affinity(spec, resolver, Some(&owner), error);
            }
        };
        match workspace_affinity::prefer_node(
            spec.scheduling.get_or_insert_with(Default::default),
            &node_id,
        ) {
            Ok(()) => Ok(spec),
            Err(error) => self.fall_back_without_affinity(spec, resolver, Some(&owner), error),
        }
    }

    /// Drop affinity and keep the caller's placement. Only `fail_closed` errors.
    fn fall_back_without_affinity(
        &self,
        spec: pb::EnvironmentSpec,
        resolver: &workspace_affinity::WorkspaceAffinityResolver,
        owner: Option<&str>,
        error: Status,
    ) -> Result<pb::EnvironmentSpec, Status> {
        if !resolver.may_fall_back(&error) {
            adx_observability::warn!(
                owner = owner.unwrap_or_default(),
                error = %error,
                "Workspace affinity rejected environment create"
            );
            return Err(error);
        }
        self.creation_metrics.workspace_affinity_fallback();
        adx_observability::warn!(
            owner = owner.unwrap_or_default(),
            error = %error,
            "Workspace affinity skipped; scheduling without the owner preference"
        );
        Ok(spec)
    }

    pub async fn create(
        &self,
        spec: pb::EnvironmentSpec,
        input: Value,
        request_id: &str,
        caller: &pb::CallerContext,
    ) -> Result<Value, Status> {
        self.create_with_deadline(spec, input, request_id, caller, None)
            .await
    }

    pub(crate) async fn create_with_deadline(
        &self,
        spec: pb::EnvironmentSpec,
        input: Value,
        request_id: &str,
        caller: &pb::CallerContext,
        deadline: Option<Deadline>,
    ) -> Result<Value, Status> {
        self.validate_host_mounts(&spec)
            .inspect_err(|error| self.creation_metrics.rejection(error))?;
        let trace = adx_observability::trace::Trace::child("environment.create");
        trace.attribute("environment.id", spec.id.clone());
        // Single writer for the terminal outcome: `finish` records the actual
        // value, while the guard records "cancelled" if this future is dropped
        // before completion. The OTel SDK appends duplicate keys, so seeding a
        // fallback attribute and overwriting it later is not an option.
        let mut outcome_guard = trace.attribute_guard("environment.create.outcome", "cancelled");
        let tenant_id = caller.tenant_id.clone();
        let environment_id = spec.id.clone();
        trace.attribute("adx.environment_id", environment_id.clone());
        let mut attempt = self.creation_metrics.attempt();
        let result = trace
            .scope_result(Box::pin(self.create_inner(
                spec,
                input,
                request_id,
                caller,
                deadline,
                &mut attempt,
            )))
            .await;
        attempt.finish(&result);
        outcome_guard.finish(attempt.outcome());
        trace.attribute("user.id", tenant_id);
        match &result {
            Ok(value) => {
                trace.attribute("result", "success".into());
                trace.boolean_attribute("adx.rootfs.missing", false);
                if let Some(id) = value.get("environmentId").and_then(Value::as_str) {
                    trace.attribute("instance_id", id.to_owned());
                }
                if let Some(newly) = value.get("newlyCreated").and_then(Value::as_bool) {
                    trace.attribute("newly_created", newly.to_string());
                }
            }
            Err(error) => {
                let detail =
                    ErrorDetail::from_status(error, request_id, None, Some(&environment_id), true);
                trace.attribute("result", "fail".into());
                trace.attribute("error.code", i32::from(error.code()).to_string());
                trace.attribute("error.message", error.message().to_owned());
                trace.attribute(
                    "adx.create.stage",
                    detail
                        .stage
                        .map_or("unknown", adx_core::observation::CreateStage::as_str)
                        .to_owned(),
                );
                trace.attribute("adx.error.code", detail.code.as_str().to_owned());
                trace.attribute(
                    "adx.error.retry",
                    retry_directive_label(detail.retry).to_owned(),
                );
                trace.attribute(
                    "adx.error.outcome",
                    operation_outcome_label(detail.outcome).to_owned(),
                );
                trace.boolean_attribute("adx.rootfs.missing", rootfs_missing(error));
                // Sets Error status and records the bounded `exception` event;
                // the terminal attributes above stay unchanged.
                trace.record_error("create", error.message().to_owned());
                trace.scope(|| write_retry_status_attributes(error));
            }
        }
        // Emit the completion log under the `environment.create` span. This
        // keeps the terminal log attributed to the create span even when the
        // caller (e.g. the activator) has no outer request span.
        let duration_ms = attempt.elapsed().as_secs_f64() * 1_000.0;
        let outcome = attempt.outcome();
        let status_code = result
            .as_ref()
            .err()
            .map_or("OK", |error| error.code().description());
        trace.scope(|| {
            adx_observability::info!(
                event = "environment_create_completed",
                request_id,
                environment_id = %environment_id,
                duration_ms,
                outcome,
                succeeded = result.is_ok(),
                status_code,
                status_message = result.as_ref().err().map_or("", |error| error.message()),
                "Environment create completed"
            );
        });
        result
    }

    async fn create_inner(
        &self,
        spec: pb::EnvironmentSpec,
        input: Value,
        request_id: &str,
        caller: &pb::CallerContext,
        deadline: Option<Deadline>,
        attempt: &mut Attempt<'_>,
    ) -> Result<Value, Status> {
        if request_id.is_empty() || request_id.len() > 256 {
            return Err(Status::invalid_argument(
                "request ID must contain 1 to 256 bytes",
            ));
        }
        let create_key = (caller.tenant_id.clone(), request_id.to_string());
        let (operation, retry_pending) = {
            let mut creates = self.creates.lock().await;
            if let Some(operation) = creates.pending.get(&create_key) {
                (operation.clone(), true)
            } else if let Some(operation) = creates.completed.get(&create_key) {
                (operation, false)
            } else {
                let operation = Arc::new(Mutex::new(CreateOperation {
                    spec,
                    result: None,
                    created_at: Instant::now(),
                    deadline: match deadline {
                        Some(deadline) => deadline,
                        None => {
                            Deadline::after(Duration::from_secs(contract::create_timeout(&input)?))?
                        }
                    },
                    unknown_since: None,
                    assignment: None,
                }));
                creates
                    .pending
                    .insert(create_key.clone(), operation.clone());
                (operation, false)
            }
        };
        let mut operation = operation.lock_owned().await;
        if let Some(result) = &operation.result {
            if result.as_ref().is_err_and(|error| {
                error.code() != Code::FailedPrecondition
                    || error.message() != adx_error::CREATE_TERMINAL_MESSAGE
            }) {
                return result.clone();
            }
            // Cache the request identity, then project the current Env through
            // the same response builder as an uncached CREATE. This is a local
            // directory read, including after a previous replay observed deletion.
            let id = operation
                .assignment
                .as_ref()
                .map_or(operation.spec.id.as_str(), |assignment| {
                    assignment.environment_id.as_str()
                });
            let owner = self
                .clients
                .owner(id, caller, false)
                .await
                .map_err(|error| {
                    if error.code() == Code::NotFound {
                        Status::failed_precondition(adx_error::CREATE_TERMINAL_MESSAGE)
                    } else {
                        error
                    }
                })?;
            let record = owner
                .record
                .ok_or_else(|| Status::data_loss("environment directory returned no record"))?;
            let mut response = existing_running_response(&input, &record)?;
            if let Ok(previous) = result {
                response["newlyCreated"] = Value::Bool(
                    previous["requestId"] == response["requestId"]
                        && previous["newlyCreated"] == true,
                );
            }
            return Ok(response);
        }
        let competing_create = {
            let mut names = self.names.lock().await;
            if let Some(existing) = names.get(&operation.spec.id) {
                if existing != &create_key {
                    Some(existing.clone())
                } else {
                    None
                }
            } else {
                names.insert(operation.spec.id.clone(), create_key.clone());
                None
            }
        };
        if let Some(competing_key) = competing_create {
            let other = {
                let mut creates = self.creates.lock().await;
                creates
                    .pending
                    .get(&competing_key)
                    .cloned()
                    .or_else(|| creates.completed.get(&competing_key))
            };
            if let Some(other) = other {
                let other = other.lock().await;
                let _ = &other.spec;
            }
        }
        // The typed Environment payload includes workload probe configuration.
        // Keep the RPC orchestration future off callers' stack frames.
        let result = tokio::time::timeout_at(
            operation.deadline.instant() + adx_transport::deadline::CREATE_RESPONSE_GRACE,
            Box::pin(self.perform_create(
                &mut operation,
                &input,
                request_id,
                caller,
                retry_pending,
                attempt,
            )),
        )
        .await
        .unwrap_or_else(|_| {
            Err(Status::deadline_exceeded(
                "create response deadline exceeded while waiting for scheduling/node initialization result; query the same environment",
            ))
        });
        #[cfg(test)]
        self.cleanup_started[0].notify_one();
        {
            let mut names = self.names.lock().await;
            names.remove(&operation.spec.id);
        }
        self.finish_create(&create_key, &mut operation, &result)
            .await;
        result
    }

    async fn finish_create(
        &self,
        key: &CreateKey,
        operation: &mut CreateOperation,
        result: &Result<Value, Status>,
    ) {
        // Unknown outcomes retain their identity for a finite retry window.
        // Repeated inconclusive retries do not renew that window.
        if result.as_ref().is_err_and(crate::metrics::unknown) {
            operation.unknown_since.get_or_insert_with(Instant::now);
            return;
        }
        operation.result = Some(result.clone());
        #[cfg(test)]
        self.cleanup_started[1].notify_one();
        let mut creates = self.creates.lock().await;
        if let Some(shared) = creates.pending.remove(key) {
            creates
                .completed
                .insert(key.clone(), shared, Duration::from_secs(600));
        }
    }

    async fn perform_create(
        &self,
        operation: &mut CreateOperation,
        input: &Value,
        request_id: &str,
        caller: &pb::CallerContext,
        retry_pending: bool,
        attempt: &mut Attempt<'_>,
    ) -> Result<Value, Status> {
        let spec = &operation.spec;
        let deadline = operation.deadline;
        let expected_assignment = &mut operation.assignment;
        // A pending retry bypasses a potentially stale subscription. Absence
        // still retries the same identity through atomic ownership, never a new ID.
        let (owner, seed_fence) = trace::Trace::child("apiserver.create.owner_lookup")
            .run(
                self.clients
                    .create_owner_before_dispatch(&spec.id, caller, retry_pending),
            )
            .await;
        match owner {
            Ok(owner) => {
                let record = owner
                    .record
                    .ok_or_else(|| Status::data_loss("environment directory returned no record"))?;
                if retry_pending
                    && !matches!(
                        pb::EnvironmentState::try_from(record.state),
                        Ok(pb::EnvironmentState::Pending
                            | pb::EnvironmentState::Starting
                            | pb::EnvironmentState::Running)
                    )
                {
                    write_create_target(&record, "replay");
                    return existing_running_response(input, &record);
                }
                let assignment = record
                    .assignment
                    .as_ref()
                    .ok_or_else(|| Status::data_loss("owner assignment missing"))?;
                *expected_assignment = Some(assignment.clone());
            }
            Err(error) if error.code() == Code::NotFound => {}
            Err(error) => return Err(map_create_owner_error(error)),
        };

        let timeouts = contract::create_timeouts(input)?;
        let budget = deadline.remaining().map_err(|_| {
            Status::deadline_exceeded("create deadline exceeded during ownership lookup")
        })?;
        // The RPC future is large in debug builds; keep it off the HTTP
        // polling stack while preserving cancellation.
        let (result, source) = Box::pin(self.clients.create_environment(
            pb::CreateEnvironmentRequest {
                request_id: request_id.to_owned(),
                spec: Some(spec.clone()),
                caller: Some(caller.clone()),
                schedule_timeout_seconds: timeouts.schedule_seconds,
                create_timeout_seconds: timeouts.create_seconds,
                create_deadline_unix_millis: deadline.unix_millis(),
                expected_assignment: expected_assignment.clone(),
            },
            budget,
        ))
        .await?;
        authorize(caller, result.record.as_ref())?;
        let record = result
            .record
            .clone()
            .ok_or_else(|| Status::unavailable("create returned no environment record"))?;
        if result.durability != pb::Durability::Published as i32 {
            return Err(Status::unavailable("create is not durably confirmed"));
        }
        let allow_seed = source == "central"
            && !retry_pending
            && record
                .spec
                .as_ref()
                .is_some_and(|value| value.id == spec.id);
        let source = if retry_pending { "replay" } else { source };
        write_create_target(&record, source);
        write_retry_result_attributes(&result);
        *expected_assignment = record.assignment.clone();
        let mut response = existing_running_response(input, &record)?;
        // This bit comes from the node's creation result, never requestId echo
        // or a pre-create existence query. Cached retries retain the same bit.
        response["newlyCreated"] = Value::Bool(result.newly_created);

        let seed = seed_fence
            .zip(result.directory_seed.as_ref())
            .filter(|_| allow_seed);
        let seeded = match seed {
            Some((fence, seed)) => {
                trace::Trace::child("apiserver.create.seed_directory")
                    .run_result(self.clients.seed_create_owner(&record, seed, fence))
                    .await?
            }
            None => false,
        };
        if seeded {
            adx_observability::trace::attribute("create.owner_from_result", "true".into());
            if result.newly_created {
                attempt.successful_create(attempt.elapsed());
            }
            return Ok(response);
        }

        // Node-local success seeds the versioned in-memory directory from the
        // trusted node result. Central fallback and startup races use one
        // authoritative read; ordinary local-first creates do not.
        let confirmed_id = record
            .spec
            .as_ref()
            .ok_or_else(|| Status::data_loss("confirmed spec missing"))?
            .id
            .as_str();
        match self.clients.owner(confirmed_id, caller, false).await {
            Ok(owner) if owner_covers_create(&owner, &record)? => {}
            Ok(_) => {
                let owner = self.clients.owner(confirmed_id, caller, true).await?;
                if !owner_covers_create(&owner, &record)? {
                    return Err(Status::unavailable(
                        "environment directory has not observed the published create result",
                    ));
                }
            }
            Err(error) if matches!(error.code(), Code::NotFound | Code::Unavailable) => {
                let owner = self.clients.owner(confirmed_id, caller, true).await?;
                if !owner_covers_create(&owner, &record)? {
                    return Err(Status::unavailable(
                        "environment directory has not observed the published create result",
                    ));
                }
            }
            Err(error) => return Err(error),
        }
        if result.newly_created && !retry_pending {
            attempt.successful_create(attempt.elapsed());
        }
        Ok(response)
    }
}

fn existing_running_response(
    input: &Value,
    record: &pb::EnvironmentRecord,
) -> Result<Value, Status> {
    let confirmed_spec = record
        .spec
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment record returned no spec"))?;
    let requested_access = input.get("access").is_some_and(|value| !value.is_null());
    if requested_access && confirmed_spec.access.is_none() {
        return Err(Status::failed_precondition(
            "environment runtime does not support inline access configuration",
        ));
    }
    if record.state == pb::EnvironmentState::Failed as i32 {
        if let Some(failure) = &record.failure {
            let failure: adx_core::RuntimeFailure =
                failure.clone().try_into().map_err(adx_protocol::status)?;
            if failure.reason == adx_core::RuntimeFailureReason::DeadlineExceeded {
                return Err(adx_protocol::status(adx_core::Error::DeadlineExceeded(
                    failure.message,
                )));
            }
            if let Some(probe_failure) = failure.probe_failure {
                return Err(adx_protocol::status(adx_core::Error::ProbeFailed(
                    probe_failure,
                )));
            }
        }
    }
    if record.state != pb::EnvironmentState::Running as i32 {
        if !record.restart_pending
            && (record.state == pb::EnvironmentState::Failed as i32
                || record.state == pb::EnvironmentState::Deleted as i32)
        {
            return Err(Status::failed_precondition(
                adx_error::CREATE_TERMINAL_MESSAGE,
            ));
        }
        if record.state == pb::EnvironmentState::Paused as i32 {
            // The environment exists with a retained checkpoint. Create is not
            // a resume: report a non-retryable conflict so the caller can attach
            // to this environment ID and resume it explicitly.
            return Err(Status::aborted(format!(
                "environment {} is paused; resume it explicitly",
                confirmed_spec.id
            )));
        }
        return Err(Status::unavailable("environment create is not yet running"));
    }
    if record.creation_request_id.is_empty() {
        return Err(Status::data_loss("environment creation request ID missing"));
    }
    let mut response = json!({
        "environmentId": confirmed_spec.id,
        "status": "running",
        "requestId": record.creation_request_id,
        "generation": record.assignment.as_ref().map(|a| a.generation),
        "creationGeneration": (record.creation_generation != 0).then_some(record.creation_generation),
        "newlyCreated": false,
    });
    if let Some(access) = &confirmed_spec.access {
        let config: adx_core::inline_access::EnvironmentAccessConfig = access
            .clone()
            .try_into()
            .map_err(|_| Status::data_loss("environment access configuration is invalid"))?;
        config
            .validate()
            .map_err(|_| Status::data_loss("environment access configuration is invalid"))?;
        response["access"] = json!({
            "revision": 1,
            "appliedRevision": 1,
            "state": "applied",
        });
    }
    if input.pointer("/tunnel/enabled").and_then(Value::as_bool) == Some(true) {
        let options = confirmed_spec
            .execution
            .as_ref()
            .ok_or_else(|| Status::data_loss("environment tunnel configuration is missing"))?;
        let port = options
            .tunnel_http_port
            .and_then(|port| u16::try_from(port).ok())
            .filter(|port| *port > 1)
            .ok_or_else(|| Status::data_loss("environment tunnel configuration is missing"))?;
        let safe_id = confirmed_spec
            .id
            .replace('@', "-at-")
            .replace(['/', '.', '_'], "-");
        let path = if port == 8766 {
            format!("/tunnel/{safe_id}")
        } else {
            format!("/tunnel/{safe_id}/{}", port - 1)
        };
        response["tunnel"] = json!({
            "url": path,
            "path": path,
            "wsPath": path,
            "proxyUrl": format!("http://127.0.0.1:{port}"),
            "proxyPort": port,
        });
        if let Some(limit) = options.tunnel_max_inflight {
            response["tunnel"]["maxInflight"] = json!(limit);
        }
        if let Some(seconds) = options.tunnel_http_timeout_seconds {
            response["tunnel"]["httpTimeoutSeconds"] = json!(seconds);
        }
    }
    Ok(response)
}

/// Records which node owns the created environment and how the request was
/// routed. Each key is written once per create span.
fn write_create_target(record: &pb::EnvironmentRecord, source: &str) {
    if let Some(assignment) = &record.assignment {
        adx_observability::trace::attribute("node", assignment.node_id.clone());
    }
    adx_observability::trace::attribute("source", source.to_owned());
}

fn write_retry_result_attributes(result: &pb::EnvironmentResult) {
    adx_observability::trace::attribute("schedule.attempts", result.create_attempts.to_string());
    adx_observability::trace::attribute("retry.count", result.retry_count.to_string());
    if !result.retry_first_error_code.is_empty() {
        adx_observability::trace::attribute(
            "retry.first_error_code",
            result.retry_first_error_code.clone(),
        );
    }
    if !result.retry_first_error_message.is_empty() {
        adx_observability::trace::attribute(
            "retry.first_error_message",
            result.retry_first_error_message.clone(),
        );
    }
}

fn retry_directive_label(value: adx_error::RetryDirective) -> &'static str {
    match value {
        adx_error::RetryDirective::Never => "never",
        adx_error::RetryDirective::SameOperation => "same_operation",
        adx_error::RetryDirective::AfterBackoff => "after_backoff",
    }
}

fn operation_outcome_label(value: adx_error::OperationOutcome) -> &'static str {
    match value {
        adx_error::OperationOutcome::NotStarted => "not_started",
        adx_error::OperationOutcome::Unknown => "unknown",
        adx_error::OperationOutcome::Committed => "committed",
        adx_error::OperationOutcome::Terminal => "terminal",
    }
}

fn rootfs_missing(status: &Status) -> bool {
    let metadata = |key: &str| {
        status
            .metadata()
            .get(key)
            .and_then(|value| value.to_str().ok())
    };
    if metadata("adx-create-cacheable") == Some("rootfs_missing")
        || metadata("adx-create-reason") == Some("rootfs_missing")
        || metadata("adx-create-rootfs-missing") == Some("true")
    {
        return true;
    }
    adx_error::local_rootfs_missing(status.message())
}

fn write_retry_status_attributes(status: &Status) {
    let value = |key: &str| {
        status
            .metadata()
            .get(key)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    };
    if let Some(value) = value("adx-create-attempts") {
        adx_observability::trace::attribute("schedule.attempts", value);
    }
    if let Some(value) = value("adx-retry-count") {
        adx_observability::trace::attribute("retry.count", value);
    }
    if let Some(value) = value("adx-retry-first-error-code") {
        adx_observability::trace::attribute("retry.first_error_code", value);
    }
    if let Some(value) = value("adx-retry-first-error-message") {
        adx_observability::trace::attribute("retry.first_error_message", value);
    }
}

pub(super) fn owner_covers_create(
    owner: &pb::GetEnvironmentResponse,
    created: &pb::EnvironmentRecord,
) -> Result<bool, Status> {
    let cached = owner
        .record
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment directory returned no record"))?;
    let cached_assignment = cached
        .assignment
        .as_ref()
        .ok_or_else(|| Status::data_loss("environment directory returned no assignment"))?;
    let created_assignment = created
        .assignment
        .as_ref()
        .ok_or_else(|| Status::data_loss("create returned no assignment"))?;
    Ok(
        cached_assignment.environment_id == created_assignment.environment_id
            && cached_assignment.node_id == created_assignment.node_id
            && cached_assignment.generation == created_assignment.generation
            && cached.revision >= created.revision
            && cached.state == pb::EnvironmentState::Running as i32,
    )
}

pub(crate) fn denial_status(denial: DenialDetail) -> Status {
    let message = denial.message.clone();
    match serde_json::to_vec(&serde_json::json!({ "denial": denial })) {
        Ok(details) => Status::with_details(Code::PermissionDenied, message, details.into()),
        Err(_) => Status::internal("denial detail encoding failed"),
    }
}

fn map_create_owner_error(error: Status) -> Status {
    if error.code() == Code::PermissionDenied {
        Status::already_exists("environment name is already owned by another tenant")
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod create_cleanup {
        use super::*;
        use crate::{config::Config, http::Api};
        use std::sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Mutex,
        };
        use tokio::sync::Notify;
        use tonic::{Request, Response};

        include!("../tests/support/create_fixture.rs");

        #[tokio::test]
        async fn maintenance_releases_expired_completed_creates_without_new_requests() {
            let fixture = Fixture::with_retention(1).await;
            let now = Instant::now();
            let operation = |id| {
                Arc::new(tokio::sync::Mutex::new(CreateOperation {
                    spec: spec(id),
                    result: Some(Ok(json!({"id": id}))),
                    created_at: now - Duration::from_secs(30),
                    deadline: Deadline::after(Duration::from_secs(90)).unwrap(),
                    assignment: None,
                    unknown_since: None,
                }))
            };
            let expired = operation("expired");
            let expired_weak = Arc::downgrade(&expired);
            let live = operation("live");
            let live_weak = Arc::downgrade(&live);
            let waiter = operation("waiter");
            let waiter_weak = Arc::downgrade(&waiter);
            let waiter_guard = waiter.lock().await;
            {
                let mut creates = fixture.service.creates.lock().await;
                const EXPIRED_COPIES: usize = 128;
                creates.completed = Cache::new(EXPIRED_COPIES + 3);
                for index in 0..EXPIRED_COPIES {
                    creates.completed.insert(
                        ("tenant".into(), format!("expired-{index}")),
                        expired.clone(),
                        Duration::ZERO,
                    );
                }
                for (id, value, ttl) in [
                    ("expired", expired, Duration::ZERO),
                    ("live", live, Duration::from_secs(600)),
                    ("waiter", waiter.clone(), Duration::ZERO),
                ] {
                    creates
                        .completed
                        .insert(("tenant".into(), id.into()), value, ttl);
                }
                assert!(expired_weak.upgrade().is_some());
            }
            // Observing Weak does not read or expire the cache; only the real
            // maintenance task can release its last owning reference.
            tokio::time::timeout(Duration::from_secs(5), async {
                while expired_weak.upgrade().is_some() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(live_weak.upgrade().is_some());
            assert!(waiter_weak.upgrade().is_some());
            drop(waiter_guard);
            drop(waiter);
            assert!(waiter_weak.upgrade().is_none());
        }

        #[tokio::test]
        async fn confirmed_create_waits_for_cleanup_before_committing_success_latency() {
            for (phase, cancel) in [(0, true), (1, true), (0, false), (1, false)] {
                let fixture = Fixture::new().await;
                fixture.state.block_response.store(true, Ordering::SeqCst);
                let service = fixture.api.environment_service.clone();
                let pending = tokio::spawn(async move {
                    service
                        .create(
                            spec("cleanup"),
                            json!({"name":"cleanup"}),
                            "cleanup",
                            &caller(),
                        )
                        .await
                });
                fixture.wait_starts(1).await;
                let names = if phase == 0 {
                    Some(fixture.service.names.lock().await)
                } else {
                    None
                };
                let creates = if phase == 1 {
                    Some(fixture.service.creates.lock().await)
                } else {
                    None
                };
                fixture.state.block_response.store(false, Ordering::SeqCst);
                fixture.state.release.notify_one();
                tokio::time::timeout(
                    Duration::from_secs(2),
                    fixture.service.cleanup_started[phase].notified(),
                )
                .await
                .unwrap();
                let count = |suffix: &str, n| {
                    let metrics = fixture.service.metrics();
                    assert!(
                        metrics.contains(&format!("adx_environment_create_{suffix} {n}\n")),
                        "{metrics}"
                    );
                };
                count("success_call_duration_seconds_count", 0);
                count("responses_total{outcome=\"success\"}", 0);
                count("in_flight", 1);
                if cancel {
                    pending.abort();
                    assert!(pending.await.unwrap_err().is_cancelled());
                    drop((names, creates));
                } else {
                    drop((names, creates));
                    pending.await.unwrap().unwrap();
                }
                count("responses_total{outcome=\"cancelled\"}", u64::from(cancel));
                count("responses_total{outcome=\"success\"}", u64::from(!cancel));
                count("duration_seconds_count", 1);
                count("in_flight", 0);
                assert_eq!(
                    fixture
                        .clients
                        .owner("cleanup", &caller(), true)
                        .await
                        .unwrap()
                        .record
                        .unwrap()
                        .state,
                    pb::EnvironmentState::Running as i32
                );
                for request in ["cleanup", "other"] {
                    fixture.create("cleanup", request).await.unwrap();
                    count("success_call_duration_seconds_count", u64::from(!cancel));
                }
            }
        }
    }

    #[test]
    fn unknown_gc_preserves_waiters_and_collects_abandoned_contexts() {
        let now = Instant::now();
        let old = now - Duration::from_secs(30);
        let key = ("tenant".into(), "request".into());
        let operation = Arc::new(Mutex::new(CreateOperation {
            spec: pb::EnvironmentSpec {
                id: "environment".into(),
                ..Default::default()
            },
            result: None,
            created_at: old,
            deadline: Deadline::after(Duration::from_secs(90)).unwrap(),
            assignment: None,
            unknown_since: None,
        }));
        let mut replays = CreateReplays {
            pending: HashMap::from([(key.clone(), operation.clone())]),
            completed: Cache::new(1),
        };
        // A retry has taken a shared identity but has not acquired its lock yet.
        assert!(replays
            .expire_pending(now, Duration::from_secs(10))
            .is_empty());
        drop(operation);
        assert_eq!(
            replays.expire_pending(now, Duration::from_secs(10)),
            vec![("environment".into(), key)]
        );
        assert!(replays.pending.is_empty());
    }

    #[test]
    fn unknown_retention_starts_at_first_unknown_result() {
        let now = Instant::now();
        let key = ("tenant".into(), "request".into());
        let mut replays = CreateReplays {
            pending: HashMap::from([(
                key.clone(),
                Arc::new(Mutex::new(CreateOperation {
                    spec: pb::EnvironmentSpec {
                        id: "environment".into(),
                        ..Default::default()
                    },
                    result: None,
                    created_at: now - Duration::from_secs(30),
                    deadline: Deadline::after(Duration::from_secs(90)).unwrap(),
                    assignment: None,
                    unknown_since: Some(now),
                })),
            )]),
            completed: Cache::new(1),
        };
        assert!(replays
            .expire_pending(now, Duration::from_secs(10))
            .is_empty());
        assert_eq!(
            replays.expire_pending(now + Duration::from_secs(10), Duration::from_secs(10)),
            vec![("environment".into(), key)]
        );
    }

    #[test]
    fn existing_running_name_reuses_the_confirmed_spec() {
        let spec = pb::EnvironmentSpec {
            id: "tenant-worker".into(),
            tenant_id: "tenant".into(),
            runtime_class: "runsc".into(),
            ..Default::default()
        };
        let record = pb::EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            spec: Some(spec.clone()),
            creation_request_id: "create-a".into(),
            creation_generation: 1,
            assignment: Some(pb::Assignment {
                generation: 3,
                ..Default::default()
            }),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        let response = existing_running_response(&json!({}), &record).unwrap();
        assert_eq!(response["environmentId"], "tenant-worker");
        assert_eq!(response["requestId"], "create-a");
        assert_eq!(response["generation"], 3);
        assert_eq!(response["creationGeneration"], 1);

        let mut pending = record;
        pending.state = pb::EnvironmentState::Starting as i32;
        assert_eq!(
            existing_running_response(&json!({}), &pending)
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
    }

    #[test]
    fn managed_access_reports_applied_state_without_header_values() {
        let access = pb::EnvironmentAccessConfig {
            inline_policy: Some(pb::InlinePolicy {
                rules: vec![pb::EgressRule {
                    r#match: Some(pb::EgressMatch {
                        scheme: "http".into(),
                        host: "reports.example.test".into(),
                        port: Some(80),
                        method: Some("POST".into()),
                        path_exact: Some("/v1/reports".into()),
                    }),
                    set_request_headers: [("X-API-Key".to_string(), "super-secret".to_string())]
                        .into_iter()
                        .collect(),
                }],
            }),
        };
        let record = pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: "tenant-worker".into(),
                tenant_id: "tenant".into(),
                access: Some(access),
                ..Default::default()
            }),
            creation_request_id: "create-a".into(),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        let input = json!({"access": {"inlinePolicy": {"rules": []}}});
        let response = existing_running_response(&input, &record).unwrap();
        assert_eq!(
            response["access"],
            json!({"revision": 1, "appliedRevision": 1, "state": "applied"})
        );
        assert!(!response.to_string().contains("super-secret"));

        let managed_default_deny = pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: "tenant-worker".into(),
                tenant_id: "tenant".into(),
                access: Some(pb::EnvironmentAccessConfig {
                    inline_policy: None,
                }),
                ..Default::default()
            }),
            creation_request_id: "create-a".into(),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        let response =
            existing_running_response(&json!({"access": {}}), &managed_default_deny).unwrap();
        assert_eq!(response["access"]["state"], "applied");

        let unmanaged_record = pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: "tenant-worker".into(),
                tenant_id: "tenant".into(),
                ..Default::default()
            }),
            creation_request_id: "create-a".into(),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        let unmanaged = existing_running_response(&json!({}), &unmanaged_record).unwrap();
        assert!(unmanaged.get("access").is_none());
        let error =
            existing_running_response(&json!({"access": {}}), &unmanaged_record).unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
    }

    #[test]
    fn paused_create_reports_a_resumable_conflict() {
        let record = pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: "worker".into(),
                ..Default::default()
            }),
            creation_request_id: "create-a".into(),
            state: pb::EnvironmentState::Paused as i32,
            ..Default::default()
        };
        let error = existing_running_response(&json!({}), &record).unwrap_err();
        assert_eq!(error.code(), Code::Aborted);
        assert!(error.message().contains("worker"));
    }

    #[test]
    fn running_create_rejects_missing_creation_identity() {
        let record = pb::EnvironmentRecord {
            spec: Some(pb::EnvironmentSpec {
                id: "worker".into(),
                ..Default::default()
            }),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        assert_eq!(
            existing_running_response(&json!({}), &record)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
    }

    #[test]
    fn custom_reverse_tunnel_port_is_encoded_in_public_path() {
        let mut spec = pb::EnvironmentSpec {
            id: "tenant-worker".into(),
            tenant_id: "tenant".into(),
            ..Default::default()
        };
        spec.execution = Some(pb::ExecutionOptions {
            tunnel_http_port: Some(18766),
            tunnel_http_timeout_seconds: Some(3600),
            tunnel_max_inflight: Some(32),
            ..Default::default()
        });
        // Raw environment values cannot redirect the public response either.
        spec.env
            .insert("EXECD_TUNNEL_HTTP_PORT".into(), "12345".into());
        let record = pb::EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            spec: Some(spec.clone()),
            creation_request_id: "create-a".into(),
            state: pb::EnvironmentState::Running as i32,
            ..Default::default()
        };
        let response = existing_running_response(
            &json!({"tunnel":{"enabled":true,"proxyPort":18766}}),
            &record,
        )
        .unwrap();
        assert_eq!(response["tunnel"]["path"], "/tunnel/tenant-worker/18765");
        assert_eq!(response["tunnel"]["httpTimeoutSeconds"], 3600);
        assert_eq!(response["tunnel"]["maxInflight"], 32);
    }

    #[test]
    fn create_owner_cache_must_cover_the_published_running_revision() {
        let record = pb::EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            spec: Some(pb::EnvironmentSpec {
                id: "tenant-worker".into(),
                tenant_id: "tenant".into(),
                ..Default::default()
            }),
            assignment: Some(pb::Assignment {
                environment_id: "tenant-worker".into(),
                node_id: "node-a".into(),
                generation: 7,
                ..Default::default()
            }),
            state: pb::EnvironmentState::Running as i32,
            revision: 9,
            ..Default::default()
        };
        let owner = |state, generation, revision, node_id: &str| pb::GetEnvironmentResponse {
            record: Some(pb::EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: None,
                failure: None,
                spec: record.spec.clone(),
                assignment: Some(pb::Assignment {
                    environment_id: "tenant-worker".into(),
                    node_id: node_id.into(),
                    generation,
                    ..Default::default()
                }),
                state,
                revision,
                ..Default::default()
            }),
            node_address: "node:9000".into(),
            relay_address: "node:9443".into(),
        };

        assert!(!owner_covers_create(
            &owner(pb::EnvironmentState::Starting as i32, 7, 8, "node-a"),
            &record
        )
        .unwrap());
        assert!(!owner_covers_create(
            &owner(pb::EnvironmentState::Running as i32, 6, 20, "node-a"),
            &record
        )
        .unwrap());
        assert!(!owner_covers_create(
            &owner(pb::EnvironmentState::Running as i32, 7, 9, "node-b"),
            &record
        )
        .unwrap());
        assert!(owner_covers_create(
            &owner(pb::EnvironmentState::Running as i32, 7, 9, "node-a"),
            &record
        )
        .unwrap());
        assert!(owner_covers_create(
            &owner(pb::EnvironmentState::Running as i32, 7, 10, "node-a"),
            &record
        )
        .unwrap());
    }

    #[test]
    fn rootfs_missing_span_marker_distinguishes_local_rootfs_failures() {
        let missing = Status::failed_precondition(
            "sandboxd: failed to stat local rootfs path /x.img: no such file or directory",
        );
        assert!(rootfs_missing(&missing));
        let helper_missing =
            Status::failed_precondition("sandboxd: rootfs preparation: helper socket not found");
        assert!(!rootfs_missing(&helper_missing));
        let image = Status::invalid_argument("image is not bound on this Jiuwenbox node");
        assert!(!rootfs_missing(&image));
        let mut marked = Status::failed_precondition("injected");
        marked
            .metadata_mut()
            .insert("adx-create-cacheable", "rootfs_missing".parse().unwrap());
        assert!(rootfs_missing(&marked));
    }

    #[test]
    fn create_maps_hidden_foreign_ownership_to_name_conflict() {
        let error = map_create_owner_error(Status::permission_denied(
            "environment belongs to another tenant",
        ));
        assert_eq!(error.code(), Code::AlreadyExists);
        assert_eq!(
            map_create_owner_error(Status::unavailable("directory unavailable")).code(),
            Code::Unavailable
        );
    }
}
