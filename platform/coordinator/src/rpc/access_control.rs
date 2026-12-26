//! Access-control artifact publication RPCs and environment-scoped access
//! management (calls 0/1/2), plus the node-facing reconciliation reads and
//! effective-result reports (module M8). The Coordinator is the single
//! authority: it revalidates the tenant caller, enforces idempotent replays
//! before prechecks, runs the in-store publish checks before appending an
//! immutable policy version, persists a grant/revoke change and delivers the
//! resolved configuration to the assigned node with a directed RPC.
use crate::auth::require_tenant;
use crate::storage::{now_unix_ms, PublishOutcome, Session, StoredEnvironment};
use adx_core::access_control::{
    validate_access_request_id, validate_artifact_id, validate_ttl, AccessAppliedObservation,
    AccessPolicyRef, AccessRequestIndex, AccessUpdateState, EnvironmentAccess,
    EnvironmentAccessRequest, PolicyDefinition, MAX_POLICY_REFS,
};
use adx_protocol::{
    auth::{tenant, Peers, Principal},
    control as pb, status,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tonic::{Request, Response, Status};

use super::CoordinatorRpc;

#[derive(Clone)]
pub struct AccessControlRpc {
    session: Session,
    peers: Peers,
    /// Coordinator state handle for node/session selection and the monotonic
    /// in-memory access mirror.
    coordinator: CoordinatorRpc,
}

impl AccessControlRpc {
    pub fn new(session: Session, peers: Peers, coordinator: CoordinatorRpc) -> Self {
        Self {
            session,
            peers,
            coordinator,
        }
    }
}

/// Convert the wire policy definition into the persisted domain shape and
/// run the shared shape validation.
#[allow(clippy::result_large_err)] // Tonic Status is the shared RPC error type.
fn policy(input: pb::PolicyDefinition) -> Result<PolicyDefinition, Status> {
    PolicyDefinition::try_from(input).map_err(status)
}

/// In-store publish checks, run after the idempotent replay short-circuit.
/// Features supplied by later phases (monitor bindings, credential binding
/// references and HTTPS rules) are rejected explicitly until their execution
/// support is enabled on this deployment.
#[allow(clippy::result_large_err)] // Tonic Status is the shared RPC error type.
fn check_references(definition: &PolicyDefinition) -> Result<(), Status> {
    for rule in &definition.rules {
        if let Some(binding) = rule.monitors.first() {
            return Err(Status::unimplemented(format!(
                "monitor is not configured on this deployment: {}",
                binding.name
            )));
        }
        if rule.credential_binding_ref.is_some() {
            return Err(Status::unimplemented(
                "credential bindings are not supported on this deployment",
            ));
        }
        if rule.match_.scheme == "https" {
            return Err(Status::unimplemented(
                "https is not supported on this deployment",
            ));
        }
    }
    Ok(())
}

impl AccessControlRpc {
    pub(super) async fn publish_policy_inner(
        &self,
        request: Request<pb::PublishPolicyRequest>,
    ) -> std::result::Result<Response<pb::PublishPolicyResponse>, Status> {
        require_tenant(&self.peers, &request, request.get_ref().caller.as_ref())?;
        let inner = request.into_inner();
        let Some(caller) = inner.caller else {
            return Err(Status::permission_denied("tenant identity required"));
        };
        let Some(wire) = inner.definition else {
            return Err(Status::invalid_argument("policy definition required"));
        };
        let definition = policy(wire)?;
        let tenant = caller.tenant_id.clone();

        // Idempotent replay first (the 0-A pattern): a same-content hit
        // never re-runs the checks.
        if let Some(record) = self
            .session
            .policy_record(&tenant, &definition.id)
            .await
            .map_err(status)?
        {
            if record
                .versions
                .get(&record.latest)
                .is_some_and(|latest| latest.definition == definition)
            {
                return Ok(Response::new(pb::PublishPolicyResponse {
                    id: definition.id.clone(),
                    version: record.latest,
                    idempotent: true,
                }));
            }
        }

        check_references(&definition)?;

        // Admission decides the authority; storage appends atomically under
        // compare-and-set, so replayed requests stay safe under concurrency.
        match self
            .session
            .append_policy_version(&tenant, &definition, &caller.tenant_id)
            .await
            .map_err(status)?
        {
            PublishOutcome::Created(version) => Ok(Response::new(pb::PublishPolicyResponse {
                id: definition.id,
                version,
                idempotent: false,
            })),
            PublishOutcome::Idempotent(version) => Ok(Response::new(pb::PublishPolicyResponse {
                id: definition.id,
                version,
                idempotent: true,
            })),
        }
    }
}

// ===== Environment access management (call 2) =====

/// Bounded, printable reason context for diagnostics; never carries secrets.
fn sanitized_reason(reason: Option<String>) -> Option<String> {
    reason
        .map(|value| {
            let cleaned: String = value
                .chars()
                .filter(|c| c.is_ascii_graphic() || *c == ' ')
                .collect();
            cleaned.trim().chars().take(256).collect()
        })
        .filter(|value: &String| !value.is_empty())
}

/// Canonical request fingerprint for idempotent replays: same request id and
/// same content returns the original target revision; any drift is rejected.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct AccessFingerprint<'a> {
    kind: &'static str,
    creation_request_id: &'a str,
    expected_revision: u64,
    policy_id: &'a str,
    policy_version: u64,
    ttl_seconds: Option<u64>,
    reason: Option<&'a str>,
}

#[allow(clippy::result_large_err)] // Tonic Status is the shared RPC error type.
fn access_digest(
    kind: &'static str,
    creation_request_id: &str,
    expected_revision: u64,
    policy_id: &str,
    policy_version: u64,
    ttl_seconds: Option<u64>,
    reason: Option<&str>,
) -> Result<String, Status> {
    let fingerprint = AccessFingerprint {
        kind,
        creation_request_id,
        expected_revision,
        policy_id,
        policy_version,
        ttl_seconds,
        reason,
    };
    let encoded = serde_json::to_string(&fingerprint)
        .map_err(|_| Status::internal("request fingerprint encoding failed"))?;
    Ok(format!("{:x}", Sha256::digest(encoded.as_bytes())))
}

/// Create-time admission check: every requested policy version must exist in
/// the environment tenant's own published artifacts.
pub(super) async fn validate_create_access(
    session: &Session,
    tenant_id: &str,
    request: &EnvironmentAccessRequest,
) -> Result<(), Status> {
    for reference in &request.policy_refs {
        let record = session
            .policy_record(tenant_id, &reference.id)
            .await
            .map_err(status)?
            .ok_or_else(|| Status::not_found(format!("policy not found: {}", reference.id)))?;
        if !record.versions.contains_key(&reference.version) {
            return Err(Status::not_found(format!(
                "policy version not found: {} v{}",
                reference.id, reference.version
            )));
        }
    }
    Ok(())
}

/// Resolve one access node into the node-facing configuration: policy
/// definitions pinned to exact published versions plus the environment
/// lifetime anchor.
pub(super) async fn assemble_access_config(
    session: &Session,
    environment_id: &str,
    tenant_id: &str,
    creation_generation: u64,
    creation_request_id: &str,
    access: &EnvironmentAccess,
) -> Result<pb::AccessConfigEnvironment, Status> {
    let mut policies = Vec::with_capacity(access.policy_refs.len());
    for reference in &access.policy_refs {
        let record = session
            .policy_record(tenant_id, &reference.id)
            .await
            .map_err(status)?
            .ok_or_else(|| Status::not_found(format!("policy not found: {}", reference.id)))?;
        let version = record.versions.get(&reference.version).ok_or_else(|| {
            Status::not_found(format!(
                "policy version not found: {} v{}",
                reference.id, reference.version
            ))
        })?;
        policies.push(pb::ResolvedAccessPolicy {
            id: reference.id.clone(),
            version: reference.version,
            expires_at_unix_ms: reference.expires_at_unix_ms,
            definition: Some(pb::PolicyDefinition::from(version.definition.clone())),
        });
    }
    Ok(pb::AccessConfigEnvironment {
        environment_id: environment_id.to_string(),
        access_revision: access.revision,
        policies,
        bindings: Vec::new(),
        creation_generation,
        creation_request_id: creation_request_id.to_string(),
    })
}

/// Resolve the start-time access attachment; `None` passes through for
/// unmanaged environments.
pub(super) async fn assemble_start_access(
    session: &Session,
    environment_id: &str,
    tenant_id: &str,
    creation_generation: u64,
    creation_request_id: &str,
    access: Option<&EnvironmentAccess>,
) -> Result<Option<pb::AccessConfigEnvironment>, Status> {
    match access {
        Some(access) => assemble_access_config(
            session,
            environment_id,
            tenant_id,
            creation_generation,
            creation_request_id,
            access,
        )
        .await
        .map(Some),
        None => Ok(None),
    }
}

/// One validated grant or revoke request, normalized from its wire shape.
struct AccessChangeInput {
    environment_id: String,
    caller: Option<pb::CallerContext>,
    creation_request_id: String,
    request_id: String,
    expected_revision: u64,
    policy_id: String,
    policy_version: u64,
    ttl_seconds: Option<u64>,
    reason: Option<String>,
}

fn access_state_name(state: AccessUpdateState) -> pb::AccessUpdateState {
    match state {
        AccessUpdateState::Persisted => pb::AccessUpdateState::Persisted,
        AccessUpdateState::Applying => pb::AccessUpdateState::Applying,
        AccessUpdateState::Applied => pb::AccessUpdateState::Applied,
    }
}

fn observed_revision(access: &EnvironmentAccess) -> u64 {
    access
        .applied
        .as_ref()
        .map_or(0, |observation| observation.revision)
}

fn response_state(desired: u64, applied: u64) -> pb::AccessUpdateState {
    if applied == 0 {
        pb::AccessUpdateState::Persisted
    } else if applied >= desired {
        pb::AccessUpdateState::Applied
    } else {
        pb::AccessUpdateState::Applying
    }
}

impl AccessControlRpc {
    /// Load the authoritative environment, distinguishing "creation not yet
    /// durable" (local-first memory window, retryable) from "not found".
    async fn load_access_environment(&self, id: &str) -> Result<StoredEnvironment, Status> {
        match self.session.get(id).await {
            Ok(stored) => Ok(stored),
            Err(adx_core::Error::NotFound) => {
                let state = self.coordinator.0.state.lock().await;
                if state.lifecycle.environments.contains_key(id) {
                    Err(Status::unavailable(
                        "environment creation is not yet durable; retry",
                    ))
                } else {
                    Err(Status::not_found("environment not found"))
                }
            }
            Err(error) => Err(status(error)),
        }
    }

    /// Mirror a committed environment access node into the Coordinator
    /// memory directory monotonically by lifetime and revision. Late stale
    /// writes can never replace a newer lifetime/revision.
    async fn sync_memory_from_storage(
        &self,
        environment_id: &str,
        tenant_id: &str,
        creation_generation: u64,
        creation_request_id: &str,
    ) {
        let Ok(stored) = self.session.get(environment_id).await else {
            return;
        };
        if stored.spec.tenant_id != tenant_id
            || stored.creation_generation != creation_generation
            || stored
                .creation
                .as_ref()
                .is_none_or(|creation| creation.request_id != creation_request_id)
        {
            return;
        }
        let applied = stored.effective_access_applied().cloned();
        let Some(access) = stored.access else {
            return;
        };
        let state = self.coordinator.0.state.lock().await;
        state
            .lifecycle
            .environments
            .update(environment_id, |record| {
                let Some(record) = record else { return };
                if record.spec.tenant_id != tenant_id {
                    return;
                }
                let same_lifetime = record.creation_generation == creation_generation
                    && record
                        .creation
                        .as_ref()
                        .is_some_and(|creation| creation.request_id == creation_request_id);
                if !same_lifetime && creation_generation < record.creation_generation {
                    return;
                }
                let current = record.access.as_ref().map_or(0, |access| access.revision);
                if same_lifetime && access.revision < current {
                    return;
                }
                let record = Arc::make_mut(record);
                let mut next = access;
                next.applied = applied;
                record.access = Some(next);
            });
    }

    /// Mirror one accepted effective observation into memory only when the
    /// in-memory record still names the same lifetime and access revision.
    async fn mirror_applied_observation(
        &self,
        environment_id: &str,
        tenant_id: &str,
        creation_generation: u64,
        creation_request_id: &str,
        observation: &AccessAppliedObservation,
    ) {
        let state = self.coordinator.0.state.lock().await;
        state
            .lifecycle
            .environments
            .update(environment_id, |record| {
                let Some(record) = record else { return };
                if record.spec.tenant_id != tenant_id
                    || record.creation_generation != creation_generation
                    || record
                        .creation
                        .as_ref()
                        .is_none_or(|creation| creation.request_id != creation_request_id)
                {
                    return;
                }
                let record = Arc::make_mut(record);
                let Some(access) = record.access.as_mut() else {
                    return;
                };
                if access.revision != observation.revision {
                    return;
                }
                if access
                    .applied
                    .as_ref()
                    .is_some_and(|existing| existing.revision > observation.revision)
                {
                    return;
                }
                access.applied = Some(observation.clone());
            });
    }

    /// Deliver one committed environment configuration to its currently
    /// assigned running execution and record the effective applied result.
    /// Any unavailable target or transport failure leaves the expected state
    /// durable and lets InspectNode reconciliation compensate.
    async fn apply_access_to_node(
        &self,
        stored: &StoredEnvironment,
        creation_request_id: &str,
        access: &EnvironmentAccess,
    ) -> Option<u64> {
        let result = stored.result.as_ref()?;
        if result.state != adx_core::EnvironmentState::Running
            || stored.assignment.environment_id != stored.spec.id
        {
            return None;
        }
        let runtime_id = result.runtime.id.clone();
        let ownership_generation = stored.assignment.generation;
        let (address, session_id, coordinator_epoch) = {
            let state = self.coordinator.0.state.lock().await;
            state.healthy().ok()?;
            let node = state.nodes.get(&stored.assignment.node_id)?;
            let session_id = node.session.as_ref()?.id.clone();
            state
                .live_claimant(
                    &stored.assignment.node_id,
                    &session_id,
                    self.coordinator.0.heartbeat_timeout,
                )
                .ok()?;
            (
                node.address.clone(),
                session_id,
                self.coordinator.0.session.epoch(),
            )
        };
        let config = assemble_access_config(
            &self.session,
            &stored.spec.id,
            &stored.spec.tenant_id,
            stored.creation_generation,
            creation_request_id,
            access,
        )
        .await
        .ok()?;
        let endpoint = self.coordinator.0.node_tls.endpoint(&address).ok()?;
        let channel = endpoint
            .connect_timeout(self.coordinator.0.timeout)
            .timeout(self.coordinator.0.timeout)
            .connect()
            .await
            .ok()?;
        let mut client = pb::node_service_client::NodeServiceClient::new(
            self.coordinator.0.node_tls.wrap(channel),
        );
        let assignment = stored.assignment.clone().try_into().ok()?;
        let response = tokio::time::timeout(
            self.coordinator.0.timeout,
            client.apply_access_config(pb::ApplyAccessConfigRequest {
                assignment: Some(assignment),
                node_session_id: session_id,
                coordinator_epoch,
                creation_generation: stored.creation_generation,
                creation_request_id: creation_request_id.to_string(),
                runtime_id: runtime_id.clone(),
                ownership_generation,
                config: Some(config),
            }),
        )
        .await
        .ok()?
        .ok()?
        .into_inner();
        if response.applied_revision != access.revision
            || response.runtime_id != runtime_id
            || response.ownership_generation != ownership_generation
        {
            return None;
        }
        let observation = AccessAppliedObservation {
            revision: access.revision,
            runtime_id,
            ownership_generation,
            applied_at_unix_ms: now_unix_ms().ok()?,
        };
        let recorded = self
            .session
            .record_access_observation(
                &stored.spec.tenant_id,
                stored.creation_generation,
                creation_request_id,
                &stored.spec.id,
                observation.clone(),
            )
            .await
            .ok()?;
        if !recorded {
            return None;
        }
        self.mirror_applied_observation(
            &stored.spec.id,
            &stored.spec.tenant_id,
            stored.creation_generation,
            creation_request_id,
            &observation,
        )
        .await;
        Some(response.applied_revision)
    }

    /// Shared grant/revoke pipeline following the requirement's order:
    /// tenant ruling, creation anchoring, managed state, request-idempotency,
    /// new-operation scope checks, revision agreement, atomic durable write,
    /// then directed node delivery outside the state lock.
    async fn change_access(
        &self,
        input: &AccessChangeInput,
        grant: bool,
    ) -> std::result::Result<Response<pb::AccessUpdateResponse>, Status> {
        let kind: &'static str = if grant { "grant" } else { "revoke" };
        let stored = self.load_access_environment(&input.environment_id).await?;
        let tenant_id = stored.spec.tenant_id.clone();
        let creation_generation = stored.creation_generation;
        let creation_request_id = stored
            .creation
            .as_ref()
            .map(|creation| creation.request_id.clone())
            .unwrap_or_default();

        // Ruling: the API Server forwards the business identity; owners and
        // platform administrators may operate access of this environment.
        tenant(input.caller.as_ref(), &tenant_id)?;

        // Anchor: the change is bound to the lifetime the caller had in mind,
        // so a recreated same-name environment cannot be mutated by stale
        // calls.
        if creation_request_id != input.creation_request_id {
            return Err(Status::not_found(
                "environment identity anchor does not match the creation request",
            ));
        }
        let Some(access) = stored.access.clone() else {
            return Err(Status::failed_precondition(
                "environment is not access-managed",
            ));
        };
        if input.request_id == creation_request_id {
            return Err(Status::already_exists(
                "request ID belongs to the creation operation",
            ));
        }

        // Idempotent replays: same request id with identical content returns
        // the original target revision without re-running scope or capacity
        // checks. The index is scoped to the verified environment lifetime.
        let digest = access_digest(
            kind,
            &input.creation_request_id,
            input.expected_revision,
            &input.policy_id,
            input.policy_version,
            if grant { input.ttl_seconds } else { None },
            if grant { None } else { input.reason.as_deref() },
        )?;
        if let Some(index) = self
            .session
            .access_request_index(
                &tenant_id,
                &input.environment_id,
                creation_generation,
                &creation_request_id,
                &input.request_id,
            )
            .await
            .map_err(status)?
        {
            if index.digest != digest {
                return Err(Status::invalid_argument(
                    "request ID already used with different content",
                ));
            }
            self.sync_memory_from_storage(
                &input.environment_id,
                &tenant_id,
                creation_generation,
                &creation_request_id,
            )
            .await;
            let applied = self
                .load_access_environment(&input.environment_id)
                .await
                .ok()
                .and_then(|stored| {
                    stored
                        .effective_access_applied()
                        .map(|observation| observation.revision)
                })
                .unwrap_or(0);
            return Ok(Response::new(pb::AccessUpdateResponse {
                operation_id: index.operation_id,
                desired_revision: index.desired_revision,
                state: response_state(index.desired_revision, applied) as i32,
                idempotent: true,
                applied_revision: applied,
            }));
        }

        if grant {
            // Request scope (2-B minimal): the tenant requests from its own
            // published artifacts only, and one environment binds a bounded
            // set of policy versions. Only a new operation reaches these
            // checks.
            if validate_artifact_id(&input.policy_id).is_err() {
                return Err(Status::invalid_argument("invalid policy reference"));
            }
            let record = self
                .session
                .policy_record(&tenant_id, &input.policy_id)
                .await
                .map_err(status)?
                .ok_or_else(|| {
                    Status::not_found(format!("policy not found: {}", input.policy_id))
                })?;
            if !record.versions.contains_key(&input.policy_version) {
                return Err(Status::not_found(format!(
                    "policy version not found: {} v{}",
                    input.policy_id, input.policy_version
                )));
            }
            if !access
                .policy_refs
                .iter()
                .any(|reference| reference.id == input.policy_id)
                && access.policy_refs.len() >= MAX_POLICY_REFS
            {
                return Err(Status::permission_denied("policy reference limit exceeded"));
            }
        }

        // Compute the next access node.
        let mut references = access.policy_refs.clone();
        let attached = references
            .iter()
            .position(|reference| reference.id == input.policy_id);
        if grant {
            let reference = AccessPolicyRef {
                id: input.policy_id.clone(),
                version: input.policy_version,
                expires_at_unix_ms: match input.ttl_seconds {
                    Some(ttl) => Some(
                        now_unix_ms()
                            .map_err(status)?
                            .checked_add(ttl.saturating_mul(1_000))
                            .ok_or_else(|| Status::invalid_argument("ttl overflow"))?,
                    ),
                    None => None,
                },
            };
            match attached {
                Some(index) => references[index] = reference,
                None => references.push(reference),
            }
        } else {
            let index = attached.ok_or_else(|| {
                Status::not_found(format!(
                    "policy not attached to environment: {}",
                    input.policy_id
                ))
            })?;
            if input.policy_version != 0 && references[index].version != input.policy_version {
                return Err(Status::not_found(format!(
                    "policy version not attached to environment: {} v{}",
                    input.policy_id, input.policy_version
                )));
            }
            references.remove(index);
        }
        if input.expected_revision != access.revision {
            return Err(Status::failed_precondition("stale access revision"));
        }
        let next = EnvironmentAccess {
            revision: access.revision + 1,
            policy_refs: references,
            applied: None,
        };
        let index = AccessRequestIndex {
            operation_id: input.request_id.clone(),
            digest: digest.clone(),
            desired_revision: next.revision,
        };
        match self
            .session
            .apply_access_change(
                &tenant_id,
                creation_generation,
                &creation_request_id,
                &input.environment_id,
                input.expected_revision,
                next.clone(),
                &index,
            )
            .await
        {
            Ok(()) => {}
            Err(adx_core::Error::Conflict) => {
                // A same-ID concurrent request may have won the CAS; re-read
                // its durable idempotency result before reporting stale.
                if let Some(existing) = self
                    .session
                    .access_request_index(
                        &tenant_id,
                        &input.environment_id,
                        creation_generation,
                        &creation_request_id,
                        &input.request_id,
                    )
                    .await
                    .map_err(status)?
                {
                    if existing.digest != digest {
                        return Err(Status::invalid_argument(
                            "request ID already used with different content",
                        ));
                    }
                    self.sync_memory_from_storage(
                        &input.environment_id,
                        &tenant_id,
                        creation_generation,
                        &creation_request_id,
                    )
                    .await;
                    let current = self
                        .load_access_environment(&input.environment_id)
                        .await
                        .ok()
                        .and_then(|stored| {
                            stored
                                .effective_access_applied()
                                .map(|observation| observation.revision)
                        })
                        .unwrap_or(0);
                    return Ok(Response::new(pb::AccessUpdateResponse {
                        operation_id: existing.operation_id,
                        desired_revision: existing.desired_revision,
                        state: response_state(existing.desired_revision, current) as i32,
                        idempotent: true,
                        applied_revision: current,
                    }));
                }
                return Err(Status::failed_precondition("stale access revision"));
            }
            Err(adx_core::Error::NotFound) => {
                return Err(Status::not_found(
                    "environment identity anchor does not match the creation request",
                ));
            }
            Err(error) => return Err(status(error)),
        }

        self.sync_memory_from_storage(
            &input.environment_id,
            &tenant_id,
            creation_generation,
            &creation_request_id,
        )
        .await;

        let refreshed = self
            .load_access_environment(&input.environment_id)
            .await
            .ok()
            .filter(|current| {
                current.spec.tenant_id == tenant_id
                    && current.creation_generation == creation_generation
                    && current
                        .creation
                        .as_ref()
                        .is_some_and(|creation| creation.request_id == creation_request_id)
                    && current
                        .access
                        .as_ref()
                        .is_some_and(|current| current.revision == next.revision)
            });
        let mut applied_revision = observed_revision(&access);
        let mut state = response_state(next.revision, applied_revision);
        if let Some(current) = refreshed.as_ref() {
            if let Some(applied) = self
                .apply_access_to_node(current, &creation_request_id, &next)
                .await
            {
                applied_revision = applied;
                state = response_state(next.revision, applied);
            } else {
                applied_revision = current
                    .effective_access_applied()
                    .map_or(0, |observation| observation.revision);
                state = response_state(next.revision, applied_revision);
            }
        }
        Ok(Response::new(pb::AccessUpdateResponse {
            operation_id: input.request_id.clone(),
            desired_revision: next.revision,
            state: state as i32,
            idempotent: false,
            applied_revision,
        }))
    }

    /// Read model of one environment's access state (call 3). Managed
    /// environments answer with the expected configuration plus the last
    /// effective applied result; every other case is a 404 that does not
    /// leak whether the environment exists. Non-administrator cross-tenant
    /// reads answer 404 at this boundary.
    async fn get_environment_access_inner(
        &self,
        request: Request<pb::GetEnvironmentAccessRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentAccessView>, Status> {
        if self.peers.authenticate(&request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        let inner = request.into_inner();
        let stored = self.load_access_environment(&inner.environment_id).await?;
        tenant(inner.caller.as_ref(), &stored.spec.tenant_id).map_err(|error| {
            if error.code() == tonic::Code::PermissionDenied {
                Status::not_found("environment not found")
            } else {
                error
            }
        })?;
        let applied = stored.effective_access_applied().cloned();
        let Some(access) = stored.access else {
            return Err(Status::not_found("environment is not access-managed"));
        };
        let applied_revision = applied
            .as_ref()
            .map_or(0, |observation| observation.revision);
        let state = match &applied {
            None => AccessUpdateState::Persisted,
            Some(observation) if observation.revision == access.revision => {
                AccessUpdateState::Applied
            }
            Some(_) => AccessUpdateState::Applying,
        };
        let view = pb::EnvironmentAccessView {
            environment_id: inner.environment_id.clone(),
            creation_request_id: stored
                .creation
                .as_ref()
                .map(|creation| creation.request_id.clone())
                .unwrap_or_default(),
            revision: access.revision,
            policy_refs: access
                .policy_refs
                .iter()
                .map(|reference| pb::AccessPolicyRef {
                    id: reference.id.clone(),
                    version: reference.version,
                    expires_at_unix_ms: reference.expires_at_unix_ms,
                })
                .collect(),
            applied_revision,
            state: access_state_name(state) as i32,
            runtime_identity: applied.map(|observation| pb::RuntimeIdentity {
                environment_id: inner.environment_id,
                runtime_id: observation.runtime_id,
                ownership_generation: observation.ownership_generation,
            }),
        };
        Ok(Response::new(view))
    }

    /// Batch-read resolved configurations for the authenticated live node's
    /// reconciliation. Entries whose lifetime, assignment or revision no
    /// longer match are omitted; the next catalog cycle retries them.
    async fn batch_get_access_config_inner(
        &self,
        request: Request<pb::BatchGetAccessConfigRequest>,
    ) -> std::result::Result<Response<pb::BatchGetAccessConfigResponse>, Status> {
        let Principal::Node(node_id) = self.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("node principal required"));
        };
        let inner = request.into_inner();
        {
            let state = self.coordinator.0.state.lock().await;
            state.healthy().map_err(status)?;
            state
                .live_claimant(
                    &node_id,
                    &inner.node_session_id,
                    self.coordinator.0.heartbeat_timeout,
                )
                .map_err(|_| Status::permission_denied("node session is not live"))?;
        }
        let mut environments = Vec::new();
        for requested in inner.requests {
            let Ok(stored) = self.session.get(&requested.environment_id).await else {
                continue;
            };
            let creation_request_id = stored
                .creation
                .as_ref()
                .map(|creation| creation.request_id.clone())
                .unwrap_or_default();
            let Some(access) = stored.access.as_ref() else {
                continue;
            };
            if stored.assignment.node_id != node_id
                || stored.creation_generation != requested.creation_generation
                || creation_request_id != requested.creation_request_id
                || access.revision != requested.access_revision
            {
                continue;
            }
            if let Ok(config) = assemble_access_config(
                &self.session,
                &stored.spec.id,
                &stored.spec.tenant_id,
                stored.creation_generation,
                &creation_request_id,
                access,
            )
            .await
            {
                environments.push(config);
            }
        }
        Ok(Response::new(pb::BatchGetAccessConfigResponse {
            environments,
        }))
    }

    /// Record effective application results reported by a node after
    /// reconciliation or recovery. The environment's current execution and
    /// lifetime are rechecked atomically by storage before each update.
    async fn report_access_applied_inner(
        &self,
        request: Request<pb::ReportAccessAppliedRequest>,
    ) -> std::result::Result<Response<pb::ReportAccessAppliedResponse>, Status> {
        let Principal::Node(node_id) = self.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("node principal required"));
        };
        let inner = request.into_inner();
        {
            let state = self.coordinator.0.state.lock().await;
            state.healthy().map_err(status)?;
            state
                .live_claimant(
                    &node_id,
                    &inner.node_session_id,
                    self.coordinator.0.heartbeat_timeout,
                )
                .map_err(|_| Status::permission_denied("node session is not live"))?;
        }
        for report in inner.reports {
            let Ok(stored) = self.session.get(&report.environment_id).await else {
                continue;
            };
            let creation_request_id = stored
                .creation
                .as_ref()
                .map(|creation| creation.request_id.clone())
                .unwrap_or_default();
            if stored.assignment.node_id != node_id
                || stored.creation_generation != report.creation_generation
                || creation_request_id != report.creation_request_id
            {
                continue;
            }
            let observation = AccessAppliedObservation {
                revision: report.access_revision,
                runtime_id: report.runtime_id,
                ownership_generation: report.ownership_generation,
                applied_at_unix_ms: now_unix_ms().map_err(status)?,
            };
            if self
                .session
                .record_access_observation(
                    &stored.spec.tenant_id,
                    stored.creation_generation,
                    &creation_request_id,
                    &stored.spec.id,
                    observation.clone(),
                )
                .await
                .map_err(status)?
            {
                self.sync_memory_from_storage(
                    &stored.spec.id,
                    &stored.spec.tenant_id,
                    stored.creation_generation,
                    &creation_request_id,
                )
                .await;
            }
        }
        Ok(Response::new(pb::ReportAccessAppliedResponse {}))
    }
}

#[tonic::async_trait]
impl pb::access_control_service_server::AccessControlService for AccessControlRpc {
    async fn publish_credential_binding(
        &self,
        _request: Request<pb::PublishCredentialBindingRequest>,
    ) -> std::result::Result<Response<pb::PublishCredentialBindingResponse>, Status> {
        Err(Status::unimplemented(
            "credential bindings are not supported on this deployment",
        ))
    }

    async fn publish_policy(
        &self,
        request: Request<pb::PublishPolicyRequest>,
    ) -> std::result::Result<Response<pb::PublishPolicyResponse>, Status> {
        self.publish_policy_inner(request).await
    }

    async fn grant_access(
        &self,
        request: Request<pb::GrantAccessRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateResponse>, Status> {
        if self.peers.authenticate(&request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        let inner = request.into_inner();
        let Some(reference) = inner.policy_ref else {
            return Err(Status::invalid_argument("policy reference required"));
        };
        if reference.version == 0 {
            return Err(Status::invalid_argument("grant must pin a policy version"));
        }
        validate_access_request_id(&inner.request_id).map_err(status)?;
        validate_ttl(inner.ttl_seconds).map_err(status)?;
        let input = AccessChangeInput {
            environment_id: inner.environment_id,
            caller: inner.caller,
            creation_request_id: inner.creation_request_id,
            request_id: inner.request_id,
            expected_revision: inner.expected_revision,
            policy_id: reference.id,
            policy_version: reference.version,
            ttl_seconds: inner.ttl_seconds,
            reason: None,
        };
        self.change_access(&input, true).await
    }

    async fn revoke_access(
        &self,
        request: Request<pb::RevokeAccessRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateResponse>, Status> {
        if self.peers.authenticate(&request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        let inner = request.into_inner();
        let Some(reference) = inner.policy_ref else {
            return Err(Status::invalid_argument("policy reference required"));
        };
        validate_access_request_id(&inner.request_id).map_err(status)?;
        let input = AccessChangeInput {
            environment_id: inner.environment_id,
            caller: inner.caller,
            creation_request_id: inner.creation_request_id,
            request_id: inner.request_id,
            expected_revision: inner.expected_revision,
            policy_id: reference.id,
            // Zero means any attached version of this policy id.
            policy_version: reference.version,
            ttl_seconds: None,
            reason: sanitized_reason(inner.reason),
        };
        self.change_access(&input, false).await
    }

    async fn batch_get_access_config(
        &self,
        request: Request<pb::BatchGetAccessConfigRequest>,
    ) -> std::result::Result<Response<pb::BatchGetAccessConfigResponse>, Status> {
        self.batch_get_access_config_inner(request).await
    }

    async fn report_access_applied(
        &self,
        request: Request<pb::ReportAccessAppliedRequest>,
    ) -> std::result::Result<Response<pb::ReportAccessAppliedResponse>, Status> {
        self.report_access_applied_inner(request).await
    }

    /// Access view of one environment (call 3 read model): the expected
    /// configuration plus the last effective applied result.
    async fn get_environment_access(
        &self,
        request: Request<pb::GetEnvironmentAccessRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentAccessView>, Status> {
        self.get_environment_access_inner(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::access_control::{HttpMatch, MonitorBinding, PolicyRule};

    fn wire_rule(id: &str) -> pb::PolicyRule {
        pb::PolicyRule {
            id: id.into(),
            r#match: Some(pb::HttpMatch {
                scheme: "http".into(),
                host: "code.example.com".into(),
                port: 80,
                method: Some("POST".into()),
                path_exact: Some("/repos/demo/app/pulls".into()),
            }),
            credential_binding_ref: None,
            monitors: Vec::new(),
        }
    }

    #[test]
    fn wire_policies_convert_after_validation() {
        let wire = pb::PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![wire_rule("create-pr")],
        };
        let converted = policy(wire).unwrap();
        assert_eq!(converted.rules[0].match_.port, 80);

        // Shape violations surface as 400-grade invalid-argument errors.
        assert!(policy(pb::PolicyDefinition {
            id: "CODE-PR".into(),
            rules: vec![wire_rule("create-pr")],
        })
        .is_err());
        assert!(policy(pb::PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![]
        })
        .is_err());
        let duplicated = pb::PolicyDefinition {
            id: "code-pr".into(),
            rules: vec![wire_rule("same"), wire_rule("same")],
        };
        assert!(policy(duplicated).is_err());
    }

    fn http_rule(id: &str) -> PolicyRule {
        PolicyRule {
            id: id.into(),
            match_: HttpMatch {
                scheme: "http".into(),
                host: "code.example.com".into(),
                port: 80,
                method: Some("POST".into()),
                path_exact: Some("/repos/demo/app/pulls".into()),
            },
            credential_binding_ref: None,
            monitors: Vec::new(),
        }
    }

    #[allow(clippy::result_large_err)] // Tonic Status is the shared RPC error type.
    fn check(rules: Vec<PolicyRule>) -> Result<(), Status> {
        let definition = PolicyDefinition {
            id: "code-pr".into(),
            rules,
        };
        check_references(&definition)
    }

    #[test]
    fn http_policies_without_optional_features_pass_the_in_store_check() {
        assert!(check(vec![http_rule("create-pr")]).is_ok());
    }

    #[test]
    fn check_references_rejects_monitor_bindings_until_monitoring_is_enabled() {
        let mut rule = http_rule("r");
        rule.monitors = vec![MonitorBinding {
            name: "metrics-sidecar".into(),
            config: serde_json::json!({"window": "1s"}),
        }];
        let error = check(vec![rule]).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert!(error
            .message()
            .contains("monitor is not configured on this deployment"));
    }

    #[test]
    fn check_references_rejects_credential_bindings_until_credentials_are_enabled() {
        let mut rule = http_rule("r");
        rule.credential_binding_ref = Some(adx_core::access_control::CredentialBindingRef {
            id: "cb-code-pr".into(),
            version: 1,
        });
        let error = check(vec![rule]).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert!(error
            .message()
            .contains("credential bindings are not supported on this deployment"));
    }

    #[test]
    fn check_references_rejects_https_until_tls_termination_is_enabled() {
        let mut rule = http_rule("r");
        rule.match_.scheme = "https".into();
        rule.match_.port = 443;
        let error = check(vec![rule]).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert!(error
            .message()
            .contains("https is not supported on this deployment"));
    }
}
