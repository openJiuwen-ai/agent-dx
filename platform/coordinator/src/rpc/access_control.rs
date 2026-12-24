//! Access-control artifact publication RPCs and environment-scoped access
//! management (calls 0/1/2), plus the node-facing distribution face (module
//! M8): the resolved-configuration stream and the execution-side
//! confirmation. The Coordinator is the single authority: it revalidates the
//! tenant caller, enforces idempotent replays before prechecks, then
//! runs the in-store publish checks before appending an immutable policy
//! version.
//!
//! Grant/revoke follow the requirement's adjudication order: tenant ruling,
//! creation-id anchoring, request scope, artifact existence, request-id
//! idempotency, revision agreement, then one compare-and-set that installs
//! the access node, its receipt and the idempotency index together.
//!
//! Watch streams resolve this node's environments on every change; a frame
//! successfully sent advances its current-revision receipts from persisted to
//! applying, and RecordAccessApplied advances receipts to their terminal
//! state, accepting only the current revision from the assigned node's live
//! session.
use crate::auth::require_tenant;
use crate::storage::{now_unix_ms, PublishOutcome, Session, StoredEnvironment};
use adx_core::access_control::{
    validate_access_request_id, validate_artifact_id, validate_ttl, AccessAppliedObservation,
    AccessPolicyRef, AccessRequestIndex, AccessUpdateReceipt, AccessUpdateState, EnvironmentAccess,
    EnvironmentAccessRequest, PolicyDefinition, MAX_POLICY_REFS,
};
use adx_core::valid_runtime_id;
use adx_protocol::{
    auth::{tenant, Peers, Principal},
    control as pb, status,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tonic::{Request, Response, Status};

use super::CoordinatorRpc;

/// Upper bound of the bounded wait on one access update, in seconds
/// (decision 3-A).
pub const MAX_ACCESS_WAIT_SECONDS: u32 = 120;
/// Poll period of the access-update wait loop: short re-reads inside the
/// coordinator, no pub/sub (decision 3-B).
const ACCESS_WAIT_POLL: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub struct AccessControlRpc {
    session: Session,
    peers: Peers,
    /// Coordinator state handle: grant-time environment lookup and memory
    /// synchronization.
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

/// Bounded, printable reason context for receipts; never carries secrets.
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
/// same content returns the original receipt; any drift is rejected.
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

/// Stream lease carried by every frame: long enough to ride out heartbeat
/// jitter, never longer than three missed heartbeats.
fn access_lease(heartbeat_timeout: Duration) -> Duration {
    Duration::from_secs(60).max(3 * heartbeat_timeout)
}

/// Resolve one access node into the node-facing configuration: policy
/// definitions pinned to exact published versions.
pub(super) async fn assemble_access_config(
    session: &Session,
    environment_id: &str,
    tenant_id: &str,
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
        removed: false,
        policies,
        bindings: Vec::new(),
    })
}

/// Resolve the start-time access attachment; `None` passes through for
/// unmanaged environments.
pub(super) async fn assemble_start_access(
    session: &Session,
    environment_id: &str,
    tenant_id: &str,
    access: Option<&EnvironmentAccess>,
) -> Result<Option<pb::AccessConfigEnvironment>, Status> {
    match access {
        Some(access) => assemble_access_config(session, environment_id, tenant_id, access)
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

    /// Load the receipt of one access operation and repair the two receipt
    /// gaps that can outlive a failed write: a missing revision-1 receipt of
    /// the current creation operation is recreated from the stored access
    /// node, and a non-terminal receipt of a superseded operation is marked
    /// superseded once a newer operation owns the environment. A missing
    /// receipt of an older operation stays missing.
    async fn receipt_for_operation(
        &self,
        tenant_id: &str,
        environment_id: &str,
        operation_id: &str,
        access: &EnvironmentAccess,
    ) -> Result<Option<AccessUpdateReceipt>, Status> {
        let mut receipt = self
            .session
            .access_update_receipt(tenant_id, environment_id, operation_id)
            .await
            .map_err(status)?;
        if receipt.is_none() && operation_id == access.operation_id && access.revision == 1 {
            self.session
                .ensure_create_access_receipt(tenant_id, environment_id, access)
                .await
                .map_err(status)?;
            receipt = self
                .session
                .access_update_receipt(tenant_id, environment_id, operation_id)
                .await
                .map_err(status)?;
        }
        if let Some(current) = &receipt {
            if operation_id != access.operation_id && !current.state.terminal() {
                receipt = self
                    .session
                    .advance_access_receipt(
                        tenant_id,
                        environment_id,
                        operation_id,
                        AccessUpdateState::Superseded,
                        None,
                    )
                    .await
                    .map_err(status)?;
            }
        }
        Ok(receipt)
    }

    /// Shared grant/revoke pipeline following the requirement's order:
    /// tenant ruling, creation anchoring, managed state, scope and artifact
    /// checks, request-id idempotency, revision agreement, one atomic write.
    async fn change_access(
        &self,
        input: &AccessChangeInput,
        grant: bool,
    ) -> std::result::Result<Response<pb::AccessUpdateResponse>, Status> {
        let kind: &'static str = if grant { "grant" } else { "revoke" };
        let stored = self.load_access_environment(&input.environment_id).await?;
        let tenant_id = stored.spec.tenant_id.clone();

        // Ruling: the API Server forwards the business identity; owners and
        // platform administrators may operate access of this environment.
        tenant(input.caller.as_ref(), &tenant_id)?;

        // Anchor: the change is bound to the lifetime the caller had in mind,
        // so a recreated same-name environment cannot be mutated by stale
        // calls.
        if stored
            .creation
            .as_ref()
            .is_none_or(|creation| creation.request_id != input.creation_request_id)
        {
            return Err(Status::not_found(
                "environment identity anchor does not match the creation request",
            ));
        }
        let Some(access) = &stored.access else {
            return Err(Status::failed_precondition(
                "environment is not access-managed",
            ));
        };

        if grant {
            // Request scope (2-B minimal): the tenant requests from its own
            // published artifacts only, and one environment binds a bounded
            // set of policy versions.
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

        // Idempotent replays: same request id with identical content returns
        // the accepted receipt without re-running the change. A revoke moves
        // this check ahead of its attachment probe so retries of an already
        // applied removal still find their receipt.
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
            .access_request_index(&tenant_id, &input.environment_id, &input.request_id)
            .await
            .map_err(status)?
        {
            if index.digest != digest {
                return Err(Status::invalid_argument(
                    "request ID already used with different content",
                ));
            }
            if let Some(receipt) = self
                .receipt_for_operation(
                    &tenant_id,
                    &input.environment_id,
                    &index.operation_id,
                    access,
                )
                .await?
            {
                return Ok(Response::new(pb::AccessUpdateResponse {
                    operation_id: receipt.operation_id,
                    desired_revision: receipt.desired_revision,
                    state: pb::AccessUpdateState::from(receipt.state) as i32,
                    idempotent: true,
                }));
            }
            // The receipt's bounded retention ended; the replay falls through
            // as a fresh change of the same content (decision 2-A).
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
            operation_id: input.request_id.clone(),
            applied: None,
        };
        let receipt = AccessUpdateReceipt {
            operation_id: input.request_id.clone(),
            request_id: input.request_id.clone(),
            environment_id: input.environment_id.clone(),
            desired_revision: next.revision,
            state: AccessUpdateState::Persisted,
            reason: if grant {
                None
            } else {
                sanitized_reason(input.reason.clone())
            },
            updated_at_unix_ms: now_unix_ms().map_err(status)?,
        };
        let index = AccessRequestIndex {
            operation_id: input.request_id.clone(),
            digest,
        };
        match self
            .session
            .apply_access_change(
                &input.environment_id,
                input.expected_revision,
                next.clone(),
                &receipt,
                &index,
            )
            .await
        {
            Ok(()) => {}
            Err(adx_core::Error::Conflict) => {
                return Err(Status::failed_precondition("stale access revision"));
            }
            Err(error) => return Err(status(error)),
        }

        // Mirror the durable node into the coordinator state so watchers and
        // read models see the change immediately.
        {
            let state = self.coordinator.0.state.lock().await;
            state
                .lifecycle
                .environments
                .update(&input.environment_id, |record| {
                    let Some(record) = record else { return };
                    Arc::make_mut(record).access = Some(next.clone());
                });
        }
        self.coordinator.0.changed.notify_waiters();

        // The previous operation's receipt can no longer be confirmed: mark it
        // superseded without touching terminal outcomes. A failed write is
        // retryable; the idempotent replay path heals it before answering.
        if access.operation_id != input.request_id {
            if let Err(error) = self
                .session
                .advance_access_receipt(
                    &tenant_id,
                    &input.environment_id,
                    &access.operation_id,
                    AccessUpdateState::Superseded,
                    None,
                )
                .await
            {
                return Err(Status::unavailable(format!(
                    "access change persisted; superseding the previous receipt failed: {error}"
                )));
            }
        }

        Ok(Response::new(pb::AccessUpdateResponse {
            operation_id: input.request_id.clone(),
            desired_revision: next.revision,
            state: pb::AccessUpdateState::Persisted as i32,
            idempotent: false,
        }))
    }

    /// Read model of one environment's access state (call 3). Managed
    /// environments answer with the expected configuration plus the last
    /// applied observation; every other case is a 404 that does not leak
    /// whether the environment exists.
    async fn get_environment_access_inner(
        &self,
        request: Request<pb::GetEnvironmentAccessRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentAccessView>, Status> {
        if self.peers.authenticate(&request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        let inner = request.into_inner();
        let stored = self.load_access_environment(&inner.environment_id).await?;
        tenant(inner.caller.as_ref(), &stored.spec.tenant_id)?;
        let Some(access) = stored.access else {
            return Err(Status::not_found("environment is not access-managed"));
        };
        let (applied_revision, state) = access.observed_summary();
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
            state: pb::AccessUpdateState::from(state) as i32,
            runtime_identity: access
                .applied
                .as_ref()
                .map(|observation| pb::RuntimeIdentity {
                    environment_id: inner.environment_id,
                    runtime_id: observation.runtime_id.clone(),
                    ownership_generation: observation.ownership_generation,
                }),
        };
        Ok(Response::new(view))
    }

    /// Read one change receipt with an optional bounded wait (call 3). The
    /// receipt belongs to (tenant, environment, operation); missing or expired
    /// receipts answer 404 without leaking existence. Terminal states return
    /// immediately; a bounded wait that expires returns the last observed
    /// state with `timed_out` set. The wait is a short-poll loop that holds no
    /// locks and writes nothing (decision 3-B).
    async fn get_access_update_inner(
        &self,
        request: Request<pb::GetAccessUpdateRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateObservation>, Status> {
        if self.peers.authenticate(&request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        let inner = request.into_inner();
        if inner.wait_seconds > MAX_ACCESS_WAIT_SECONDS {
            return Err(Status::invalid_argument(
                "waitSeconds must be between 0 and 120",
            ));
        }
        validate_access_request_id(&inner.operation_id).map_err(status)?;
        let stored = self.load_access_environment(&inner.environment_id).await?;
        let tenant_id = stored.spec.tenant_id.clone();
        tenant(inner.caller.as_ref(), &tenant_id)?;
        let Some(access) = stored.access.as_ref() else {
            return Err(Status::not_found("environment is not access-managed"));
        };
        let mut receipt = self
            .receipt_for_operation(
                &tenant_id,
                &inner.environment_id,
                &inner.operation_id,
                access,
            )
            .await?
            .ok_or_else(|| Status::not_found("access update not found"))?;
        if receipt.environment_id != inner.environment_id {
            // Key scoping already ties receipts to one environment; the
            // recheck keeps the answer honest against storage mistakes.
            return Err(Status::not_found("access update not found"));
        }
        if receipt.state == AccessUpdateState::Applying {
            self.coordinator.0.changed.notify_waiters();
        }
        let deadline = tokio::time::Instant::now()
            .checked_add(Duration::from_secs(u64::from(inner.wait_seconds)))
            .ok_or_else(|| Status::invalid_argument("waitSeconds is too large"))?;
        while !receipt.state.terminal() && tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::time::sleep(remaining.min(ACCESS_WAIT_POLL)).await;
            match self
                .session
                .access_update_receipt(&tenant_id, &inner.environment_id, &inner.operation_id)
                .await
                .map_err(status)?
            {
                Some(next) => receipt = next,
                // The receipt expired mid-wait; the change outcome is no
                // longer observable on this path.
                None => return Err(Status::not_found("access update not found")),
            }
            if receipt.state == AccessUpdateState::Applying {
                self.coordinator.0.changed.notify_waiters();
            }
        }
        let timed_out = !receipt.state.terminal();
        // Observation at answer time: one more environment read so the
        // answer reflects confirmations that landed during the wait.
        let stored = self.load_access_environment(&inner.environment_id).await?;
        let observation_access = stored.access.as_ref();
        let (applied_revision, _) = observation_access
            .map(|access| access.observed_summary())
            .unwrap_or((0, AccessUpdateState::Persisted));
        let observation = pb::AccessUpdateObservation {
            operation_id: receipt.operation_id,
            desired_revision: receipt.desired_revision,
            state: pb::AccessUpdateState::from(receipt.state) as i32,
            reason: receipt.reason,
            applied_revision,
            runtime_identity: observation_access.and_then(|access| {
                access
                    .applied
                    .as_ref()
                    .map(|observation| pb::RuntimeIdentity {
                        environment_id: inner.environment_id.clone(),
                        runtime_id: observation.runtime_id.clone(),
                        ownership_generation: observation.ownership_generation,
                    })
            }),
            timed_out,
        };
        Ok(Response::new(observation))
    }

    /// Stream this node's resolved access configuration (module M8). The
    /// authenticated node principal leases the stream on its live session;
    /// the first frame of each session carries every environment for the
    /// node, later frames carry only changes. A successfully sent frame
    /// advances its current-revision receipts from persisted to applying;
    /// RecordAccessApplied confirms the terminal outcome.
    async fn watch_access_config(
        &self,
        request: Request<pb::WatchAccessConfigRequest>,
    ) -> std::result::Result<
        Response<
            tokio_stream::wrappers::ReceiverStream<
                std::result::Result<pb::AccessConfigFrame, Status>,
            >,
        >,
        Status,
    > {
        let Principal::Node(node_id) = self.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("node principal required"));
        };
        let inner = request.into_inner();
        let session_id = inner.node_session_id;
        {
            let state = self.coordinator.0.state.lock().await;
            state.healthy().map_err(status)?;
            state
                .live_claimant(&node_id, &session_id, self.coordinator.0.heartbeat_timeout)
                .map_err(|_| Status::permission_denied("node session is not live"))?;
        }
        let mut closing = self.coordinator.0.closing.subscribe();
        if *closing.borrow() {
            return Err(Status::unavailable("Coordinator shutting down"));
        }
        let lease = access_lease(self.coordinator.0.heartbeat_timeout);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let service = self.clone();
        tokio::spawn(async move {
            let forward = async {
                let mut last_sent: BTreeMap<String, u64> = BTreeMap::new();
                // Environments whose last sent frame advanced their receipt
                // to applying: only these need reconciliation reads, so
                // settled environments are never queried again.
                let mut pending: BTreeMap<String, (String, u64, String)> = BTreeMap::new();
                loop {
                    let mut updates: Vec<(String, String, EnvironmentAccess)> = Vec::new();
                    {
                        let state = service.coordinator.0.state.lock().await;
                        let healthy = state.healthy().and_then(|()| {
                            state.live_claimant(
                                &node_id,
                                &session_id,
                                service.coordinator.0.heartbeat_timeout,
                            )
                        });
                        if healthy.is_err() {
                            break;
                        }
                        for entry in state.lifecycle.environments.snapshot().values() {
                            if entry.assignment.node_id == node_id {
                                if let Some(access) = &entry.access {
                                    updates.push((
                                        entry.spec.id.clone(),
                                        entry.spec.tenant_id.clone(),
                                        access.clone(),
                                    ));
                                }
                            }
                        }
                    }
                    let now = match now_unix_ms() {
                        Ok(now) => now,
                        Err(error) => {
                            let error = status(error);
                            // Without a clock the lease cannot be stated; the
                            // stream ends and the node resynchronizes later.
                            let _ = tx.send(Err(error)).await;
                            return;
                        }
                    };
                    let mut environments = Vec::with_capacity(updates.len());
                    let mut sent: BTreeMap<String, (String, u64, String)> = BTreeMap::new();
                    for (environment_id, tenant_id, access) in &updates {
                        if last_sent.get(environment_id) == Some(&access.revision) {
                            let Some((pending_tenant, pending_revision, pending_operation)) =
                                pending.get(environment_id)
                            else {
                                continue;
                            };
                            if *pending_revision != access.revision {
                                pending.remove(environment_id);
                                continue;
                            }
                            let reconcile = match service
                                .session
                                .access_update_receipt(
                                    pending_tenant,
                                    environment_id,
                                    pending_operation,
                                )
                                .await
                            {
                                Ok(Some(receipt)) => {
                                    receipt.state == AccessUpdateState::Applying
                                        && receipt.desired_revision == access.revision
                                }
                                Ok(None) => false,
                                Err(error) => {
                                    adx_observability::warn!(
                                        %error,
                                        environment_id = %environment_id,
                                        "access receipt reconciliation read failed"
                                    );
                                    continue;
                                }
                            };
                            if !reconcile {
                                pending.remove(environment_id);
                                continue;
                            }
                        }
                        match assemble_access_config(
                            &service.session,
                            environment_id,
                            tenant_id,
                            access,
                        )
                        .await
                        {
                            Ok(config) => environments.push(config),
                            Err(error) => {
                                // Resolution failed; the stream ends and the
                                // node resynchronizes on reconnect.
                                let _ = tx.send(Err(error)).await;
                                return;
                            }
                        }
                        sent.insert(
                            environment_id.clone(),
                            (
                                tenant_id.clone(),
                                access.revision,
                                access.operation_id.clone(),
                            ),
                        );
                    }
                    let mut removed = Vec::new();
                    for environment_id in last_sent.keys() {
                        if !updates.iter().any(|(id, _, _)| id == environment_id) {
                            environments.push(pb::AccessConfigEnvironment {
                                environment_id: environment_id.clone(),
                                access_revision: 0,
                                removed: true,
                                policies: Vec::new(),
                                bindings: Vec::new(),
                            });
                            removed.push(environment_id.clone());
                        }
                    }
                    let frame = pb::AccessConfigFrame {
                        session_valid_until_unix_ms: now.saturating_add(lease.as_millis() as u64),
                        environments,
                    };
                    if tx.send(Ok(frame)).await.is_err() {
                        break;
                    }
                    for (environment_id, (tenant_id, revision, operation_id)) in &sent {
                        match service
                            .session
                            .advance_access_receipt_for_revision(
                                tenant_id,
                                environment_id,
                                *revision,
                                operation_id,
                                AccessUpdateState::Applying,
                                None,
                            )
                            .await
                        {
                            Ok(Some(receipt))
                                if receipt.state == AccessUpdateState::Applying
                                    && receipt.desired_revision == *revision =>
                            {
                                pending.insert(
                                    environment_id.clone(),
                                    (tenant_id.clone(), *revision, operation_id.clone()),
                                );
                            }
                            Ok(_) => {
                                pending.remove(environment_id);
                            }
                            Err(error) => {
                                // A receipt that could not record the sent frame
                                // ends the stream; the node reconnects for a full
                                // frame and the current-revision guard retries.
                                let _ = tx.send(Err(status(error))).await;
                                return;
                            }
                        }
                    }
                    for environment_id in removed {
                        last_sent.remove(&environment_id);
                        pending.remove(&environment_id);
                    }
                    for (environment_id, (_, revision, _)) in sent {
                        last_sent.insert(environment_id, revision);
                    }
                    tokio::select! {
                        _ = tx.closed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => (),
                        _ = service.coordinator.0.changed.notified() => (),
                    }
                }
            };
            tokio::select! {
                _ = closing.wait_for(|value| *value) => {},
                _ = forward => {},
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }

    /// Execution-side confirmation of one access revision (module M8).
    /// Identity, session and revision guards reject stale or foreign reports
    /// silently; only authentication failures and malformed inputs surface
    /// as errors.
    async fn record_access_applied(
        &self,
        request: Request<pb::RecordAccessAppliedRequest>,
    ) -> std::result::Result<Response<pb::RecordAccessAppliedResponse>, Status> {
        let Principal::Node(node_id) = self.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("node principal required"));
        };
        let report = request.into_inner();
        // A report arriving on a session that is no longer live belongs to a
        // replaced runtime; its generation fence already settled the outcome.
        {
            let state = self.coordinator.0.state.lock().await;
            if state
                .live_claimant(
                    &node_id,
                    &report.node_session_id,
                    self.coordinator.0.heartbeat_timeout,
                )
                .is_err()
            {
                return Ok(Response::new(pb::RecordAccessAppliedResponse {}));
            }
        }
        let stored = match self.session.get(&report.environment_id).await {
            Ok(stored) => stored,
            Err(adx_core::Error::NotFound) => {
                // Deleted environments and memory-window creations have no
                // durable access node; late confirmations are ignored.
                return Ok(Response::new(pb::RecordAccessAppliedResponse {}));
            }
            Err(error) => return Err(status(error)),
        };
        if stored.assignment.node_id != node_id {
            return Err(Status::permission_denied(
                "environment is not assigned to this node",
            ));
        }
        if report.ownership_generation != stored.assignment.generation
            || report.desired_revision == 0
            || !valid_runtime_id(
                &stored.spec.id,
                stored.assignment.generation,
                &report.runtime_id,
            )
        {
            // A replaced generation or malformed identity has nothing left
            // to confirm for the current access state.
            return Ok(Response::new(pb::RecordAccessAppliedResponse {}));
        }
        let Some(access) = &stored.access else {
            return Ok(Response::new(pb::RecordAccessAppliedResponse {}));
        };
        if report.desired_revision != access.revision {
            // The report is for a superseded revision; the newer change owns
            // the outstanding receipt.
            return Ok(Response::new(pb::RecordAccessAppliedResponse {}));
        }
        let tenant_id = stored.spec.tenant_id.clone();
        let _ = self
            .receipt_for_operation(
                &tenant_id,
                &report.environment_id,
                &access.operation_id,
                access,
            )
            .await?;
        if report.applied {
            // Write the observation before the terminal receipt: a visible
            // Applied state must already carry its confirmation. A failed
            // step returns an error so the node's finite retry repeats the
            // idempotent observation and receipt advance.
            let observation = AccessAppliedObservation {
                revision: report.desired_revision,
                runtime_id: report.runtime_id.clone(),
                ownership_generation: report.ownership_generation,
                applied_at_unix_ms: now_unix_ms().map_err(status)?,
            };
            let recorded = self
                .session
                .record_access_observation(&report.environment_id, observation.clone())
                .await
                .map_err(status)?;
            if !recorded {
                // A newer revision replaced the access node while the report
                // was in flight; its receipt owns the outcome.
                return Ok(Response::new(pb::RecordAccessAppliedResponse {}));
            }
            self.session
                .advance_access_receipt_for_revision(
                    &tenant_id,
                    &report.environment_id,
                    report.desired_revision,
                    &access.operation_id,
                    AccessUpdateState::Applied,
                    None,
                )
                .await
                .map_err(status)?;
            {
                let state = self.coordinator.0.state.lock().await;
                state
                    .lifecycle
                    .environments
                    .update(&report.environment_id, |record| {
                        let Some(record) = record else { return };
                        let record = Arc::make_mut(record);
                        // Only the current revision's memory mirror gains the
                        // observation; a staler mirror waits for its own recovery.
                        if let Some(access) = record.access.as_mut() {
                            if access.revision == observation.revision {
                                access.applied = Some(observation);
                            }
                        }
                    });
            }
            self.coordinator.0.changed.notify_waiters();
        } else {
            self.session
                .advance_access_receipt_for_revision(
                    &tenant_id,
                    &report.environment_id,
                    report.desired_revision,
                    &access.operation_id,
                    AccessUpdateState::Failed,
                    sanitized_reason(report.reason.clone()),
                )
                .await
                .map_err(status)?;
        }
        Ok(Response::new(pb::RecordAccessAppliedResponse {}))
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
            reason: inner.reason,
        };
        self.change_access(&input, false).await
    }

    /// Access view of one environment (call 3 read model): the expected
    /// configuration plus the last applied observation.
    async fn get_environment_access(
        &self,
        request: Request<pb::GetEnvironmentAccessRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentAccessView>, Status> {
        self.get_environment_access_inner(request).await
    }

    /// Receipt status of one access change, optionally waiting up to
    /// `wait_seconds` for a terminal state.
    type WatchAccessConfigStream =
        tokio_stream::wrappers::ReceiverStream<std::result::Result<pb::AccessConfigFrame, Status>>;
    async fn watch_access_config(
        &self,
        request: Request<pb::WatchAccessConfigRequest>,
    ) -> std::result::Result<Response<Self::WatchAccessConfigStream>, Status> {
        self.watch_access_config(request).await
    }

    async fn record_access_applied(
        &self,
        request: Request<pb::RecordAccessAppliedRequest>,
    ) -> std::result::Result<Response<pb::RecordAccessAppliedResponse>, Status> {
        self.record_access_applied(request).await
    }

    async fn get_access_update(
        &self,
        request: Request<pb::GetAccessUpdateRequest>,
    ) -> std::result::Result<Response<pb::AccessUpdateObservation>, Status> {
        self.get_access_update_inner(request).await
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
