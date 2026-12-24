//! Access-control artifact endpoints. The API Server is a thin boundary: the
//! router authenticates the caller, this service shape-validates the payload,
//! forwards to the Coordinator over the internal RPC, and maps publish
//! outcomes to 201/200 responses. No business logic lives here.
use crate::clients::Clients;
use adx_core::access_control::{validate_access_request_id, PolicyDefinition};
use adx_observability::trace;
use adx_protocol::control as pb;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tonic::Status;

pub struct AccessService {
    clients: Arc<Clients>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct GrantInput {
    request_id: String,
    creation_request_id: String,
    expected_revision: u64,
    policy_ref: String,
    ttl_seconds: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RevokeInput {
    request_id: String,
    creation_request_id: String,
    expected_revision: u64,
    policy_ref: String,
    reason: Option<String>,
}

/// Parse and shape-check one policy payload. The HTTP wire form is the
/// shared policy model verbatim (the requirement doc's example); the
/// Coordinator repeats every validation before adjudication. Unsupported
/// but well-shaped paths answer 501: IPv6 host literals embed ':' and have
/// no supported runtime path, so they are rejected before generic shape
/// errors would turn them into 400s.
fn policy_definition(body: Value) -> Result<pb::PolicyDefinition, Status> {
    let definition: PolicyDefinition = serde_json::from_value(body)
        .map_err(|_| Status::invalid_argument("invalid policy definition"))?;
    for rule in &definition.rules {
        if rule.match_.host.contains(':') {
            return Err(Status::unimplemented("IPv6 HTTP hosts are unsupported"));
        }
    }
    definition
        .validate()
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    Ok(definition.into())
}

/// Receipt wire state names (call 2's five states; `unspecified` is never
/// produced by the Coordinator and only guards the enum conversion).
fn access_state_name(state: i32) -> &'static str {
    match pb::AccessUpdateState::try_from(state) {
        Ok(pb::AccessUpdateState::Persisted) => "persisted",
        Ok(pb::AccessUpdateState::Applying) => "applying",
        Ok(pb::AccessUpdateState::Applied) => "applied",
        Ok(pb::AccessUpdateState::Failed) => "failed",
        Ok(pb::AccessUpdateState::Superseded) => "superseded",
        _ => "unspecified",
    }
}

/// The grant/revoke response body is the receipt triple; the HTTP status
/// itself separates a fresh change (201) from an idempotent replay (200).
fn access_receipt(response: pb::AccessUpdateResponse) -> Value {
    json!({
        "operationId": response.operation_id,
        "desiredRevision": response.desired_revision,
        "state": access_state_name(response.state),
    })
}

/// Revoke accepts `id` (any attached version) or the exact `id@version`.
/// Zero is the wire's any-version marker.
fn revoke_policy_ref(input: &str) -> Result<(String, u64), Status> {
    if input.is_empty() {
        return Err(Status::invalid_argument("policyRef required"));
    }
    match input.split_once('@') {
        Some(_) => crate::contract::parse_policy_ref(input),
        None => Ok((input.to_string(), 0)),
    }
}

fn runtime_identity_json(identity: pb::RuntimeIdentity) -> Value {
    json!({
        "environmentId": identity.environment_id,
        "runtimeId": identity.runtime_id,
        "ownershipGeneration": identity.ownership_generation,
    })
}

/// Access view JSON (call 3): expected and observed sides in one object.
/// Absent optionals answer null per the contract.
fn access_view(view: pb::EnvironmentAccessView) -> Value {
    json!({
        "environmentId": view.environment_id,
        "creationRequestId": view.creation_request_id,
        "revision": view.revision,
        "policyRefs": view
            .policy_refs
            .iter()
            .map(|reference| json!({
                "id": reference.id,
                "version": reference.version,
                "expiresAtUnixMs": reference.expires_at_unix_ms,
            }))
            .collect::<Vec<_>>(),
        "appliedRevision": view.applied_revision,
        "state": access_state_name(view.state),
        "runtimeIdentity": view.runtime_identity.map(runtime_identity_json),
    })
}

/// Receipt observation JSON of the updates endpoint (call 3).
fn access_observation(observation: pb::AccessUpdateObservation) -> Value {
    json!({
        "operationId": observation.operation_id,
        "desiredRevision": observation.desired_revision,
        "state": access_state_name(observation.state),
        "reason": observation.reason,
        "appliedRevision": observation.applied_revision,
        "runtimeIdentity": observation.runtime_identity.map(runtime_identity_json),
        "timedOut": observation.timed_out,
    })
}

impl AccessService {
    pub fn new(clients: Arc<Clients>) -> Self {
        Self { clients }
    }

    /// Grant one published policy version to one environment. A fresh change
    /// answers 201 with the persisted receipt; an idempotent replay answers
    /// 200 with the original receipt's current state.
    pub async fn grant_access(
        &self,
        environment_id: &str,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let input: GrantInput = serde_json::from_value(body)
            .map_err(|_| Status::invalid_argument("invalid grant request"))?;
        validate_access_request_id(&input.request_id)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let (id, version) = crate::contract::parse_policy_ref(&input.policy_ref)?;
        let mut client = pb::access_control_service_client::AccessControlServiceClient::new(
            self.clients.coordinator().await?,
        );
        let response = self
            .clients
            .rpc(
                "apiserver.grant_access",
                client.grant_access(trace::inject(pb::GrantAccessRequest {
                    environment_id: environment_id.to_string(),
                    caller: Some(caller.clone()),
                    creation_request_id: input.creation_request_id,
                    request_id: input.request_id,
                    expected_revision: input.expected_revision,
                    policy_ref: Some(pb::PolicyVersionRef { id, version }),
                    ttl_seconds: input.ttl_seconds,
                })),
            )
            .await?;
        let status = if response.idempotent { 200 } else { 201 };
        Ok((status, access_receipt(response)))
    }

    /// Revoke one attached policy reference. `policyRef` may pin the exact
    /// version or name only the policy id; an idempotent replay answers 200.
    pub async fn revoke_access(
        &self,
        environment_id: &str,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let input: RevokeInput = serde_json::from_value(body)
            .map_err(|_| Status::invalid_argument("invalid revoke request"))?;
        validate_access_request_id(&input.request_id)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let (id, version) = revoke_policy_ref(&input.policy_ref)?;
        let mut client = pb::access_control_service_client::AccessControlServiceClient::new(
            self.clients.coordinator().await?,
        );
        let response = self
            .clients
            .rpc(
                "apiserver.revoke_access",
                client.revoke_access(trace::inject(pb::RevokeAccessRequest {
                    environment_id: environment_id.to_string(),
                    caller: Some(caller.clone()),
                    creation_request_id: input.creation_request_id,
                    request_id: input.request_id,
                    expected_revision: input.expected_revision,
                    policy_ref: Some(pb::PolicyVersionRef { id, version }),
                    reason: input.reason,
                })),
            )
            .await?;
        let status = if response.idempotent { 200 } else { 201 };
        Ok((status, access_receipt(response)))
    }

    /// Access view of one environment (call 3): the expected configuration
    /// and the last applied observation, answered in one read.
    pub async fn environment_access(
        &self,
        environment_id: &str,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let mut client = pb::access_control_service_client::AccessControlServiceClient::new(
            self.clients.coordinator().await?,
        );
        let view = self
            .clients
            .rpc(
                "apiserver.get_environment_access",
                client.get_environment_access(trace::inject(pb::GetEnvironmentAccessRequest {
                    environment_id: environment_id.to_string(),
                    caller: Some(caller.clone()),
                })),
            )
            .await?;
        Ok((200, access_view(view)))
    }

    /// Receipt status of one access change with a bounded server-side wait
    /// (call 3). The internal RPC deadline covers the full wait plus the
    /// normal control-plane margin; `wait_seconds` is 0..=120 and is
    /// validated again by the Coordinator.
    pub async fn access_update(
        &self,
        environment_id: &str,
        operation_id: &str,
        wait_seconds: u32,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let mut client = pb::access_control_service_client::AccessControlServiceClient::new(
            self.clients.coordinator().await?,
        );
        let budget = self
            .clients
            .config
            .timeout()
            .checked_add(Duration::from_secs(u64::from(wait_seconds)))
            .ok_or_else(|| Status::invalid_argument("waitSeconds is too large"))?;
        let observation = self
            .clients
            .rpc_with_timeout(
                "apiserver.get_access_update",
                budget,
                client.get_access_update(trace::inject(pb::GetAccessUpdateRequest {
                    environment_id: environment_id.to_string(),
                    caller: Some(caller.clone()),
                    operation_id: operation_id.to_string(),
                    wait_seconds,
                })),
            )
            .await?;
        Ok((200, access_observation(observation)))
    }

    /// Publish one policy version. A replay of the identical latest
    /// definition is a 200 with the existing version; a new version is a
    /// 201. Both failures and replays are safe to retry unchanged.
    pub async fn publish_policy(
        &self,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let definition = policy_definition(body)?;
        let mut client = pb::access_control_service_client::AccessControlServiceClient::new(
            self.clients.coordinator().await?,
        );
        let response = self
            .clients
            .rpc(
                "apiserver.publish_policy",
                client.publish_policy(trace::inject(pb::PublishPolicyRequest {
                    caller: Some(caller.clone()),
                    definition: Some(definition),
                })),
            )
            .await?;
        let status = if response.idempotent { 200 } else { 201 };
        Ok((
            status,
            json!({
                "id": response.id,
                "version": response.version,
            }),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn policy_examples_pass_the_shape_gate() {
        let definition = policy_definition(serde_json::json!({
            "id": "code-pr",
            "rules": [{
                "id": "create-pr",
                "match": {
                    "scheme": "http", "host": "code.example.com", "port": 80,
                    "method": "POST", "pathExact": "/repos/demo/app/pulls"
                }
            }]
        }))
        .unwrap();
        let rule = &definition.rules[0];
        let http = rule.r#match.as_ref().unwrap();
        assert_eq!(http.port, 80);
        assert_eq!(http.method.as_deref(), Some("POST"));
        assert!(rule.credential_binding_ref.is_none());
    }

    #[test]
    fn policy_shape_violations_answer_400() {
        for malformed in [
            // Unknown top-level field.
            serde_json::json!({
                "id": "code-pr", "extra": true,
                "rules": [{"id": "r", "match": {"scheme": "https", "host": "a.com", "port": 443}}]
            }),
            // Empty rule set.
            serde_json::json!({"id": "code-pr", "rules": []}),
            // Duplicated rule IDs.
            serde_json::json!({
                "id": "code-pr",
                "rules": [
                    {"id": "same", "match": {"scheme": "https", "host": "a.com", "port": 443}},
                    {"id": "same", "match": {"scheme": "https", "host": "b.com", "port": 443}}
                ]
            }),
            // Lowercase method verb.
            serde_json::json!({
                "id": "code-pr",
                "rules": [{"id": "r", "match": {"scheme": "https", "host": "a.com",
                             "port": 443, "method": "post"}}]
            }),
            // Zero port.
            serde_json::json!({
                "id": "code-pr",
                "rules": [{"id": "r", "match": {"scheme": "https", "host": "a.com",
                             "port": 0}}]
            }),
            // A match object from neither family.
            serde_json::json!({
                "id": "code-pr",
                "rules": [{"id": "r", "match": {"neither": true}}]
            }),
        ] {
            let error = policy_definition(malformed).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn ipv6_http_hosts_are_unsupported_paths() {
        let error = policy_definition(serde_json::json!({
            "id": "code-pr",
            "rules": [{"id": "r", "match": {"scheme": "https", "host": "::1",
                         "port": 443}}]
        }))
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
    }

    fn caller() -> pb::CallerContext {
        pb::CallerContext {
            tenant_id: "tenant".into(),
            administrator: false,
        }
    }

    #[test]
    fn grant_and_revoke_policy_refs_parse_the_compact_form() {
        assert_eq!(
            crate::contract::parse_policy_ref("code-pr@1").unwrap(),
            ("code-pr".into(), 1)
        );
        // Grants must pin an exact positive version.
        assert!(crate::contract::parse_policy_ref("code-pr").is_err());
        assert!(crate::contract::parse_policy_ref("code-pr@0").is_err());
        assert!(crate::contract::parse_policy_ref("code-pr@x").is_err());
        assert!(crate::contract::parse_policy_ref("@1").is_err());
        // Revokes accept the bare id as any attached version.
        assert_eq!(revoke_policy_ref("code-pr").unwrap(), ("code-pr".into(), 0));
        assert_eq!(
            revoke_policy_ref("code-pr@2").unwrap(),
            ("code-pr".into(), 2)
        );
        assert!(revoke_policy_ref("").is_err());
    }

    #[test]
    fn grant_and_revoke_inputs_reject_unknown_fields() {
        let body = json!({
            "requestId": "req-9c2", "creationRequestId": "cre-4a1",
            "expectedRevision": 2, "policyRef": "code-pr@1", "ttlSeconds": 3600,
            "extra": true,
        });
        assert!(serde_json::from_value::<GrantInput>(body).is_err());
        let grant: GrantInput = serde_json::from_value(json!({
            "requestId": "req-9c2", "creationRequestId": "cre-4a1",
            "expectedRevision": 2, "policyRef": "code-pr@1",
        }))
        .unwrap();
        assert_eq!(grant.ttl_seconds, None);
        let revoke: RevokeInput = serde_json::from_value(json!({
            "requestId": "req-9c3", "creationRequestId": "cre-4a1",
            "expectedRevision": 3, "policyRef": "code-pr", "reason": "rotated",
        }))
        .unwrap();
        assert_eq!(revoke.reason.as_deref(), Some("rotated"));
    }

    #[test]
    fn access_receipts_report_every_state_with_the_contract_names() {
        let receipt = |state: pb::AccessUpdateState| {
            access_receipt(pb::AccessUpdateResponse {
                operation_id: "op-07".into(),
                desired_revision: 3,
                state: state as i32,
                idempotent: false,
            })
        };
        for (state, name) in [
            (pb::AccessUpdateState::Persisted, "persisted"),
            (pb::AccessUpdateState::Applying, "applying"),
            (pb::AccessUpdateState::Applied, "applied"),
            (pb::AccessUpdateState::Failed, "failed"),
            (pb::AccessUpdateState::Superseded, "superseded"),
        ] {
            let receipt = receipt(state);
            assert_eq!(receipt["state"], name);
            assert_eq!(receipt["operationId"], "op-07");
            assert_eq!(receipt["desiredRevision"], 3);
        }
    }

    #[test]
    fn create_bodies_carry_the_access_node_or_stay_unmanaged() {
        let mut body = json!({
            "name": "worker",
            "rootfs": {"type": "image", "imageurl": "image"},
        });
        let unmanaged = crate::contract::create_spec(body.clone(), &caller()).unwrap();
        assert!(unmanaged.policy_access.is_none());
        body["policyAccess"] = json!({"policyRefs": [
            {"policyRef": "model-access@1"},
            {"policyRef": "code-pr@1", "ttlSeconds": 3600},
        ]});
        let managed = crate::contract::create_spec(body.clone(), &caller()).unwrap();
        let access = managed.policy_access.unwrap();
        assert_eq!(access.policy_refs.len(), 2);
        assert_eq!(access.policy_refs[0].id, "model-access");
        assert_eq!(access.policy_refs[1].ttl_seconds, Some(3600));
        // An empty policyRefs list is a valid managed default-deny environment.
        body["policyAccess"] = json!({"policyRefs": []});
        let default_deny = crate::contract::create_spec(body.clone(), &caller()).unwrap();
        assert!(default_deny.policy_access.unwrap().policy_refs.is_empty());
        // Malformed references and unknown fields answer 400 before any RPC.
        body["policyAccess"] = json!({"policyRefs": [{"policyRef": "code-pr"}]});
        assert_eq!(
            crate::contract::create_spec(body.clone(), &caller())
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        body["policyAccess"] = json!({"policyRefs": [], "extra": true});
        assert!(crate::contract::create_spec(body, &caller()).is_err());
    }

    #[test]
    fn access_views_answer_expected_and_observed_sides() {
        let view = pb::EnvironmentAccessView {
            environment_id: "environment-1".into(),
            creation_request_id: "create-1".into(),
            revision: 2,
            policy_refs: vec![pb::AccessPolicyRef {
                id: "model-access".into(),
                version: 1,
                expires_at_unix_ms: Some(1_763_000_000_000),
            }],
            applied_revision: 0,
            state: pb::AccessUpdateState::Persisted as i32,
            runtime_identity: None,
        };
        let value = access_view(view.clone());
        assert_eq!(value["environmentId"], "environment-1");
        assert_eq!(value["creationRequestId"], "create-1");
        assert_eq!(value["revision"], 2);
        assert_eq!(value["policyRefs"][0]["id"], "model-access");
        assert_eq!(value["policyRefs"][0]["version"], 1);
        assert_eq!(
            value["policyRefs"][0]["expiresAtUnixMs"],
            1_763_000_000_000i64
        );
        assert_eq!(value["appliedRevision"], 0);
        assert_eq!(value["state"], "persisted");
        assert!(value["runtimeIdentity"].is_null());

        let observed = access_view(pb::EnvironmentAccessView {
            applied_revision: 2,
            state: pb::AccessUpdateState::Applied as i32,
            runtime_identity: Some(pb::RuntimeIdentity {
                environment_id: "environment-1".into(),
                runtime_id: "runtime-1".into(),
                ownership_generation: 3,
            }),
            ..view
        });
        assert_eq!(observed["state"], "applied");
        assert_eq!(observed["appliedRevision"], 2);
        assert_eq!(observed["runtimeIdentity"]["runtimeId"], "runtime-1");
        assert_eq!(observed["runtimeIdentity"]["ownershipGeneration"], 3);
        assert_eq!(
            observed["runtimeIdentity"]["environmentId"],
            "environment-1"
        );
    }

    #[test]
    fn access_observations_answer_receipt_and_answer_time_state() {
        let observation = pb::AccessUpdateObservation {
            operation_id: "access-grant-1".into(),
            desired_revision: 2,
            state: pb::AccessUpdateState::Failed as i32,
            reason: Some("fence refused".into()),
            applied_revision: 1,
            runtime_identity: Some(pb::RuntimeIdentity {
                environment_id: "environment-1".into(),
                runtime_id: "runtime-1".into(),
                ownership_generation: 1,
            }),
            timed_out: false,
        };
        let value = access_observation(observation);
        assert_eq!(value["operationId"], "access-grant-1");
        assert_eq!(value["desiredRevision"], 2);
        assert_eq!(value["state"], "failed");
        assert_eq!(value["reason"], "fence refused");
        assert_eq!(value["appliedRevision"], 1);
        assert_eq!(value["runtimeIdentity"]["runtimeId"], "runtime-1");
        assert!(!value["timedOut"].as_bool().unwrap());

        // Absent optionals answer null; a bounded wait that expired stays
        // honest about being non-terminal.
        let waiting = access_observation(pb::AccessUpdateObservation {
            operation_id: "access-grant-2".into(),
            desired_revision: 3,
            state: pb::AccessUpdateState::Persisted as i32,
            reason: None,
            applied_revision: 0,
            runtime_identity: None,
            timed_out: true,
        });
        assert!(waiting["reason"].is_null());
        assert!(waiting["runtimeIdentity"].is_null());
        assert!(waiting["timedOut"].as_bool().unwrap());
    }
}
