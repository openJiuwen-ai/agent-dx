//! Shared access-control data models and error semantics (Egress
//! requirement, module M1).
//!
//! This module is the vocabulary every access-control participant speaks.
//! The Coordinator publishes and stores these shapes, the resolved frame
//! payload crosses to the nodes, and the runtime answers in the same error
//! taxonomy. It is pure data with validation: no IO, no clock (lifetimes
//! are carried as timestamps and judged by the caller), no secret values
//! (references only). Integration points live elsewhere: the environment
//! spec attachment, the wire (proto) mapping and the credential-provider
//! behavior consume these types without redefining them.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

/// Artifact naming rule shared by every access-control artifact family:
/// lowercase letters, digits and hyphens, 1..64 characters.
/// Capability advertised by a Coordinator that understands the policy-based
/// access control stack (`policy_access` create field, watch frames and
/// receipts). Older Coordinators ignore the field and must be refused.
pub const EGRESS_POLICY_ACCESS_CAPABILITY_V1: &str = "egress-policy-access-v1";
pub const MAX_RULES: usize = 100;
pub const MAX_PATH_BYTES: usize = 1024;
pub const MAX_HOST_BYTES: usize = 253;
pub const METHODS: [&str; 7] = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"];
/// Environment identifiers stay opaque to this domain; the bound matches the
/// readable runtime-id budget (`checkpoint::MAX_RUNTIME_ID_BYTES`) that
/// already embeds them.
pub const MAX_ENVIRONMENT_ID_BYTES: usize = 240;

pub fn validate_artifact_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(Error::Invalid(
            "artifact ID must be 1..64 lowercase letters, digits or hyphens".into(),
        ));
    }
    Ok(())
}

/// Compile-time built-in runtime traffic monitors (Egress requirement,
/// module M13). Single source for both consumers: the node-side monitor
/// registry registers them on every node without deployment config, and
/// the publish-time reference check accepts policies binding these names
/// without cluster registration. Extending the list is a compile-time
/// change: implement the in-process monitor contract and add one entry.
pub const BUILTIN_MONITORS: &[&str] = &["byte_budget", "byte_rate", "duration", "token_budget"];

/// Monitor-name shape shared by the node-side registry and policy
/// bindings: lowercase letters, digits, `-` and `_`, 1..64 characters
/// (module M13).
pub fn validate_monitor_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(Error::Invalid(
            "monitor name must be 1..64 lowercase letters, digits, hyphens or underscores".into(),
        ));
    }
    Ok(())
}

/// Upper bound on monitor bindings carried by one rule (module M13).
pub const MAX_MONITORS_PER_RULE: usize = 8;
/// Upper bound on one monitor binding's serialized configuration (module M13).
pub const MAX_MONITOR_CONFIG_BYTES: usize = 64 * 1024;

/// One runtime traffic monitor bound to a rule (module M13): the monitor
/// name — a compile-time built-in or a cluster-registered remote monitor —
/// plus the binding's configuration object. The configuration is opaque to
/// access control: its meaning is defined by the named monitor, and remote
/// monitors receive it verbatim. Only the HTTP rule family may bind
/// monitors; the shape is checked by [`MonitorBinding::validate`], the
/// name's registration by the Coordinator's publish-time reference check.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MonitorBinding {
    pub name: String,
    #[serde(default)]
    pub config: serde_json::Value,
}

impl MonitorBinding {
    /// Binding-shape validation applied at every trust boundary: the name
    /// follows the monitor-name shape and the configuration is a JSON
    /// object bounded in serialized size. Registration of the name is a
    /// separate publish-time concern, not part of this check.
    pub fn validate(&self) -> Result<()> {
        validate_monitor_name(&self.name)?;
        if !self.config.is_object() {
            return Err(Error::Invalid(
                "monitor binding config must be a JSON object".into(),
            ));
        }
        if self
            .config_size_bytes()
            .is_none_or(|size| size > MAX_MONITOR_CONFIG_BYTES)
        {
            return Err(Error::Invalid(
                "monitor binding config must serialize to at most 64 KiB".into(),
            ));
        }
        Ok(())
    }

    /// Serialized size of the configuration; `None` when serialization
    /// fails, which the caller treats as oversized (reject).
    fn config_size_bytes(&self) -> Option<usize> {
        serde_json::to_vec(&self.config)
            .ok()
            .map(|bytes| bytes.len())
    }
}

fn bounded_token(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

/// The requirement's minimal error classification, shared by both planes.
/// Control-plane write paths raise `STALE_REVISION` (revision conflicts) and
/// `NOT_READY` (change not yet effective); the runtime raises
/// `INVALID_ARGUMENT` (malformed input or configuration),
/// `PERMISSION_DENIED` (no rule authorizes), `CREDENTIAL_UNAVAILABLE`
/// (credential read failed at dispatch) and `UNSUPPORTED` (backend lacks the
/// capability). Failures carry a relatable request/operation id and never
/// echo secret content.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AccessErrorCode {
    InvalidArgument,
    PermissionDenied,
    StaleRevision,
    NotReady,
    CredentialUnavailable,
    Unsupported,
}

impl AccessErrorCode {
    /// Wire name matching the requirement contract.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::StaleRevision => "STALE_REVISION",
            Self::NotReady => "NOT_READY",
            Self::CredentialUnavailable => "CREDENTIAL_UNAVAILABLE",
            Self::Unsupported => "UNSUPPORTED",
        }
    }
}

// ===== Policy artifacts =====

/// Versioned reference to a credential-binding artifact of the same tenant.
/// Policies pin exact versions: a rule never floats on a mutable binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialBindingRef {
    pub id: String,
    pub version: u64,
}

/// One rule's match dimension: an HTTP target. The wire form is the plain
/// `scheme`/`host`/`port` object of the requirement doc's policy example;
/// `method` and `path_exact` only
/// narrow; scheme, host and port form the credential-target boundary
/// checked at publish time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpMatch {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_exact: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyRule {
    pub id: String,
    #[serde(rename = "match")]
    pub match_: HttpMatch,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_binding_ref: Option<CredentialBindingRef>,
    /// Runtime monitors bound to this rule (module M13). Empty on rules that
    /// forward unmonitored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub monitors: Vec<MonitorBinding>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyDefinition {
    pub id: String,
    pub rules: Vec<PolicyRule>,
}

impl PolicyDefinition {
    /// Publish-shape validation, applied at every trust boundary.
    pub fn validate(&self) -> Result<()> {
        validate_artifact_id(&self.id)?;
        if self.rules.is_empty() || self.rules.len() > MAX_RULES {
            return Err(Error::Invalid("policy must carry 1..100 rules".into()));
        }
        let mut seen_rule_ids = std::collections::BTreeSet::new();
        for rule in &self.rules {
            if !bounded_token(&rule.id, 64)
                || !rule
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(Error::Invalid(
                    "rule ID must be 1..64 lowercase letters, digits or hyphens".into(),
                ));
            }
            if !seen_rule_ids.insert(rule.id.clone()) {
                return Err(Error::Invalid(format!(
                    "rule ID duplicated within the policy: {}",
                    rule.id
                )));
            }
            validate_http_match(&rule.match_)?;
            if rule.monitors.len() > MAX_MONITORS_PER_RULE {
                return Err(Error::Invalid(format!(
                    "rule {} may bind at most {MAX_MONITORS_PER_RULE} monitors",
                    rule.id
                )));
            }
            for binding in &rule.monitors {
                binding.validate()?;
            }
            if let Some(reference) = &rule.credential_binding_ref {
                validate_artifact_id(&reference.id)?;
                if reference.version == 0 {
                    return Err(Error::Invalid(
                        "credential binding version must be 1 or greater".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

fn validate_http_match(http: &HttpMatch) -> Result<()> {
    if !matches!(http.scheme.as_str(), "http" | "https") {
        return Err(Error::Invalid("target scheme must be http or https".into()));
    }
    validate_host(&http.host)?;
    if http.port == 0 {
        return Err(Error::Invalid("target port must be 1..65535".into()));
    }
    if let Some(method) = &http.method {
        if !METHODS.contains(&method.as_str()) {
            return Err(Error::Invalid(
                "method must be an uppercase HTTP verb".into(),
            ));
        }
    }
    if let Some(path) = &http.path_exact {
        if !path.starts_with('/')
            || path.len() > MAX_PATH_BYTES
            || !path.bytes().all(|b| (0x20..=0x7e).contains(&b))
        {
            return Err(Error::Invalid(
                "pathExact must start with / and stay within 1024 printable bytes".into(),
            ));
        }
    }
    Ok(())
}

/// Hostnames accept exact names, IPv4 literals and left-anchored wildcards.
/// IPv6 literals embed ':' and are rejected everywhere: the runtime paths that
/// would carry them are unsupported by design.
fn validate_host(host: &str) -> Result<()> {
    if !bounded_token(host, MAX_HOST_BYTES) || host.contains(':') {
        return Err(Error::Invalid(
            "host must be 1..253 printable characters without IPv6 literals".into(),
        ));
    }
    if let Some(rest) = host.strip_prefix("*.") {
        if rest.is_empty() {
            return Err(Error::Invalid("wildcard host must name a domain".into()));
        }
    }
    Ok(())
}

/// Decision 1-A: a rule's host must stay within the referenced binding's
/// target host. Equality always passes; a wildcard target admits itself and
/// every name ending with its own suffix.
pub fn host_subset(match_host: &str, target_host: &str) -> bool {
    if match_host == target_host {
        return true;
    }
    let Some(base) = target_host.strip_prefix("*.") else {
        return false;
    };
    match_host.ends_with(&format!(".{base}"))
}

/// Decision 1-B: two rules of one policy conflict when their full match
/// dimensions are identical but they reference different bindings.
pub fn conflicting_injections(rules: &[PolicyRule]) -> Option<String> {
    for (index, left) in rules.iter().enumerate() {
        for right in &rules[index + 1..] {
            if left.match_ == right.match_ {
                let left_ref = left.credential_binding_ref.clone();
                let right_ref = right.credential_binding_ref.clone();
                if left_ref != right_ref {
                    return Some(format!(
                        "rules {} and {} match identically but inject different bindings",
                        left.id, right.id
                    ));
                }
            }
        }
    }
    None
}

// ===== Credential-binding artifacts =====

/// Version selector: `"current"` follows the credential service's own
/// mutable latest version; any other token pins a fixed one.
pub const CURRENT_VERSION: &str = "current";

/// Reference to a secret stored by an external credential service.
/// `secret_id` is opaque to ADX; its structure is defined by the provider.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialRef {
    pub provider: String,
    pub secret_id: String,
    pub version: String,
}

/// Destination boundary the credential may be used on at egress time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EgressTarget {
    pub scheme: String,
    pub host: String,
    pub port: u16,
}

/// Injection location for a credential binding. Never carries a secret value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialInject {
    pub header: String,
    pub scheme: String,
}

/// Publishable credential-binding definition: pure metadata binding one
/// credential reference to one egress target and injection location.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialBindingDefinition {
    pub id: String,
    pub credential_ref: CredentialRef,
    pub target: EgressTarget,
    pub inject: CredentialInject,
}

impl CredentialBindingDefinition {
    /// Publish-shape validation, applied at every trust boundary so malformed
    /// definitions never reach adjudication.
    pub fn validate(&self) -> Result<()> {
        validate_artifact_id(&self.id)?;
        if !bounded_token(&self.credential_ref.provider, 64) {
            return Err(Error::Invalid("credential provider name is invalid".into()));
        }
        if !bounded_token(&self.credential_ref.secret_id, 256) {
            return Err(Error::Invalid(
                "secret ID must be 1..256 printable characters".into(),
            ));
        }
        if !bounded_token(&self.credential_ref.version, 128) {
            return Err(Error::Invalid(
                "credential version must be 1..128 printable characters".into(),
            ));
        }
        if !matches!(self.target.scheme.as_str(), "http" | "https") {
            return Err(Error::Invalid("target scheme must be http or https".into()));
        }
        if !bounded_token(&self.target.host, MAX_HOST_BYTES) {
            return Err(Error::Invalid("target host is invalid".into()));
        }
        if self.target.port == 0 {
            return Err(Error::Invalid("target port must be 1..65535".into()));
        }
        if !bounded_token(&self.inject.header, 128) {
            return Err(Error::Invalid("inject header is invalid".into()));
        }
        if !bounded_token(&self.inject.scheme, 64) {
            return Err(Error::Invalid("inject scheme is invalid".into()));
        }
        Ok(())
    }
}

// ===== Environment-scoped access management =====

/// One environment attaches a bounded, reviewable set of policy versions.
pub const MAX_POLICY_REFS: usize = 16;
/// Platform-wide upper bound for grant lifetimes (decision 2-B, minimal form:
/// every tenant requests from its own published policies; template caps are
/// deferred to the agent layer).
pub const MAX_POLICY_TTL_SECONDS: u64 = 30 * 24 * 60 * 60;

/// Create-time policy attachment. The Coordinator resolves the exact
/// published version and converts `ttl_seconds` into an expiry timestamp.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessPolicyRequest {
    pub id: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
}

/// Create-time access input carried on the environment spec. Presence marks
/// the environment egress-managed even with an empty policy set; the runtime
/// default stays deny until resolved configuration is applied.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnvironmentAccessRequest {
    #[serde(default)]
    pub policy_refs: Vec<AccessPolicyRequest>,
}

impl EnvironmentAccessRequest {
    /// Shape validation only: tenant-scoped artifact existence is checked by
    /// the Coordinator at the trust boundary, where the store is reachable.
    pub fn validate(&self) -> Result<()> {
        if self.policy_refs.len() > MAX_POLICY_REFS {
            return Err(Error::Invalid(format!(
                "access may reference at most {MAX_POLICY_REFS} policies"
            )));
        }
        let mut seen = std::collections::BTreeSet::new();
        for reference in &self.policy_refs {
            validate_artifact_id(&reference.id)?;
            if !seen.insert(reference.id.clone()) {
                return Err(Error::Invalid(
                    "one environment binds at most one version per policy".into(),
                ));
            }
            if reference.version == 0 {
                return Err(Error::Invalid("policy version must be 1 or greater".into()));
            }
            validate_ttl(reference.ttl_seconds)?;
        }
        Ok(())
    }
}

/// One attached policy version with its resolved lifetime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessPolicyRef {
    pub id: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_unix_ms: Option<u64>,
}

/// Last execution-side confirmation observed by the Coordinator. Serves the
/// read model; the runtime remains the authority on its own state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessAppliedObservation {
    pub revision: u64,
    pub runtime_id: String,
    pub ownership_generation: u64,
    pub applied_at_unix_ms: u64,
}

/// Coordinator-owned access node embedded in the stored environment record.
/// `revision` advances on every accepted change; `operation_id` names the
/// change whose receipt is currently outstanding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnvironmentAccess {
    pub revision: u64,
    #[serde(default)]
    pub policy_refs: Vec<AccessPolicyRef>,
    pub operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied: Option<AccessAppliedObservation>,
}

impl EnvironmentAccess {
    /// Materialize the durable node from create-time input. Revision 1 is the
    /// first managed state; the create request id is the first operation id.
    /// The record write itself provides atomicity, so this conversion stays
    /// pure. A requeued create may have lost its request id to a Coordinator
    /// restart; only the bounded length is enforced here. Grant and revoke
    /// receipts carry the full request-id contract.
    pub fn initial(
        request: &EnvironmentAccessRequest,
        operation_id: &str,
        now_unix_ms: u64,
    ) -> Result<Self> {
        request.validate()?;
        validate_operation_id(operation_id)?;
        let mut policy_refs = Vec::with_capacity(request.policy_refs.len());
        for reference in &request.policy_refs {
            policy_refs.push(AccessPolicyRef {
                id: reference.id.clone(),
                version: reference.version,
                expires_at_unix_ms: expiry(reference.ttl_seconds, now_unix_ms)?,
            });
        }
        Ok(Self {
            revision: 1,
            policy_refs,
            operation_id: operation_id.to_string(),
            applied: None,
        })
    }

    /// Stored-shape validation, applied on every durable read.
    pub fn validate(&self) -> Result<()> {
        validate_operation_id(&self.operation_id)?;
        if self.revision == 0 {
            return Err(Error::Invalid(
                "access revision must be 1 or greater".into(),
            ));
        }
        if self.policy_refs.len() > MAX_POLICY_REFS {
            return Err(Error::Invalid(format!(
                "access may reference at most {MAX_POLICY_REFS} policies"
            )));
        }
        let mut seen = std::collections::BTreeSet::new();
        for reference in &self.policy_refs {
            validate_artifact_id(&reference.id)?;
            if reference.version == 0 {
                return Err(Error::Invalid("policy version must be 1 or greater".into()));
            }
            if !seen.insert(reference.id.clone()) {
                return Err(Error::Invalid(
                    "one environment binds at most one version per policy".into(),
                ));
            }
        }
        if let Some(applied) = &self.applied {
            if applied.revision > self.revision {
                return Err(Error::Invalid(
                    "applied observation cannot outrun the desired revision".into(),
                ));
            }
        }
        Ok(())
    }

    /// Read-model observation summary: the applied revision and the state
    /// derived from it — persisted before the first runtime report,
    /// applying while the observation trails the expected revision, applied
    /// once they match.
    pub fn observed_summary(&self) -> (u64, AccessUpdateState) {
        match &self.applied {
            None => (0, AccessUpdateState::Persisted),
            Some(observation) => (
                observation.revision,
                if observation.revision == self.revision {
                    AccessUpdateState::Applied
                } else {
                    AccessUpdateState::Applying
                },
            ),
        }
    }
}

/// Grant lifetimes are bounded seconds: absent means permanent until revoked.
pub fn validate_ttl(ttl_seconds: Option<u64>) -> Result<()> {
    if let Some(ttl) = ttl_seconds {
        if ttl == 0 || ttl > MAX_POLICY_TTL_SECONDS {
            return Err(Error::Invalid(format!(
                "ttlSeconds must be 1..{MAX_POLICY_TTL_SECONDS}"
            )));
        }
    }
    Ok(())
}

fn expiry(ttl_seconds: Option<u64>, now_unix_ms: u64) -> Result<Option<u64>> {
    validate_ttl(ttl_seconds)?;
    Ok(ttl_seconds.and_then(|ttl| now_unix_ms.checked_add(ttl.saturating_mul(1_000))))
}

/// Operation/request identifiers cross into storage keys, so they stay short
/// printable tokens (the create request-id contract).
pub fn validate_access_request_id(id: &str) -> Result<()> {
    if id.is_empty() || id.len() > 256 || !id.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err(Error::Invalid(
            "request ID must be 1..256 printable characters".into(),
        ));
    }
    Ok(())
}

/// Access-node operation ids only reference receipts; an empty id matches a
/// create whose request id was lost to a Coordinator restart.
fn validate_operation_id(id: &str) -> Result<()> {
    if id.len() > 256 {
        return Err(Error::Invalid("operation ID too long".into()));
    }
    Ok(())
}

/// Receipt lifecycle of one access change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccessUpdateState {
    Persisted,
    Applying,
    Applied,
    Failed,
    Superseded,
}

impl AccessUpdateState {
    /// Terminal receipts settle polling and trigger reconciliation stops;
    /// only `Failed` may still converge to `Applied` for the same revision,
    /// and a newer revision may supersede any receipt.
    pub fn terminal(self) -> bool {
        matches!(self, Self::Applied | Self::Failed | Self::Superseded)
    }

    /// Which states may advance into `self`. A same-revision failure later
    /// confirmed successful converges to `Applied`; an `Applied` receipt is
    /// never reverted to `Failed`; a newer revision supersedes the old one.
    pub fn accepts_from(self, from: AccessUpdateState) -> bool {
        match self {
            Self::Applying => from == Self::Persisted,
            Self::Applied => matches!(from, Self::Persisted | Self::Applying | Self::Failed),
            Self::Failed => matches!(from, Self::Persisted | Self::Applying),
            Self::Superseded => matches!(
                from,
                Self::Persisted | Self::Applying | Self::Failed | Self::Applied
            ),
            Self::Persisted => false,
        }
    }

    /// Wire name matching the requirement contract.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Persisted => "persisted",
            Self::Applying => "applying",
            Self::Applied => "applied",
            Self::Failed => "failed",
            Self::Superseded => "superseded",
        }
    }
}

/// One change receipt. `operation_id` equals the caller's request id, so an
/// idempotent retry returns the identical handle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessUpdateReceipt {
    pub operation_id: String,
    pub request_id: String,
    pub environment_id: String,
    pub desired_revision: u64,
    pub state: AccessUpdateState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub updated_at_unix_ms: u64,
}

/// Idempotency index entry: the request digest proving that a replayed
/// request id carries the same content as the accepted change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessRequestIndex {
    pub operation_id: String,
    pub digest: String,
}

// ===== Resolved frame payload carried to nodes =====

/// One attached policy version resolved for a node's local enforcement: the
/// exact definition travels with the reference so the node never reads the
/// artifact store.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedAccessPolicy {
    pub id: String,
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_unix_ms: Option<u64>,
    pub definition: PolicyDefinition,
}

impl ResolvedAccessPolicy {
    /// Shape validation for frame consumers.
    pub fn validate(&self) -> Result<()> {
        validate_artifact_id(&self.id)?;
        if self.version == 0 {
            return Err(Error::Invalid("policy version must be 1 or greater".into()));
        }
        self.definition.validate()?;
        if self.id != self.definition.id {
            return Err(Error::Invalid(
                "resolved policy id does not match its definition id".into(),
            ));
        }
        Ok(())
    }
}

/// One credential binding referenced by the attached policies, resolved for
/// the node's local enforcement and credential injection. The owning tenant
/// travels with the entry so shared-node credential leases are keyed by
/// `(tenant, id, version)` and never collide across tenants.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedCredentialBinding {
    pub tenant_id: String,
    pub id: String,
    pub version: u64,
    pub definition: CredentialBindingDefinition,
}

impl ResolvedCredentialBinding {
    /// Shape validation for frame consumers.
    pub fn validate(&self) -> Result<()> {
        if !crate::is_valid_tenant_id(&self.tenant_id) {
            return Err(Error::Invalid(
                "resolved credential binding tenant is invalid".into(),
            ));
        }
        validate_artifact_id(&self.id)?;
        if self.version == 0 {
            return Err(Error::Invalid(
                "credential binding version must be 1 or greater".into(),
            ));
        }
        self.definition.validate()?;
        if self.id != self.definition.id {
            return Err(Error::Invalid(
                "resolved credential binding id does not match its definition id".into(),
            ));
        }
        Ok(())
    }
}

/// Full resolved access configuration for one environment on one node. The
/// control plane materializes it from stored records; the node installs it as
/// one unit. `removed` is the tombstone marking an environment no longer
/// access-managed on that node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessConfigEnvironment {
    pub environment_id: String,
    pub access_revision: u64,
    #[serde(default)]
    pub removed: bool,
    #[serde(default)]
    pub policies: Vec<ResolvedAccessPolicy>,
    #[serde(default)]
    pub bindings: Vec<ResolvedCredentialBinding>,
}

impl AccessConfigEnvironment {
    /// Shape validation a frame consumer applies before installing: bound
    /// size, unique artifact ids, valid definitions, and referential
    /// self-consistency — every rule's credential-binding reference must
    /// resolve to a binding carried by the same frame, so a half-built frame
    /// fails closed at install instead of at dispatch.
    pub fn validate(&self) -> Result<()> {
        if !bounded_token(&self.environment_id, MAX_ENVIRONMENT_ID_BYTES) {
            return Err(Error::Invalid(
                "frame environment id must be 1..240 printable characters".into(),
            ));
        }
        if self.access_revision == 0 {
            return Err(Error::Invalid(
                "frame access revision must be 1 or greater".into(),
            ));
        }
        if self.policies.len() > MAX_POLICY_REFS {
            return Err(Error::Invalid(format!(
                "frame may carry at most {MAX_POLICY_REFS} policies"
            )));
        }
        let mut resolved: std::collections::BTreeSet<(String, u64)> =
            std::collections::BTreeSet::new();
        for binding in &self.bindings {
            binding.validate()?;
            if !resolved.insert((binding.id.clone(), binding.version)) {
                return Err(Error::Invalid(format!(
                    "frame carries credential binding {} twice",
                    binding.id
                )));
            }
        }
        let mut policy_ids = std::collections::BTreeSet::new();
        for policy in &self.policies {
            policy.validate()?;
            if !policy_ids.insert(policy.id.clone()) {
                return Err(Error::Invalid(format!(
                    "frame carries policy {} twice",
                    policy.id
                )));
            }
            for rule in &policy.definition.rules {
                if let Some(reference) = &rule.credential_binding_ref {
                    if !resolved.contains(&(reference.id.clone(), reference.version)) {
                        return Err(Error::Invalid(format!(
                            "rule {} references binding {}@{} absent from the frame",
                            rule.id, reference.id, reference.version
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn http_rule(id: &str, host: &str) -> PolicyRule {
        PolicyRule {
            id: id.into(),
            match_: HttpMatch {
                scheme: "https".into(),
                host: host.into(),
                port: 443,
                method: Some("POST".into()),
                path_exact: Some("/pulls".into()),
            },
            credential_binding_ref: Some(CredentialBindingRef {
                id: "cb-code-pr".into(),
                version: 1,
            }),
            monitors: Vec::new(),
        }
    }

    fn monitor_binding(name: &str, config: serde_json::Value) -> MonitorBinding {
        MonitorBinding {
            name: name.into(),
            config,
        }
    }

    fn definition(id: &str, rules: Vec<PolicyRule>) -> PolicyDefinition {
        PolicyDefinition {
            id: id.into(),
            rules,
        }
    }

    fn binding_definition() -> CredentialBindingDefinition {
        CredentialBindingDefinition {
            id: "cb-code-pr".into(),
            credential_ref: CredentialRef {
                provider: "demo".into(),
                secret_id: "team-demo/code-bot".into(),
                version: CURRENT_VERSION.into(),
            },
            target: EgressTarget {
                scheme: "https".into(),
                host: "code.example.com".into(),
                port: 443,
            },
            inject: CredentialInject {
                header: "Authorization".into(),
                scheme: "Bearer".into(),
            },
        }
    }

    fn resolved_policy(
        id: &str,
        version: u64,
        rules: Vec<PolicyRule>,
        expires: Option<u64>,
    ) -> ResolvedAccessPolicy {
        ResolvedAccessPolicy {
            id: id.into(),
            version,
            expires_at_unix_ms: expires,
            definition: definition(id, rules),
        }
    }

    fn frame(
        revision: u64,
        policies: Vec<ResolvedAccessPolicy>,
        bindings: Vec<ResolvedCredentialBinding>,
    ) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: revision,
            removed: false,
            policies,
            bindings,
        }
    }

    fn resolved_binding(id: &str, version: u64) -> ResolvedCredentialBinding {
        let mut definition = binding_definition();
        definition.id = id.into();
        ResolvedCredentialBinding {
            tenant_id: "tenant-a".into(),
            id: id.into(),
            version,
            definition,
        }
    }

    #[test]
    fn builtin_monitor_names_are_well_formed_and_unique() {
        for name in BUILTIN_MONITORS {
            assert!(validate_monitor_name(name).is_ok(), "{name}");
        }
        let mut sorted = BUILTIN_MONITORS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), BUILTIN_MONITORS.len());
    }

    #[test]
    fn monitor_name_shape_is_enforced() {
        assert!(validate_monitor_name("byte-budget_2").is_ok());
        assert!(validate_monitor_name(&"m".repeat(64)).is_ok());
        for name in [
            "",
            "Upper",
            "with space",
            "dot.name",
            "监控",
            &"m".repeat(65),
        ] {
            assert!(validate_monitor_name(name).is_err(), "{name:?}");
        }
    }

    #[test]
    fn valid_policies_pass() {
        let policy = definition("code-pr", vec![http_rule("create-pr", "code.example.com")]);
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn http_rules_bind_monitors_within_the_published_bounds() {
        let mut policy = definition("code-pr", vec![http_rule("create-pr", "code.example.com")]);
        policy.rules[0].monitors = vec![
            monitor_binding("byte_budget", serde_json::json!({"maxRequestBytes": 1024})),
            monitor_binding("duration", serde_json::json!({})),
        ];
        assert!(policy.validate().is_ok());

        let raw = r#"{
            "id": "code-pr",
            "rules": [{
                "id": "create-pr",
                "match": {
                    "scheme": "https", "host": "code.example.com", "port": 443,
                    "method": "POST", "pathExact": "/repos/demo/app/pulls"
                },
                "credentialBindingRef": {"id": "cb-code-pr", "version": 1},
                "monitors": [
                    {"name": "byte_budget", "config": {"maxRequestBytes": 1048576}},
                    {"name": "token_budget", "config": {"maxTokens": 4096}}
                ]
            }]
        }"#;
        let parsed: PolicyDefinition = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.rules[0].monitors.len(), 2);
        assert_eq!(parsed.rules[0].monitors[0].name, "byte_budget");
        assert!(parsed.validate().is_ok());

        // Rules without monitors serialize without the field.
        let plain = definition("code-pr", vec![http_rule("r", "a.example.com")]);
        let encoded = serde_json::to_string(&plain).unwrap();
        assert!(!encoded.contains("monitors"));
        let back: PolicyDefinition = serde_json::from_str(&encoded).unwrap();
        assert!(back.rules[0].monitors.is_empty());
    }

    #[test]
    fn policy_validate_rejects_malformed_monitor_binding() {
        let mut policy = definition("code-pr", vec![http_rule("r", "a.example.com")]);

        // Name shape.
        policy.rules[0].monitors = vec![monitor_binding("Not-A-Name", serde_json::json!({}))];
        assert!(policy.validate().is_err());

        // Config must be a JSON object: scalars, arrays and null are rejected.
        for config in [
            serde_json::json!("object"),
            serde_json::json!(7),
            serde_json::json!([1, 2]),
            serde_json::Value::Null,
        ] {
            policy.rules[0].monitors = vec![monitor_binding("byte_budget", config.clone())];
            assert!(policy.validate().is_err(), "{config}");
        }

        // Serialized config is bounded at 64 KiB.
        policy.rules[0].monitors = vec![monitor_binding(
            "byte_budget",
            serde_json::json!({"payload": "x".repeat(MAX_MONITOR_CONFIG_BYTES)}),
        )];
        assert!(policy.validate().is_err());

        // At most 8 bindings per rule; exactly 8 passes.
        policy.rules[0].monitors = (0..MAX_MONITORS_PER_RULE + 1)
            .map(|index| monitor_binding(&format!("m{index}"), serde_json::json!({})))
            .collect();
        assert!(policy.validate().is_err());
        policy.rules[0].monitors.pop();
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn shape_violations_are_rejected() {
        assert!(definition("CODE-PR", vec![http_rule("r", "a.example.com")])
            .validate()
            .is_err());
        assert!(definition("code-pr", vec![]).validate().is_err());
        let too_many = definition(
            "code-pr",
            vec![http_rule("r", "a.example.com"); MAX_RULES + 1],
        );
        assert!(too_many.validate().is_err());
        let duplicated = definition(
            "code-pr",
            vec![
                http_rule("same", "a.example.com"),
                http_rule("same", "b.example.com"),
            ],
        );
        assert!(duplicated.validate().is_err());
    }

    #[test]
    fn http_dimensions_are_validated() {
        let mut wrong_scheme = definition("code-pr", vec![http_rule("r", "a.example.com")]);
        wrong_scheme.rules[0].match_.scheme = "ftp".into();
        assert!(wrong_scheme.validate().is_err());

        let ipv6 = definition("code-pr", vec![http_rule("r", "::1")]);
        assert!(ipv6.validate().is_err());

        let mut lowercase_method = definition("code-pr", vec![http_rule("r", "a.example.com")]);
        lowercase_method.rules[0].match_.method = Some("post".into());
        assert!(lowercase_method.validate().is_err());

        let mut bad_path = definition("code-pr", vec![http_rule("r", "a.example.com")]);
        bad_path.rules[0].match_.path_exact = Some("no-slash".into());
        assert!(bad_path.validate().is_err());

        let mut zero_version = definition("code-pr", vec![http_rule("r", "a.example.com")]);
        zero_version.rules[0]
            .credential_binding_ref
            .as_mut()
            .unwrap()
            .version = 0;
        assert!(zero_version.validate().is_err());
    }

    #[test]
    fn host_subsets_follow_the_wildcard_rule() {
        assert!(host_subset("code.example.com", "code.example.com"));
        assert!(host_subset("*.example.com", "*.example.com"));
        assert!(host_subset("code.example.com", "*.example.com"));
        assert!(host_subset("*.sub.example.com", "*.example.com"));
        assert!(!host_subset("example.org", "*.example.com"));
        assert!(!host_subset("code.example.com", "other.example.com"));
        assert!(!host_subset(
            "evil.example.com.attacker.net",
            "*.example.com"
        ));
    }

    #[test]
    fn requirement_doc_example_parses_without_a_discriminator() {
        let raw = r#"{
            "id": "code-pr",
            "rules": [{
                "id": "create-pr",
                "match": {
                    "scheme": "https", "host": "code.example.com", "port": 443,
                    "method": "POST", "pathExact": "/repos/demo/app/pulls"
                },
                "credentialBindingRef": {"id": "cb-code-pr", "version": 1}
            }]
        }"#;
        let policy: PolicyDefinition = serde_json::from_str(raw).unwrap();
        assert_eq!(policy.id, "code-pr");
        assert!(policy.validate().is_ok());
        assert_eq!(policy.rules[0].match_.host, "code.example.com");

        let mut extended = serde_json::to_value(&policy).unwrap();
        extended["rules"][0]["match"]["extra"] = true.into();
        assert_eq!(
            serde_json::from_value::<PolicyDefinition>(extended).unwrap(),
            policy
        );
        // Anything other than an HTTP target is not a rule match.
        for raw in [
            r#"{"id": "p", "rules": [{"id": "r", "match": {"adapter": "x", "action": "b", "resource": "c"}}]}"#,
            r#"{"id": "p", "rules": [{"id": "r", "match": {"scheme": "https", "host": "a.com", "port": 443, "method": true}}]}"#,
            r#"{"id": "p", "rules": [{"id": "r", "match": {"scheme": "https", "host": "a.com"}}]}"#,
        ] {
            assert!(
                serde_json::from_str::<PolicyDefinition>(raw).is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn identical_matches_with_different_bindings_conflict() {
        let left = http_rule("a", "code.example.com");
        let mut right = http_rule("b", "code.example.com");
        right.credential_binding_ref = Some(CredentialBindingRef {
            id: "cb-other".into(),
            version: 3,
        });
        let policy = definition("code-pr", vec![left, right]);
        assert!(conflicting_injections(&policy.rules).is_some());

        let mut same_ref = http_rule("a", "code.example.com");
        same_ref.id = "b".into();
        let policy = definition(
            "code-pr",
            vec![http_rule("a", "code.example.com"), same_ref],
        );
        assert!(conflicting_injections(&policy.rules).is_none());

        let differing_path = PolicyRule {
            id: "b".into(),
            match_: HttpMatch {
                scheme: "https".into(),
                host: "code.example.com".into(),
                port: 443,
                method: Some("POST".into()),
                path_exact: Some("/other".into()),
            },
            credential_binding_ref: Some(CredentialBindingRef {
                id: "cb-other".into(),
                version: 1,
            }),
            monitors: Vec::new(),
        };
        let policy = definition(
            "code-pr",
            vec![http_rule("a", "code.example.com"), differing_path],
        );
        assert!(conflicting_injections(&policy.rules).is_none());
    }

    #[test]
    fn error_codes_cover_the_six_class_contract() {
        let all = [
            (AccessErrorCode::InvalidArgument, "INVALID_ARGUMENT"),
            (AccessErrorCode::PermissionDenied, "PERMISSION_DENIED"),
            (AccessErrorCode::StaleRevision, "STALE_REVISION"),
            (AccessErrorCode::NotReady, "NOT_READY"),
            (
                AccessErrorCode::CredentialUnavailable,
                "CREDENTIAL_UNAVAILABLE",
            ),
            (AccessErrorCode::Unsupported, "UNSUPPORTED"),
        ];
        for (code, name) in all {
            assert_eq!(code.as_str(), name);
            assert_eq!(
                serde_json::to_string(&code).unwrap(),
                format!("\"{name}\""),
                "the wire form is the requirement's code name"
            );
        }
    }

    #[test]
    fn binding_definitions_validate_shape() {
        assert!(binding_definition().validate().is_ok());

        let mut bad_provider = binding_definition();
        bad_provider.credential_ref.provider = "not a token".into();
        assert!(bad_provider.validate().is_err());

        let mut bad_secret = binding_definition();
        bad_secret.credential_ref.secret_id = String::new();
        assert!(bad_secret.validate().is_err());

        let mut bad_scheme = binding_definition();
        bad_scheme.target.scheme = "ftp".into();
        assert!(bad_scheme.validate().is_err());

        let mut bad_port = binding_definition();
        bad_port.target.port = 0;
        assert!(bad_port.validate().is_err());

        let mut bad_header = binding_definition();
        bad_header.inject.header = "Bad Header".into();
        assert!(bad_header.validate().is_err());

        // The requirement doc's binding example parses under these rules.
        let raw = r#"{
            "id": "cb-code-pr",
            "credentialRef": {"provider": "demo",
                              "secretId": "team-demo/code-bot",
                              "version": "current"},
            "target": {"scheme": "https", "host": "code.example.com", "port": 443},
            "inject": {"header": "Authorization", "scheme": "Bearer"}
        }"#;
        let parsed: CredentialBindingDefinition = serde_json::from_str(raw).unwrap();
        assert!(parsed.validate().is_ok());
    }

    fn access_request() -> EnvironmentAccessRequest {
        EnvironmentAccessRequest {
            policy_refs: vec![
                AccessPolicyRequest {
                    id: "code-pr".into(),
                    version: 2,
                    ttl_seconds: Some(3_600),
                },
                AccessPolicyRequest {
                    id: "artifact".into(),
                    version: 1,
                    ttl_seconds: None,
                },
            ],
        }
    }

    #[test]
    fn access_requests_validate_shape_and_bounds() {
        assert!(access_request().validate().is_ok());
        // An empty policy set is a valid managed default-deny environment.
        assert!(EnvironmentAccessRequest::default().validate().is_ok());

        let mut bad_version = access_request();
        bad_version.policy_refs[0].version = 0;
        assert!(bad_version.validate().is_err());

        let mut bad_id = access_request();
        bad_id.policy_refs[0].id = "Not-Valid".into();
        assert!(bad_id.validate().is_err());

        // One policy id may not appear more than once, even at different versions.
        let mut duplicate_id = access_request();
        duplicate_id.policy_refs[1].id = duplicate_id.policy_refs[0].id.clone();
        assert!(duplicate_id.validate().is_err());
        let mut duplicate_same = access_request();
        duplicate_same.policy_refs[1] = duplicate_same.policy_refs[0].clone();
        assert!(duplicate_same.validate().is_err());

        let mut over_cap = access_request();
        over_cap.policy_refs = vec![
            AccessPolicyRequest {
                id: "p".into(),
                version: 1,
                ttl_seconds: None
            };
            MAX_POLICY_REFS + 1
        ];
        assert!(over_cap.validate().is_err());

        let mut zero_ttl = access_request();
        zero_ttl.policy_refs[0].ttl_seconds = Some(0);
        assert!(zero_ttl.validate().is_err());

        let mut huge_ttl = access_request();
        huge_ttl.policy_refs[0].ttl_seconds = Some(MAX_POLICY_TTL_SECONDS + 1);
        assert!(huge_ttl.validate().is_err());
    }

    #[test]
    fn access_request_ids_must_be_printable_tokens() {
        assert!(validate_access_request_id("req-1").is_ok());
        assert!(validate_access_request_id("").is_err());
        assert!(validate_access_request_id(&"x".repeat(257)).is_err());
        assert!(validate_access_request_id("with space").is_err());
        assert!(validate_access_request_id("tab\there").is_err());
    }

    #[test]
    fn initial_access_materializes_revision_one() {
        let access = EnvironmentAccess::initial(&access_request(), "create-req-1", 1_000).unwrap();
        assert_eq!(access.revision, 1);
        assert_eq!(access.operation_id, "create-req-1");
        assert_eq!(access.policy_refs.len(), 2);
        // ttl converts to a millisecond expiry; absent stays permanent.
        assert_eq!(
            access.policy_refs[0].expires_at_unix_ms,
            Some(1_000 + 3_600_000)
        );
        assert_eq!(access.policy_refs[1].expires_at_unix_ms, None);
        assert!(access.validate().is_ok());

        // Operation ids tolerate restart-lost create ids; only length is bounded.
        assert!(EnvironmentAccess::initial(&access_request(), "", 1).is_ok());
        assert!(EnvironmentAccess::initial(&access_request(), &"x".repeat(257), 1).is_err());
    }

    #[test]
    fn stored_access_shapes_reject_duplicates_and_stale_observations() {
        let mut access = EnvironmentAccess::initial(&access_request(), "create-req-1", 1).unwrap();
        // One version per policy id per environment.
        access.policy_refs[1].id = access.policy_refs[0].id.clone();
        assert!(access.validate().is_err());

        let mut access = EnvironmentAccess::initial(&access_request(), "create-req-1", 1).unwrap();
        // Observations may lag but never outrun the desired revision.
        access.applied = Some(AccessAppliedObservation {
            revision: access.revision + 1,
            runtime_id: "rt".into(),
            ownership_generation: 1,
            applied_at_unix_ms: 2,
        });
        assert!(access.validate().is_err());
        access.applied.as_mut().unwrap().revision = 1;
        assert!(access.validate().is_ok());

        // The same invariant holds for an empty policy set.
        let mut access =
            EnvironmentAccess::initial(&EnvironmentAccessRequest::default(), "create-req-1", 1)
                .unwrap();
        access.applied = Some(AccessAppliedObservation {
            revision: access.revision + 1,
            runtime_id: "rt".into(),
            ownership_generation: 1,
            applied_at_unix_ms: 2,
        });
        assert!(access.validate().is_err());
        access.applied.as_mut().unwrap().revision = 1;
        assert!(access.validate().is_ok());
    }

    #[test]
    fn observed_summary_derives_the_read_model_state() {
        // No report yet: the floor observation of a persisted change.
        let access = EnvironmentAccess::initial(&access_request(), "create-req-1", 1).unwrap();
        assert_eq!(access.observed_summary(), (0, AccessUpdateState::Persisted));

        // A report for the current revision is applied.
        let mut access = EnvironmentAccess::initial(&access_request(), "create-req-1", 1).unwrap();
        access.applied = Some(AccessAppliedObservation {
            revision: access.revision,
            runtime_id: "rt".into(),
            ownership_generation: 1,
            applied_at_unix_ms: 2,
        });
        assert_eq!(
            access.observed_summary(),
            (access.revision, AccessUpdateState::Applied)
        );

        // A report trailing a newer change is applying, never ahead.
        let mut access = EnvironmentAccess::initial(&access_request(), "create-req-1", 1).unwrap();
        let observed = access.revision;
        access.revision += 1;
        access.applied = Some(AccessAppliedObservation {
            revision: observed,
            runtime_id: "rt".into(),
            ownership_generation: 1,
            applied_at_unix_ms: 2,
        });
        assert_eq!(
            access.observed_summary(),
            (observed, AccessUpdateState::Applying)
        );
    }

    #[test]
    fn access_json_uses_the_requirement_contract_names() {
        let raw = r#"{
            "revision": 1, "operationId": "create-req-1",
            "policyRefs": [{"id": "code-pr", "version": 2, "expiresAtUnixMs": 3601000}]
        }"#;
        let access: EnvironmentAccess = serde_json::from_str(raw).unwrap();
        let mut extended = serde_json::to_value(&access).unwrap();
        extended["future"] = true.into();
        extended["policyRefs"][0]["hint"] = 42.into();
        let reread: EnvironmentAccess = serde_json::from_value(extended).unwrap();
        assert_eq!(reread, access);
        let rewritten = serde_json::to_value(reread).unwrap();
        assert!(rewritten.get("future").is_none());
        assert!(rewritten["policyRefs"][0].get("hint").is_none());
        assert_eq!(access.policy_refs[0].id, "code-pr");
        assert!(access.validate().is_ok());

        let raw = r#"{
            "operationId": "req-9", "requestId": "req-9", "environmentId": "demo",
            "desiredRevision": 3, "state": "persisted", "updatedAtUnixMs": 10
        }"#;
        let receipt: AccessUpdateReceipt = serde_json::from_str(raw).unwrap();
        assert_eq!(receipt.state, AccessUpdateState::Persisted);
        assert!(
            serde_json::from_str::<AccessUpdateReceipt>(&raw.replace("persisted", "nonsense"))
                .is_err()
        );
    }

    #[test]
    fn receipt_states_converge_and_supersede() {
        use AccessUpdateState::*;
        assert!(!Persisted.terminal());
        assert!(!Applying.terminal());
        for state in [Applied, Failed, Superseded] {
            assert!(state.terminal());
            assert!(state.accepts_from(Persisted));
            assert!(state.accepts_from(Applying));
            assert!(!state.accepts_from(state));
        }
        assert!(Applying.accepts_from(Persisted));
        assert!(!Applying.accepts_from(Applying));
        assert!(!Persisted.accepts_from(Applying));
        assert!(
            Applied.accepts_from(Failed),
            "same-revision failure converges"
        );
        assert!(
            !Failed.accepts_from(Applied),
            "applied never reverts to failed"
        );
        for from in [Persisted, Applying, Failed, Applied] {
            assert!(
                Superseded.accepts_from(from),
                "a new revision supersedes {from:?}"
            );
        }
        assert!(!Applied.accepts_from(Superseded));

        assert_eq!(Persisted.as_str(), "persisted");
        assert_eq!(Applying.as_str(), "applying");
        assert_eq!(Applied.as_str(), "applied");
        assert_eq!(Failed.as_str(), "failed");
        assert_eq!(Superseded.as_str(), "superseded");
    }

    #[test]
    fn frames_validate_shape_and_reference_self_consistency() {
        // A frame whose rules carry binding references must carry the
        // referenced bindings; one with unreferenced extras stays valid.
        let binding = binding_definition();
        let referencing = resolved_policy(
            "code-pr",
            1,
            vec![http_rule("create-pr", "code.example.com")],
            None,
        );
        let valid = frame(
            2,
            vec![referencing.clone()],
            vec![ResolvedCredentialBinding {
                tenant_id: "tenant-a".into(),
                id: "cb-code-pr".into(),
                version: 1,
                definition: binding.clone(),
            }],
        );
        assert!(valid.validate().is_ok());

        let mut wrong_version = valid.clone();
        wrong_version.bindings[0].version = 2;
        assert!(wrong_version.validate().is_err());

        let mut missing_tenant = valid.clone();
        missing_tenant.bindings[0].tenant_id.clear();
        assert!(missing_tenant.validate().is_err());

        let mut missing = valid;
        missing.bindings.clear();
        assert!(missing.validate().is_err());

        // Unreferenced extras are tolerated; duplicate (id, version) pairs are not.
        let mut with_extra = frame(
            2,
            vec![referencing],
            vec![
                resolved_binding("cb-code-pr", 1),
                resolved_binding("cb-other", 3),
            ],
        );
        assert!(with_extra.validate().is_ok());
        with_extra.bindings[1].id = "cb-code-pr".into();
        with_extra.bindings[1].definition.id = "cb-code-pr".into();
        with_extra.bindings[1].version = 1;
        assert!(with_extra.validate().is_err());

        // Bound size, revision floor and duplicate policies.
        let plain = resolved_policy("code-pr", 1, vec![http_rule("r", "a.example.com")], None);
        let mut duplicate_policies = frame(2, vec![plain.clone(), plain], vec![]);
        assert!(duplicate_policies.validate().is_err());
        duplicate_policies.policies.pop();
        duplicate_policies
            .bindings
            .push(resolved_binding("cb-code-pr", 1));
        assert!(duplicate_policies.validate().is_ok());
        duplicate_policies.access_revision = 0;
        assert!(duplicate_policies.validate().is_err());

        let over_cap = frame(
            2,
            vec![
                resolved_policy("p", 1, vec![http_rule("r", "a.example.com")], None);
                MAX_POLICY_REFS + 1
            ],
            vec![],
        );
        assert!(over_cap.validate().is_err());

        // A tombstone frame validates trivially.
        let tombstone = AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: 5,
            removed: true,
            policies: vec![],
            bindings: vec![],
        };
        assert!(tombstone.validate().is_ok());
    }

    #[test]
    fn resolved_entries_reject_outer_inner_id_mismatch() {
        let policy = resolved_policy(
            "code-pr",
            1,
            vec![http_rule("create-pr", "code.example.com")],
            None,
        );
        let mut mismatched_policy = policy.clone();
        mismatched_policy.definition.id = "other-policy".into();
        assert!(mismatched_policy.validate().is_err());

        let binding = resolved_binding("cb-code-pr", 1);
        let mut mismatched_binding = binding.clone();
        mismatched_binding.definition.id = "cb-other".into();
        assert!(mismatched_binding.validate().is_err());

        let binding_frame = frame(2, vec![policy.clone()], vec![mismatched_binding]);
        assert!(
            binding_frame.validate().is_err(),
            "a frame with a mismatched binding identity must be rejected"
        );
        let policy_frame = frame(2, vec![mismatched_policy], vec![binding]);
        assert!(
            policy_frame.validate().is_err(),
            "a frame with a mismatched policy identity must be rejected"
        );
    }

    #[test]
    fn frame_json_uses_camel_case_contract_names() {
        let raw = r#"{
            "environmentId": "env-1", "accessRevision": 2, "removed": false,
            "policies": [{
                "id": "code-pr", "version": 1,
                "definition": {
                    "id": "code-pr",
                    "rules": [{
                        "id": "create-pr",
                        "match": {"scheme": "https", "host": "code.example.com",
                                  "port": 443, "method": "POST",
                                  "pathExact": "/repos/demo/app/pulls"},
                        "credentialBindingRef": {"id": "cb-code-pr", "version": 1}
                    }]
                }
            }],
            "bindings": [{
                "tenantId": "tenant-a", "id": "cb-code-pr", "version": 1,
                "definition": {
                    "id": "cb-code-pr",
                    "credentialRef": {"provider": "demo",
                                      "secretId": "team-demo/code-bot",
                                      "version": "current"},
                    "target": {"scheme": "https", "host": "code.example.com",
                               "port": 443},
                    "inject": {"header": "Authorization", "scheme": "Bearer"}
                }
            }]
        }"#;
        let frame: AccessConfigEnvironment = serde_json::from_str(raw).unwrap();
        assert_eq!(frame.policies.len(), 1);
        assert_eq!(frame.bindings.len(), 1);
        assert!(frame.validate().is_ok());
    }
}
