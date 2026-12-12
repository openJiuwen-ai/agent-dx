//! Request-scoped affinity and the durable evidence of a shared admission.
use crate::{activator::ServiceSelector, Protocol, ValidationResult};
use serde::{Deserialize, Serialize};

pub const SESSION_TTL_HEADER: &str = "x-adx-session-ttl-seconds";
pub const DEFAULT_SESSION_TTL_SECONDS: u32 = 30;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionScope {
    pub tenant: String,
    pub template: String,
    pub alias: String,
    pub session: String,
}

impl SessionScope {
    pub fn validate(&self) -> ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        crate::identifier(&self.template, "template")?;
        crate::alias_name(&self.alias)?;
        crate::identifier(&self.session, "sessionId")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionRequest {
    pub scope: SessionScope,
    pub request_id: String,
    pub owner: String,
    pub service: ServiceSelector,
    pub ttl_seconds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    /// Only the original Ingress can ask to replace its conclusively unsent attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<String>,
    #[serde(default)]
    pub transient: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_digest: Option<String>,
}

impl AdmissionRequest {
    pub fn validate(&self) -> ValidationResult {
        self.scope.validate()?;
        if self.transient && (self.member_id.is_none() || self.ttl_seconds != Some(0)) {
            return Err("transient requests require a member and zero TTL".into());
        }
        if let Some(id) = &self.member_id {
            crate::identifier(id, "member ID")?;
        }
        crate::identifier(&self.request_id, "request ID")?;
        crate::identifier(&self.owner, "entrance incarnation")?;
        if !matches!(self.service.protocol, Protocol::Http | Protocol::Ws) {
            return Err("session access requires HTTP or WebSocket".into());
        }
        Ok(())
    }

    pub fn metadata_digest(method: &str, uri: &str) -> String {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(crate::encode_key(&[method, uri])))
    }

    pub fn effective_ttl_seconds(&self) -> u32 {
        self.ttl_seconds.unwrap_or(DEFAULT_SESSION_TTL_SECONDS)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMapping {
    pub version: String,
    pub member_id: String,
    pub binding_generation: String,
    pub environment_id: String,
    pub runtime_id: String,
    pub revision: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    Active,
    Closing,
    Closed,
    RecoveryRequired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    pub scope: SessionScope,
    pub mapping: SessionMapping,
    pub phase: SessionPhase,
    pub effective_ttl_seconds: u32,
    pub in_flight: u32,
    pub idle_deadline_unix_ms: Option<u64>,
    pub last_activity_unix_ms: u64,
    /// The original runtime stopped and this affinity no longer holds a member slot.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub member_detached: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptPhase {
    Reserved,
    Forwarding,
    Suspect,
    Completed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub attempt: u32,
    pub unsent: bool,
    pub admission_id: String,
    pub request: AdmissionRequest,
    pub mapping: SessionMapping,
    pub port: u16,
    pub phase: ReceiptPhase,
    pub updated_unix_ms: u64,
    pub lease_until_unix_ms: u64,
}

#[derive(Debug)]
pub enum Admission {
    Reserved(Receipt),
    Duplicate(Receipt),
    Full { wait_ms: u32, new_session: bool },
    WaitingForReplacement,
    QueueFull,
    DeadlineElapsed,
}

/// Gateway updates only the receipt it owns, with the exact admitted operation identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptUpdate {
    pub request: AdmissionRequest,
    pub admission_id: String,
    pub kind: ReceiptUpdateKind,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptUpdateKind {
    Forwarding,
    Renew,
    Suspect,
    Complete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberLookup {
    pub tenant: String,
    pub environment: String,
}
