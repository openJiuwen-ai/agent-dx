//! Request-scoped affinity and the durable evidence of a shared admission.
use crate::{activator::ServiceSelector, Protocol, ValidationResult};
use serde::{Deserialize, Serialize};

pub const AFFINITY_HEADER: &str = "x-adx-affinity";
pub const AFFINITY_TTL_HEADER: &str = "x-adx-affinity-ttl-seconds";
pub const DEFAULT_AFFINITY_TTL_SECONDS: u32 = 30;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AffinityScope {
    pub tenant: String,
    pub template: String,
    pub alias: String,
    pub affinity: String,
}

impl AffinityScope {
    pub fn pool_key(&self) -> [String; 3] {
        [
            self.tenant.clone(),
            self.template.clone(),
            self.alias.clone(),
        ]
    }

    pub fn validate(&self) -> ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        crate::identifier(&self.template, "template")?;
        crate::alias_name(&self.alias)?;
        crate::identifier(&self.affinity, "X-ADX-Affinity")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmissionRequest {
    pub scope: AffinityScope,
    pub request_id: String,
    pub owner: String,
    pub service: ServiceSelector,
    pub ttl_seconds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub transient: bool,
    // Only the caller needs the prior admission ID. Older Activators read
    // this request from both the receipt and the unsettled index.
    #[serde(default, skip_serializing)]
    pub retry_of: Option<String>,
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
            return Err("affinity access requires HTTP or WebSocket".into());
        }
        Ok(())
    }

    pub fn metadata_digest(method: &str, uri: &str) -> String {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(crate::encode_key(&[method, uri])))
    }

    pub fn effective_ttl_seconds(&self) -> u32 {
        self.ttl_seconds.unwrap_or(DEFAULT_AFFINITY_TTL_SECONDS)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AffinityMapping {
    pub version: String,
    pub member_id: String,
    pub binding_generation: String,
    pub environment_id: String,
    pub runtime_id: String,
    pub revision: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AffinityPhase {
    Active,
    Closing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Affinity {
    pub scope: AffinityScope,
    pub mapping: AffinityMapping,
    pub phase: AffinityPhase,
    pub effective_ttl_seconds: u32,
    pub in_flight: u32,
    pub idle_deadline_unix_ms: Option<u64>,
    pub last_activity_unix_ms: u64,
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
    #[serde(default)]
    pub attempt: u32,
    #[serde(default)]
    pub unsent: bool,
    pub admission_id: String,
    pub request: AdmissionRequest,
    pub mapping: AffinityMapping,
    pub port: u16,
    pub phase: ReceiptPhase,
    pub updated_unix_ms: u64,
    pub lease_until_unix_ms: u64,
    pub forwarding_unix_ms: Option<u64>,
}

#[derive(Debug)]
pub enum Admission {
    Reserved(Receipt),
    Duplicate(Receipt),
    Full { until: u64 },
    QueueFull,
    DeadlineElapsed { until: u64 },
}

/// Gateway updates only the receipt it owns, with the exact admitted operation identity.
#[derive(Debug, Clone, Copy)]
pub enum ReceiptUpdateKind {
    Forwarding,
    Renew,
    Suspect,
    Complete,
}
