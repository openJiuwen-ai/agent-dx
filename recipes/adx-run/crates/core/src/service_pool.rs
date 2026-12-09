//! Capacity policy captured when enabling a shared Agent alias pool.
pub const MEMBER_ENV_PREFIX: &str = "adx-sp-";
use crate::ValidationResult;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServicePoolPolicy {
    pub reserved_replicas: u32,
    pub min_replicas: u32,
    pub max_replicas: u32,
    pub target_cpu_percent: u32,
    pub target_memory_percent: u32,
    pub target_concurrency: u32,
    pub max_concurrency_per_replica: u32,
    #[serde(default = "default_wait")]
    pub admission_wait_timeout_seconds: u32,
    pub sample_period_seconds: u32,
    pub scale_out_window_seconds: u32,
    pub scale_in_window_seconds: u32,
    pub scale_out_cooldown_seconds: u32,
    pub scale_in_cooldown_seconds: u32,
    pub drain_alert_seconds: u32,
}

/// Identity derived from the authenticated tenant and the alias URI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolScope {
    pub tenant: String,
    pub template: String,
    pub alias: String,
}
impl PoolScope {
    pub fn validate(&self) -> ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        crate::identifier(&self.template, "template")?;
        crate::alias_name(&self.alias)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSpec {
    pub default_version: String,
    pub versions: std::collections::BTreeSet<String>,
    pub operation_id: String,
    pub expected_revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolUpdate {
    pub scope: PoolScope,
    pub spec: PoolSpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolView {
    pub scope: PoolScope,
    pub revision: String,
    pub default_version: String,
    pub versions: std::collections::BTreeSet<String>,
    pub policy: ServicePoolPolicy,
    pub desired: u32,
    pub growth_version: String,
    pub mode: PoolMode,
}

const fn default_wait() -> u32 {
    60
}

impl ServicePoolPolicy {
    pub fn floor(&self) -> u32 {
        self.min_replicas.max(self.reserved_replicas)
    }

    pub fn validate(&self) -> ValidationResult {
        if self.floor() == 0 || self.floor() > self.max_replicas {
            return Err(
                "service_pool requires a positive reserve or minimum within max_replicas".into(),
            );
        }
        if !(1..=100).contains(&self.target_cpu_percent)
            || !(1..=100).contains(&self.target_memory_percent)
        {
            return Err(
                "service_pool CPU and memory targets must be percentages from 1 to 100".into(),
            );
        }
        if self.target_concurrency == 0
            || self.target_concurrency > self.max_concurrency_per_replica
        {
            return Err(
                "target_concurrency must be positive and within the per-replica limit".into(),
            );
        }
        if self.admission_wait_timeout_seconds == 0 || self.drain_alert_seconds == 0 {
            return Err("admission wait and drain alert durations must be positive".into());
        }
        let sample = self.sample_period_seconds;
        if sample == 0
            || self.scale_out_window_seconds / sample < 2
            || self.scale_in_window_seconds < self.scale_out_window_seconds
            || !self.scale_out_window_seconds.is_multiple_of(sample)
            || !self.scale_in_window_seconds.is_multiple_of(sample)
        {
            return Err("invalid service_pool sample period or observation window".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRequest {
    pub tenant: String,
    pub template: String,
    pub template_ref: crate::TemplateRef,
    pub session_id: String,
    pub request_id: String,
    pub idle_timeout_seconds: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionMapping {
    pub scope: PoolScope,
    pub session_id: String,
    pub closed_at: Option<u64>,
    pub closing: bool,
    pub version: String,
    pub binding_id: String,
    pub runtime_id: String,
    pub mapping_revision: String,
    pub in_flight: u32,
    pub session_idle_timeout_seconds: u64,
    pub idle_deadline: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmissionGrant {
    pub scope: PoolScope,
    pub admission_id: String,
    pub session_id: String,
    pub version: String,
    pub binding_id: String,
    pub runtime_id: String,
    pub environment_id: String,
    pub generation: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolRoute {
    pub scope: crate::Scope,
    pub has_explicit_binding: bool,
    pub session_parameter: Option<String>,
    pub duplicate_session: bool,
    pub ttl_header: Option<String>,
    pub duplicate_ttl: bool,
    pub request_id: Option<String>,
    pub service: crate::activator::ServiceSelector,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PoolTarget {
    pub grant: AdmissionGrant,
    pub capability: String,
    pub port: u16,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ForwardLease {
    pub scope: PoolScope,
    pub admission_id: String,
    pub runtime_id: String,
    pub closed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolMode {
    Auto,
    Manual,
    Retiring,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScaleCommand {
    pub mode: PoolMode,
    pub desired: Option<u32>,
    pub expected_revision: String,
    pub operation_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PoolManagement {
    pub tenant: String,
    pub template: String,
    pub target: crate::TemplateRef,
    pub action: PoolAction,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolAction {
    Summary,
    Members {
        after: Option<String>,
        limit: usize,
    },
    Session {
        session_id: String,
    },
    Request {
        template_ref: crate::TemplateRef,
        session_id: String,
        request_id: String,
    },
    Scale {
        command: ScaleCommand,
    },
    Operation {
        operation_id: String,
    },
    SessionChange {
        session_id: String,
        kind: SessionChange,
        command: SessionCommand,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionChange {
    Close,
    Recover,
    Rebuild,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCommand {
    pub expected_revision: String,
    pub operation_id: String,
    #[serde(default)]
    pub accept_state_loss: bool,
}
