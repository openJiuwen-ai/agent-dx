//! Shared service capacity configuration owned by one template alias.
use crate::{alias::VersionWeight, ValidationResult};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU32};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServicePoolPolicy {
    pub reserved_replicas: u32,
    pub max_replicas: u32,
    pub target_concurrency: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_scaling: Option<ResourceScaling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_wait_timeout_ms: Option<NonZeroU32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceScaling {
    pub target_cpu_percent: u8,
    pub target_memory_percent: u8,
}

impl ServicePoolPolicy {
    pub fn active_version(versions: &[VersionWeight]) -> Result<&str, String> {
        let mut active = versions.iter().filter(|entry| entry.weight > 0);
        match (active.next(), active.next()) {
            (Some(version), None) => Ok(&version.version),
            _ => Err("shared service requires exactly one positive-weight version".into()),
        }
    }

    pub fn validate(&self, versions: &[VersionWeight]) -> ValidationResult {
        Self::active_version(versions)?;
        if self.max_replicas == 0 || self.reserved_replicas > self.max_replicas {
            return Err(
                "service pool requires a positive maximum covering reserved replicas".into(),
            );
        }
        if let Some(policy) = self.resource_scaling {
            if !(1..=100).contains(&policy.target_cpu_percent)
                || !(1..=100).contains(&policy.target_memory_percent)
            {
                return Err("resource utilization targets must be between 1 and 100".into());
            }
        }
        if self.target_concurrency == 0 {
            return Err("service_pool.target_concurrency must be positive".into());
        }
        Ok(())
    }

    pub fn admission_wait_ms(&self) -> u32 {
        self.admission_wait_timeout_ms.map_or(2000, NonZeroU32::get)
    }
}

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Capacity {
    pub ready: u32,
    pub queued: u32,
    pub free: u32,
    pub pending: u32,
}
impl Capacity {
    pub fn additional(self, floor: u32, concurrency: u32) -> u32 {
        let baseline = floor
            .saturating_sub(self.ready)
            .saturating_sub(self.pending);
        let gap = self
            .queued
            .saturating_sub(self.free)
            .saturating_sub(self.pending.saturating_mul(concurrency));
        baseline.max(gap.div_ceil(concurrency.max(1)))
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct ScaleControl {
    pub capacity: BTreeMap<String, Capacity>,
    /// Durable, not-yet-dispatched elastic reservations count against the same physical budget.
    pub pending_creates: BTreeMap<String, Vec<String>>,
    pub demand_sequence: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolQueryKind {
    Status,
    Members {
        page_size: usize,
        page_token: Option<String>,
    },
    Session {
        session_id: String,
    },
    Receipt {
        session_id: String,
        request_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolQuery {
    pub scope: crate::activator::AliasRequest,
    pub query: PoolQueryKind,
}

pub const RESOURCE_SAMPLE_MS: u64 = 10_000;
pub const RESOURCE_WINDOW_MS: u64 = 2 * RESOURCE_SAMPLE_MS;
