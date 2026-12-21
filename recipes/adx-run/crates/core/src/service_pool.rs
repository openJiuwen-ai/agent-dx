//! Shared service capacity configuration owned by one template alias.
use crate::{alias::VersionWeight, ValidationResult};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU32;

fn default_scale_in_window_seconds() -> u32 {
    60
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServicePoolPolicy {
    pub reserved_replicas: u32,
    pub max_replicas: u32,
    pub target_concurrency: u32,
    #[serde(default = "default_scale_in_window_seconds")]
    pub scale_in_window_seconds: u32,
    #[serde(default)]
    pub scale_out_cooldown_seconds: u32,
    #[serde(default)]
    pub scale_in_cooldown_seconds: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_wait_timeout_ms: Option<NonZeroU32>,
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
        if self.target_concurrency == 0 {
            return Err("service_pool.target_concurrency must be positive".into());
        }
        if self.scale_in_window_seconds == 0 {
            return Err("service_pool.scale_in_window_seconds must be positive".into());
        }
        Ok(())
    }

    pub fn admission_wait_ms(&self, version: &crate::TemplateVersion) -> u32 {
        self.admission_wait_timeout_ms
            .or(version.admission_wait_timeout_ms)
            .map_or(2000, NonZeroU32::get)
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
    pub capacity: Capacity,
    /// Durable, not-yet-dispatched elastic reservations count against the same physical budget.
    pub pending_creates: Vec<String>,
    /// Creation to first routable observation, oldest first per version.
    /// Absent in records written before startup latency was observed; defaults to
    /// an empty history so mixed versions interoperate.
    #[serde(default)]
    pub startup_ms: BTreeMap<String, Vec<u64>>,
    pub demand_sequence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_scale_out_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_scale_in_ms: Option<u64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PoolQueryKind {
    Status,
    Members {
        page_size: usize,
        page_token: Option<String>,
    },
    Affinity {
        affinity_id: String,
    },
    Receipt {
        affinity_id: String,
        request_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolQuery {
    pub scope: crate::activator::AliasRequest,
    pub query: PoolQueryKind,
}
