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
    pub fn floor(&self, versions: &[VersionWeight]) -> Result<u32, String> {
        if !versions.iter().any(|entry| entry.weight != 0) {
            return Err("a shared alias requires an active version".into());
        }
        if self.max_replicas == 0 {
            return Err("service_pool.max_replicas must be positive".into());
        }
        let floor = self.reserved_replicas;
        if floor > self.max_replicas {
            return Err("service pool floor exceeds max_replicas".into());
        }
        Ok(floor)
    }

    /// Rejects invalid capacity, metric and sampling combinations.
    pub fn validate(&self, versions: &[VersionWeight]) -> ValidationResult {
        self.floor(versions)?;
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
        if self.reserved_replicas == self.max_replicas
            && self
                .weighted_targets(versions, self.reserved_replicas)?
                .values()
                .any(|n| *n == 0)
        {
            return Err("service_pool.max_replicas leaves no room for a positive version without a reservation".into());
        }
        Ok(())
    }

    /// Largest remainder allocation with numeric version order as the tie breaker.
    pub fn weighted_targets(
        &self,
        versions: &[VersionWeight],
        total: u32,
    ) -> Result<BTreeMap<String, u32>, String> {
        let floor = self.floor(versions)?;
        if !(floor..=self.max_replicas).contains(&total) {
            return Err("service pool target is outside its capacity bounds".into());
        }
        let positive: Vec<_> = versions.iter().filter(|entry| entry.weight > 0).collect();

        let weight = positive
            .iter()
            .try_fold(0_u64, |sum, entry| sum.checked_add(entry.weight))
            .ok_or("alias weight sum overflow")? as u128;
        let mut allocated = 0;
        let mut targets = Vec::with_capacity(positive.len());
        for entry in positive {
            let numerator = u128::from(total) * u128::from(entry.weight);
            let share =
                u32::try_from(numerator / weight).map_err(|_| "replica allocation overflow")?;
            allocated += share;
            targets.push((entry.version.clone(), share, numerator % weight));
        }
        targets.sort_by(|(left, _, a), (right, _, b)| {
            b.cmp(a)
                .then_with(|| left.len().cmp(&right.len()))
                .then_with(|| left.cmp(right))
        });
        let unallocated =
            usize::try_from(total - allocated).map_err(|_| "replica allocation overflow")?;
        for target in targets.iter_mut().take(unallocated) {
            target.1 += 1;
        }
        Ok(targets
            .into_iter()
            .map(|(version, target, _)| (version, target))
            .collect())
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PoolSettings {
    #[serde(default = "sample_period")]
    pub sample_period_seconds: u32,
    #[serde(default = "overload_window")]
    pub scale_out_window_seconds: u32,
    pub scale_in_window_seconds: u32,
    pub scale_out_cooldown_seconds: u32,
    pub scale_in_cooldown_seconds: u32,
    pub drain_alert_seconds: u32,
}
fn sample_period() -> u32 {
    10
}
fn overload_window() -> u32 {
    20
}
impl Default for PoolSettings {
    fn default() -> Self {
        Self {
            sample_period_seconds: sample_period(),
            scale_out_window_seconds: overload_window(),
            scale_in_window_seconds: 60,
            scale_out_cooldown_seconds: 0,
            scale_in_cooldown_seconds: 0,
            drain_alert_seconds: 60,
        }
    }
}
impl PoolSettings {
    pub fn patch(&self, changes: &serde_json::Value) -> Result<Self, String> {
        let fields = changes
            .as_object()
            .filter(|o| !o.is_empty())
            .ok_or("changes must be a nonempty object")?;
        let mut next = self.clone();
        for (k, v) in fields {
            let n = v
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| format!("changes.{k}={v} must be an unsigned 32-bit integer"))?;
            match k.as_str() {
                "sample_period_seconds" => next.sample_period_seconds = n,
                "scale_out_window_seconds" => next.scale_out_window_seconds = n,
                "scale_in_window_seconds" => next.scale_in_window_seconds = n,
                "scale_out_cooldown_seconds" => next.scale_out_cooldown_seconds = n,
                "scale_in_cooldown_seconds" => next.scale_in_cooldown_seconds = n,
                "drain_alert_seconds" => next.drain_alert_seconds = n,
                _ => return Err(format!("unknown changes.{k}, remove this field")),
            }
        }
        if !(1..=300).contains(&next.sample_period_seconds)
            || next.scale_out_window_seconds < 2 * next.sample_period_seconds
        {
            return Err(
                "sample period must be 1-300s and overload window at least two samples".into(),
            );
        }
        if next.scale_in_window_seconds == 0 {
            return Err("scale_in_window_seconds=0 must be positive".into());
        }
        if next.drain_alert_seconds == 0 {
            return Err("drain_alert_seconds=0 must be positive".into());
        }
        Ok(next)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingsPatch {
    pub expected_revision: String,
    pub changes: serde_json::Value,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SettingsRequest {
    pub actor: String,
    pub patch: Option<SettingsPatch>,
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct ScaleControl {
    pub manual_target: Option<u32>,
    pub retiring: bool,
    pub last_scale_out_ms: Option<u64>,
    pub last_scale_in_ms: Option<u64>,
    pub capacity: BTreeMap<String, Capacity>,
    /// Durable, not-yet-dispatched elastic reservations count against the same physical budget.
    pub pending_creates: BTreeMap<String, Vec<String>>,
    /// Creation to first routable observation, oldest first per version.
    pub startup_ms: BTreeMap<String, Vec<u64>>,
    pub demand_sequence: u64,
    pub settings_revision: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolQueryKind {
    Status,
    Members {
        page_size: usize,
        page_token: Option<String>,
    },
    Operation {
        operation_id: String,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolAction {
    Scale { target: Option<u32> },
    Retire,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolCommand {
    pub scope: crate::activator::AliasRequest,
    pub operation_id: String,
    pub expected_revision: String,
    pub action: PoolAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolOperation {
    pub operation_id: String,
    pub revision: String,
    pub status: String,
}
