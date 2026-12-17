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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PoolSettings {
    pub scale_in_window_seconds: u32,
    pub scale_out_cooldown_seconds: u32,
    pub scale_in_cooldown_seconds: u32,
    pub drain_alert_seconds: u32,
}
impl Default for PoolSettings {
    fn default() -> Self {
        Self {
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
                "scale_in_window_seconds" => next.scale_in_window_seconds = n,
                "scale_out_cooldown_seconds" => next.scale_out_cooldown_seconds = n,
                "scale_in_cooldown_seconds" => next.scale_in_cooldown_seconds = n,
                "drain_alert_seconds" => next.drain_alert_seconds = n,
                _ => return Err(format!("unknown changes.{k}, remove this field")),
            }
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
    pub last_scale_out_ms: Option<u64>,
    pub last_scale_in_ms: Option<u64>,
    pub settings_revision: Option<String>,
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
