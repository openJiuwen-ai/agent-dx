//! Shared service capacity configuration owned by one template alias.
use crate::{alias::VersionWeight, ValidationResult};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU32};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServicePoolPolicy {
    pub reserved_replicas: u32,
    pub min_replicas: u32,
    pub max_replicas: u32,
    pub target_cpu_percent: u8,
    pub target_memory_percent: u8,
    pub target_concurrency: u32,
    pub max_concurrency_per_replica: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_wait_timeout_ms: Option<NonZeroU32>,
    pub sample_period_seconds: u32,
    pub scale_out_window_seconds: u32,
    pub scale_in_window_seconds: u32,
    pub scale_out_cooldown_seconds: u32,
    pub scale_in_cooldown_seconds: u32,
    pub drain_alert_seconds: u32,
}

impl ServicePoolPolicy {
    pub fn floor(&self, versions: &[VersionWeight]) -> Result<u32, String> {
        let positive = u32::try_from(versions.iter().filter(|entry| entry.weight != 0).count())
            .map_err(|_| "too many active versions")?;
        if positive == 0 {
            return Err("a shared alias requires an active version".into());
        }
        let floor = self.reserved_replicas.max(self.min_replicas).max(positive);
        if floor > self.max_replicas {
            return Err("service pool floor exceeds max_replicas".into());
        }
        Ok(floor)
    }

    /// Rejects invalid capacity, metric and sampling combinations.
    pub fn validate(&self, versions: &[VersionWeight]) -> ValidationResult {
        self.floor(versions)?;
        if !(1..=100).contains(&self.target_cpu_percent)
            || !(1..=100).contains(&self.target_memory_percent)
        {
            return Err("service pool utilization targets must be between 1 and 100".into());
        }
        if self.target_concurrency == 0
            || self.target_concurrency > self.max_concurrency_per_replica
        {
            return Err("target_concurrency must be positive and at most the member limit".into());
        }
        let period = self.sample_period_seconds;
        if period == 0
            || self.scale_out_window_seconds / period < 2
            || !self.scale_out_window_seconds.is_multiple_of(period)
            || !self.scale_in_window_seconds.is_multiple_of(period)
            || self.scale_in_window_seconds < self.scale_out_window_seconds
            || self.drain_alert_seconds == 0
        {
            return Err("invalid service pool sampling, observation or drain window".into());
        }
        Ok(())
    }

    /// Allocate one replica to each positive version, then allocate the
    /// remainder proportionally. Equal remainders use numeric version order.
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
        let count = u32::try_from(positive.len()).map_err(|_| "too many active versions")?;
        let extra = total - count;
        let weight = positive
            .iter()
            .try_fold(0_u64, |sum, entry| sum.checked_add(entry.weight))
            .ok_or("alias weight sum overflow")? as u128;
        let mut allocated = 0;
        let mut targets = Vec::with_capacity(positive.len());
        for entry in positive {
            let numerator = u128::from(extra) * u128::from(entry.weight);
            let share =
                u32::try_from(numerator / weight).map_err(|_| "replica allocation overflow")?;
            allocated += share;
            targets.push((entry.version.clone(), 1 + share, numerator % weight));
        }
        targets.sort_by(|(left, _, a), (right, _, b)| {
            b.cmp(a)
                .then_with(|| left.len().cmp(&right.len()))
                .then_with(|| left.cmp(right))
        });
        let unallocated =
            usize::try_from(extra - allocated).map_err(|_| "replica allocation overflow")?;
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

/// One sample from the trusted metrics source and current Store counters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadObservation {
    pub observed_at_ms: u64,
    pub demand: BTreeMap<String, u32>,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum ScaleDirection {
    Out,
    In,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResizeWindow {
    first_ms: Option<u64>,
    last_ms: Option<u64>,
    evidence: BTreeMap<String, u32>,
}

impl ResizeWindow {
    /// Keep conservative demand across consecutive samples in one direction.
    pub fn include(
        &mut self,
        sample: &LoadObservation,
        targets: &BTreeMap<String, u32>,
        direction: ScaleDirection,
        period_ms: u64,
        window_ms: u64,
    ) -> Option<BTreeMap<String, u32>> {
        let now = sample.observed_at_ms;
        if self.last_ms.is_some_and(|previous| previous >= now) {
            return None;
        }
        if self
            .last_ms
            .is_some_and(|previous| now - previous > period_ms.saturating_mul(2))
        {
            *self = Self::default();
        }
        let candidate = match direction {
            ScaleDirection::Out
                if sample.demand.iter().any(|(version, demand)| {
                    *demand > targets.get(version).copied().unwrap_or(0)
                }) =>
            {
                targets
                    .iter()
                    .map(|(version, target)| {
                        (
                            version.clone(),
                            (*target).max(sample.demand.get(version).copied().unwrap_or(0)),
                        )
                    })
                    .collect::<BTreeMap<_, _>>()
            }
            ScaleDirection::In
                if sample.complete
                    && targets.iter().all(|(version, target)| {
                        sample
                            .demand
                            .get(version)
                            .is_some_and(|demand| demand <= target)
                    })
                    && targets.iter().any(|(version, target)| {
                        sample
                            .demand
                            .get(version)
                            .is_some_and(|demand| demand < target)
                    }) =>
            {
                sample.demand.clone()
            }
            _ => {
                *self = Self::default();
                return None;
            }
        };
        let first = *self.first_ms.get_or_insert(now);
        self.last_ms = Some(now);
        for (version, contribution) in candidate {
            let entry = self.evidence.entry(version).or_insert(contribution);
            *entry = match direction {
                ScaleDirection::Out => (*entry).min(contribution),
                ScaleDirection::In => (*entry).max(contribution),
            };
        }
        (now - first >= window_ms && &self.evidence != targets).then(|| self.evidence.clone())
    }
}

/// Assign each version its floor, then distribute scarce remaining slots by demand above its floor.
pub fn allocate_service_demands(
    floor: &BTreeMap<String, u32>,
    demand: &BTreeMap<String, u32>,
    maximum: u32,
) -> BTreeMap<String, u32> {
    let mut targets = floor.clone();
    let floor_total: u64 = floor.values().copied().map(u64::from).sum();
    let extras: Vec<_> = floor
        .iter()
        .map(|(version, base)| {
            let additional = demand
                .get(version)
                .copied()
                .unwrap_or(0)
                .saturating_sub(*base);
            (version, additional)
        })
        .collect();
    let total: u64 = extras.iter().map(|(_, value)| u64::from(*value)).sum();
    if total == 0 {
        return targets;
    }
    let budget = u64::from(maximum).saturating_sub(floor_total).min(total);
    let mut shares: Vec<_> = extras
        .into_iter()
        .map(|(version, demand)| {
            let product = u128::from(budget) * u128::from(demand);
            (
                version,
                product / u128::from(total),
                product % u128::from(total),
            )
        })
        .collect();
    shares.sort_by(|(left, _, a), (right, _, b)| {
        b.cmp(a)
            .then_with(|| left.len().cmp(&right.len()))
            .then_with(|| left.cmp(right))
    });
    let used: u128 = shares.iter().map(|(_, share, _)| share).sum();
    let remaining = u128::from(budget) - used;
    for (index, (version, share, _)) in shares.into_iter().enumerate() {
        if let Some(target) = targets.get_mut(version) {
            let add = share + u128::from((index as u128) < remaining);
            *target = target.saturating_add(u32::try_from(add).unwrap_or(u32::MAX));
        }
    }
    targets
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ScaleControl {
    pub manual_target: Option<u32>,
    pub retiring: bool,
    pub last_observed: Option<LoadObservation>,
    pub out: ResizeWindow,
    pub inward: ResizeWindow,
    pub last_scale_out_ms: Option<u64>,
    pub last_scale_in_ms: Option<u64>,
}

impl ScaleControl {
    pub fn reset_windows(&mut self) {
        self.out = ResizeWindow::default();
        self.inward = ResizeWindow::default();
        self.last_observed = None;
    }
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
    Scale {
        target: Option<u32>,
    },
    Retire,
    Close {
        session_id: String,
    },
    Recover {
        session_id: String,
    },
    Rebuild {
        session_id: String,
        accept_context_loss: bool,
    },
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
