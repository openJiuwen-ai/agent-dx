//! Ephemeral look-ahead from the existing llm-transducer response proxy.
//! Forecasts can pace starts before ranking. They never change measured capacity.
mod feed;
mod profiles;
use crate::Coordinator;
use adx_core::{admission::Startup, EnvironmentSpec};
pub use feed::ReturnFeed;
pub use profiles::{ReturnCounts, ReturnProfiles};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read},
    path::Path,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
pub struct ReturnSnapshot {
    schema: u64,
    horizon_ms: u64,
    stamp_ms: u64,
    entries: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    tool_class: Option<String>,
    environment: String,
    tenant: String,
    node: String,
    session: String,
    generation: u64,
    probability_bps: u64,
    samples: u64,
    median_ms: u64,
}

impl ReturnSnapshot {
    /// Read outside the coordinator lock, from a dedicated private volume.
    pub fn read(path: &Path) -> io::Result<Self> {
        let f = File::open(path)?;
        const MAX: u64 = feed::MAX_BYTES as u64;
        let metadata = f.metadata()?;
        if !metadata.is_file() || metadata.len() > MAX {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut bytes = Vec::new();
        f.take(MAX + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

// A legacy static sandbox is eligible only through an accepted, lease-checked
// leaf report. ResourceLedger::guard_return enforces that second condition.
pub(crate) fn return_limits(spec: &EnvironmentSpec, profile: Startup) -> Option<Startup> {
    if spec.runtime_class != "runsc" || spec.snapshot_id.is_some() {
        return None;
    }
    let limits = &spec.execution.limits;
    if spec.execution.demand_admission {
        return Some(profile.bounded(limits.cpu_millis, limits.memory_bytes));
    }
    let (_, mem) = spec.static_runsc_bounds()?;
    Some(profile.bounded(limits.cpu_millis.max(spec.resources.cpu_millis), mem))
}

impl Coordinator {
    /// Predictive admission follows the current complete snapshot. A failed
    /// fetch must not delay a measured fit until a previous hint expires.
    pub fn clear_predictive_returns(&mut self) {
        if self.pacing == adx_core::admission::Pacing::Predictive {
            for shard in &mut self.shards {
                shard.clear_predictions();
            }
        }
    }
    /// Validate against the live control plane, never against caller hints alone.
    /// The deadline is relative to publication, not the last successful read.
    pub fn observe_returns(
        &mut self,
        snapshot: ReturnSnapshot,
        profile: Startup,
        now_ms: u64,
        specs: &BTreeMap<String, EnvironmentSpec>,
        routable: impl Fn(&str, &str) -> bool,
    ) -> usize {
        self.observe_profiled_returns(
            snapshot,
            &ReturnProfiles::uniform(profile),
            now_ms,
            specs,
            routable,
        )
        .accepted
    }

    /// Apply validated tool estimates to predictive admission only. The original
    /// ranking-only mode continues using the common footprint.
    pub fn observe_profiled_returns(
        &mut self,
        snapshot: ReturnSnapshot,
        profiles: &ReturnProfiles,
        now_ms: u64,
        specs: &BTreeMap<String, EnvironmentSpec>,
        routable: impl Fn(&str, &str) -> bool,
    ) -> ReturnCounts {
        self.clear_predictive_returns();
        let mut counts = ReturnCounts::default();
        let Some(age) = now_ms.checked_sub(snapshot.stamp_ms) else {
            return counts;
        };
        if snapshot.schema != 1
            || snapshot.horizon_ms != 750
            || age >= 350
            || snapshot.entries.len() > 4096
        {
            return counts;
        }
        let until = Instant::now() + Duration::from_millis(350 - age);
        // Pacing aggregates expected work even when no individual median is near.
        let predictive = self.pacing == adx_core::admission::Pacing::Predictive;
        let mut seen = BTreeSet::new();
        for e in snapshot.entries {
            if !(1..=10000).contains(&e.probability_bps)
                || !(8..=64).contains(&e.samples)
                || !(1..=900_000).contains(&e.median_ms)
                || (!predictive && (e.probability_bps < 5000 || e.median_ms > snapshot.horizon_ms))
                || e.tenant.is_empty()
                || e.session.is_empty()
                || !routable(&e.node, &e.session)
                || seen.contains(&e.environment)
            {
                continue;
            }
            let (Some(spec), Some(idx)) =
                (specs.get(&e.environment), self.node_shards.get(&e.node))
            else {
                continue;
            };
            if spec.tenant_id != e.tenant {
                continue;
            }
            let specific = e
                .tool_class
                .as_ref()
                .filter(|_| predictive)
                .and_then(|class| profiles.tools.get(class));
            let Some(peak) = return_limits(spec, specific.copied().unwrap_or(profiles.fallback))
            else {
                continue;
            };
            if self.shards[*idx].guard_return(
                &e.node,
                &e.environment,
                e.generation,
                peak,
                e.probability_bps,
                until,
            ) {
                counts.profiled += usize::from(specific.is_some());
                seen.insert(e.environment);
            }
        }
        counts.accepted = seen.len();
        counts
    }
}
