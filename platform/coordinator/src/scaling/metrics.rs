//! The publication is a bounded per-pool copy. Time-dependent gauges expire
//! at scrape time even when the controller stops contacting the Coordinator.
use super::*;
use adx_observability::metrics::Text;

#[derive(Default, Clone)]
pub(crate) struct Gauges {
    pub(super) values: Vec<(&'static str, u64)>,
    pub(super) reason: Option<&'static str>,
    runtime: String,
    last_full: u64,
    until: u64,
    oldest: Option<u64>,
}

impl Gauges {
    pub(super) fn observations(
        input: &planner::Input,
        water: &history::Water,
        code: &'static str,
    ) -> Self {
        let mut sample = Self {
            reason: Some(code),
            ..Default::default()
        };
        let mut count = 0;
        let mut extra = Resources::default();
        for w in &input.workers {
            if w.history.safety(input.now).is_some()
                && w.history.workload(input.now, w.running).is_some()
            {
                count += 1;
                if let Some(u) = &w.history.usage {
                    let t = u.sampled_at_unix_ms;
                    sample.oldest = Some(sample.oldest.map_or(t, |old| old.min(t)));
                }
            }
            if let Some(prediction) = &input.config.prediction {
                extra = sum(extra, w.extra(prediction));
            }
        }
        sample.values.extend([
            ("covered_nodes", count),
            ("observed_nodes", input.workers.len() as u64),
            ("startup_cpu_millis", extra.cpu_millis),
            ("startup_memory_bytes", extra.memory_bytes),
            (
                "low_window_ready",
                u64::from(water.cpu.low.is_some() && water.memory.low.is_some()),
            ),
            (
                "high_window_ready",
                u64::from(water.cpu.high.is_some() || water.memory.high.is_some()),
            ),
        ]);
        for (name, dim) in [
            ("cpu_basis_points", &water.cpu),
            ("memory_basis_points", &water.memory),
        ] {
            if let Some(m) = dim.latest {
                sample
                    .values
                    .push((name, u64::try_from(m.basis_points()).unwrap_or(u64::MAX)));
            }
        }
        sample
    }

    pub(crate) fn write(&self, out: &mut Text, pool: &str, now: u64) {
        let labels = [("pool", pool.to_owned()), ("runtime", self.runtime.clone())];
        let ready = now != 0 && now < self.until;
        out.gauge("adx_coordinator_scaling_ready", &labels, u64::from(ready));
        if self.last_full > 0 {
            out.gauge(
                "adx_coordinator_scaling_last_full_age_ms",
                &labels,
                now.saturating_sub(self.last_full),
            );
        }
        if !ready {
            return;
        }
        if let Some(at) = self.oldest {
            out.gauge(
                "adx_coordinator_scaling_oldest_sample_age_ms",
                &labels,
                now.saturating_sub(at),
            );
        }
        if let Some(code) = self.reason {
            out.gauge(
                "adx_coordinator_scaling_decision",
                &[
                    labels[0].clone(),
                    labels[1].clone(),
                    ("reason", code.into()),
                ],
                1,
            );
        }
        for &(name, value) in &self.values {
            out.gauge(&format!("adx_coordinator_scaling_{name}"), &labels, value);
        }
    }
}
impl Pool {
    pub(crate) fn gauges(&self, mut metrics: Gauges) -> Gauges {
        metrics.runtime.clone_from(&self.config.runtime_class);
        metrics.last_full = self.last_full;
        metrics.until = self
            .facts
            .as_ref()
            .filter(|_| !self.need_full)
            .map_or(0, |f| f.valid_until_ms);
        metrics
    }
}
