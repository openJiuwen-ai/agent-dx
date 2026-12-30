//! The scan runs on the metrics task. Heartbeats only copy its bounded result.
use super::{Adxlet, Metrics};
use adx_core::{observation::now_millis, Error, Result};
use adx_protocol::control::{NodeResourceUsage, NodeSafetySample, RuntimeSample};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
pub struct Observation {
    pub node_uid: String,
    pub source_revision: u64,
    pub cpu_stat: PathBuf,
    pub cpu_limit_millis: u64,
    pub memory: MemorySource,
}

#[derive(Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum MemorySource {
    Kubelet {
        endpoint: String,
        ca_file: PathBuf,
        token_file: PathBuf,
        capacity_bytes: u64,
    },
    SandboxParent {
        path: PathBuf,
    },
}

impl Observation {
    /// Bind the capacity metadata to the same worker as the registration.
    pub fn sampler(self, uid: &str) -> Result<Sampler> {
        if uid.is_empty()
            || self.node_uid != uid
            || self.source_revision == 0
            || self.cpu_limit_millis == 0
            || !self.cpu_stat.is_absolute()
            || matches!(&self.memory,MemorySource::SandboxParent{path} if !path.is_absolute())
        {
            return Err(Error::Invalid(
                "invalid scaling observation identity or CPU source".into(),
            ));
        }
        if let MemorySource::Kubelet {
            endpoint,
            capacity_bytes,
            ..
        } = &self.memory
        {
            if *capacity_bytes == 0
                || !endpoint.starts_with("https://")
                || !endpoint.ends_with("/metrics/resource")
            {
                return Err(Error::Invalid(
                    "expected local kubelet HTTPS resource endpoint and capacity".into(),
                ));
            }
        }
        Ok(Sampler {
            source: Some(self),
            ..Default::default()
        })
    }

    fn point(&self, used: u64, limit: u64, source: &str, at: u64) -> NodeSafetySample {
        NodeSafetySample {
            used: Some(used),
            limit,
            source: source.into(),
            source_revision: self.source_revision,
            observed_at_unix_ms: at,
            node_uid: self.node_uid.clone(),
        }
    }

    async fn memory(&self) -> Option<NodeSafetySample> {
        match &self.memory {
            MemorySource::SandboxParent { path } => {
                let parent = path.clone();
                let at = now_millis().ok()?;
                let (current, limit) = tokio::task::spawn_blocking(move || {
                    crate::resources::SandboxMemory::charge(&parent)
                })
                .await
                .ok()?
                .ok()?;
                Some(self.point(current, limit, "sandbox_parent", at))
            }
            MemorySource::Kubelet {
                endpoint,
                ca_file,
                token_file,
                capacity_bytes,
            } => {
                let ca = tokio::fs::read(ca_file).await.ok()?;
                let token = tokio::fs::read_to_string(token_file).await.ok()?;
                let client = reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .tls_certs_only([reqwest::Certificate::from_pem(&ca).ok()?])
                    .timeout(Duration::from_secs(3))
                    .build()
                    .ok()?;
                let mut response = client
                    .get(endpoint)
                    .bearer_auth(token.trim())
                    .send()
                    .await
                    .ok()?
                    .error_for_status()
                    .ok()?;
                let mut bytes = Vec::new();
                while let Some(chunk) = response.chunk().await.ok()? {
                    if bytes.len() + chunk.len() > 8 * 1024 * 1024 {
                        return None;
                    }
                    bytes.extend_from_slice(&chunk);
                }
                let (used, at) = working_set(std::str::from_utf8(&bytes).ok()?)?;
                Some(self.point(used, *capacity_bytes, "kubelet", at))
            }
        }
    }
}

// Only the node series with its own timestamp is authoritative. Pod series and
// the scrape time must never make an old working set current.
fn working_set(text: &str) -> Option<(u64, u64)> {
    let mut lines = text
        .lines()
        .filter_map(|line| line.strip_prefix("node_memory_working_set_bytes "));
    let mut words = lines.next()?.split_whitespace();
    let used = words.next()?.parse::<f64>().ok()?;
    let at = words.next()?.parse::<u64>().ok()?;
    if !used.is_finite()
        || used < 0.0
        || used >= u64::MAX as f64
        || used.fract() != 0.0
        || words.next().is_some()
        || lines.next().is_some()
    {
        return None;
    }
    Some((used as u64, at))
}

#[derive(Default)]
pub struct Sampler {
    source: Option<Observation>,
    cpu: Option<(u64, u64)>,
    sequence: u64,
    previous: BTreeMap<&'static str, (u64, u128, u64, u64)>,
}

impl Sampler {
    pub(super) fn start(&self, metrics: &Metrics) -> (u64, Instant) {
        (metrics.lock().inventory, Instant::now())
    }

    pub(super) fn finish(
        &mut self,
        metrics: &Metrics,
        (revision, start): (u64, Instant),
        now: u64,
    ) -> NodeResourceUsage {
        let samples = metrics.lock();
        self.sequence += 1;
        let mut usage = NodeResourceUsage {
            sample_seq: self.sequence,
            sampled_at_unix_ms: now,
            full_inventory: revision == samples.inventory,
            inventory_revision: samples.inventory,
            covered_revision: revision,
            ..Default::default()
        };
        let mut by_class = BTreeMap::new();
        for (id, registered) in &samples.registrations {
            let Some(e) = &registered.execution else {
                continue;
            };
            let item = by_class
                .entry(e.runtime_class)
                .or_insert_with(|| RuntimeSample {
                    runtime_class: e.runtime_class.into(),
                    oldest_sample_unix_ms: now,
                    ..Default::default()
                });
            item.expected += 1;
            match samples.samples.get(id).filter(|s| {
                s.generation == e.generation
                    && s.runtime == e.runtime
                    && s.runtime_class == e.runtime_class
            }) {
                Some(s) if s.sampled.elapsed() > Duration::from_secs(45) => item.stale += 1,
                Some(s) if s.sampled >= start => {
                    item.fresh += 1;
                    item.oldest_sample_unix_ms =
                        item.oldest_sample_unix_ms.min(now.saturating_sub(
                            u64::try_from(s.sampled.elapsed().as_millis()).unwrap_or(u64::MAX),
                        ));
                    item.memory_usage_bytes = item
                        .memory_usage_bytes
                        .saturating_add(s.usage.memory_usage_bytes);
                }
                _ => item.missing += 1,
            }
        }
        let mut current = BTreeMap::new();
        for (class, mut item) in by_class {
            item.memory_valid = usage.full_inventory && item.expected == item.fresh;
            if item.memory_valid {
                let cpu = samples.cpu_ns.get(class).copied().unwrap_or_default();
                let resets = samples.resets.get(class).copied().unwrap_or_default();
                if let Some(&(at, old, old_resets, inv)) = self.previous.get(class) {
                    if inv == revision && resets == old_resets && now > at && now - at <= 45_000 {
                        if let Some(delta) =
                            cpu.checked_sub(old).and_then(|v| u64::try_from(v).ok())
                        {
                            item.interval_ns = (now - at) * 1_000_000;
                            item.cpu_time_delta_ns = delta;
                            item.cpu_valid = true;
                        }
                    }
                }
                current.insert(class, (now, cpu, resets, revision));
            }
            usage.runtimes.push(item);
        }
        self.previous = current;
        usage
    }

    /// Sample execution counters and local safety sources without delaying registration.
    /// Failure of either safety source withdraws that dimension only.
    pub async fn sample(&mut self, manager: &Adxlet) -> Result<()> {
        let metrics = &manager.services.metrics;
        let begin = self.start(metrics);
        manager.sample_metrics().await?;
        let mut report = self.finish(metrics, begin, now_millis()?);
        if let Some(source) = &self.source {
            let cpu = tokio::fs::read_to_string(&source.cpu_stat)
                .await
                .ok()
                .and_then(|stat| {
                    stat.lines().find_map(|line| {
                        line.strip_prefix("usage_usec ")?.trim().parse::<u64>().ok()
                    })
                });
            let now = now_millis()?;
            if let (Some((at, old)), Some(value)) = (self.cpu, cpu) {
                if now > at && now - at <= 45_000 && value >= old {
                    report.node_cpu = Some(source.point(
                        (value - old) / (now - at),
                        source.cpu_limit_millis,
                        "root_cgroup",
                        now,
                    ));
                }
            }
            self.cpu = cpu.map(|value| (now, value));
            report.node_memory = source.memory().await;
        }
        let admission = manager
            .services
            .admission
            .lock()
            .map_err(|_| Error::Unavailable("admission unavailable".into()))?;
        report.resource_fresh = admission
            .valid_until
            .is_some_and(|until| until > tokio::time::Instant::now());
        report.local_reserved = Some(admission.ledger.used().into());
        report.ledger_revision = report.sample_seq;
        report.ledger_observed_at_unix_ms = now_millis()?;
        drop(admission);
        // Node observations may await kubelet after the runtime scan. A
        // lifecycle change during that interval invalidates scan coverage.
        report.inventory_revision = metrics.lock().inventory;
        report.full_inventory &= report.inventory_revision == report.covered_revision;
        *metrics
            .1
            .get_or_init(Default::default)
            .lock()
            .map_err(|_| Error::Unavailable("usage unavailable".into()))? = Some(report);
        Ok(())
    }
}

impl Adxlet {
    pub fn scaling_usage(&self) -> Option<NodeResourceUsage> {
        self.services.metrics.1.get()?.lock().ok()?.clone()
    }
}

#[test]
fn working_set_requires_a_unique_timestamped_node_series() {
    assert_eq!(
        working_set("pod_memory_working_set_bytes 2 1\nnode_memory_working_set_bytes 1.234e+06 99"),
        Some((1_234_000, 99))
    );
    for bad in [
        "-1 1",
        "0",
        "NaN 3",
        "1 1\nnode_memory_working_set_bytes 2 2",
    ] {
        assert_eq!(
            working_set(&format!("node_memory_working_set_bytes {bad}")),
            None
        );
    }
}
