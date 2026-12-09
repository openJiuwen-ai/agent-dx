//! Loads detail samples for the pool from the existing monitoring system.
use crate::{Error, Result};
use adx_agent_core::{
    service_pool::{PoolView, ServicePoolPolicy},
    Resources,
};
use adx_agent_store::{MemberState, PoolMember};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSettings {
    pub origin: String,
    pub token_env: Option<String>,
    #[serde(default)]
    pub allow_plaintext: bool,
}

pub(crate) struct MetricsClient {
    client: reqwest::Client,
    url: reqwest::Url,
    token: Option<String>,
}
#[derive(Deserialize)]
struct Response {
    status: String,
    data: Data,
}
#[derive(Deserialize)]
struct Data {
    result: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    metric: BTreeMap<String, String>,
    values: Vec<(f64, String)>,
}
#[derive(Default)]
struct Usage {
    cpu: Option<f64>,
    memory: Option<f64>,
    age: Option<f64>,
}
type Samples = BTreeMap<(String, String), Usage>;

impl MetricsClient {
    pub(crate) fn new(settings: &MetricsSettings) -> Result<Self> {
        let origin =
            adx_agent_core::transport::service_origin(&settings.origin, settings.allow_plaintext)
                .map_err(Error::Invalid)?;
        let url = origin
            .join("api/v1/query")
            .map_err(|_| Error::Invalid("invalid Prometheus origin".into()))?;
        let token = settings
            .token_env
            .as_ref()
            .map(|key| {
                std::env::var(key)
                    .map_err(|_| Error::Invalid("Prometheus credential missing".into()))
            })
            .transpose()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(3))
            .build()
            .map_err(|_| Error::Invalid("cannot initialize monitoring client".into()))?;
        Ok(Self { client, url, token })
    }
    async fn samples(&self, members: &[PoolMember], period: u32, now: u64) -> Result<Samples> {
        let ids = members
            .iter()
            .filter(|m| m.state == MemberState::Ready)
            .filter_map(|m| m.environment_id.as_deref())
            .collect();
        let Some(query) = detail_query(&ids, period) else {
            return Ok(Samples::new());
        };
        let mut req = self.client.post(self.url.clone()).form(&[
            ("query", query),
            ("time", format!("{}.{:03}", now / 1000, now % 1000)),
        ]);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        let mut response = req
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|_| Error::Unavailable("Prometheus detail query failed".into()))?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Error::Unavailable("incomplete detail response".into()))?
        {
            if bytes.len().saturating_add(chunk.len()) > 8 * 1024 * 1024 {
                return Err(Error::Unavailable(
                    "detail response exceeds size budget".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let response: Response = serde_json::from_slice(&bytes)
            .map_err(|_| Error::Unavailable("invalid Prometheus detail samples".into()))?;
        if response.status != "success" {
            return Err(Error::Unavailable("Prometheus query unsuccessful".into()));
        }
        Ok(decode_samples(response.data.result, period, now))
    }
}

// PromQL label regexes are fully anchored. Escape both the RE2 literals and the
// surrounding PromQL string, so every alternative matches exactly one roster ID.
fn detail_query(ids: &BTreeSet<&str>, period: u32) -> Option<String> {
    if ids.is_empty() {
        return None;
    }
    let mut pattern = String::new();
    for id in ids {
        if !pattern.is_empty() {
            pattern.push('|');
        }
        for c in id.chars() {
            if r"\.+*?()|[]{}^$".contains(c) {
                pattern.push('\\');
            }
            pattern.push(c);
        }
    }
    let matcher = serde_json::Value::String(pattern);
    let lookback = u64::from(period) * 4;
    Some(format!(
        r#"{{job="adx-environment-detail",environment_id=~{matcher},__name__=~"adx_environment_(cpu_usage_seconds_total|memory_usage_bytes|stats_age_seconds)"}}[{lookback}s]"#
    ))
}

fn decode_samples(series_list: Vec<Series>, period: u32, now: u64) -> Samples {
    let window = u64::from(period) * 2;
    let mut result = Samples::new();
    let mut seen = std::collections::BTreeSet::new();
    for series in series_list {
        let (Some(env), Some(runtime), Some(name)) = (
            series.metric.get("environment_id"),
            series.metric.get("runtime_id"),
            series.metric.get("__name__"),
        ) else {
            continue;
        };
        let usage = result.entry((env.clone(), runtime.clone())).or_default();
        let slot = match name.as_str() {
            "adx_environment_cpu_usage_seconds_total" => &mut usage.cpu,
            "adx_environment_memory_usage_bytes" => &mut usage.memory,
            "adx_environment_stats_age_seconds" => &mut usage.age,
            _ => continue,
        };
        if !seen.insert((env.clone(), runtime.clone(), name.clone())) {
            *slot = None;
            continue;
        }
        let Some((time, value)) = series.values.last() else {
            continue;
        };
        let age = (now as f64 / 1000.0) - time;
        if !(0.0..=window as f64).contains(&age) {
            continue;
        }
        let Some(value) = value
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0)
        else {
            continue;
        };
        *slot = if name == "adx_environment_cpu_usage_seconds_total" {
            series.values.iter().rev().nth(1).and_then(|(before, raw)| {
                let previous = raw.parse::<f64>().ok()?;
                let dt = time - before;
                (previous.is_finite()
                    && previous >= 0.0
                    && value >= previous
                    && dt > 0.0
                    && dt <= window as f64)
                    .then(|| (value - previous) / dt)
            })
        } else if name == "adx_environment_stats_age_seconds" {
            Some(value + age)
        } else {
            Some(value)
        };
    }
    result
}
#[derive(Default)]
struct VersionLoad {
    ready: u32,
    starting: u32,
    non_ready: u32,
    in_flight: u64,
    waiting: u64,
    cpu_cores: f64,
    memory_bytes: f64,
    cpu_samples: u32,
    memory_samples: u32,
}

#[derive(Serialize)]
struct VersionSample {
    ready: u32,
    non_ready: u32,
    cpu_samples: u32,
    memory_samples: u32,
    cpu_cores: Option<f64>,
    memory_bytes: Option<f64>,
    cpu_percent: Option<f64>,
    memory_percent: Option<f64>,
    in_flight: u64,
    waiting: u64,
    cpu_replicas: Option<u32>,
    memory_replicas: Option<u32>,
    concurrency_replicas: u32,
    recommended: u32,
    complete: bool,
}

impl VersionLoad {
    fn observe_ready(&mut self, in_flight: u32, usage: Option<&Usage>, max_age: f64) {
        self.ready += 1;
        self.in_flight += u64::from(in_flight);
        let Some(usage) = usage.filter(|u| u.age.is_some_and(|age| age <= max_age)) else {
            return;
        };
        if let Some(cpu) = usage.cpu {
            self.cpu_cores += cpu;
            self.cpu_samples += 1;
        }
        if let Some(memory) = usage.memory {
            self.memory_bytes += memory;
            self.memory_samples += 1;
        }
    }

    fn sample(&self, spec: &Resources, policy: &ServicePoolPolicy) -> VersionSample {
        // Sum observed load for sizing. For utilization, divide by the request
        // capacity of just the replicas with a valid observation for that signal.
        let cpu_cores = (self.cpu_samples > 0).then_some(self.cpu_cores);
        let memory_bytes = (self.memory_samples > 0).then_some(self.memory_bytes);
        let cpu_load = cpu_cores.map(|v| v * 100_000.0 / spec.cpu_millis as f64);
        let memory_load = memory_bytes.map(|v| v * 100.0 / (spec.memory_mib as f64 * 1048576.0));
        let replicas = |load: f64, target| {
            (load / f64::from(target))
                .ceil()
                .min(f64::from(policy.max_replicas)) as u32
        };
        let cpu_replicas = cpu_load.map(|v| replicas(v, policy.target_cpu_percent));
        let memory_replicas = memory_load.map(|v| replicas(v, policy.target_memory_percent));
        let concurrency_replicas = self
            .in_flight
            .saturating_add(self.waiting)
            .div_ceil(u64::from(policy.target_concurrency))
            .min(u64::from(policy.max_replicas)) as u32;
        VersionSample {
            ready: self.ready,
            non_ready: self.non_ready,
            cpu_samples: self.cpu_samples,
            memory_samples: self.memory_samples,
            cpu_cores,
            memory_bytes,
            cpu_percent: cpu_load.map(|v| v / f64::from(self.cpu_samples)),
            memory_percent: memory_load.map(|v| v / f64::from(self.memory_samples)),
            in_flight: self.in_flight,
            waiting: self.waiting,
            cpu_replicas,
            memory_replicas,
            concurrency_replicas,
            recommended: concurrency_replicas
                .max(cpu_replicas.unwrap_or_default())
                .max(memory_replicas.unwrap_or_default()),
            complete: self.non_ready == 0
                && self.cpu_samples == self.ready
                && self.memory_samples == self.ready,
        }
    }
}

pub(crate) struct Recommendation {
    pub(crate) replicas: u32,
    pub(crate) complete: bool,
    pub(crate) growth_version: String,
    pub(crate) versions: BTreeMap<String, serde_json::Value>,
}

impl crate::Activator {
    pub(crate) async fn recommended_size(
        &self,
        pool: &PoolView,
        members: &[PoolMember],
        demand: &BTreeMap<String, u64>,
        now: u64,
    ) -> Result<Recommendation> {
        let period = pool.policy.sample_period_seconds;
        let samples = match &self.pool_metrics {
            Some(client) => client
                .samples(members, period, now)
                .await
                .unwrap_or_default(),
            None => Samples::new(),
        };
        let mut groups: BTreeMap<&str, VersionLoad> = pool
            .versions
            .iter()
            .map(|v| (v.as_str(), VersionLoad::default()))
            .collect();
        for member in members {
            let group = groups.entry(&member.version).or_default();
            if member.state == MemberState::Ready {
                let usage = member
                    .environment_id
                    .as_ref()
                    .zip(member.runtime_id.as_ref())
                    .and_then(|(e, r)| samples.get(&(e.clone(), r.clone())));
                group.observe_ready(member.in_flight, usage, 2.0 * f64::from(period));
            } else {
                group.non_ready += 1;
                group.starting += u32::from(member.state == MemberState::Starting);
            }
        }
        for (version, count) in demand {
            groups.entry(version).or_default().waiting = *count;
        }
        let mut total = 0u32;
        let mut complete = true;
        let mut versions = BTreeMap::new();
        let mut growth = (0, pool.default_version.clone());
        for (version, group) in groups {
            let spec = self
                .state
                .template(&pool.scope.tenant, &pool.scope.template, version)
                .await?
                .ok_or(Error::NotFound)?
                .resources;
            let sample = group.sample(&spec, &pool.policy);
            let deficit = sample
                .recommended
                .saturating_sub(group.ready + group.starting);
            if deficit > growth.0 {
                growth = (deficit, version.to_owned());
            }
            total = total.saturating_add(sample.recommended);
            complete &= sample.complete;
            versions.insert(version.to_owned(), serde_json::json!(sample));
        }
        Ok(Recommendation {
            replicas: total.clamp(pool.policy.floor(), pool.policy.max_replicas),
            complete,
            growth_version: growth.1,
            versions,
        })
    }
}

#[cfg(test)]
mod tests;
