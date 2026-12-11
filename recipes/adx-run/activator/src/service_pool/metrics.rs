//! Bulk Prometheus sampling for alias-managed Environment generations.
use crate::{Activator, Error, Result};
use adx_agent_core::service_pool::LoadObservation;
use adx_agent_core::transport::{service_origin, validate_service_token};
use adx_agent_store::{PoolIntent, ServiceMemberPhase};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};

const EXPRESSION: &str = r#"label_replace({__name__=~"adx_environment_(cpu_usage_seconds_total|memory_usage_bytes|stats_age_seconds)"}, "adx_metric", "$1", "__name__", "(.*)")"#;
const CPU: &str = "adx_environment_cpu_usage_seconds_total";
const MEMORY: &str = "adx_environment_memory_usage_bytes";
const AGE: &str = "adx_environment_stats_age_seconds";
// Filter stale replica samples before summing counts for the same execution.
const DIRECT_IN_FLIGHT: &str = r#"label_replace(sum by (environment_id, runtime_id) (data_plane_ingress_environment_in_flight and (time() - timestamp(data_plane_ingress_environment_in_flight) <= 60)), "adx_metric", "direct_in_flight", "environment_id", ".+")"#;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrometheusConfig {
    pub url: String,
    pub ca_file: Option<PathBuf>,
    pub token_env: Option<String>,
    #[serde(default)]
    pub allow_plaintext: bool,
}

pub struct PrometheusSource {
    url: reqwest::Url,
    token: Option<String>,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct PromResult {
    status: String,
    data: PromData,
}

#[derive(Deserialize)]
struct PromData {
    #[serde(rename = "resultType")]
    result_type: String,
    result: Vec<Series>,
}

#[derive(Deserialize)]
struct Series {
    metric: Tags,
    value: (f64, String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Tags {
    environment_id: String,
    runtime_id: String,
    adx_metric: String,
}

type RuntimeKey = (String, String);
type RuntimeSamples = BTreeMap<RuntimeKey, Sample>;
type DirectConcurrency = BTreeMap<RuntimeKey, u64>;
type RuntimeHistory = BTreeMap<RuntimeKey, (Option<Sample>, Sample)>;

#[derive(Clone)]
pub(super) struct Sample {
    source_ms: u64,
    scrape_ms: u64,
    cpu_seconds: f64,
    memory_bytes: f64,
}

impl PrometheusSource {
    pub fn new(config: PrometheusConfig) -> Result<Self> {
        let mut url =
            service_origin(&config.url, config.allow_plaintext).map_err(Error::Invalid)?;
        url.set_path("/api/v1/query");
        let mut client = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(path) = config.ca_file {
            let pem = std::fs::read(path)
                .map_err(|_| Error::Invalid("Prometheus CA unreadable".into()))?;
            let ca = reqwest::Certificate::from_pem(&pem)
                .map_err(|_| Error::Invalid("invalid Prometheus CA".into()))?;
            client = client.add_root_certificate(ca);
        }
        let token = config
            .token_env
            .map(|name| {
                let token = std::env::var(name)
                    .map_err(|_| Error::Invalid("Prometheus token variable missing".into()))?;
                validate_service_token(&token).map_err(Error::Invalid)?;
                Ok::<_, Error>(token)
            })
            .transpose()?;
        Ok(Self {
            url,
            token,
            client: client
                .build()
                .map_err(|_| Error::Invalid("Prometheus transport initialization failed".into()))?,
        })
    }

    async fn query(&self, expression: &str, time: &str) -> Result<BTreeMap<Tags, f64>> {
        let request = self
            .client
            .get(self.url.clone())
            .query(&[("query", expression), ("time", time)]);
        let request = match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        };
        let unavailable = || Error::Unavailable("Prometheus sample query unavailable".into());
        let mut response = request.send().await.map_err(|_| unavailable())?;
        if !response.status().is_success() {
            return Err(unavailable());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if chunk.len() > 8_388_608_usize.saturating_sub(body.len()) {
                return Err(unavailable());
            }
            body.extend_from_slice(&chunk);
        }
        let data: PromResult = serde_json::from_slice(&body).map_err(|_| unavailable())?;
        if data.status != "success" || data.data.result_type != "vector" {
            return Err(unavailable());
        }
        let mut values = BTreeMap::new();
        let mut ambiguous = BTreeSet::new();
        for series in data.data.result {
            if let Ok(value) = series.value.1.parse::<f64>() {
                if value.is_finite()
                    && value >= 0.0
                    && values.insert(series.metric.clone(), value).is_some()
                {
                    ambiguous.insert(series.metric);
                }
            }
        }
        values.retain(|key, _| !ambiguous.contains(key));
        Ok(values)
    }

    async fn direct_concurrency(&self, now: u64) -> Result<DirectConcurrency> {
        let time = format!("{}.{:03}", now / 1000, now % 1000);
        Ok(self
            .query(DIRECT_IN_FLIGHT, &time)
            .await?
            .into_iter()
            .map(|(key, count)| ((key.environment_id, key.runtime_id), count as u64))
            .collect())
    }

    pub(super) async fn samples(&self, now: u64) -> Result<RuntimeSamples> {
        let time = format!("{}.{:03}", now / 1000, now % 1000);
        let timestamps = [CPU, MEMORY, AGE].map(|name| {
            format!(r#"label_replace(timestamp({name}), "adx_metric", "{name}", "environment_id", ".+")"#)
        }).join(" or ");
        let (data, stamps) = tokio::try_join!(
            self.query(EXPRESSION, &time),
            self.query(&timestamps, &time)
        )?;
        let mut result = BTreeMap::new();
        for (key, &cpu_seconds) in data.iter().filter(|(key, _)| key.adx_metric == CPU) {
            let with_metric = |metric: &str| Tags {
                adx_metric: metric.into(),
                ..key.clone()
            };
            let (Some(&expected), Some(&memory_bytes), Some(&age)) = (
                stamps.get(key),
                data.get(&with_metric(MEMORY)),
                data.get(&with_metric(AGE)),
            ) else {
                continue;
            };
            if stamps.get(&with_metric(MEMORY)) != Some(&expected)
                || stamps.get(&with_metric(AGE)) != Some(&expected)
                || expected < age
            {
                continue;
            }
            let scrape_ms = (expected * 1000.0).round() as u64;
            let source_ms = ((expected - age) * 1000.0).round() as u64;
            if scrape_ms > now || source_ms > scrape_ms {
                continue;
            }
            result.insert(
                (key.environment_id.clone(), key.runtime_id.clone()),
                Sample {
                    source_ms,
                    scrape_ms,
                    cpu_seconds,
                    memory_bytes,
                },
            );
        }
        Ok(result)
    }
}

impl Activator {
    pub(super) async fn sample_service_capacity(
        &self,
        source: Option<&PrometheusSource>,
        previous: &mut RuntimeHistory,
    ) -> Result<()> {
        let now = self.state.service_time_ms().await?;
        let (samples, direct) = match source {
            Some(source) => {
                let (samples, direct) =
                    tokio::join!(source.samples(now), source.direct_concurrency(now));
                let samples = samples.unwrap_or_else(|error| {
                    tracing::warn!(%error, "Service resource metrics unavailable");
                    RuntimeSamples::new()
                });
                let direct = direct
                    .map_err(|error| {
                        tracing::warn!(%error, "Service direct request metrics unavailable");
                    })
                    .ok();
                (samples, direct)
            }
            None => (RuntimeSamples::new(), None),
        };
        let mut cursor = None;
        loop {
            let page = self.state.service_pools(cursor.as_deref(), 32).await?;
            let more = page.len() == 32;
            for (key, pool) in page {
                cursor = Some(key);
                if let Err(error) = self
                    .sample_service_alias(&pool, now, &samples, direct.as_ref(), previous)
                    .await
                {
                    tracing::warn!(%error, "Service alias sampling incomplete");
                }
            }
            if !more {
                break;
            }
        }
        for (identity, new) in samples {
            let history = previous
                .entry(identity)
                .or_insert_with(|| (None, new.clone()));
            if new.source_ms > history.1.source_ms {
                history.0 = Some(std::mem::replace(&mut history.1, new));
            }
        }
        previous.retain(|_, (_, sample)| now.saturating_sub(sample.source_ms) < 86_400_000);
        Ok(())
    }

    async fn sample_service_alias(
        &self,
        pool: &PoolIntent,
        now: u64,
        samples: &RuntimeSamples,
        direct: Option<&DirectConcurrency>,
        previous: &RuntimeHistory,
    ) -> Result<()> {
        let period = u64::from(pool.policy.sample_period_seconds) * 1000;
        if pool
            .control
            .last_observed
            .as_ref()
            .is_some_and(|last| now.saturating_sub(last.observed_at_ms) < period)
        {
            return Ok(());
        }
        let floor = pool
            .policy
            .floor(&pool.config.versions)
            .map_err(Error::Invalid)?;
        let baseline = pool
            .policy
            .weighted_targets(&pool.config.versions, floor)
            .map_err(Error::Invalid)?;
        let pressure = self.state.service_pressure(pool, now).await?;
        let members = self.observed_members(pool).await?;
        for member in &members {
            if member.drain_started_unix_ms.is_some_and(|since| {
                now.saturating_sub(since) >= u64::from(pool.policy.drain_alert_seconds) * 1000
            }) {
                tracing::warn!(
                    tenant = %pool.config.tenant, template = %pool.config.template, alias = %pool.config.alias,
                    member = %member.binding.binding_id, phase = ?member.phase,
                    in_flight = member.running_requests, sessions = member.sessions,
                    "Service member drain exceeded its observation threshold"
                );
            }
        }
        let mut observation = LoadObservation {
            observed_at_ms: now,
            demand: baseline.clone(),
            complete: direct.is_some(),
        };
        for (version, required) in baseline {
            let template = self
                .template(&pool.config.tenant, &pool.config.template, &version)
                .await?;
            let mut normalized_cpu = 0.0;
            let mut normalized_memory = 0.0;
            let mut concurrency = u64::from(pressure.get(&version).copied().unwrap_or(0));
            let mut ready = 0;
            for member in members
                .iter()
                .filter(|member| member.binding.template_ref.name() == version)
            {
                if member.phase != ServiceMemberPhase::Ready || !member.route_ready {
                    if member.phase != ServiceMemberPhase::Draining
                        && member.phase != ServiceMemberPhase::Deleting
                    {
                        observation.complete = false;
                    }
                    continue;
                }
                ready += 1;
                concurrency = concurrency.saturating_add(u64::from(member.running_requests));
                let identity = (
                    member.environment_id.clone(),
                    member.runtime_id.clone().unwrap_or_default(),
                );
                if let Some(direct) = direct.and_then(|counts| counts.get(&identity)) {
                    concurrency = concurrency.saturating_add(*direct);
                }
                let latest = samples.get(&identity).filter(|sample| {
                    fresh(sample, now, period)
                        && pool
                            .control
                            .last_observed
                            .as_ref()
                            .is_none_or(|last| sample.source_ms > last.observed_at_ms)
                });
                if let Some(latest) = latest {
                    normalized_memory +=
                        latest.memory_bytes / (template.resources.memory_mib as f64 * 1_048_576.0);
                    if let Some(cpu_cores) = previous.get(&identity).and_then(|(before, last)| {
                        let prior = if last.source_ms == latest.source_ms {
                            before.as_ref()?
                        } else {
                            last
                        };
                        cpu_rate(prior, latest, now, period)
                    }) {
                        normalized_cpu +=
                            cpu_cores / (template.resources.cpu_millis as f64 / 1000.0);
                    } else {
                        observation.complete = false;
                    }
                } else {
                    observation.complete = false;
                }
            }
            observation.complete &= ready >= required;
            let cpu =
                (normalized_cpu * 100.0 / f64::from(pool.policy.target_cpu_percent)).ceil() as u32;
            let mem = (normalized_memory * 100.0 / f64::from(pool.policy.target_memory_percent))
                .ceil() as u32;
            let conc =
                u32::try_from(concurrency.div_ceil(u64::from(pool.policy.target_concurrency)))
                    .unwrap_or(u32::MAX);
            observation
                .demand
                .insert(version, required.max(cpu).max(mem).max(conc));
        }
        self.state.observe_service_load(pool, observation).await?;
        Ok(())
    }
}

fn fresh(sample: &Sample, now: u64, period: u64) -> bool {
    sample.scrape_ms <= now && now.saturating_sub(sample.source_ms) <= period.saturating_mul(2)
}

fn cpu_rate(previous: &Sample, current: &Sample, now: u64, period: u64) -> Option<f64> {
    if !fresh(previous, now, period)
        || !fresh(current, now, period)
        || current.source_ms <= previous.source_ms
        || current.cpu_seconds < previous.cpu_seconds
    {
        return None;
    }
    Some(
        (current.cpu_seconds - previous.cpu_seconds) * 1000.0
            / (current.source_ms - previous.source_ms) as f64,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_uses_distinct_live_samples_and_rejects_counter_reset() {
        let before = Sample {
            source_ms: 1000,
            scrape_ms: 1200,
            cpu_seconds: 2.0,
            memory_bytes: 100.0,
        };
        let mut after = Sample {
            source_ms: 2000,
            scrape_ms: 2200,
            cpu_seconds: 3.0,
            memory_bytes: 110.0,
        };
        assert_eq!(cpu_rate(&before, &after, 3000, 1000), Some(1.0));
        assert_eq!(cpu_rate(&before, &after, 3001, 1000), None);
        assert_eq!(cpu_rate(&after, &after, 2200, 1000), None);
        after.cpu_seconds = 0.5;
        assert_eq!(cpu_rate(&before, &after, 3000, 1000), None);
    }
}
