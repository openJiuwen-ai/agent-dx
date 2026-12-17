//! Bulk Prometheus sampling for alias-managed Environment generations.
use crate::{Activator, Error, Result};
use adx_agent_core::service_pool::PoolSettings;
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
        source: &PrometheusSource,
        previous: &mut RuntimeHistory,
        settings: &PoolSettings,
    ) -> Result<()> {
        let now = self.state.service_time_ms().await?;
        let samples = source.samples(now).await?;
        let history = &*previous;
        let current = &samples;
        self.visit_pools(None, |pool| async move {
            self.sample_service_alias(&pool, now, current, settings, history)
                .await
        })
        .await?;
        for (identity, new) in samples {
            let history = previous
                .entry(identity)
                .or_insert_with(|| (None, new.clone()));
            if new.source_ms > history.1.source_ms {
                history.0 = Some(std::mem::replace(&mut history.1, new));
            }
        }
        previous.retain(|_, (_, sample)| {
            fresh(
                sample,
                now,
                u64::from(settings.sample_period_seconds) * 1000,
            )
        });
        Ok(())
    }

    async fn sample_service_alias(
        &self,
        pool: &PoolIntent,
        now: u64,
        samples: &RuntimeSamples,
        settings: &PoolSettings,
        previous: &RuntimeHistory,
    ) -> Result<()> {
        let Some(policy) = pool.policy.resource_scaling else {
            return Ok(());
        };
        let period = u64::from(settings.sample_period_seconds) * 1000;
        let members = self.state.observed_members(pool).await?;
        for m in members {
            if m.phase != ServiceMemberPhase::Ready {
                continue;
            }
            let id = (
                m.environment_id.clone(),
                m.runtime_id.clone().unwrap_or_default(),
            );
            let Some(sample) = samples.get(&id).filter(|s| fresh(s, now, period)) else {
                continue;
            };
            let template = self
                .template(
                    &pool.config.tenant,
                    &pool.config.template,
                    m.binding.template_ref.name(),
                )
                .await?;
            let cpu = previous.get(&id).and_then(|(older, last)| {
                cpu_rate(
                    if last.source_ms == sample.source_ms {
                        older.as_ref()?
                    } else {
                        last
                    },
                    sample,
                    now,
                    period,
                )
            });
            let cpu = cpu.unwrap_or_default() * 1000.0 / template.resources.cpu_millis as f64;
            let memory = sample.memory_bytes / (template.resources.memory_mib as f64 * 1048576.0);
            self.state
                .observe_resource_load(
                    &m,
                    &pool.alias_revision,
                    sample.source_ms,
                    target_millis(cpu, policy.target_cpu_percent),
                    target_millis(memory, policy.target_memory_percent),
                )
                .await?;
        }
        Ok(())
    }
}

// The planner sums demand per version. 1000 is one replica at target load.
fn target_millis(usage: f64, percent: u8) -> u32 {
    (usage * 100_000.0 / f64::from(percent)).round() as u32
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

    #[tokio::test]
    async fn samples_match_timestamps_and_execution_identity() {
        use axum::{extract::Query, routing::get, Json, Router};
        use serde_json::json;
        let app = Router::new().route(
            "/api/v1/query",
            get(|Query(q): Query<BTreeMap<String, String>>| async move {
                assert_eq!(q["time"], "20.000");
                let timestamps = q["query"].contains("timestamp(");
                let mut series = Vec::new();
                for runtime in ["current", "skewed"] {
                    for (name, value) in [(CPU, "3.5"), (MEMORY, "512"), (AGE, "1")] {
                        let timestamp = if name == AGE && runtime == "skewed" {
                            "17"
                        } else {
                            "19"
                        };
                        series.push(json!({
                        "metric":{"environment_id":"env", "runtime_id":runtime, "adx_metric":name},
                        "value":[20, if timestamps {timestamp} else {value}]
                    }));
                    }
                }
                Json(json!({"status":"success","data":{"resultType":"vector","result":series}}))
            }),
        );
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = PrometheusConfig {
            url: format!("http://{}", socket.local_addr().unwrap()),
            token_env: None,
            ca_file: None,
            allow_plaintext: true,
        };
        let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
        let source = PrometheusSource::new(config).unwrap();
        let samples = source.samples(20_000).await.unwrap();
        server.abort();
        assert_eq!(samples.len(), 1);
        let sample = &samples[&("env".into(), "current".into())];
        assert_eq!((sample.source_ms, sample.scrape_ms), (18_000, 19_000));
        assert_eq!((sample.cpu_seconds, sample.memory_bytes), (3.5, 512.0));
    }

    #[test]
    fn normalizes_usage_to_the_template_target() {
        assert_eq!(target_millis(0.6, 60), 1000);
        assert_eq!(target_millis(1.2, 60), 2000);
        assert_eq!(target_millis(0.2, 80), 250);
    }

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
