//! HTTP-only clients, with deployment-owned origins and tenant keys.
use crate::config::{ConsoleConfig, Tenant};
use reqwest::{Method, StatusCode};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

#[derive(Clone)]
pub struct Clients {
    http: reqwest::Client,
    next_request: Arc<Mutex<Instant>>,
    spacing: Duration,
    pub trust: crate::tls::Trust,
}
pub struct UpstreamError {
    pub status: StatusCode,
    pub kind: &'static str,
}
impl Clients {
    pub fn new() -> Result<Self, String> {
        Self::with_ca(None, crate::config::default_upstream_qps())
    }
    pub fn with_ca(path: Option<&str>, qps: u32) -> Result<Self, String> {
        if qps == 0 {
            return Err("upstream_qps must be positive".into());
        }
        let trust = crate::tls::Trust::load(path)?;
        Ok(Self {
            next_request: Arc::new(Mutex::new(Instant::now())),
            spacing: Duration::from_nanos(1_000_000_000_u64.div_ceil(u64::from(qps))),
            http: trust
                .http_builder()?
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .build()
                .map_err(|_| "HTTP client initialization failed")?,
            trust,
        })
    }
    // Pace actual API calls, including fan-out from a single page. Hold the FIFO
    // lock only until dispatch so slow responses do not block unrelated queries.
    pub(crate) async fn upstream(&self) -> Result<&reqwest::Client, UpstreamError> {
        // Allow at least five dispatch intervals even at the lowest configured QPS.
        let budget = Duration::from_secs(3).max(self.spacing * 5 + Duration::from_millis(100));
        tokio::time::timeout(budget, async {
            let mut next = self.next_request.lock().await;
            if *next > Instant::now() {
                tokio::time::sleep_until(*next).await;
            }
            *next = Instant::now() + self.spacing;
        })
        .await
        .map_err(|_| UpstreamError {
            status: StatusCode::TOO_MANY_REQUESTS,
            kind: "console_rate_limited",
        })?;
        Ok(&self.http)
    }
    pub fn url(base: &str, segments: &[&str]) -> Result<url::Url, UpstreamError> {
        let error = || UpstreamError {
            status: StatusCode::BAD_GATEWAY,
            kind: "upstream_configuration_invalid",
        };
        let mut url = url::Url::parse(base).map_err(|_| error())?;
        url.path_segments_mut()
            .map_err(|_| error())?
            .pop_if_empty()
            .extend(segments);
        Ok(url)
    }
    pub async fn token(tenant: &Tenant) -> Result<String, UpstreamError> {
        let token = tokio::fs::read_to_string(&tenant.upstream_token_file)
            .await
            .map_err(|_| UpstreamError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                kind: "upstream_credential_unavailable",
            })?;
        let token = token.trim();
        if token.is_empty() || token.chars().any(char::is_control) {
            return Err(UpstreamError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                kind: "upstream_credential_invalid",
            });
        }
        Ok(token.into())
    }
    pub async fn json(
        &self,
        tenant: &Tenant,
        method: Method,
        url: url::Url,
        body: Option<&Value>,
        timeout_ms: u64,
    ) -> Result<Value, UpstreamError> {
        let token = Self::token(tenant).await?;
        let write = !method.is_safe();
        let request = self
            .upstream()
            .await?
            .request(method, url)
            .bearer_auth(token)
            .timeout(Duration::from_millis(timeout_ms));
        Self::send_json(request, body, write).await
    }
    async fn send_json(
        mut request: reqwest::RequestBuilder,
        body: Option<&Value>,
        write: bool,
    ) -> Result<Value, UpstreamError> {
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(|_| UpstreamError {
            status: StatusCode::BAD_GATEWAY,
            kind: if write {
                "upstream_outcome_unknown"
            } else {
                "upstream_request_failed"
            },
        })?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(UpstreamError {
                status: StatusCode::BAD_GATEWAY,
                kind: "upstream_unauthorized",
            });
        }
        if !status.is_success() {
            // Agent management errors use error.kind. A proxy 5xx without a
            // structured rejection cannot tell us whether a write took effect.
            if write && status.is_server_error() {
                let body = response.json::<Value>().await.unwrap_or_default();
                if matches!(
                    body["error"]["kind"].as_str(),
                    None | Some("outcome_unknown")
                ) {
                    return Err(UpstreamError {
                        status,
                        kind: "upstream_outcome_unknown",
                    });
                }
            }
            return Err(UpstreamError {
                status,
                kind: "upstream_request_failed",
            });
        }
        response.json().await.map_err(|_| UpstreamError {
            status: StatusCode::BAD_GATEWAY,
            kind: if write {
                "upstream_outcome_unknown"
            } else {
                "upstream_response_invalid"
            },
        })
    }
    pub async fn agent(
        &self,
        config: &ConsoleConfig,
        tenant: &Tenant,
        method: Method,
        segments: &[&str],
        query: &str,
        body: Option<&Value>,
    ) -> Result<Value, UpstreamError> {
        let mut url = Self::url(&config.agent_api.base_url, segments)?;
        if !query.is_empty() {
            url.set_query(Some(query));
        }
        self.agent_json(tenant, method, url, body, config.agent_api.timeout_ms)
            .await
    }

    pub(crate) async fn agent_json(
        &self,
        tenant: &Tenant,
        method: Method,
        url: url::Url,
        body: Option<&Value>,
        timeout_ms: u64,
    ) -> Result<Value, UpstreamError> {
        let token = Self::token(tenant).await?;
        let write = !method.is_safe();
        let request = self
            .upstream()
            .await?
            .request(method, url)
            .header("x-adx-auth", format!("Bearer {token}"))
            .timeout(Duration::from_millis(timeout_ms));
        Self::send_json(request, body, write).await
    }
}
