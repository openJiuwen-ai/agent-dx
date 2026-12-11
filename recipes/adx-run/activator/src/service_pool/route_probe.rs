use crate::{Error, Result};
use adx_agent_core::{
    activator::{RouteReadinessRequest, ROUTE_READINESS_PATH},
    transport::{service_origin, validate_service_token},
};
use reqwest::{header::HeaderValue, StatusCode};
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};

use super::RouteReadiness;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteProbeConfig {
    pub url: String,
    pub ca_file: Option<PathBuf>,
    #[serde(default)]
    pub allow_plaintext: bool,
    #[serde(default)]
    pub unauthenticated: bool,
}

pub struct HttpRouteProbe {
    url: reqwest::Url,
    authorization: Option<HeaderValue>,
    client: reqwest::Client,
}

impl HttpRouteProbe {
    pub fn new(config: RouteProbeConfig, token: &str) -> Result<Self> {
        let authorization = if config.unauthenticated {
            None
        } else {
            validate_service_token(token).map_err(Error::Invalid)?;
            let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::Invalid("invalid Activator service token".into()))?;
            authorization.set_sensitive(true);
            Some(authorization)
        };
        let mut url =
            service_origin(&config.url, config.allow_plaintext).map_err(Error::Invalid)?;
        url.set_path(ROUTE_READINESS_PATH);
        let mut client = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(path) = config.ca_file {
            let ca = std::fs::read(path)
                .map_err(|_| Error::Invalid("route probe CA is unreadable".into()))?;
            let certificate = reqwest::Certificate::from_pem(&ca)
                .map_err(|_| Error::Invalid("invalid route probe CA".into()))?;
            client = client.add_root_certificate(certificate);
        }
        Ok(Self {
            url,
            authorization,
            client: client.build().map_err(|_| {
                Error::Invalid("route probe transport initialization failed".into())
            })?,
        })
    }
}

#[async_trait::async_trait]
impl RouteReadiness for HttpRouteProbe {
    async fn is_ready(&self, tenant: &str, environment: &str, runtime: &str) -> Result<bool> {
        let mut request = self.client.post(self.url.clone());
        if let Some(authorization) = &self.authorization {
            request = request.header(reqwest::header::AUTHORIZATION, authorization.clone());
        }
        let response = request
            .json(&RouteReadinessRequest {
                tenant: Some(tenant.into()),
                environment: environment.into(),
                runtime: runtime.into(),
            })
            .send()
            .await
            .map_err(|_| Error::Unavailable("route probe transport failed".into()))?;
        match response.status() {
            StatusCode::NO_CONTENT => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            _ => Err(Error::Unavailable("route probe rejected by ingress".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::HeaderMap, routing::post, Json, Router};
    use tokio::net::TcpListener;

    const TOKEN: &str = "route-probe-test-token-at-least-32-bytes";

    #[test]
    fn route_probe_requires_https_by_default() {
        let config = serde_json::from_value(serde_json::json!({
            "url": "http://127.0.0.1:8080"
        }))
        .unwrap();
        assert!(HttpRouteProbe::new(config, TOKEN).is_err());
        let config = serde_json::from_value(serde_json::json!({
            "url": "https://127.0.0.1:8443"
        }))
        .unwrap();
        assert!(HttpRouteProbe::new(config, TOKEN).is_ok());
    }

    #[tokio::test]
    async fn explicitly_allowed_http_route_probe_uses_configured_authentication() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new().route(
            ROUTE_READINESS_PATH,
            post(
                |headers: HeaderMap, Json(observation): Json<RouteReadinessRequest>| async move {
                    if observation.runtime == "runtime-1" {
                        assert_eq!(headers["authorization"], format!("Bearer {TOKEN}"));
                    } else {
                        assert!(!headers.contains_key("authorization"));
                    }
                    assert_eq!(observation.tenant.as_deref(), Some("default"));
                    assert_eq!(observation.environment, "environment-1");
                    StatusCode::NO_CONTENT
                },
            ),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let config = serde_json::from_value(serde_json::json!({
            "url": format!("http://{address}"),
            "allow_plaintext": true
        }))
        .unwrap();
        let probe = HttpRouteProbe::new(config, TOKEN).unwrap();
        assert!(probe
            .is_ready("default", "environment-1", "runtime-1")
            .await
            .unwrap());
        let config = serde_json::from_value(serde_json::json!({
            "url": format!("http://{address}"),
            "allow_plaintext": true,
            "unauthenticated": true
        }))
        .unwrap();
        let probe = HttpRouteProbe::new(config, TOKEN).unwrap();
        assert!(probe
            .is_ready("default", "environment-1", "runtime-2")
            .await
            .unwrap());
        server.abort();
    }
}
