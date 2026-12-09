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
}

pub struct HttpRouteProbe {
    url: reqwest::Url,
    authorization: HeaderValue,
    client: reqwest::Client,
}

impl HttpRouteProbe {
    pub fn new(config: RouteProbeConfig, token: &str) -> Result<Self> {
        validate_service_token(token).map_err(Error::Invalid)?;
        let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| Error::Invalid("invalid route probe token".into()))?;
        authorization.set_sensitive(true);
        let mut url = service_origin(&config.url, false).map_err(Error::Invalid)?;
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
        let response = self
            .client
            .post(self.url.clone())
            .header(reqwest::header::AUTHORIZATION, self.authorization.clone())
            .json(&RouteReadinessRequest {
                tenant: tenant.into(),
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
