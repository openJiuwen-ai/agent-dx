//! Configuration for the standalone Activator.
use crate::{
    image_resolution::ImageResolver, registration::RegistrationConfig, Activator, CacheSettings,
    Result,
};
use adx_agent_core::{environment::Environment, limits, network::PlatformEgress};
use adx_agent_store::{AgentState, RedisRepository};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc, time::Duration};

const REDIS_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivatorConfig {
    pub redis_url: String,
    #[serde(default)]
    pub redis_password_env: Option<String>,
    pub namespace: String,
    pub egress_isolation: Option<PlatformEgress>,
    #[serde(default = "default_request_timeout_seconds")]
    request_timeout_seconds: u64,
    #[serde(default)]
    pub binding_cache: CacheSettings,
    pub registration: Option<RegistrationConfig>,
    pub service_pool_redis_run_id: Option<String>,
    pub service_pool_redis_replid: Option<String>,
    pub service_pool_metrics: Option<crate::pool_metrics::MetricsSettings>,
    /// Docker config for publish-time OCI tag resolution. Only listed registries are queried.
    pub image_registry_auth_file: Option<PathBuf>,
}

fn default_request_timeout_seconds() -> u64 {
    limits::ENVIRONMENT_REQUEST_TIMEOUT.as_secs()
}

impl ActivatorConfig {
    pub fn request_timeout(&self) -> Duration {
        Duration::from_secs(self.request_timeout_seconds)
    }

    pub fn resolved_redis_url(&self) -> Result<String> {
        adx_core::redis_url::resolve(&self.redis_url, self.redis_password_env.as_deref())
            .map_err(crate::Error::Invalid)
    }

    /// Returns an error if Redis is unavailable or the cache settings are invalid.
    pub async fn connect(
        &self,
        environment: Arc<dyn Environment>,
    ) -> Result<(Arc<Activator>, RedisRepository)> {
        let redis_url = self.resolved_redis_url()?;
        let mut store =
            RedisRepository::connect(&redis_url, &self.namespace, REDIS_TIMEOUT).await?;
        match (
            &self.service_pool_redis_run_id,
            &self.service_pool_redis_replid,
        ) {
            (Some(id), Some(replid)) => store.pin_pool_authority(id, replid).await?,
            (None, None) => {}
            _ => {
                return Err(crate::Error::Invalid(
                    "shared pools require both Redis identity pins".into(),
                ))
            }
        }
        let mut activator = Activator::with_cache(
            AgentState::new(Arc::new(store.clone())),
            environment,
            self.binding_cache,
        )?;
        activator.pool_bus = Some(store.clone());
        activator.pool_metrics = self
            .service_pool_metrics
            .as_ref()
            .map(crate::pool_metrics::MetricsClient::new)
            .transpose()?;
        activator.image_resolver = self
            .image_registry_auth_file
            .as_deref()
            .map(ImageResolver::from_file)
            .transpose()?;
        Ok((Arc::new(activator), store))
    }
}
