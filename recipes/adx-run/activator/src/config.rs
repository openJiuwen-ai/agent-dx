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
    #[serde(default)]
    pub paused_rebuild_enabled: bool,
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
        let store = RedisRepository::connect(&redis_url, &self.namespace, REDIS_TIMEOUT).await?;
        let mut activator = Activator::with_cache(
            AgentState::new(Arc::new(store.clone())),
            environment,
            self.binding_cache,
        )?;
        activator.paused_rebuild_enabled = self.paused_rebuild_enabled;
        activator.image_resolver = self
            .image_registry_auth_file
            .as_deref()
            .map(ImageResolver::from_file)
            .transpose()?;
        Ok((Arc::new(activator), store))
    }
}

#[cfg(test)]
mod tests {
    use super::ActivatorConfig;

    #[test]
    fn paused_rebuild_is_an_opt_in_standalone_setting() {
        let mut value = serde_json::json!({
            "redis_url": "redis://127.0.0.1:6379",
            "namespace": "test"
        });
        let defaults: ActivatorConfig = serde_json::from_value(value.clone()).unwrap();
        assert!(!defaults.paused_rebuild_enabled);
        value["paused_rebuild_enabled"] = true.into();
        let enabled: ActivatorConfig = serde_json::from_value(value).unwrap();
        assert!(enabled.paused_rebuild_enabled);
    }
}
