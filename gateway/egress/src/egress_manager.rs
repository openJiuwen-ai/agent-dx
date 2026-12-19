//! Node-side egress execution face: the installed static configuration per
//! environment and adjudication against it.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;

use adx_core::inline_access::EnvironmentAccessConfig;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};

use crate::egress_engine::{adjudicate, normalize, Decision, Denial, EgressRequest};
use crate::egress_source::SourceRegistry;

struct EgressEntry {
    runtime_id: String,
    sandbox_ip: IpAddr,
    config: Arc<EnvironmentAccessConfig>,
}

#[derive(Default)]
struct EgressState {
    entries: BTreeMap<String, EgressEntry>,
}

/// Holds one installed configuration per managed environment and
/// adjudicates diverted requests against it.
pub struct EgressManager {
    state: tokio::sync::Mutex<EgressState>,
}

impl EgressManager {
    pub fn new() -> Self {
        Self {
            state: tokio::sync::Mutex::new(EgressState::default()),
        }
    }

    /// Install or replace one environment's static configuration and
    /// register its sandbox source as managed.
    pub async fn install(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: IpAddr,
        config: EnvironmentAccessConfig,
        sources: &SourceRegistry,
    ) -> Result<()> {
        if identity.runtime_id.trim().is_empty() {
            return Err(Error::Invalid("runtime identity required".into()));
        }
        config.validate()?;
        let mut state = self.state.lock().await;
        sources.replace_managed_environment(
            sandbox_ip,
            &identity.runtime_id,
            &identity.environment_id,
        );
        state.entries.insert(
            identity.environment_id.clone(),
            EgressEntry {
                runtime_id: identity.runtime_id.clone(),
                sandbox_ip,
                config: Arc::new(config),
            },
        );
        Ok(())
    }

    /// Delete one environment's entry. Returns the bound runtime, if any.
    pub async fn drop_entry(&self, environment_id: &str) -> Option<String> {
        self.state
            .lock()
            .await
            .entries
            .remove(environment_id)
            .map(|entry| entry.runtime_id)
    }

    /// Release every entry still bound to one orphaned runtime.
    pub async fn drop_runtime(&self, runtime_id: &str) -> Vec<String> {
        let mut state = self.state.lock().await;
        let released: Vec<String> = state
            .entries
            .iter()
            .filter(|(_, entry)| entry.runtime_id == runtime_id)
            .map(|(environment_id, _)| environment_id.clone())
            .collect();
        for environment_id in &released {
            state.entries.remove(environment_id);
        }
        released
    }

    /// The installed source IP for one environment, for internal checks.
    pub async fn installed_ip(&self, environment_id: &str) -> Option<IpAddr> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .map(|entry| entry.sandbox_ip)
    }

    /// Adjudicate one request against the installed configuration.
    pub async fn authorize(&self, environment_id: &str, request: &EgressRequest) -> Decision {
        let normalized = match normalize(request) {
            Ok(normalized) => normalized,
            Err(denial) => return Decision::Deny(denial),
        };
        let config = self
            .state
            .lock()
            .await
            .entries
            .get(environment_id)
            .map(|entry| entry.config.clone());
        let Some(config) = config else {
            return Decision::Deny(Denial::new(
                adx_core::access_control::AccessErrorCode::PermissionDenied,
                "environment is not access-managed",
            ));
        };
        adjudicate(&config, &normalized)
    }
}

impl Default for EgressManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_source::SourceResolver;
    use adx_core::access_control::AccessErrorCode;
    use adx_core::inline_access::{EgressMatch, EgressRule, InlinePolicy};

    fn identity() -> RuntimeIdentity {
        RuntimeIdentity {
            environment_id: "env-1".into(),
            runtime_id: "rt-1".into(),
            ownership_generation: 1,
        }
    }

    fn config(rules: Vec<EgressRule>) -> EnvironmentAccessConfig {
        EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy { rules }),
        }
    }

    fn get_rule() -> EgressRule {
        EgressRule {
            r#match: EgressMatch {
                scheme: "http".into(),
                host: "example.test".into(),
                port: 80,
                method: Some("GET".into()),
                path_exact: Some("/".into()),
            },
            set_request_headers: Default::default(),
        }
    }

    #[tokio::test]
    async fn installed_rules_authorize_until_dropped() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        manager
            .install(&identity(), ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        assert!(matches!(
            manager.authorize("env-1", &request).await,
            Decision::Allow(_)
        ));
        assert!(matches!(
            manager.authorize("env-2", &request).await,
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
        assert_eq!(manager.drop_entry("env-1").await.as_deref(), Some("rt-1"));
        assert!(matches!(
            manager.authorize("env-1", &request).await,
            Decision::Deny(_)
        ));
    }

    #[tokio::test]
    async fn managed_empty_configuration_still_denies_every_request() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        manager
            .install(
                &identity(),
                ip,
                EnvironmentAccessConfig::default(),
                &sources,
            )
            .await
            .unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        assert!(matches!(
            manager.authorize("env-1", &request).await,
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn reinstalling_an_environment_retires_its_previous_source_address() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let old_ip: IpAddr = "10.0.0.2".parse().unwrap();
        let new_ip: IpAddr = "10.0.0.3".parse().unwrap();
        let first = RuntimeIdentity {
            environment_id: "env-1".into(),
            runtime_id: "rt-1".into(),
            ownership_generation: 1,
        };
        let second = RuntimeIdentity {
            environment_id: "env-1".into(),
            runtime_id: "rt-2".into(),
            ownership_generation: 2,
        };
        manager
            .install(&first, old_ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        manager
            .install(&second, new_ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        assert!(sources.resolve(old_ip).is_none());
        assert_eq!(sources.resolve(new_ip).unwrap().runtime_id, "rt-2");
        assert_eq!(manager.drop_entry("env-1").await.as_deref(), Some("rt-2"));
    }

    #[tokio::test]
    async fn invalid_configurations_are_rejected() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let mut bad = get_rule();
        bad.r#match.host = "bad host".into();
        let error = manager
            .install(
                &identity(),
                "10.0.0.2".parse().unwrap(),
                config(vec![bad]),
                &sources,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
        let empty_inline = EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy { rules: vec![] }),
        };
        assert!(matches!(
            manager
                .install(
                    &identity(),
                    "10.0.0.2".parse().unwrap(),
                    empty_inline,
                    &sources
                )
                .await
                .unwrap_err(),
            Error::Invalid(_)
        ));
    }
}
