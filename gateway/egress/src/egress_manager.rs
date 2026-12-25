//! Node-side egress execution face: the installed static configuration per
//! environment and adjudication against it.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;

use adx_core::inline_access::EnvironmentAccessConfig;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};

use crate::egress_engine::{adjudicate, normalize, Decision, Denial, EgressRequest};
use crate::egress_pool::Pool;
use crate::egress_source::{SourceMapping, SourceRegistry};
use tokio::sync::watch;

struct Transports {
    pool: Arc<Pool>,
    lifetime: watch::Sender<()>,
}

struct EgressEntry {
    transports: Option<Transports>,
    ownership_generation: u64,
    runtime_revision: Option<u64>,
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
        // A delayed RPC may arrive after a restart in the same generation.
        // Compare revisions only for runtime IDs recognized by the platform.
        let runtime_revision = adx_core::runtime_revision(
            &identity.environment_id,
            identity.ownership_generation,
            &identity.runtime_id,
        );
        let mut state = self.state.lock().await;
        if let Some(entry) = state.entries.get(&identity.environment_id) {
            let same_generation = entry.ownership_generation == identity.ownership_generation;
            if entry.ownership_generation > identity.ownership_generation
                || (same_generation
                    && entry
                        .runtime_revision
                        .zip(runtime_revision)
                        .is_some_and(|(current, incoming)| current > incoming))
            {
                return Err(Error::Conflict);
            }
            if same_generation
                && entry.runtime_id == identity.runtime_id
                && entry.sandbox_ip == sandbox_ip
            {
                // A stale replay cannot reclaim another runtime's IP.
                if entry.transports.is_none() {
                    return Err(Error::Conflict);
                }
                // Replaying an unchanged binding must not interrupt a live stream.
                if *entry.config == config {
                    return Ok(());
                }
            }
        }
        let displaced =
            sources.replace_source(sandbox_ip, &identity.runtime_id, &identity.environment_id);
        // Keep the old revision guard until normal teardown, even when
        // another environment takes ownership of this IP.
        let retired = displaced.and_then(|old| {
            state
                .entries
                .get_mut(&old.environment_id)?
                .transports
                .take()
        });
        let replaced = state.entries.insert(
            identity.environment_id.clone(),
            EgressEntry {
                transports: Some(Transports {
                    pool: Arc::new(Pool::new()),
                    lifetime: watch::channel(()).0,
                }),
                ownership_generation: identity.ownership_generation,
                runtime_revision,
                runtime_id: identity.runtime_id.clone(),
                sandbox_ip,
                config: Arc::new(config),
            },
        );
        drop(state);
        drop((retired, replaced));
        Ok(())
    }

    pub(crate) async fn binding(
        &self,
        mapping: &SourceMapping,
        ip: IpAddr,
        request: &EgressRequest,
    ) -> Option<(Arc<Pool>, watch::Receiver<()>, Decision)> {
        let state = self.state.lock().await;
        let entry = state.entries.get(&mapping.environment_id)?;
        if entry.runtime_id != mapping.runtime_id || entry.sandbox_ip != ip {
            return None;
        }
        let transports = entry.transports.as_ref()?;
        let pool = transports.pool.clone();
        let revoked = transports.lifetime.subscribe();
        let config = entry.config.clone();
        drop(state);
        Some((pool, revoked, decide(&config, request)))
    }

    pub(crate) async fn expire_idle(&self) {
        let pools: Vec<_> = self
            .state
            .lock()
            .await
            .entries
            .values()
            .filter_map(|e| Some(e.transports.as_ref()?.pool.clone()))
            .collect();
        let now = tokio::time::Instant::now();
        for pool in pools {
            pool.expire(now);
        }
    }

    /// Serialize source removal with installs so a late cleanup cannot
    /// erase the source of a replacement installed between the two updates.
    pub async fn drop_entry(
        &self,
        environment_id: &str,
        sources: &SourceRegistry,
    ) -> Option<String> {
        let mut state = self.state.lock().await;
        let entry = state.entries.remove(environment_id)?;
        sources.forget_environment(environment_id);
        drop(state);
        Some(entry.runtime_id)
    }

    /// Release only entries still bound to the orphaned runtime.
    pub async fn drop_runtime(&self, runtime_id: &str, sources: &SourceRegistry) {
        let mut state = self.state.lock().await;
        let mut retired = Vec::new();
        state.entries.retain(|environment_id, entry| {
            if entry.runtime_id != runtime_id {
                return true;
            }
            sources.forget_environment(environment_id);
            retired.push(entry.transports.take());
            false
        });
        drop(state);
    }

    /// The installed source IP for one environment, for internal checks.
    pub async fn installed_ip(&self, environment_id: &str) -> Option<IpAddr> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .filter(|entry| entry.transports.is_some())
            .map(|entry| entry.sandbox_ip)
    }

    /// Adjudicate one request against the installed configuration.
    pub async fn authorize(&self, environment_id: &str, request: &EgressRequest) -> Decision {
        let config = self
            .state
            .lock()
            .await
            .entries
            .get(environment_id)
            .filter(|entry| entry.transports.is_some())
            .map(|entry| entry.config.clone());
        let Some(config) = config else {
            return Decision::Deny(Denial::new(
                adx_core::access_control::AccessErrorCode::PermissionDenied,
                "environment is not access-managed",
            ));
        };
        decide(&config, request)
    }
}

fn decide(config: &EnvironmentAccessConfig, request: &EgressRequest) -> Decision {
    match normalize(request) {
        Ok(normalized) => adjudicate(config, &normalized),
        Err(denial) => Decision::Deny(denial),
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
        assert_eq!(
            manager.drop_entry("env-1", &sources).await.as_deref(),
            Some("rt-1")
        );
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
        assert!(matches!(
            manager
                .install(&first, old_ip, config(vec![get_rule()]), &sources)
                .await,
            Err(Error::Conflict)
        ));
        manager.drop_runtime(&first.runtime_id, &sources).await;
        assert!(sources.resolve(old_ip).is_none());
        assert_eq!(sources.resolve(new_ip).unwrap().runtime_id, "rt-2");
        manager.drop_runtime(&second.runtime_id, &sources).await;
        assert!(sources.resolve(new_ip).is_none());
        assert!(manager.installed_ip("env-1").await.is_none());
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

    #[tokio::test]
    async fn replay_preserves_streams_but_replacement_ip_reuse_and_unbind_cancel_them() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip = "10.0.0.2".parse().unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        let install = async |id: &RuntimeIdentity| {
            manager
                .install(id, ip, config(vec![get_rule()]), &sources)
                .await
                .unwrap();
        };
        let mut id = identity();
        install(&id).await;
        let mapping = sources.resolve(ip).unwrap();
        let (first, rx, _) = manager.binding(&mapping, ip, &request).await.unwrap();
        install(&id).await;
        assert!(rx.has_changed().is_ok());
        let same = manager.binding(&mapping, ip, &request).await.unwrap();
        assert!(Arc::ptr_eq(&first, &same.0));
        id.runtime_id = "rt-2".into();
        install(&id).await;
        assert!(rx.has_changed().is_err());
        assert!(manager.binding(&mapping, ip, &request).await.is_none());
        let mapping = sources.resolve(ip).unwrap();
        let (second, rx, _) = manager.binding(&mapping, ip, &request).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        let displaced = id.clone();
        id.environment_id = "env-2".into();
        id.runtime_id = "rt-3".into();
        install(&id).await;
        assert!(rx.has_changed().is_err());
        let mapping = sources.resolve(ip).unwrap();
        let (_, rx, _) = manager.binding(&mapping, ip, &request).await.unwrap();
        assert!(matches!(
            manager
                .install(&displaced, ip, config(vec![get_rule()]), &sources)
                .await,
            Err(Error::Conflict)
        ));
        manager.drop_runtime("rt-2", &sources).await;
        assert!(rx.has_changed().is_ok());
        manager.drop_runtime("rt-3", &sources).await;
        assert!(rx.has_changed().is_err());
    }
}
