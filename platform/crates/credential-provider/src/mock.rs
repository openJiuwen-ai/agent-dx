//! In-process credential provider for tests and E2E deployments. Registered
//! under a deployment-chosen name like any other backend.
use crate::{
    BoxFuture, CredentialLease, CredentialProvider, CredentialRef, ProviderConfig, SecretMetadata,
    CURRENT_VERSION, LEASE_CACHE_SECONDS,
};
use adx_core::{Error, Result};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

/// One inlined secret. A non-readable secret models an authorization scope
/// failure; a fixed `version` models versioned rotation.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MockSecret {
    pub value: String,
    #[serde(default = "default_true")]
    pub readable: bool,
    /// Current version identifier; defaults to "v1".
    #[serde(default = "default_version")]
    pub version: String,
}

fn default_true() -> bool {
    true
}

fn default_version() -> String {
    "v1".into()
}

pub struct MockProvider {
    secrets: BTreeMap<String, MockSecret>,
    reads: std::sync::atomic::AtomicU64,
}

impl MockProvider {
    pub fn new(config: &ProviderConfig) -> Result<Self> {
        Ok(Self {
            secrets: config.secrets.clone(),
            reads: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Build a provider from inlined secrets directly; test harnesses use
    /// this instead of going through a deployment config.
    pub fn with_secrets(secrets: BTreeMap<String, MockSecret>) -> Self {
        Self {
            secrets,
            reads: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Number of runtime reads this provider attempted, successful or not.
    /// Publish prechecks and credential-cache hits never consult it, so the
    /// counter witnesses live dispatch attempts only.
    pub fn read_count(&self) -> u64 {
        self.reads.load(std::sync::atomic::Ordering::Acquire)
    }

    fn resolved(&self, reference: &CredentialRef) -> Option<(&MockSecret, String)> {
        let secret = self.secrets.get(&reference.secret_id)?;
        let version = if reference.version == CURRENT_VERSION {
            secret.version.clone()
        } else {
            reference.version.clone()
        };
        (version == secret.version).then_some((secret, version))
    }
}

impl Default for MockProvider {
    fn default() -> Self {
        Self::with_secrets(BTreeMap::new())
    }
}

impl CredentialProvider for MockProvider {
    fn describe<'a>(
        &'a self,
        reference: &'a CredentialRef,
    ) -> BoxFuture<'a, Result<SecretMetadata>> {
        Box::pin(async move {
            let Some(secret) = self.secrets.get(&reference.secret_id) else {
                return Ok(SecretMetadata {
                    exists: false,
                    version_resolvable: false,
                    current_version: None,
                    within_readable_scope: false,
                });
            };
            let resolvable =
                reference.version == CURRENT_VERSION || reference.version == secret.version;
            Ok(SecretMetadata {
                exists: true,
                version_resolvable: resolvable,
                current_version: Some(secret.version.clone()),
                within_readable_scope: secret.readable,
            })
        })
    }

    fn read<'a>(
        &'a self,
        reference: &'a CredentialRef,
        _operation_id: &'a str,
    ) -> BoxFuture<'a, Result<CredentialLease>> {
        Box::pin(async move {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let Some((secret, version)) = self.resolved(reference) else {
                return Err(Error::NotFound);
            };
            if !secret.readable {
                return Err(Error::Unavailable(
                    "CREDENTIAL_UNAVAILABLE: credential is outside the readable scope".into(),
                ));
            }
            Ok(CredentialLease {
                value: secret.value.clone().into_bytes(),
                resolved_version: version,
                cache_until: SystemTime::now() + Duration::from_secs(LEASE_CACHE_SECONDS),
                expires_at: None,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::precheck;

    fn reference(secret_id: &str, version: &str) -> CredentialRef {
        CredentialRef {
            provider: "mock".into(),
            secret_id: secret_id.into(),
            version: version.into(),
        }
    }

    fn provider() -> MockProvider {
        let mut secrets = BTreeMap::new();
        secrets.insert(
            "code-bot".into(),
            MockSecret {
                value: "token-1".into(),
                readable: true,
                version: "v2".into(),
            },
        );
        secrets.insert(
            "sealed".into(),
            MockSecret {
                value: "token-2".into(),
                readable: false,
                version: "v1".into(),
            },
        );
        MockProvider::with_secrets(secrets)
    }

    #[tokio::test]
    async fn describe_covers_existence_scope_and_resolution() {
        let provider = provider();
        let present = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await
            .unwrap();
        assert!(present.exists && present.version_resolvable && present.within_readable_scope);
        assert_eq!(present.current_version.as_deref(), Some("v2"));
        assert!(precheck(&present).is_ok());

        let absent = provider
            .describe(&reference("missing", CURRENT_VERSION))
            .await
            .unwrap();
        assert!(!absent.exists);

        let sealed = provider
            .describe(&reference("sealed", CURRENT_VERSION))
            .await
            .unwrap();
        assert!(sealed.exists && !sealed.within_readable_scope);

        let stale = provider
            .describe(&reference("code-bot", "v1"))
            .await
            .unwrap();
        assert!(stale.exists && !stale.version_resolvable);
    }

    #[tokio::test]
    async fn read_resolves_current_and_fixed_versions() {
        let provider = provider();
        let lease = provider
            .read(&reference("code-bot", CURRENT_VERSION), "op-1")
            .await
            .unwrap();
        assert_eq!(lease.value, b"token-1");
        assert_eq!(lease.resolved_version, "v2");

        let fixed = provider
            .read(&reference("code-bot", "v2"), "op-1")
            .await
            .unwrap();
        assert_eq!(fixed.resolved_version, "v2");

        assert!(provider
            .read(&reference("code-bot", "v1"), "op-1")
            .await
            .is_err());
        assert!(provider
            .read(&reference("sealed", CURRENT_VERSION), "op-1")
            .await
            .is_err());
        assert!(provider
            .read(&reference("missing", CURRENT_VERSION), "op-1")
            .await
            .is_err());
    }

    #[tokio::test]
    async fn read_counter_counts_only_runtime_read_attempts() {
        let provider = provider();
        assert_eq!(provider.read_count(), 0);
        let _ = provider
            .describe(&reference("code-bot", CURRENT_VERSION))
            .await;
        assert_eq!(provider.read_count(), 0, "precheck probes never count");
        let _ = provider
            .read(&reference("missing", CURRENT_VERSION), "op-1")
            .await;
        assert_eq!(provider.read_count(), 1, "failed reads count as attempts");
        let _ = provider
            .read(&reference("code-bot", CURRENT_VERSION), "op-1")
            .await;
        assert_eq!(provider.read_count(), 2);
    }

    #[test]
    fn mock_configuration_parses_inline_secrets() {
        let config: ProviderConfig = serde_json::from_str(
            r#"{"name":"mock","backend":"mock","secrets":{"code-bot":{"value":"token","version":"v2"}}}"#,
        )
        .unwrap();
        assert!(MockProvider::new(&config).is_ok());
    }
}
