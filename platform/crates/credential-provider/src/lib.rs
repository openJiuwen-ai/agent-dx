//! Credential capability for access control (Egress requirement, module M3).
//!
//! Data shapes live in [`adx_core::access_control`]; this crate owns the
//! runtime capability on top of them: the [`CredentialProvider`] contract
//! with its backends, the deployment-owned [`ProviderRegistry`] (assembled
//! through the built-in backend table, [`BUILTIN_BACKENDS`]), and the
//! egress-side lease cache ([`cache`]). Secret values cross this boundary
//! only inside trusted processes; public ADX APIs carry references
//! exclusively.
//!
//! Three identities operate on one secret: the administrator records the
//! value in the credential service itself (see the module document's
//! upload chapter), the control plane observes metadata through
//! [`CredentialProvider::describe`] for publish prechecks (M7), and the
//! trusted egress path resolves values through [`CredentialProvider::read`]
//! against the lease cache (M6).

pub mod cache;
pub mod grpc;
pub mod mock;

use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc, time::Duration};

use adx_core::{Error, Result};
use serde::Deserialize;

pub use adx_core::access_control::{CredentialRef, CURRENT_VERSION};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Deadline for one credential-service round trip. Publish prechecks fail
/// closed instead of waiting on a stalled credential service.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Default egress-side lease retention before a fresh read is required.
/// The provider stamps it; the cache never extends it on a hit.
pub const LEASE_CACHE_SECONDS: u64 = 60;

/// Metadata about a referenced secret, without its value.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretMetadata {
    pub exists: bool,
    pub version_resolvable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_version: Option<String>,
    pub within_readable_scope: bool,
}

impl SecretMetadata {
    /// The publish precheck requires existence, a resolvable version and a
    /// readable scope; anything less fails closed.
    fn publishable(&self) -> bool {
        self.exists && self.version_resolvable && self.within_readable_scope
    }

    fn precheck_failure(&self) -> Option<Error> {
        if self.publishable() {
            return None;
        }
        let reason = if !self.exists {
            "secret does not exist"
        } else if !self.version_resolvable {
            "referenced version cannot be resolved"
        } else {
            "credential is outside the readable scope"
        };
        Some(Error::Unavailable(format!(
            "CREDENTIAL_UNAVAILABLE: {reason}"
        )))
    }
}

/// A resolved secret value plus its usable lifetime, confined to trusted
/// processes. `expires_at` reflects a credential-service expiry when present;
/// `cache_until` bounds reuse before a fresh read.
#[derive(Clone)]
pub struct CredentialLease {
    pub value: Vec<u8>,
    pub resolved_version: String,
    pub cache_until: std::time::SystemTime,
    pub expires_at: Option<std::time::SystemTime>,
}

impl std::fmt::Debug for CredentialLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CredentialLease")
            .field("value", &format!("[redacted {} bytes]", self.value.len()))
            .field("resolved_version", &self.resolved_version)
            .field("cache_until", &self.cache_until)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Credential service adapter contract. Implementations perform one network
/// round trip per call and are shared across all tenants: per-tenant state
/// lives in the credential service, not in the adapter.
pub trait CredentialProvider: Send + Sync {
    /// Metadata-only probe used by publish prechecks. Never returns values.
    fn describe<'a>(
        &'a self,
        reference: &'a CredentialRef,
    ) -> BoxFuture<'a, Result<SecretMetadata>>;
    /// Runtime secret read. Only invoked by trusted egress components.
    fn read<'a>(
        &'a self,
        reference: &'a CredentialRef,
        operation_id: &'a str,
    ) -> BoxFuture<'a, Result<CredentialLease>>;
}

/// Deployment-owned provider registration. Provider authentication material
/// belongs to this configuration, not to business requests.
#[derive(Clone, Debug, Deserialize)]
pub struct ProviderConfig {
    /// Registry name referenced by credential bindings.
    pub name: String,
    /// Backend kind: "mock" or "grpc" (external credential service process).
    pub backend: String,
    /// Node-local endpoint of the external credential service: a Unix
    /// socket path (optionally `unix://`-prefixed) in an owner-only
    /// (0700) directory with the socket accessible only by its owner
    /// (0600). `host:port` authorities are rejected because this protocol
    /// has no caller authentication. Required for "grpc".
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Per-call round-trip deadline for the external service, in
    /// milliseconds ("grpc").
    #[serde(default = "default_provider_timeout_ms")]
    pub timeout_ms: u64,
    /// Inlined secrets (mock).
    #[serde(default)]
    pub secrets: BTreeMap<String, mock::MockSecret>,
}

fn default_provider_timeout_ms() -> u64 {
    grpc::DEFAULT_PROVIDER_TIMEOUT_MS
}

/// Deployment-configured set of credential providers.
#[derive(Clone, Default)]
pub struct ProviderRegistry {
    providers: BTreeMap<String, Arc<dyn CredentialProvider>>,
}

/// Backend constructor: turns one deployment config into a provider. The
/// backend table maps backend kinds to these; the deployment config maps
/// registry names to backend kinds.
pub type BackendConstructor = fn(&ProviderConfig) -> Result<Arc<dyn CredentialProvider>>;

fn mock_backend(config: &ProviderConfig) -> Result<Arc<dyn CredentialProvider>> {
    Ok(Arc::new(mock::MockProvider::new(config)?))
}

/// Compile-time built-in backends: the backend kinds every deployment
/// can reference. Extending the set for a new backend kind is a
/// compile-time change — implement [`CredentialProvider`], add a
/// constructor and one entry here — or register a constructor
/// programmatically through [`BackendTable::with_backend`] before
/// assembly.
pub const BUILTIN_BACKENDS: &[(&str, BackendConstructor)] =
    &[("mock", mock_backend), ("grpc", grpc::grpc_backend)];

/// Backend-kind table: the compile-time registration source that
/// provider construction resolves through. [`BackendTable::builtins`]
/// seeds the built-in kinds; [`BackendTable::with_backend`] is the
/// programmatic seam for extension code that cannot edit the table.
#[derive(Clone, Default)]
pub struct BackendTable {
    constructors: BTreeMap<String, BackendConstructor>,
}

impl BackendTable {
    /// The built-in backend kinds every deployment can reference.
    pub fn builtins() -> Self {
        let mut table = Self::default();
        for (kind, constructor) in BUILTIN_BACKENDS {
            table.constructors.insert((*kind).to_owned(), *constructor);
        }
        table
    }

    /// Register one more backend kind programmatically; duplicate kinds
    /// fail closed like every other registration.
    pub fn with_backend(
        mut self,
        kind: impl Into<String>,
        constructor: BackendConstructor,
    ) -> Result<Self> {
        let kind = kind.into();
        if self.constructors.contains_key(&kind) {
            return Err(Error::Invalid(format!(
                "duplicate credential provider backend: {kind}"
            )));
        }
        self.constructors.insert(kind, constructor);
        Ok(self)
    }

    /// Resolve one backend kind to its constructor.
    pub fn get(&self, kind: &str) -> Option<BackendConstructor> {
        self.constructors.get(kind).copied()
    }

    /// Registered backend kinds.
    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.constructors.keys().map(String::as_str)
    }
}

impl ProviderRegistry {
    /// Assemble from deployment config through the built-in backends.
    pub fn from_config(configs: &[ProviderConfig]) -> Result<Self> {
        Self::assemble(BackendTable::builtins(), configs)
    }

    /// Assemble from deployment config through an extended backend table
    /// (compile-time extension: seed with [`BackendTable::builtins`],
    /// then [`BackendTable::with_backend`]). Unknown backend kinds and
    /// duplicate registry names fail closed.
    pub fn assemble(backends: BackendTable, configs: &[ProviderConfig]) -> Result<Self> {
        let mut providers = BTreeMap::new();
        for config in configs {
            let constructor = backends.get(&config.backend).ok_or_else(|| {
                Error::Invalid(format!(
                    "unsupported credential provider backend: {}",
                    config.backend
                ))
            })?;
            let provider = constructor(config)?;
            if providers.insert(config.name.clone(), provider).is_some() {
                return Err(Error::Invalid(format!(
                    "duplicate credential provider name: {}",
                    config.name
                )));
            }
        }
        Ok(Self { providers })
    }

    /// Add one pre-built provider under a deployment-chosen name. Assembly
    /// and test harnesses use this to install providers they must observe
    /// directly; duplicate names fail closed like [`Self::from_config`].
    pub fn with_provider(
        mut self,
        name: impl Into<String>,
        provider: Arc<dyn CredentialProvider>,
    ) -> Result<Self> {
        let name = name.into();
        if self.providers.contains_key(&name) {
            return Err(Error::Invalid(format!(
                "duplicate credential provider name: {name}"
            )));
        }
        self.providers.insert(name, provider);
        Ok(self)
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn CredentialProvider>> {
        self.providers.get(name).cloned()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.providers.keys().map(String::as_str)
    }
}

/// Evaluate the publish precheck for one describe result.
pub fn precheck(metadata: &SecretMetadata) -> Result<()> {
    match metadata.precheck_failure() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_extensions_do_not_grant_read_access() {
        let mut wire = serde_json::json!({
            "exists": true, "versionResolvable": true, "withinReadableScope": false,
            "futureHint": "available"
        });
        let metadata: SecretMetadata = serde_json::from_value(wire.clone()).unwrap();
        assert!(precheck(&metadata).is_err());
        assert!(serde_json::to_value(metadata)
            .unwrap()
            .get("futureHint")
            .is_none());
        wire["withinReadableScope"] = "yes".into();
        assert!(serde_json::from_value::<SecretMetadata>(wire.clone()).is_err());
        wire.as_object_mut().unwrap().remove("withinReadableScope");
        assert!(serde_json::from_value::<SecretMetadata>(wire).is_err());
    }

    #[test]
    fn precheck_requires_existence_resolution_and_scope() {
        let passing = SecretMetadata {
            exists: true,
            version_resolvable: true,
            current_version: Some("v2".into()),
            within_readable_scope: true,
        };
        assert!(precheck(&passing).is_ok());
        assert!(precheck(&SecretMetadata {
            exists: false,
            ..passing.clone()
        })
        .is_err());
        assert!(precheck(&SecretMetadata {
            version_resolvable: false,
            ..passing
        })
        .is_err());
        assert!(precheck(&SecretMetadata {
            exists: true,
            version_resolvable: true,
            within_readable_scope: false,
            current_version: None,
        })
        .is_err());
    }

    #[test]
    fn registry_rejects_unknown_backends_and_duplicate_names() {
        let configs = vec![ProviderConfig {
            name: "one".into(),
            backend: "mock".into(),
            endpoint: None,
            timeout_ms: grpc::DEFAULT_PROVIDER_TIMEOUT_MS,
            secrets: BTreeMap::new(),
        }];
        assert!(ProviderRegistry::from_config(&configs).is_ok());
        let mut duplicates = configs.clone();
        duplicates.push(configs[0].clone());
        assert!(ProviderRegistry::from_config(&duplicates).is_err());
        let mut unknown = configs;
        unknown[0].backend = "google".into();
        assert!(ProviderRegistry::from_config(&unknown).is_err());
    }

    #[test]
    fn registry_with_provider_rejects_duplicate_names() {
        let provider = Arc::new(mock::MockProvider::default());
        let registry = ProviderRegistry::default()
            .with_provider("one", provider.clone())
            .unwrap();
        assert!(registry.clone().with_provider("one", provider).is_err());
        assert_eq!(registry.names().collect::<Vec<_>>(), vec!["one"]);
        assert!(registry.get("one").is_some());
        assert!(registry.get("two").is_none());
    }

    #[test]
    fn backend_table_exposes_the_builtin_kinds() {
        let table = BackendTable::builtins();
        assert_eq!(table.kinds().collect::<Vec<_>>(), vec!["grpc", "mock"]);
        for (kind, _) in BUILTIN_BACKENDS {
            assert!(table.get(kind).is_some(), "{kind}");
        }
        assert!(table.get("other").is_none());
    }

    #[test]
    fn backend_table_registers_programmatic_kinds_fail_closed() {
        let extended = BackendTable::builtins()
            .with_backend("mock-alias", mock_backend)
            .unwrap();
        assert!(extended.get("mock-alias").is_some());
        // Duplicate kinds fail closed, built-in and programmatic alike.
        assert!(extended
            .clone()
            .with_backend("mock-alias", mock_backend)
            .is_err());
        assert!(BackendTable::builtins()
            .with_backend("mock", mock_backend)
            .is_err());
    }

    #[test]
    fn assemble_resolves_programmatically_registered_backends() {
        fn aliased_mock(config: &ProviderConfig) -> Result<Arc<dyn CredentialProvider>> {
            mock_backend(config)
        }
        let configs = vec![ProviderConfig {
            name: "aliased".into(),
            backend: "mock-alias".into(),
            endpoint: None,
            timeout_ms: grpc::DEFAULT_PROVIDER_TIMEOUT_MS,
            secrets: BTreeMap::new(),
        }];
        // The built-in table alone rejects the kind; the extended table
        // resolves it through the same assembly path.
        assert!(ProviderRegistry::from_config(&configs).is_err());
        let registry = ProviderRegistry::assemble(
            BackendTable::builtins()
                .with_backend("mock-alias", aliased_mock)
                .unwrap(),
            &configs,
        )
        .unwrap();
        assert!(registry.get("aliased").is_some());
        // Unknown kinds name the kind in the error.
        let mut unknown = configs;
        unknown[0].backend = "google".into();
        let error = ProviderRegistry::assemble(BackendTable::builtins(), &unknown)
            .err()
            .expect("unknown backend fails closed");
        assert!(error.to_string().contains("google"), "{error}");
    }

    #[test]
    fn provider_configuration_parses_from_deployment_json() {
        let value: Vec<ProviderConfig> = serde_json::from_str(
            r#"[{"name":"demo","backend":"mock","secrets":{"demo-secret":{"value":"token","version":"v1"}}}]"#,
        )
        .unwrap();
        assert_eq!(value.len(), 1);
        assert_eq!(value[0].name, "demo");
        assert_eq!(value[0].backend, "mock");
        assert_eq!(
            value[0]
                .secrets
                .get("demo-secret")
                .map(|s| s.value.as_str()),
            Some("token")
        );
        let grpc_config: Vec<ProviderConfig> = serde_json::from_str(
            r#"[{"name":"external","backend":"grpc","endpoint":"/run/credential.sock","timeout_ms":750}]"#,
        )
        .unwrap();
        assert_eq!(grpc_config[0].backend, "grpc");
        assert_eq!(
            grpc_config[0].endpoint.as_deref(),
            Some("/run/credential.sock")
        );
        assert_eq!(grpc_config[0].timeout_ms, 750);
        let defaulted: Vec<ProviderConfig> = serde_json::from_str(
            r#"[{"name":"external","backend":"grpc","endpoint":"/run/credential.sock"}]"#,
        )
        .unwrap();
        assert_eq!(defaulted[0].timeout_ms, grpc::DEFAULT_PROVIDER_TIMEOUT_MS);
        let extended = serde_json::from_str::<Vec<ProviderConfig>>(
            r#"[{"name":"demo","backend":"mock","endpoint":"https://broker.internal","auth_token":"t"}]"#,
        );
        let extended = extended.unwrap();
        assert_eq!(extended[0].backend, "mock");
        assert!(extended[0].secrets.is_empty());
    }

    #[test]
    fn lease_debug_output_redacts_the_secret_value() {
        let lease = CredentialLease {
            value: b"secret-token".to_vec(),
            resolved_version: "v7".into(),
            cache_until: std::time::SystemTime::UNIX_EPOCH,
            expires_at: None,
        };
        let rendered = format!("{lease:?}");
        assert!(rendered.contains("[redacted 12 bytes]"), "{rendered}");
        assert!(!rendered.contains("secret-token"));
    }
}
