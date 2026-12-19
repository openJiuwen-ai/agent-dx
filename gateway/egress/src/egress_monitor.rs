//! Runtime traffic monitor registration (Egress requirement, module M13,
//! assembly slice).
//!
//! The registry is the node-side resolution point for monitor names. Two
//! registration sources merge into one table at assembly time:
//! compile-time built-ins ([`BUILTIN_MONITORS`] in
//! `adx_core::access_control`, extended by implementing the in-process
//! monitor contract and adding one entry) and deployment-config entries
//! (node.json `egress.monitors`, the endpoints of node-local remote
//! monitor plugin processes). Resolution goes through one lookup path and
//! does not distinguish the source; a name clash between the sources or
//! within the config fails the node at startup instead of resolving
//! ambiguously later.
//!
//! The runtime slice (monitor chain assembly and the per-chunk verdict
//! loop that consumes [`MonitorRegistry::get`]) is design state in the
//! module document; this module lands the registration and resolution
//! contract first, so policy bindings become resolvable the moment the
//! runtime slice arrives.

use std::collections::BTreeMap;

use adx_core::access_control::{validate_monitor_name, BUILTIN_MONITORS};
use adx_core::{Error, Result};
use serde::Deserialize;

/// Lower bound for one remote-monitor verdict wait, in milliseconds.
pub const MIN_TIMEOUT_MS: u64 = 10;
/// Upper bound for one remote-monitor verdict wait, in milliseconds.
pub const MAX_TIMEOUT_MS: u64 = 30_000;

fn default_timeout_ms() -> u64 {
    500
}

/// One deployment-registered remote monitor (node.json
/// `egress.monitors[]`). Kubernetes deployments run the plugin as a
/// sidecar container of the adx-node pod and share a Unix-domain socket
/// through an emptyDir volume; non-Kubernetes deployments run it as a
/// node-local process next to sandboxd. The plugin is same-trust with
/// the Relay process hosting the data plane and sees plaintext traffic.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MonitorConfig {
    /// Registry name policies reference; must not collide with a
    /// built-in monitor or another entry.
    pub name: String,
    /// gRPC endpoint of the plugin process: a Unix-domain socket path or
    /// a node-reachable address.
    pub endpoint: String,
    /// Per-verdict deadline in milliseconds, 10..30000; default 500.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    /// Whether the monitor needs uncompressed response bodies, in which
    /// case the forward loop asks the upstream for identity encoding.
    /// Default false.
    #[serde(default)]
    pub plain_body: bool,
}

/// What one registry slot resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MonitorEntry {
    /// Compile-time built-in monitor: available on every node without
    /// deployment registration. Constructing the in-process instance
    /// from a policy binding's config is the runtime slice's contract;
    /// the registry records the name as resolvable.
    Builtin,
    /// Deployment-registered remote monitor endpoint.
    Remote {
        /// gRPC endpoint of the plugin process.
        endpoint: String,
        /// Per-verdict deadline in milliseconds.
        timeout_ms: u64,
        /// Whether the monitor needs uncompressed response bodies.
        plain_body: bool,
    },
}

/// Node-local monitor registry: one name resolves to one entry, with
/// both registration sources merged. Read-only after assembly; the
/// forward plane resolves policy monitor bindings through
/// [`MonitorRegistry::get`].
#[derive(Clone, Debug)]
pub struct MonitorRegistry {
    entries: BTreeMap<String, MonitorEntry>,
}

impl MonitorRegistry {
    /// Assemble from the deployment config: built-ins register first,
    /// unconditionally; then every configured remote monitor. A name
    /// clash between the sources or a duplicate within the config is a
    /// configuration error — the node fails to start rather than
    /// resolving a name ambiguously at runtime.
    pub fn from_config(configs: &[MonitorConfig]) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for name in BUILTIN_MONITORS {
            entries.insert((*name).to_owned(), MonitorEntry::Builtin);
        }
        for config in configs {
            validate_monitor_name(&config.name)?;
            if config.endpoint.trim().is_empty() {
                return Err(Error::Invalid(format!(
                    "monitor {} has an empty endpoint",
                    config.name
                )));
            }
            if !crate::egress_monitor_grpc::endpoint_shape_is_valid(&config.endpoint) {
                return Err(Error::Invalid(format!(
                    "monitor {} endpoint must be a Unix socket path or a host:port authority",
                    config.name
                )));
            }
            if !(MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS).contains(&config.timeout_ms) {
                return Err(Error::Invalid(format!(
                    "monitor {} timeout_ms must be {}..{}",
                    config.name, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS
                )));
            }
            let entry = MonitorEntry::Remote {
                endpoint: config.endpoint.clone(),
                timeout_ms: config.timeout_ms,
                plain_body: config.plain_body,
            };
            if entries.insert(config.name.clone(), entry).is_some() {
                return Err(Error::Invalid(format!(
                    "monitor name is already registered: {}",
                    config.name
                )));
            }
        }
        Ok(Self { entries })
    }

    /// Resolve one monitor name through the single lookup path shared by
    /// every registration source; `None` means the name is not
    /// registered on this node.
    pub fn get(&self, name: &str) -> Option<&MonitorEntry> {
        self.entries.get(name)
    }

    /// Every registered name, built-ins and deployment entries together.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    /// Whether a name resolves to a compile-time built-in monitor.
    pub fn is_builtin(&self, name: &str) -> bool {
        matches!(self.entries.get(name), Some(MonitorEntry::Builtin))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn remote(name: &str, endpoint: &str) -> MonitorConfig {
        MonitorConfig {
            name: name.into(),
            endpoint: endpoint.into(),
            timeout_ms: 500,
            plain_body: false,
        }
    }

    #[test]
    fn empty_config_yields_the_builtin_monitors() {
        let registry = MonitorRegistry::from_config(&[]).unwrap();
        assert_eq!(
            registry.names().collect::<Vec<_>>(),
            vec!["byte_budget", "byte_rate", "duration", "token_budget"]
        );
        for name in BUILTIN_MONITORS {
            assert!(matches!(registry.get(name), Some(MonitorEntry::Builtin)));
        }
        assert!(registry.get("not-registered").is_none());
    }

    #[test]
    fn config_entries_merge_with_builtins_into_one_table() {
        let registry =
            MonitorRegistry::from_config(&[remote("safety", "/run/egress/safety.sock")]).unwrap();
        // One lookup path, no source distinction.
        assert!(registry.is_builtin("duration"));
        match registry.get("safety") {
            Some(MonitorEntry::Remote {
                endpoint,
                timeout_ms,
                plain_body,
            }) => {
                assert_eq!(endpoint, "/run/egress/safety.sock");
                assert_eq!(*timeout_ms, 500);
                assert!(!plain_body);
            }
            other => panic!("remote entry resolved to {other:?}"),
        }
        assert_eq!(registry.names().count(), BUILTIN_MONITORS.len() + 1);
    }

    #[test]
    fn builtin_name_conflict_fails_the_assembly() {
        let error =
            MonitorRegistry::from_config(&[remote("byte_budget", "127.0.0.1:50051")]).unwrap_err();
        assert!(error.to_string().contains("byte_budget"), "{error}");
    }

    #[test]
    fn duplicate_config_names_fail_the_assembly() {
        let configs = vec![
            remote("safety", "127.0.0.1:50051"),
            remote("safety", "127.0.0.1:50052"),
        ];
        assert!(MonitorRegistry::from_config(&configs).is_err());
    }

    #[test]
    fn malformed_names_are_rejected() {
        for name in [
            "",
            "Upper",
            "with space",
            "dot.name",
            "监控",
            &"m".repeat(65),
        ] {
            assert!(
                MonitorRegistry::from_config(&[remote(name, "127.0.0.1:50051")]).is_err(),
                "{name:?}"
            );
        }
        assert!(
            MonitorRegistry::from_config(&[remote(&"m".repeat(64), "127.0.0.1:50051")]).is_ok()
        );
    }

    #[test]
    fn malformed_endpoints_fail_the_assembly() {
        for endpoint in ["no-port", "safety.sock", "tcp://safety:1", "unix:"] {
            assert!(
                MonitorRegistry::from_config(&[remote("safety", endpoint)]).is_err(),
                "{endpoint}"
            );
        }
        for endpoint in [
            "/run/egress/safety.sock",
            "unix:///run/egress/safety.sock",
            "127.0.0.1:50051",
            "http://127.0.0.1:50051",
        ] {
            assert!(
                MonitorRegistry::from_config(&[remote("safety", endpoint)]).is_ok(),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn timeout_bounds_and_endpoint_shape_are_enforced() {
        for timeout in [MIN_TIMEOUT_MS - 1, MAX_TIMEOUT_MS + 1] {
            let mut config = remote("safety", "127.0.0.1:50051");
            config.timeout_ms = timeout;
            assert!(MonitorRegistry::from_config(&[config]).is_err());
        }
        for timeout in [MIN_TIMEOUT_MS, MAX_TIMEOUT_MS] {
            let mut config = remote("safety", "127.0.0.1:50051");
            config.timeout_ms = timeout;
            assert!(MonitorRegistry::from_config(&[config]).is_ok());
        }
        assert!(MonitorRegistry::from_config(&[remote("safety", "   ")]).is_err());
    }

    #[test]
    fn monitor_configuration_parses_from_deployment_json() {
        let value: Vec<MonitorConfig> = serde_json::from_str(
            r#"[{"name":"safety","endpoint":"/run/egress/safety.sock","timeout_ms":1500,"plain_body":true}]"#,
        )
        .unwrap();
        let registry = MonitorRegistry::from_config(&value).unwrap();
        match registry.get("safety") {
            Some(MonitorEntry::Remote {
                endpoint,
                timeout_ms,
                plain_body,
            }) => {
                assert_eq!(endpoint, "/run/egress/safety.sock");
                assert_eq!(*timeout_ms, 1500);
                assert!(*plain_body);
            }
            other => panic!("{other:?}"),
        }
        // Defaults: timeout_ms 500, plain_body false.
        let value: Vec<MonitorConfig> =
            serde_json::from_str(r#"[{"name":"safety","endpoint":"127.0.0.1:50051"}]"#).unwrap();
        let registry = MonitorRegistry::from_config(&value).unwrap();
        match registry.get("safety") {
            Some(MonitorEntry::Remote {
                timeout_ms,
                plain_body,
                ..
            }) => {
                assert_eq!(*timeout_ms, 500);
                assert!(!plain_body);
            }
            other => panic!("{other:?}"),
        }
        // Unknown fields fail closed.
        assert!(serde_json::from_str::<Vec<MonitorConfig>>(
            r#"[{"name":"safety","endpoint":"a","bogus":1}]"#
        )
        .is_err());
    }
}
