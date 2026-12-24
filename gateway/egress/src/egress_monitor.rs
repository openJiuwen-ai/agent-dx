//! Runtime traffic monitor registration (Egress requirement, module M13,
//! assembly slice).
//!
//! The registry is the node-side resolution point for monitor names.
//! Deployment-config entries (node.json `egress.monitors`, the endpoints
//! of node-local remote monitor plugin processes) populate one table at
//! assembly time. Resolution goes through one lookup path; a duplicate
//! name within the config fails the node at startup instead of resolving
//! ambiguously later.
//!
//! Monitor implementations register in [`MonitorTable`] by `kind`. The
//! built-in `grpc` kind constructs the remote plugin session over the
//! `egress_monitor` proto ([`crate::egress_monitor_grpc`]); source
//! implementations implement [`crate::egress_monitor_chain::MonitorSession`]
//! and register a constructor through [`MonitorTable::with_kind`]. Empty
//! `monitors` config registers no names and executes no monitor work.

use std::collections::BTreeMap;

use adx_core::access_control::validate_monitor_name;
use adx_core::{Error, Result};
use serde::Deserialize;

use crate::egress_monitor_chain::MonitorSession;

/// Lower bound for one remote-monitor verdict wait, in milliseconds.
pub const MIN_TIMEOUT_MS: u64 = 10;
/// Upper bound for one remote-monitor verdict wait, in milliseconds.
pub const MAX_TIMEOUT_MS: u64 = 30_000;

fn default_timeout_ms() -> u64 {
    500
}

fn default_kind() -> String {
    "grpc".into()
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
    /// Registry name policies reference; must not collide with another
    /// entry.
    pub name: String,
    /// Registered implementation kind; default `grpc` calls an external
    /// monitor process.
    #[serde(default = "default_kind")]
    pub kind: String,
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

/// What one registered monitor resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MonitorEntry {
    /// Registered implementation kind.
    pub kind: String,
    /// gRPC endpoint of the plugin process.
    pub endpoint: String,
    /// Per-verdict deadline in milliseconds.
    pub timeout_ms: u64,
    /// Whether the monitor needs uncompressed response bodies.
    pub plain_body: bool,
}

/// Monitor session constructor: one table entry per implementation kind.
pub type MonitorSessionConstructor =
    fn(&str, &MonitorEntry, &str) -> Result<Box<dyn MonitorSession>>;

/// Monitor-kind table: the compile-time registration source assembly
/// resolves through. The built-in table carries `grpc`; new implementations
/// register constructors through [`MonitorTable::with_kind`].
#[derive(Clone, Default)]
pub struct MonitorTable {
    constructors: BTreeMap<String, MonitorSessionConstructor>,
}

impl MonitorTable {
    /// The built-in kind: remote gRPC plugin sessions.
    pub fn builtins() -> Self {
        let mut table = Self::default();
        if let Err(error) = table.register(
            "grpc",
            crate::egress_monitor_grpc::grpc_monitor_session as MonitorSessionConstructor,
        ) {
            adx_observability::warn!(%error, "built-in monitor kind registration failed");
        }
        table
    }

    fn register(&mut self, kind: &str, constructor: MonitorSessionConstructor) -> Result<()> {
        if kind.trim().is_empty() {
            return Err(Error::Invalid("monitor kind must not be empty".into()));
        }
        if self.constructors.contains_key(kind) {
            return Err(Error::Invalid(format!("duplicate monitor kind: {kind}")));
        }
        self.constructors.insert(kind.to_string(), constructor);
        Ok(())
    }

    /// Register one implementation kind; a duplicate kind fails closed.
    pub fn with_kind(
        self,
        kind: impl Into<String>,
        constructor: MonitorSessionConstructor,
    ) -> Result<Self> {
        let mut table = self;
        table.register(&kind.into(), constructor)?;
        Ok(table)
    }

    /// Resolve one kind to its constructor.
    pub fn get(&self, kind: &str) -> Option<MonitorSessionConstructor> {
        self.constructors.get(kind).copied()
    }

    /// Registered kinds.
    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.constructors.keys().map(String::as_str)
    }
}

/// Node-local monitor registry: one name resolves to one entry.
/// Read-only after assembly; the forward plane resolves policy monitor
/// bindings through [`MonitorRegistry::get`] and constructs sessions
/// through [`MonitorRegistry::session`].
#[derive(Clone)]
pub struct MonitorRegistry {
    entries: BTreeMap<String, MonitorEntry>,
    table: MonitorTable,
}

impl std::fmt::Debug for MonitorTable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MonitorTable")
            .field("kinds", &self.constructors.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl std::fmt::Debug for MonitorRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MonitorRegistry")
            .field("entries", &self.entries)
            .finish()
    }
}

impl MonitorRegistry {
    /// Assemble from the deployment config using the built-in table. A
    /// duplicate name within the config is a configuration error — the
    /// node fails to start rather than resolving a name ambiguously at
    /// runtime.
    pub fn from_config(configs: &[MonitorConfig]) -> Result<Self> {
        Self::from_config_with(&MonitorTable::builtins(), configs)
    }

    /// Assemble from the deployment config using an explicit table.
    pub fn from_config_with(table: &MonitorTable, configs: &[MonitorConfig]) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for config in configs {
            validate_monitor_name(&config.name)?;
            if table.get(&config.kind).is_none() {
                return Err(Error::Invalid(format!(
                    "monitor {} has unsupported kind: {}",
                    config.name, config.kind
                )));
            }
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
            let entry = MonitorEntry {
                kind: config.kind.clone(),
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
        Ok(Self {
            entries,
            table: table.clone(),
        })
    }

    /// Resolve one monitor name; `None` means the name is not registered
    /// on this node.
    pub fn get(&self, name: &str) -> Option<&MonitorEntry> {
        self.entries.get(name)
    }

    /// Construct a session for a registered monitor binding through the
    /// entry's resolved implementation kind.
    pub fn session(&self, name: &str, binding_config: &str) -> Result<Box<dyn MonitorSession>> {
        let entry = self.get(name).ok_or_else(|| {
            Error::Invalid(format!("monitor is not registered on this node: {name}"))
        })?;
        let constructor = self.table.get(&entry.kind).ok_or_else(|| {
            Error::Invalid(format!(
                "monitor {name} has unsupported kind: {}",
                entry.kind
            ))
        })?;
        constructor(name, entry, binding_config)
    }

    /// Every registered name.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn remote(name: &str, endpoint: &str) -> MonitorConfig {
        MonitorConfig {
            name: name.into(),
            kind: "grpc".into(),
            endpoint: endpoint.into(),
            timeout_ms: 500,
            plain_body: false,
        }
    }

    #[test]
    fn empty_config_registers_no_monitors() {
        let registry = MonitorRegistry::from_config(&[]).unwrap();
        assert_eq!(registry.names().count(), 0);
        assert!(registry.get("not-registered").is_none());
    }

    #[test]
    fn config_entries_resolve_through_one_table() {
        let registry =
            MonitorRegistry::from_config(&[remote("safety", "/run/egress/safety.sock")]).unwrap();
        match registry.get("safety") {
            Some(entry) => {
                assert_eq!(entry.endpoint, "/run/egress/safety.sock");
                assert_eq!(entry.timeout_ms, 500);
                assert!(!entry.plain_body);
            }
            other => panic!("remote entry resolved to {other:?}"),
        }
        assert_eq!(registry.names().collect::<Vec<_>>(), vec!["safety"]);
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

    struct ProbeSession {
        plain_body: bool,
    }

    #[async_trait::async_trait]
    impl MonitorSession for ProbeSession {
        async fn start(
            &mut self,
            _summary: &crate::egress_monitor_chain::StartSummary,
        ) -> crate::egress_monitor_chain::Verdict {
            crate::egress_monitor_chain::Verdict::Continue
        }
        async fn request_chunk(
            &mut self,
            _chunk: &[u8],
            _now_unix_ms: u64,
        ) -> crate::egress_monitor_chain::Verdict {
            crate::egress_monitor_chain::Verdict::Continue
        }
        async fn request_complete(&mut self) -> crate::egress_monitor_chain::Verdict {
            crate::egress_monitor_chain::Verdict::Continue
        }
        async fn response_head(
            &mut self,
            _head: &[u8],
            _now_unix_ms: u64,
        ) -> crate::egress_monitor_chain::Verdict {
            crate::egress_monitor_chain::Verdict::Continue
        }
        async fn response_chunk(
            &mut self,
            _chunk: &[u8],
            _now_unix_ms: u64,
        ) -> crate::egress_monitor_chain::Verdict {
            crate::egress_monitor_chain::Verdict::Continue
        }
        async fn poll(&mut self, _now_unix_ms: u64) -> crate::egress_monitor_chain::Verdict {
            crate::egress_monitor_chain::Verdict::Continue
        }
        async fn end(&mut self, _cause: crate::egress_monitor_chain::EndCause) {}
        fn requires_plain_body(&self) -> bool {
            self.plain_body
        }
    }

    fn probe_constructor(
        _name: &str,
        entry: &MonitorEntry,
        binding_config: &str,
    ) -> Result<Box<dyn MonitorSession>> {
        if binding_config != "{\"mode\":\"probe\"}" || entry.kind != "probe" {
            return Err(Error::Invalid("probe constructor input mismatch".into()));
        }
        Ok(Box::new(ProbeSession {
            plain_body: entry.plain_body,
        }))
    }

    #[test]
    fn session_constructs_through_the_registered_kind_constructor() {
        let table = MonitorTable::builtins()
            .with_kind("probe", probe_constructor)
            .unwrap();
        let mut config = remote("safety", "127.0.0.1:50051");
        config.kind = "probe".into();
        config.plain_body = true;
        let registry = MonitorRegistry::from_config_with(&table, &[config]).unwrap();
        let session = registry.session("safety", "{\"mode\":\"probe\"}").unwrap();
        assert!(session.requires_plain_body());
        // Unknown kinds fail the assembly before any session is constructed.
        let mut unknown = remote("other", "127.0.0.1:50051");
        unknown.kind = "missing".into();
        assert!(MonitorRegistry::from_config_with(&table, &[unknown]).is_err());
    }

    #[test]
    fn monitor_configuration_parses_from_deployment_json() {
        let value: Vec<MonitorConfig> = serde_json::from_str(
            r#"[{"name":"safety","endpoint":"/run/egress/safety.sock","timeout_ms":1500,"plain_body":true}]"#,
        )
        .unwrap();
        let registry = MonitorRegistry::from_config(&value).unwrap();
        match registry.get("safety") {
            Some(entry) => {
                assert_eq!(entry.kind, "grpc");
                assert_eq!(entry.endpoint, "/run/egress/safety.sock");
                assert_eq!(entry.timeout_ms, 1500);
                assert!(entry.plain_body);
            }
            other => panic!("{other:?}"),
        }
        // Defaults: timeout_ms 500, plain_body false.
        let value: Vec<MonitorConfig> =
            serde_json::from_str(r#"[{"name":"safety","endpoint":"127.0.0.1:50051"}]"#).unwrap();
        let registry = MonitorRegistry::from_config(&value).unwrap();
        match registry.get("safety") {
            Some(entry) => {
                assert_eq!(entry.timeout_ms, 500);
                assert!(!entry.plain_body);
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
