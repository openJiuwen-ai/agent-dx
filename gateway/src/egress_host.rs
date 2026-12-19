//! Egress data plane hosted by the Relay service.
//!
//! Relay hosts the node's Egress data plane in both deployment forms, and
//! the node control plane drives it through one node-local control
//! contract (`egress_control.proto`) in both:
//!
//! - Embedded (`proxy_mode: embedded`): the node process starts Relay
//!   in-process and hands over the `egress` section of its node
//!   configuration ([`EgressHost::embedded`]).
//! - Standalone (`proxy_mode: standalone`): the `adx-relay` process reads
//!   the data-plane configuration from its environment
//!   ([`EgressHost::standalone`]) and hosts the data plane next to Relay.
//!
//! A host binds before the Relay service advertises readiness and shares
//! its lifetime: a startup failure fails the process, and the process
//! stops when either service stops. Binding puts the node-level diversion
//! in place with the node's `iptables` (`adx_egress::egress_diversion`),
//! so a hosting process needs the privilege to manage the node's network
//! configuration.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use adx_egress::egress_diversion::{DiversionBackend, DiversionRule, IptablesDiversion};
pub use adx_egress::egress_service::{EgressService, EgressServiceConfig};

type HostError = Box<dyn std::error::Error + Send + Sync>;

/// Switch of the standalone form: the front-door listener address. An
/// `adx-relay` process without it hosts no data plane.
pub const ENDPOINT_ENV: &str = "ADX_EGRESS_ENDPOINT";
/// IPv4 CIDR of the node's sandbox address range; required together with
/// [`ENDPOINT_ENV`].
pub const SANDBOX_CIDR_ENV: &str = "ADX_EGRESS_SANDBOX_CIDR";
/// Control socket of the contract; defaults to [`DEFAULT_CONTROL_SOCKET`]
/// in the relay's control socket directory.
pub const CONTROL_SOCKET_ENV: &str = "ADX_EGRESS_CONTROL_SOCKET";
/// Seconds between re-assertions of the node-level diversion; defaults to 10.
pub const MAINTENANCE_INTERVAL_SECONDS_ENV: &str = "ADX_EGRESS_MAINTENANCE_INTERVAL_SECONDS";
/// Upper bound, in seconds, of the managed first-packet wait. Defaults to 10.
pub const HEAD_READ_TIMEOUT_SECONDS_ENV: &str = "ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS";
/// Consecutive maintenance attempts that did not confirm the diversion that
/// close its health gate. Defaults to 3.
pub const DIVERSION_FAILURE_THRESHOLD_ENV: &str = "ADX_EGRESS_DIVERSION_FAILURE_THRESHOLD";
/// Duration, in seconds, of failing maintenance attempts that closes the
/// diversion health gate. Defaults to 30.
pub const DIVERSION_FAILURE_SECONDS_ENV: &str = "ADX_EGRESS_DIVERSION_FAILURE_SECONDS";
/// Comma-separated node-internal endpoints exempt from egress
/// adjudication.
pub const INTERNAL_ENDPOINTS_ENV: &str = "ADX_EGRESS_INTERNAL_ENDPOINTS";
/// Comma-separated exact `host:port` upstreams the platform confirms can
/// verify request identity over an encrypted link and do not echo configured
/// header values to the caller.
pub const VERIFIED_CREDENTIAL_UPSTREAMS_ENV: &str = "ADX_EGRESS_VERIFIED_CREDENTIAL_UPSTREAMS";

/// File name of the control socket inside the relay's control socket
/// directory, when no explicit path is configured.
const DEFAULT_CONTROL_SOCKET: &str = "egress-control.sock";

/// What only the node process knows in the embedded form.
#[derive(Debug, Clone)]
pub struct EmbeddedNode {
    /// Control socket of the contract. `None` places it next to the
    /// relay's route socket.
    pub control_socket: Option<String>,
    /// Route socket of the embedded relay.
    pub route_socket: PathBuf,
    /// Node-internal endpoints exempt from egress adjudication on top of
    /// the configured ones: the node's runtime control listener.
    pub internal_endpoints: Vec<SocketAddr>,
}

/// The Egress data plane bound in the Relay process.
pub struct EgressHost {
    service: EgressService,
}

impl EgressHost {
    /// Standalone form: the data-plane configuration of the `adx-relay`
    /// process, read from its environment. `None` when the process hosts
    /// no data plane ([`ENDPOINT_ENV`] is unset or blank). The control
    /// socket defaults into `relay_uds_dir`, the relay's control socket
    /// directory.
    pub fn standalone(relay_uds_dir: Option<&str>) -> Result<Option<EgressServiceConfig>, String> {
        Self::standalone_from(relay_uds_dir, |name| std::env::var(name).ok())
    }

    fn standalone_from(
        relay_uds_dir: Option<&str>,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<EgressServiceConfig>, String> {
        let Some(endpoint) = setting(&lookup, ENDPOINT_ENV) else {
            return Ok(None);
        };
        let sandbox_cidr = setting(&lookup, SANDBOX_CIDR_ENV).ok_or_else(|| {
            format!(
                "{SANDBOX_CIDR_ENV} is required with {ENDPOINT_ENV}: the node-level diversion \
                 needs the sandbox address range it redirects"
            )
        })?;
        let control_socket = match setting(&lookup, CONTROL_SOCKET_ENV) {
            Some(path) => path,
            None => relay_uds_dir
                .filter(|dir| !dir.is_empty())
                .map(|dir| {
                    Path::new(dir)
                        .join(DEFAULT_CONTROL_SOCKET)
                        .to_string_lossy()
                        .into_owned()
                })
                .ok_or_else(|| {
                    format!(
                        "{CONTROL_SOCKET_ENV} is required: the relay has no control socket directory"
                    )
                })?,
        };
        Ok(Some(EgressServiceConfig {
            endpoint,
            sandbox_cidr,
            control_socket,
            maintenance_interval_seconds: seconds(&lookup, MAINTENANCE_INTERVAL_SECONDS_ENV, 10)?,
            head_read_timeout_seconds: seconds(&lookup, HEAD_READ_TIMEOUT_SECONDS_ENV, 10)?,
            diversion_failure_threshold: match setting(&lookup, DIVERSION_FAILURE_THRESHOLD_ENV) {
                Some(value) => value
                    .parse()
                    .map_err(|_| format!("{DIVERSION_FAILURE_THRESHOLD_ENV} must be positive"))?,
                None => 3,
            },
            diversion_failure_seconds: seconds(&lookup, DIVERSION_FAILURE_SECONDS_ENV, 30)?,
            internal_endpoints: match setting(&lookup, INTERNAL_ENDPOINTS_ENV) {
                Some(value) => value
                    .split(',')
                    .map(str::trim)
                    .filter(|entry| !entry.is_empty())
                    .map(str::to_owned)
                    .collect(),
                None => Vec::new(),
            },
            verified_credential_upstreams: match setting(&lookup, VERIFIED_CREDENTIAL_UPSTREAMS_ENV)
            {
                Some(value) => value
                    .split(',')
                    .map(str::trim)
                    .filter(|entry| !entry.is_empty())
                    .map(str::to_owned)
                    .collect(),
                None => Vec::new(),
            },
        }))
    }

    /// Embedded form: the data-plane configuration of a node process that
    /// starts Relay in-process. `section` holds the data-plane keys of the
    /// node configuration's `egress` section; the control socket, a key
    /// only the node process places, is refused.
    pub fn embedded(
        section: &serde_json::Value,
        node: EmbeddedNode,
    ) -> Result<EgressServiceConfig, String> {
        if section.get("control_socket").is_some() {
            return Err(
                "egress configuration: control_socket is placed by the hosting process".into(),
            );
        }
        let mut config: EgressServiceConfig = serde_json::from_value(section.clone())
            .map_err(|error| format!("egress configuration: {error}"))?;
        config.control_socket = node.control_socket.unwrap_or_else(|| {
            node.route_socket
                .with_file_name(DEFAULT_CONTROL_SOCKET)
                .to_string_lossy()
                .into_owned()
        });
        let mut internal: Vec<String> = node
            .internal_endpoints
            .iter()
            .map(ToString::to_string)
            .collect();
        for entry in &config.internal_endpoints {
            if !internal.contains(entry) {
                internal.push(entry.clone());
            }
        }
        config.internal_endpoints = internal;
        Ok(config)
    }

    /// Assemble and bind the data plane, programming the node-level
    /// diversion with the node's `iptables`.
    pub async fn bind(config: EgressServiceConfig) -> Result<Self, HostError> {
        Self::bind_with(config, Arc::new(IptablesDiversion::default())).await
    }

    /// Assemble and bind the data plane, programming the node-level
    /// diversion through `backend`.
    pub async fn bind_with(
        config: EgressServiceConfig,
        backend: Arc<dyn DiversionBackend>,
    ) -> Result<Self, HostError> {
        Ok(Self {
            service: EgressService::bind_with(config, backend).await?,
        })
    }

    /// The node-level diversion in place.
    pub fn diversion(&self) -> DiversionRule {
        self.service.diversion()
    }

    /// The front-door address actually bound.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.service.local_addr()
    }

    /// The bound control socket.
    pub fn control_socket(&self) -> &Path {
        self.service.control_socket()
    }

    /// Serve until `shutdown` resolves; fails when the data plane stops
    /// on its own.
    pub async fn run(
        self,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), HostError> {
        self.service.serve(shutdown).await.map_err(Into::into)
    }
}

/// A non-blank setting.
fn setting(lookup: &impl Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    lookup(name).filter(|value| !value.trim().is_empty())
}

fn seconds(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: u64,
) -> Result<u64, String> {
    match setting(lookup, name) {
        Some(value) => value
            .parse()
            .map_err(|_| format!("{name} must be a number of seconds")),
        None => Ok(default),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn lookup(entries: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let entries: BTreeMap<String, String> = entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        move |name| entries.get(name).cloned()
    }

    #[test]
    fn a_relay_without_the_endpoint_switch_hosts_no_data_plane() {
        let config = EgressHost::standalone_from(Some("/run/adx"), lookup(&[])).unwrap();
        assert!(config.is_none());
        let config = EgressHost::standalone_from(None, lookup(&[(ENDPOINT_ENV, "  ")])).unwrap();
        assert!(config.is_none());
    }

    #[test]
    fn standalone_settings_come_from_the_environment() {
        let config = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (SANDBOX_CIDR_ENV, "10.233.16.0/20"),
                (MAINTENANCE_INTERVAL_SECONDS_ENV, "30"),
                (DIVERSION_FAILURE_THRESHOLD_ENV, "2"),
                (DIVERSION_FAILURE_SECONDS_ENV, "45"),
                (
                    INTERNAL_ENDPOINTS_ENV,
                    "10.0.0.1:9000, 10.0.0.2:9000,,10.0.0.1:9000",
                ),
                (
                    VERIFIED_CREDENTIAL_UPSTREAMS_ENV,
                    "reports.example.test:80, ,reports.example.test:443",
                ),
            ]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.endpoint, "0.0.0.0:18080");
        assert_eq!(config.sandbox_cidr, "10.233.16.0/20");
        assert_eq!(config.control_socket, "/run/relay/egress-control.sock");
        assert_eq!(config.maintenance_interval_seconds, 30);
        assert_eq!(config.diversion_failure_threshold, 2);
        assert_eq!(config.diversion_failure_seconds, 45);
        assert_eq!(
            config.internal_endpoints,
            vec!["10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.1:9000"]
        );
        assert_eq!(
            config.verified_credential_upstreams,
            vec!["reports.example.test:80", "reports.example.test:443"]
        );
    }

    #[test]
    fn standalone_settings_need_the_sandbox_range_a_control_socket_and_numbers() {
        let error = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[(ENDPOINT_ENV, "0.0.0.0:18080")]),
        )
        .unwrap_err();
        assert!(error.contains(SANDBOX_CIDR_ENV), "{error}");
        let error = EgressHost::standalone_from(
            None,
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (SANDBOX_CIDR_ENV, "10.233.16.0/20"),
            ]),
        )
        .unwrap_err();
        assert!(error.contains(CONTROL_SOCKET_ENV), "{error}");
        let config = EgressHost::standalone_from(
            None,
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (SANDBOX_CIDR_ENV, "10.233.16.0/20"),
                (CONTROL_SOCKET_ENV, "/run/adx/egress-control.sock"),
            ]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.control_socket, "/run/adx/egress-control.sock");
        assert_eq!(config.maintenance_interval_seconds, 10);
        assert_eq!(config.diversion_failure_threshold, 3);
        assert_eq!(config.diversion_failure_seconds, 30);
        let error = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (SANDBOX_CIDR_ENV, "10.233.16.0/20"),
                (MAINTENANCE_INTERVAL_SECONDS_ENV, "often"),
            ]),
        )
        .unwrap_err();
        assert!(error.contains(MAINTENANCE_INTERVAL_SECONDS_ENV), "{error}");
        let error = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (SANDBOX_CIDR_ENV, "10.233.16.0/20"),
                (DIVERSION_FAILURE_THRESHOLD_ENV, "none"),
            ]),
        )
        .unwrap_err();
        assert!(error.contains(DIVERSION_FAILURE_THRESHOLD_ENV), "{error}");
    }

    #[test]
    fn the_embedded_form_takes_the_node_process_settings() {
        let section = serde_json::json!({
            "endpoint": "0.0.0.0:18080",
            "sandbox_cidr": "10.233.16.0/20",
            "internal_endpoints": ["10.0.0.9:9000"]
        });
        let node = EmbeddedNode {
            control_socket: None,
            route_socket: PathBuf::from("/run/adx/route.sock"),
            internal_endpoints: vec!["10.0.0.1:9000".parse().unwrap()],
        };
        let config = EgressHost::embedded(&section, node).unwrap();
        assert_eq!(config.sandbox_cidr, "10.233.16.0/20");
        assert_eq!(config.control_socket, "/run/adx/egress-control.sock");
        assert_eq!(config.maintenance_interval_seconds, 10);
        assert_eq!(
            config.internal_endpoints,
            vec!["10.0.0.1:9000", "10.0.0.9:9000"]
        );
        let node = EmbeddedNode {
            control_socket: Some("/run/adx/custom.sock".into()),
            route_socket: PathBuf::from("/run/adx/route.sock"),
            internal_endpoints: vec!["10.0.0.9:9000".parse().unwrap()],
        };
        let config = EgressHost::embedded(&section, node).unwrap();
        assert_eq!(config.control_socket, "/run/adx/custom.sock");
        assert_eq!(config.internal_endpoints, vec!["10.0.0.9:9000"]);
    }

    #[test]
    fn the_embedded_form_rejects_node_only_and_unknown_keys() {
        let node = EmbeddedNode {
            control_socket: None,
            route_socket: PathBuf::from("/run/adx/route.sock"),
            internal_endpoints: Vec::new(),
        };
        for section in [
            serde_json::json!({
                "endpoint": "0.0.0.0:18080",
                "sandbox_cidr": "10.233.16.0/20",
                "control_socket": "/run/adx/x.sock"
            }),
            serde_json::json!({
                "endpoint": "0.0.0.0:18080",
                "sandbox_cidr": "10.233.16.0/20",
                "diversion_address": "0.0.0.0:18080"
            }),
            serde_json::json!({"endpoint": "0.0.0.0:18080", "tls": null}),
            serde_json::json!({"sandbox_cidr": "10.233.16.0/20", "providers": []}),
            serde_json::json!({"providers": []}),
        ] {
            assert!(EgressHost::embedded(&section, node.clone()).is_err());
        }
    }
}
