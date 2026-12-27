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
//! stops when either service stops. sandboxd manages TC and TPROXY. Relay only
//! needs permission to open an IP_TRANSPARENT listener.

pub use adx_egress::egress_service::{EgressService, EgressServiceConfig};
use adx_egress::egress_tls::EgressTlsConfig;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

type HostError = Box<dyn std::error::Error + Send + Sync>;

/// Switch of the standalone form: the front-door listener address. An
/// `adx-relay` process without it hosts no data plane.
pub const ENDPOINT_ENV: &str = "ADX_EGRESS_ENDPOINT";
/// Control socket of the contract; defaults to [`DEFAULT_CONTROL_SOCKET`]
/// in the relay's control socket directory.
pub const CONTROL_SOCKET_ENV: &str = "ADX_EGRESS_CONTROL_SOCKET";
/// Upper bound, in seconds, of the managed first-packet wait. Defaults to 10.
pub const HEAD_READ_TIMEOUT_SECONDS_ENV: &str = "ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS";
/// Comma-separated node-internal endpoints exempt from egress
/// adjudication.
pub const INTERNAL_ENDPOINTS_ENV: &str = "ADX_EGRESS_INTERNAL_ENDPOINTS";
/// PEM certificate of the Egress Certificate Authority.
pub const TLS_CA_CERT_ENV: &str = "ADX_EGRESS_TLS_CA_CERT";
/// PEM private key of the Egress Certificate Authority.
pub const TLS_CA_KEY_ENV: &str = "ADX_EGRESS_TLS_CA_KEY";
/// Dedicated node directory receiving the public Egress CA material.
pub const TLS_CA_DISTRIBUTION_DIR_ENV: &str = "ADX_EGRESS_TLS_CA_DISTRIBUTION_DIR";
/// Optional extra PEM CA certificates accepted when verifying upstream servers.
pub const TLS_UPSTREAM_ROOTS_ENV: &str = "ADX_EGRESS_TLS_UPSTREAM_ROOTS";
/// Optional PKCS12 trust store published for Java clients inside sandboxes.
pub const TLS_JAVA_TRUSTSTORE_ENV: &str = "ADX_EGRESS_TLS_JAVA_TRUSTSTORE";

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
    /// the configured ones. Runtime control uses a direct ACL rule.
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
            control_socket,
            lease_tick_seconds: 10,
            tls: standalone_tls(&lookup)?,
            head_read_timeout_seconds: seconds(&lookup, HEAD_READ_TIMEOUT_SECONDS_ENV, 10)?,
            internal_endpoints: match setting(&lookup, INTERNAL_ENDPOINTS_ENV) {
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
        let mut config: EgressServiceConfig = adx_core::compat::from_value(section.clone())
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

    pub async fn bind(config: EgressServiceConfig) -> Result<Self, HostError> {
        Ok(Self {
            service: EgressService::bind(config).await?,
        })
    }

    pub fn from_service(service: EgressService) -> Self {
        Self { service }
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

/// Egress TLS configuration of a standalone `adx-relay` process. Any TLS
/// variable switches TLS on; the three required paths must then all be set.
fn standalone_tls(
    lookup: &impl Fn(&str) -> Option<String>,
) -> Result<Option<EgressTlsConfig>, String> {
    let ca_cert = setting(lookup, TLS_CA_CERT_ENV);
    let ca_key = setting(lookup, TLS_CA_KEY_ENV);
    let distribution = setting(lookup, TLS_CA_DISTRIBUTION_DIR_ENV);
    let upstream_roots = setting(lookup, TLS_UPSTREAM_ROOTS_ENV);
    let java_truststore = setting(lookup, TLS_JAVA_TRUSTSTORE_ENV);
    if ca_cert.is_none()
        && ca_key.is_none()
        && distribution.is_none()
        && upstream_roots.is_none()
        && java_truststore.is_none()
    {
        return Ok(None);
    }
    let missing: Vec<&str> = [
        (ca_cert.is_none(), TLS_CA_CERT_ENV),
        (ca_key.is_none(), TLS_CA_KEY_ENV),
        (distribution.is_none(), TLS_CA_DISTRIBUTION_DIR_ENV),
    ]
    .into_iter()
    .filter_map(|(missing, name)| missing.then_some(name))
    .collect();
    if !missing.is_empty() {
        return Err(format!("egress TLS requires {}", missing.join(", ")));
    }
    Ok(Some(EgressTlsConfig {
        ca_cert: PathBuf::from(ca_cert.expect("required TLS path checked")),
        ca_key: PathBuf::from(ca_key.expect("required TLS path checked")),
        ca_distribution_dir: PathBuf::from(distribution.expect("required TLS path checked")),
        upstream_roots: upstream_roots.map(PathBuf::from),
        java_truststore: java_truststore.map(PathBuf::from),
    }))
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
                (
                    INTERNAL_ENDPOINTS_ENV,
                    "10.0.0.1:9000, 10.0.0.2:9000,,10.0.0.1:9000",
                ),
            ]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.endpoint, "0.0.0.0:18080");
        assert_eq!(config.control_socket, "/run/relay/egress-control.sock");
        assert_eq!(
            config.internal_endpoints,
            vec!["10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.1:9000"]
        );
    }

    #[test]
    fn standalone_tls_settings_come_from_the_environment_and_fail_when_partial() {
        let config = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (TLS_CA_CERT_ENV, "/run/adx/ca.pem"),
                (TLS_CA_KEY_ENV, "/run/adx/ca-key.pem"),
                (TLS_CA_DISTRIBUTION_DIR_ENV, "/run/adx/ca-distribution"),
                (TLS_UPSTREAM_ROOTS_ENV, "/run/adx/upstream-roots.pem"),
                (TLS_JAVA_TRUSTSTORE_ENV, "/run/adx/truststore.p12"),
            ]),
        )
        .unwrap()
        .unwrap();
        let tls = config.tls.expect("TLS is configured");
        assert_eq!(tls.ca_cert, PathBuf::from("/run/adx/ca.pem"));
        assert_eq!(tls.ca_key, PathBuf::from("/run/adx/ca-key.pem"));
        assert_eq!(
            tls.ca_distribution_dir,
            PathBuf::from("/run/adx/ca-distribution")
        );
        assert_eq!(
            tls.upstream_roots.as_deref(),
            Some(Path::new("/run/adx/upstream-roots.pem"))
        );
        assert_eq!(
            tls.java_truststore.as_deref(),
            Some(Path::new("/run/adx/truststore.p12"))
        );
        let error = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (TLS_CA_CERT_ENV, "/run/adx/ca.pem"),
            ]),
        )
        .unwrap_err();
        assert!(error.contains(TLS_CA_KEY_ENV), "{error}");
        assert!(error.contains(TLS_CA_DISTRIBUTION_DIR_ENV), "{error}");
        let config = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[(ENDPOINT_ENV, "0.0.0.0:18080")]),
        )
        .unwrap()
        .unwrap();
        assert!(config.tls.is_none());
    }

    #[test]
    fn standalone_settings_need_a_control_socket_and_numbers() {
        let error = EgressHost::standalone_from(None, lookup(&[(ENDPOINT_ENV, "0.0.0.0:18080")]))
            .unwrap_err();
        assert!(error.contains(CONTROL_SOCKET_ENV), "{error}");
        let config = EgressHost::standalone_from(
            None,
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (CONTROL_SOCKET_ENV, "/run/adx/egress-control.sock"),
            ]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.control_socket, "/run/adx/egress-control.sock");
        let error = EgressHost::standalone_from(
            Some("/run/relay"),
            lookup(&[
                (ENDPOINT_ENV, "0.0.0.0:18080"),
                (HEAD_READ_TIMEOUT_SECONDS_ENV, "often"),
            ]),
        )
        .unwrap_err();
        assert!(error.contains(HEAD_READ_TIMEOUT_SECONDS_ENV), "{error}");
    }

    #[test]
    fn the_embedded_form_takes_the_node_process_settings() {
        let section = serde_json::json!({
            "endpoint": "0.0.0.0:18080",
            "internal_endpoints": ["10.0.0.9:9000"]
        });
        let node = EmbeddedNode {
            control_socket: None,
            route_socket: PathBuf::from("/run/adx/route.sock"),
            internal_endpoints: vec!["10.0.0.1:9000".parse().unwrap()],
        };
        let config = EgressHost::embedded(&section, node).unwrap();
        assert_eq!(config.control_socket, "/run/adx/egress-control.sock");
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
    fn embedded_requires_endpoint_and_reserves_the_node_control_socket() {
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
            serde_json::json!({"endpoint": "0.0.0.0:18080", "head_read_timeout_seconds": null}),
            serde_json::json!({"endpoint": "0.0.0.0:18080", "tls": 7}),
            serde_json::json!({"sandbox_cidr": "10.233.16.0/20", "providers": []}),
            serde_json::json!({"providers": []}),
        ] {
            assert!(EgressHost::embedded(&section, node.clone()).is_err());
        }
        let section = serde_json::json!({"endpoint":"0.0.0.0:18080", "sandbox_cidr":"10.233.16.0/20", "diversion_address":"0.0.0.0:19000", "tls":null});
        let config = EgressHost::embedded(&section, node).unwrap();
        assert_eq!(config.endpoint, "0.0.0.0:18080");
        assert!(config.internal_endpoints.is_empty());
    }
}
