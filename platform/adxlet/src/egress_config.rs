//! Node configuration of the Egress data plane.
//!
//! Relay hosts the data plane, and the `egress` section of the node
//! configuration serves two readers that differ by deployment form:
//!
//! - Embedded: the node process reads its own keys and hands the
//!   data-plane keys to the Relay service it starts in this process
//!   ([`EgressSection::embedded`]).
//! - Standalone: the `adx-relay` process reads the data-plane configuration
//!   from its environment, so the section carries only the control socket
//!   and the node-only TLS keys ([`EgressSection::standalone`]).
//!
//! The keys only the node process reads in the standalone form:
//!
//! - `control_socket`: control socket of the `egress_control` contract;
//!   defaults to `egress-control.sock` next to the node's relay route socket.
//! - `tls.ca_distribution_dir`, `tls.java_truststore`: where the data plane
//!   publishes the public Egress CA material, and whether it publishes a
//!   Java trust store with it.
//!
//! Relay reports the listener port over the control socket. Configure
//! the same selective_egress_port on sandboxd, which owns diversion.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use data_plane_gateway::egress_host::{EgressHost, EgressServiceConfig, EmbeddedNode};
use serde::Deserialize;

use crate::sandboxd::EgressCaDistribution;

/// File name of the control socket next to the relay route socket, when the
/// section names none.
const DEFAULT_CONTROL_SOCKET: &str = "egress-control.sock";

/// The `egress` section of the node configuration. The data-plane keys
/// ([`EgressServiceConfig`]) are kept as written; the node process's own
/// control socket is typed.
#[derive(Clone, Debug, Deserialize)]
pub struct EgressSection {
    #[serde(default)]
    control_socket: Option<PathBuf>,
    #[serde(default)]
    tls: Option<serde_json::Value>,
    #[serde(flatten)]
    data_plane: BTreeMap<String, serde_json::Value>,
}

/// The node process's view of its Egress data plane.
#[derive(Clone, Debug)]
pub struct NodeEgress {
    control_socket: PathBuf,
    ca_distribution: Option<EgressCaDistribution>,
    data_plane: Option<EgressServiceConfig>,
}

impl EgressSection {
    /// Embedded form: the data plane runs in this process next to Relay.
    pub fn embedded(
        &self,
        route_socket: &Path,
        internal_endpoints: Vec<SocketAddr>,
    ) -> Result<NodeEgress, String> {
        let control_socket = self.control_socket(route_socket);
        let ca_distribution = self.ca_distribution()?;
        let data_plane = EgressHost::embedded(
            &self.data_plane_section(),
            EmbeddedNode {
                control_socket: Some(control_socket.to_string_lossy().into_owned()),
                route_socket: route_socket.to_path_buf(),
                internal_endpoints,
            },
        )?;
        Ok(NodeEgress {
            control_socket,
            ca_distribution,
            data_plane: Some(data_plane),
        })
    }

    /// Standalone form: the `adx-relay` process hosts the data plane and
    /// reads its configuration from its environment. The section names the
    /// control socket of the contract; `route_socket` places the default
    /// control socket.
    pub fn standalone(&self, route_socket: &Path) -> Result<NodeEgress, String> {
        for key in [
            "endpoint",
            "head_read_timeout_seconds",
            "internal_endpoints",
        ] {
            if self.data_plane.contains_key(key) {
                return Err(format!(
                    "egress: standalone Relay reads {key} from its environment"
                ));
            }
        }
        adx_core::compat::warn_unknown("StandaloneEgress", self.data_plane.keys(), &[]);
        if let Some(tls) = self.tls.as_ref().filter(|tls| !tls.is_null()) {
            let foreign: Vec<String> = tls
                .as_object()
                .map(|object| {
                    object
                        .keys()
                        .filter(|key| {
                            !adx_core::egress_ca::EGRESS_TLS_NODE_KEYS.contains(&key.as_str())
                        })
                        .map(|key| format!("tls.{key}"))
                        .collect()
                })
                .unwrap_or_default();
            if !foreign.is_empty() {
                return Err(format!(
                    "egress: the standalone Relay reads the TLS material from its environment; remove {} from the node configuration",
                    foreign.join(", ")
                ));
            }
        }
        let ca_distribution = self.ca_distribution()?;
        Ok(NodeEgress {
            control_socket: self.control_socket(route_socket),
            ca_distribution,
            data_plane: None,
        })
    }

    /// The data-plane keys as the Relay service reads them: the flattened
    /// keys plus the `tls` object.
    fn data_plane_section(&self) -> serde_json::Value {
        let mut section = self.data_plane.clone();
        if let Some(tls) = &self.tls {
            section.insert("tls".into(), tls.clone());
        }
        serde_json::Value::Object(section.into_iter().collect())
    }

    fn control_socket(&self, route_socket: &Path) -> PathBuf {
        self.control_socket
            .clone()
            .unwrap_or_else(|| route_socket.with_file_name(DEFAULT_CONTROL_SOCKET))
    }

    /// The public Egress CA material the data plane publishes, taken from
    /// the `tls` object; `None` when no TLS material is configured and
    /// sandbox starts therefore receive no CA guide.
    fn ca_distribution(&self) -> Result<Option<EgressCaDistribution>, String> {
        let Some(tls) = self.tls.as_ref().filter(|tls| !tls.is_null()) else {
            return Ok(None);
        };
        let (directory, java_truststore) = adx_core::egress_ca::parse_ca_distribution(tls)?;
        Ok(Some(EgressCaDistribution::new(directory, java_truststore)))
    }
}

impl NodeEgress {
    /// Control socket of the `egress_control` contract.
    pub fn control_socket(&self) -> &Path {
        &self.control_socket
    }

    /// The published CA material mounted by access-managed sandbox starts
    /// on this node; `None` when the data plane publishes none.
    pub fn ca_distribution(&self) -> Option<&EgressCaDistribution> {
        self.ca_distribution.as_ref()
    }

    /// The data plane this process hosts; `None` when another process
    /// hosts it.
    pub fn data_plane(&self) -> Option<&EgressServiceConfig> {
        self.data_plane.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUTE: &str = "/run/adx/route.sock";

    fn section(json: serde_json::Value) -> EgressSection {
        serde_json::from_value(json).unwrap()
    }

    fn embedded_section() -> serde_json::Value {
        serde_json::json!({
            "endpoint": "0.0.0.0:19004",
            "tls": {
                "ca_cert": "/work/adx/egress/ca.pem",
                "ca_key": "/work/adx/egress/ca-key.pem",
                "ca_distribution_dir": "/work/egress-ca",
                "java_truststore": "/work/adx/egress/truststore.p12"
            },
            "internal_endpoints": ["10.0.0.9:9000"]
        })
    }

    #[test]
    fn the_embedded_form_hands_the_data_plane_keys_to_relay() {
        let egress = section(embedded_section())
            .embedded(Path::new(ROUTE), vec!["10.0.0.1:9000".parse().unwrap()])
            .unwrap();
        let data_plane = egress
            .data_plane()
            .expect("this process hosts the data plane");
        assert_eq!(data_plane.endpoint, "0.0.0.0:19004");
        assert_eq!(data_plane.control_socket, "/run/adx/egress-control.sock");
        assert_eq!(data_plane.lease_tick_seconds, 10);
        let tls = data_plane.tls.as_ref().expect("TLS material is configured");
        assert_eq!(tls.ca_distribution_dir, PathBuf::from("/work/egress-ca"));
        assert_eq!(
            tls.java_truststore.as_deref(),
            Some(Path::new("/work/adx/egress/truststore.p12"))
        );
        assert_eq!(
            data_plane.internal_endpoints,
            vec!["10.0.0.1:9000", "10.0.0.9:9000"]
        );
        assert_eq!(
            egress.control_socket(),
            Path::new("/run/adx/egress-control.sock")
        );
        let distribution = egress
            .ca_distribution()
            .expect("TLS material is configured");
        assert_eq!(distribution.directory(), Path::new("/work/egress-ca"));
        assert!(distribution.java_truststore());
    }

    #[test]
    fn the_embedded_form_takes_a_named_control_socket_and_derives_the_default_from_the_route_socket(
    ) {
        let mut json = embedded_section();
        json["control_socket"] = serde_json::json!("/run/adx/custom.sock");
        let egress = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .unwrap();
        assert_eq!(egress.control_socket(), Path::new("/run/adx/custom.sock"));
        assert_eq!(
            egress.data_plane().unwrap().control_socket,
            "/run/adx/custom.sock"
        );
        let egress = section(embedded_section())
            .embedded(Path::new("/srv/relay/route.sock"), Vec::new())
            .unwrap();
        assert_eq!(
            egress.control_socket(),
            Path::new("/srv/relay/egress-control.sock")
        );
    }

    #[test]
    fn embedded_requires_endpoint_and_ignores_extensions() {
        let mut json = embedded_section();
        json["endpointt"] = serde_json::json!("0.0.0.0:19004");
        json.as_object_mut().unwrap().remove("endpoint");
        let error = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .err()
            .unwrap();
        assert!(error.contains("endpoint"), "{error}");
        let mut json = embedded_section();
        json["future_extension"] = serde_json::json!({"unknown": true});
        let node = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .unwrap();
        assert_eq!(node.data_plane().unwrap().endpoint, "0.0.0.0:19004");
        let mut json = embedded_section();
        json["tls"] = serde_json::json!({"ca_distribution_dir": "/work/egress-ca"});
        let error = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .err()
            .unwrap();
        assert!(error.contains("ca_cert"), "{error}");
    }

    #[test]
    fn the_embedded_form_without_tls_publishes_no_ca_material() {
        let mut json = embedded_section();
        json.as_object_mut().unwrap().remove("tls");
        let egress = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .unwrap();
        assert!(egress.ca_distribution().is_none());
        assert!(egress.data_plane().unwrap().tls.is_none());
    }

    #[test]
    fn tls_material_requires_an_absolute_distribution_directory() {
        for tls in [
            serde_json::json!({"ca_cert": "/work/ca.pem"}),
            serde_json::json!({"ca_distribution_dir": "egress-ca"}),
            serde_json::json!({"ca_distribution_dir": "  "}),
            serde_json::json!({"ca_distribution_dir": 7}),
        ] {
            let mut json = embedded_section();
            json["tls"] = tls.clone();
            let error = section(json)
                .embedded(Path::new(ROUTE), Vec::new())
                .err()
                .unwrap();
            assert!(error.contains("ca_distribution_dir"), "{tls}: {error}");
        }
    }

    #[test]
    fn the_standalone_form_reads_only_the_node_process_keys() {
        let egress = section(serde_json::json!({
            "control_socket": "/run/relay/egress-control.sock",
            "tls": {"ca_distribution_dir": "/work/egress-ca"}
        }))
        .standalone(Path::new(ROUTE))
        .unwrap();
        assert!(egress.data_plane().is_none());
        assert_eq!(
            egress.control_socket(),
            Path::new("/run/relay/egress-control.sock")
        );
        let distribution = egress.ca_distribution().unwrap();
        assert_eq!(distribution.directory(), Path::new("/work/egress-ca"));
        assert!(!distribution.java_truststore());
    }

    #[test]
    fn the_standalone_form_needs_no_key_and_places_the_control_socket() {
        let egress = section(serde_json::json!({}))
            .standalone(Path::new(ROUTE))
            .unwrap();
        assert!(egress.data_plane().is_none());
        assert!(egress.ca_distribution().is_none());
        assert_eq!(
            egress.control_socket(),
            Path::new("/run/adx/egress-control.sock")
        );
    }

    #[test]
    fn the_standalone_form_refuses_the_keys_the_relay_reads_from_its_environment() {
        for key in [
            "endpoint",
            "head_read_timeout_seconds",
            "internal_endpoints",
        ] {
            let json = serde_json::json!({(key):1, "maintenance_interval_seconds":5});
            let error = section(json).standalone(Path::new(ROUTE)).err().unwrap();
            assert!(error.contains(key), "{error}");
        }
        let json = serde_json::json!({"tls":{"ca_distribution_dir":"/work/egress-ca"}});
        let egress = section(json).standalone(Path::new(ROUTE)).unwrap();
        assert!(egress.data_plane().is_none());
        assert_eq!(
            egress.ca_distribution().unwrap().directory(),
            Path::new("/work/egress-ca")
        );
        let json = serde_json::json!({
            "tls": {"ca_distribution_dir": "/work/egress-ca", "ca_key": "/work/ca-key.pem"}
        });
        let error = section(json).standalone(Path::new(ROUTE)).err().unwrap();
        assert!(error.contains("tls.ca_key"), "{error}");
    }
}
