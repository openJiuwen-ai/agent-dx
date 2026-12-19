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
//!   ([`EgressSection::standalone`]).
//!
//! The node process learns the node-level diversion in place (the sandbox
//! address range and the front-door port) from the data plane over the
//! control contract at startup; it carries no address of its own.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use data_plane_gateway::egress_host::{EgressHost, EgressServiceConfig, EmbeddedNode};
use serde::Deserialize;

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
    #[serde(flatten)]
    data_plane: BTreeMap<String, serde_json::Value>,
}

/// The node process's view of its Egress data plane.
#[derive(Clone, Debug)]
pub struct NodeEgress {
    control_socket: PathBuf,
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
        let section = serde_json::Value::Object(self.data_plane.clone().into_iter().collect());
        let data_plane = EgressHost::embedded(
            &section,
            EmbeddedNode {
                control_socket: Some(control_socket.to_string_lossy().into_owned()),
                route_socket: route_socket.to_path_buf(),
                internal_endpoints,
            },
        )?;
        Ok(NodeEgress {
            control_socket,
            data_plane: Some(data_plane),
        })
    }

    /// Standalone form: the `adx-relay` process hosts the data plane and
    /// reads its configuration from its environment. The section names the
    /// control socket of the contract; `route_socket` places the default
    /// control socket.
    pub fn standalone(&self, route_socket: &Path) -> Result<NodeEgress, String> {
        if !self.data_plane.is_empty() {
            let keys: Vec<&str> = self.data_plane.keys().map(String::as_str).collect();
            return Err(format!(
                "egress: the standalone Relay reads the data-plane configuration from its environment; remove {} from the node configuration",
                keys.join(", ")
            ));
        }
        Ok(NodeEgress {
            control_socket: self.control_socket(route_socket),
            data_plane: None,
        })
    }

    fn control_socket(&self, route_socket: &Path) -> PathBuf {
        self.control_socket
            .clone()
            .unwrap_or_else(|| route_socket.with_file_name(DEFAULT_CONTROL_SOCKET))
    }
}

impl NodeEgress {
    /// Control socket of the `egress_control` contract.
    pub fn control_socket(&self) -> &Path {
        &self.control_socket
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
            "sandbox_cidr": "10.233.16.0/20",
            "maintenance_interval_seconds": 30,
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
        assert_eq!(data_plane.sandbox_cidr, "10.233.16.0/20");
        assert_eq!(data_plane.control_socket, "/run/adx/egress-control.sock");
        assert_eq!(data_plane.maintenance_interval_seconds, 30);
        assert_eq!(
            data_plane.internal_endpoints,
            vec!["10.0.0.1:9000", "10.0.0.9:9000"]
        );
        assert_eq!(
            egress.control_socket(),
            Path::new("/run/adx/egress-control.sock")
        );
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
    fn the_embedded_form_needs_the_sandbox_range_of_the_diversion() {
        let mut json = embedded_section();
        json.as_object_mut().unwrap().remove("sandbox_cidr");
        let error = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .err()
            .unwrap();
        assert!(error.contains("sandbox_cidr"), "{error}");
    }

    #[test]
    fn an_unknown_data_plane_key_fails_the_node() {
        let mut json = embedded_section();
        json["endpointt"] = serde_json::json!("0.0.0.0:19004");
        json.as_object_mut().unwrap().remove("endpoint");
        let error = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .err()
            .unwrap();
        assert!(error.contains("endpoint"), "{error}");
        let mut json = embedded_section();
        json["tls"] = serde_json::json!({"ca_distribution_dir": "/work/egress-ca"});
        let error = section(json)
            .embedded(Path::new(ROUTE), Vec::new())
            .err()
            .unwrap();
        assert!(error.contains("tls"), "{error}");
    }

    #[test]
    fn the_standalone_form_reads_only_the_control_socket() {
        let egress = section(serde_json::json!({
            "control_socket": "/run/relay/egress-control.sock"
        }))
        .standalone(Path::new(ROUTE))
        .unwrap();
        assert!(egress.data_plane().is_none());
        assert_eq!(
            egress.control_socket(),
            Path::new("/run/relay/egress-control.sock")
        );
    }

    #[test]
    fn the_standalone_form_needs_no_key_and_places_the_control_socket() {
        let egress = section(serde_json::json!({}))
            .standalone(Path::new(ROUTE))
            .unwrap();
        assert!(egress.data_plane().is_none());
        assert_eq!(
            egress.control_socket(),
            Path::new("/run/adx/egress-control.sock")
        );
    }

    #[test]
    fn the_standalone_form_refuses_the_keys_the_relay_reads_from_its_environment() {
        let mut json = serde_json::json!({});
        json["endpoint"] = serde_json::json!("0.0.0.0:19004");
        json["maintenance_interval_seconds"] = serde_json::json!(5);
        let error = section(json).standalone(Path::new(ROUTE)).err().unwrap();
        assert!(
            error.contains("endpoint, maintenance_interval_seconds"),
            "{error}"
        );
        let json = serde_json::json!({"tls": {"ca_distribution_dir": "/work/egress-ca"}});
        let error = section(json).standalone(Path::new(ROUTE)).err().unwrap();
        assert!(error.contains("tls"), "{error}");
    }
}
