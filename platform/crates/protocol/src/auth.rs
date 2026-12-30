//! Component identity: verified certificates by default; explicit network mode
//! accepts a caller declaration on deployment-isolated internal listeners.
use crate::control::CallerContext;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use tonic::{Request, Status};
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SecurityMode {
    #[default]
    Mtls,
    Network,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Principal {
    Coordinator,
    ApiServer,
    Ingress,
    ScalingController,
    Node(String),
}

impl Principal {
    /// Node-level identity carried by the shared per-node internal certificate.
    pub fn node_id(&self) -> Option<&str> {
        match self {
            Self::Node(id) => Some(id),
            _ => None,
        }
    }

    /// Node-level peers authenticate as `Node(id)`. This release intentionally
    /// does not implement per-component authorization: a trusted node
    /// certificate satisfies component-role checks for the internal endpoints
    /// it can reach. Component roles describe request semantics, not an
    /// authorization matrix.
    pub fn satisfies(&self, expected: &Self) -> bool {
        self == expected || self.node_id().is_some()
    }
}
#[derive(Clone, Default)]
pub struct Peers {
    certificates: Arc<BTreeMap<Vec<u8>, Principal>>,
    network: bool,
    ca_only: bool,
}
impl Peers {
    /// DER leaf certificates are supplied by the deployment alongside the CA.
    pub fn new(certificates: impl IntoIterator<Item = (Vec<u8>, Principal)>) -> Self {
        Self {
            certificates: Arc::new(
                certificates
                    .into_iter()
                    .map(|(der, p)| (Sha256::digest(der).to_vec(), p))
                    .collect(),
            ),
            network: false,
            ca_only: false,
        }
    }
    /// Trust caller declarations; only enable on an isolated internal network.
    pub fn network() -> Self {
        Self {
            network: true,
            ..Self::default()
        }
    }
    /// Trust the TLS-verified client and read its declared identity from metadata.
    ///
    /// Callers must only construct this for a server that requires a client
    /// certificate and verifies its chain against the configured CA.
    pub fn ca_only() -> Self {
        Self {
            ca_only: true,
            ..Self::default()
        }
    }
    /// Whether this peer set trusts declared plaintext identities instead of TLS.
    pub fn is_network(&self) -> bool {
        self.network
    }
    #[allow(clippy::result_large_err)]
    fn declared<T>(request: &Request<T>) -> Result<Principal, Status> {
        match request
            .metadata()
            .get("adx-component")
            .and_then(|v| v.to_str().ok())
        {
            Some("coordinator") => Ok(Principal::Coordinator),
            Some("apiserver") => Ok(Principal::ApiServer),
            Some("scaling-controller") => Ok(Principal::ScalingController),
            Some("ingress") => Ok(Principal::Ingress),
            Some("node") => {
                let id = request
                    .metadata()
                    .get_bin("adx-node-id-bin")
                    .and_then(|v| v.to_bytes().ok())
                    .and_then(|v| String::from_utf8(v.to_vec()).ok())
                    .filter(|v| !v.trim().is_empty() && v.len() <= 256)
                    .ok_or_else(|| Status::unauthenticated("node identity required"))?;
                Ok(Principal::Node(id))
            }
            _ => Err(Status::unauthenticated("component identity required")),
        }
    }
    // Keep tonic's native error type at the RPC authentication boundary.
    #[allow(clippy::result_large_err)]
    pub fn authenticate<T>(&self, request: &Request<T>) -> Result<Principal, Status> {
        if self.network || self.ca_only {
            return Self::declared(request);
        }
        let certificates = request
            .peer_certs()
            .ok_or_else(|| Status::unauthenticated("mutual TLS required"))?;
        let certificate = certificates
            .first()
            .ok_or_else(|| Status::unauthenticated("peer certificate required"))?;
        self.certificates
            .get(Sha256::digest(certificate.as_ref()).as_slice())
            .cloned()
            .ok_or_else(|| Status::permission_denied("component certificate not authorized"))
    }
}
// Callers propagate this directly from tonic service handlers.
#[allow(clippy::result_large_err)]
pub fn tenant(caller: Option<&CallerContext>, owner: &str) -> Result<(), Status> {
    let caller =
        caller.ok_or_else(|| Status::unauthenticated("validated caller context required"))?;
    if caller.tenant_id.trim().is_empty() {
        return Err(Status::unauthenticated("tenant context required"));
    }
    if !caller.administrator && caller.tenant_id != owner {
        return Err(Status::permission_denied(
            "environment belongs to another tenant",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod principal_tests {
    use super::*;

    #[test]
    fn node_identity_satisfies_endpoint_roles_by_design() {
        // Node-level peers intentionally carry no component role; the endpoint
        // being served is the role boundary for this release.
        let node = Principal::Node("node-1".into());
        assert!(node.satisfies(&Principal::ApiServer));
        assert!(node.satisfies(&Principal::Coordinator));
        assert!(node.satisfies(&Principal::Ingress));
    }

    #[test]
    fn component_identities_do_not_impersonate_other_components() {
        assert!(Principal::ApiServer.satisfies(&Principal::ApiServer));
        assert!(!Principal::ApiServer.satisfies(&Principal::Ingress));
        assert!(!Principal::Ingress.satisfies(&Principal::Coordinator));
    }
}
