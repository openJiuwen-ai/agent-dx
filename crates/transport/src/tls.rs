//! Deployment-owned TLS files and shared HTTP/gRPC TLS builders.
use adx_protocol::auth::{Peers, Principal};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs::File,
    io::BufReader,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio_rustls::TlsAcceptor;
use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
use webpki::{EndEntityCert, KeyUsage, ALL_VERIFICATION_ALGS};

/// TLS 1.2 is the floor; TLS 1.3 is preferred. rustls refuses anything older.
static TLS_PROTOCOL_VERSIONS: &[&rustls::SupportedProtocolVersion] =
    &[&rustls::version::TLS13, &rustls::version::TLS12];

pub fn tls_protocol_versions() -> &'static [&'static rustls::SupportedProtocolVersion] {
    TLS_PROTOCOL_VERSIONS
}

/// Derive the outbound SNI/server name from the target endpoint address.
/// Deployment may still set an explicit name for a fixed peer.
pub fn is_auto_server_name(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "auto" | "target"
    )
}

fn read_certificates(
    path: &Path,
) -> Result<Vec<CertificateDer<'static>>, Box<dyn std::error::Error>> {
    let mut reader = BufReader::new(File::open(path)?);
    let certificates = rustls_pemfile::certs(&mut reader).collect::<Result<Vec<_>, _>>()?;
    if certificates.is_empty() {
        return Err(format!("TLS certificate file {} is empty", path.display()).into());
    }
    Ok(certificates)
}

fn read_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, Box<dyn std::error::Error>> {
    let mut reader = BufReader::new(File::open(path)?);
    rustls_pemfile::private_key(&mut reader)?
        .ok_or_else(|| format!("TLS private key file {} is empty", path.display()).into())
}

/// Peer identity fingerprints are SHA-256 over the leaf DER. Accept both the
/// deployment-provided DER files and PEM fixtures for operator convenience.
fn read_peer_certificate(path: &Path) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let data = std::fs::read(path)?;
    let certificate: CertificateDer<'static> = if data.starts_with(b"-----BEGIN") {
        let mut reader = BufReader::new(data.as_slice());
        let mut certificates = rustls_pemfile::certs(&mut reader);
        certificates
            .next()
            .transpose()?
            .ok_or_else(|| format!("TLS peer {} contains no certificate", path.display()))?
    } else {
        CertificateDer::from(data)
    };
    // A PKCS#8 private key also starts with 0x30; parse the DER as an X.509
    // end-entity certificate instead of relying on the first byte.
    EndEntityCert::try_from(&certificate).map_err(|error| {
        format!(
            "TLS peer {} is not a DER X.509 certificate: {error:?}",
            path.display()
        )
    })?;
    Ok(certificate.as_ref().to_vec())
}

fn read_roots(path: &Path) -> Result<rustls::RootCertStore, Box<dyn std::error::Error>> {
    let mut roots = rustls::RootCertStore::empty();
    for certificate in read_certificates(path)? {
        roots.add(certificate)?;
    }
    Ok(roots)
}

/// Parse the certificate, private key and CA and prove the key matches the
/// leaf certificate before any listener binds or any connection is attempted.
/// The leaf chain and validity window are verified against the configured CA,
/// and the EKUs required by the identity's usage are enforced.
fn validate_identity(
    ca: &Path,
    certificate: &Path,
    private_key: &Path,
    require_server: bool,
    require_client: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    crate::install_crypto_provider();
    if !require_server && !require_client {
        return Err("TLS identity must require server or client authentication".into());
    }
    let certificates = read_certificates(certificate)?;
    let key = read_private_key(private_key)?;
    let roots = read_roots(ca)?;
    let leaf = certificates.first().ok_or_else(|| {
        format!(
            "TLS certificate {} has no certificate",
            certificate.display()
        )
    })?;
    let end_entity = EndEntityCert::try_from(leaf).map_err(|error| {
        format!(
            "TLS certificate {} is not a valid X.509 certificate: {error:?}",
            certificate.display()
        )
    })?;
    let intermediates = certificates.get(1..).unwrap_or_default();
    let now = UnixTime::now();
    let server = end_entity.verify_for_usage(
        ALL_VERIFICATION_ALGS,
        &roots.roots,
        intermediates,
        now,
        KeyUsage::server_auth(),
        None,
        None,
    );
    let client = end_entity.verify_for_usage(
        ALL_VERIFICATION_ALGS,
        &roots.roots,
        intermediates,
        now,
        KeyUsage::client_auth(),
        None,
        None,
    );
    if require_server {
        if let Err(error) = &server {
            return Err(format!(
                "TLS certificate {} is not valid for server authentication: {error:?}",
                certificate.display()
            )
            .into());
        }
    }
    if require_client {
        if let Err(error) = &client {
            return Err(format!(
                "TLS certificate {} is not valid for client authentication: {error:?}",
                certificate.display()
            )
            .into());
        }
    }
    rustls::ClientConfig::builder_with_protocol_versions(tls_protocol_versions())
        .with_root_certificates(roots)
        .with_client_auth_cert(certificates, key)?;
    Ok(())
}
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PeerMode {
    /// Require a static DER -> identity peer map (fail closed when empty).
    #[default]
    Certificates,
    /// Trust the TLS-verified client and its authenticated metadata identity.
    CaOnly,
}
#[derive(Clone, Deserialize)]
pub struct TlsFiles {
    #[serde(default)]
    pub mode: crate::rpc::SecurityMode,
    #[serde(default)]
    pub peer_mode: PeerMode,
    #[serde(default)]
    pub ca: PathBuf,
    #[serde(default)]
    pub certificate: PathBuf,
    #[serde(default)]
    pub private_key: PathBuf,
    #[serde(default)]
    pub server_name: String,
    #[serde(default)]
    pub peers: BTreeMap<String, PathBuf>,
}

pub fn grpc_client_config(
    ca: impl Into<PathBuf>,
    certificate: impl Into<PathBuf>,
    private_key: impl Into<PathBuf>,
    server_name: &str,
) -> Result<ClientTlsConfig, Box<dyn std::error::Error>> {
    crate::install_crypto_provider();
    if server_name.trim().is_empty() {
        return Err("TLS server_name required".into());
    }
    let ca = ca.into();
    let certificate = certificate.into();
    let private_key = private_key.into();
    validate_identity(&ca, &certificate, &private_key, false, true)?;
    let client = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(std::fs::read(&ca)?))
        .identity(Identity::from_pem(
            std::fs::read(&certificate)?,
            std::fs::read(&private_key)?,
        ));
    // "auto"/"target" lets rustls derive the SNI from the endpoint address so
    // every outbound connection can use the target node IP as server_name.
    Ok(if is_auto_server_name(server_name) {
        client
    } else {
        client.domain_name(server_name)
    })
}

/// Load one rustls server identity with optional client certificate
/// verification. Callers select ALPN explicitly for HTTP/1.1 or HTTP/2.
pub fn http_server_acceptor(
    certificate: impl Into<PathBuf>,
    private_key: impl Into<PathBuf>,
    client_ca: Option<PathBuf>,
    alpn_protocols: Vec<Vec<u8>>,
) -> Result<TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
    crate::install_crypto_provider();
    let certificate = certificate.into();
    let private_key = private_key.into();
    let mut cert_reader = BufReader::new(File::open(certificate)?);
    let certificates = rustls_pemfile::certs(&mut cert_reader).collect::<Result<Vec<_>, _>>()?;
    if certificates.is_empty() {
        return Err("TLS certificate file is empty".into());
    }
    let mut key_reader = BufReader::new(File::open(private_key)?);
    let key = rustls_pemfile::private_key(&mut key_reader)?.ok_or("TLS private key is empty")?;
    let builder = rustls::ServerConfig::builder_with_protocol_versions(tls_protocol_versions());
    let mut config = match client_ca {
        None => builder
            .with_no_client_auth()
            .with_single_cert(certificates, key)?,
        Some(client_ca) => {
            let mut ca_reader = BufReader::new(File::open(client_ca)?);
            let ca_certificates =
                rustls_pemfile::certs(&mut ca_reader).collect::<Result<Vec<_>, _>>()?;
            if ca_certificates.is_empty() {
                return Err("TLS client CA file is empty".into());
            }
            let mut roots = rustls::RootCertStore::empty();
            for certificate in ca_certificates {
                roots.add(certificate)?;
            }
            let verifier =
                rustls::server::WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certificates, key)?
        }
    };
    config.alpn_protocols = alpn_protocols;
    Ok(TlsAcceptor::from(Arc::new(config)))
}
impl TlsFiles {
    pub fn load_rpc(
        &self,
        principal: Principal,
    ) -> Result<(Option<ServerTlsConfig>, crate::rpc::RpcClient, Peers), Box<dyn std::error::Error>>
    {
        if self.mode == crate::rpc::SecurityMode::Network {
            return Ok((
                None,
                crate::rpc::RpcClient::network(principal),
                Peers::network(),
            ));
        }
        let (server, client, peers) = self.load()?;
        Ok((
            Some(server),
            crate::rpc::RpcClient::tls(client, principal),
            peers,
        ))
    }

    pub fn load(
        &self,
    ) -> Result<(ServerTlsConfig, ClientTlsConfig, Peers), Box<dyn std::error::Error>> {
        crate::install_crypto_provider();
        if self.server_name.trim().is_empty() {
            return Err("TLS server_name required".into());
        }
        // Fail before any listener binds: cert/key must parse and match, the CA
        // must parse, the leaf chain/validity must verify, the shared identity
        // must carry both server and client EKUs, and every configured peer DER
        // must be a certificate.
        validate_identity(&self.ca, &self.certificate, &self.private_key, true, true)?;
        let identity = Identity::from_pem(
            std::fs::read(&self.certificate)?,
            std::fs::read(&self.private_key)?,
        );
        if self.peer_mode == PeerMode::CaOnly {
            if !self.peers.is_empty() {
                adx_observability::warn!(
                    peers = self.peers.len(),
                    "tls.peers is ignored because tls.peer_mode is ca_only"
                );
            }
            adx_observability::warn!(
                "ADX TLS peer mode is ca_only; node/component identity is declared in authenticated RPC metadata and the CA is the trust boundary"
            );
            let client = grpc_client_config(
                &self.ca,
                &self.certificate,
                &self.private_key,
                &self.server_name,
            )?;
            return Ok((
                ServerTlsConfig::new()
                    .identity(identity)
                    .client_ca_root(Certificate::from_pem(std::fs::read(&self.ca)?)),
                client,
                Peers::ca_only(),
            ));
        }
        if self.peers.is_empty() {
            return Err(
                "TLS peer identities required; set tls.peer_mode: ca_only for CA-only identity"
                    .into(),
            );
        }
        let mut by_der = BTreeMap::<Vec<u8>, (Vec<Principal>, std::path::PathBuf)>::new();
        for (role, path) in &self.peers {
            let principal = match role.as_str() {
                "coordinator" => Principal::Coordinator,
                "apiserver" => Principal::ApiServer,
                "scaling-controller" => Principal::ScalingController,
                "ingress" => Principal::Ingress,
                value if value.strip_prefix("node:").is_some_and(|id| !id.is_empty()) => {
                    Principal::Node(value[5..].into())
                }
                _ => return Err("invalid TLS peer role".into()),
            };
            let der = read_peer_certificate(path)?;
            by_der
                .entry(der)
                .or_insert_with(|| (Vec::new(), path.clone()))
                .0
                .push(principal);
        }
        let mut peers = Vec::with_capacity(by_der.len());
        for (der, (principals, path)) in by_der {
            // A node certificate is shared by every component on the node.
            // A DER may appear under legacy component aliases and one node key.
            // Node identity wins and component aliases are intentionally
            // discarded: this release authorizes by node identity only.
            // Without a node identity, identical aliases are accepted and
            // conflicting component identities are rejected.
            let mut nodes = principals
                .iter()
                .filter_map(Principal::node_id)
                .collect::<Vec<_>>();
            nodes.sort_unstable();
            nodes.dedup();
            let principal = if nodes.len() > 1 {
                return Err(format!(
                    "TLS peer {} is mapped to conflicting node identities",
                    path.display()
                )
                .into());
            } else if let Some(node) = nodes.first() {
                if principals.len() > nodes.len() {
                    adx_observability::warn!(
                        peer = %path.display(),
                        node = %node,
                        "component peer aliases are ignored for node-level identity"
                    );
                }
                Principal::Node((*node).to_string())
            } else {
                // Legacy component aliases may reuse one DER. Keep the
                // deterministic first principal (BTreeMap role order) for
                // compatibility; only conflicting node ids are fatal.
                if principals.len() > 1 {
                    adx_observability::warn!(
                        peer = %path.display(),
                        aliases = principals.len(),
                        "multiple component aliases share one DER; keeping the first identity"
                    );
                }
                principals
                    .into_iter()
                    .next()
                    .ok_or_else(|| format!("TLS peer {} has no identity", path.display()))?
            };
            peers.push((der, principal));
        }
        if peers.is_empty() {
            return Err("TLS peer identities required".into());
        }
        let client = grpc_client_config(
            &self.ca,
            &self.certificate,
            &self.private_key,
            &self.server_name,
        )?;
        Ok((
            ServerTlsConfig::new()
                .identity(identity)
                .client_ca_root(Certificate::from_pem(std::fs::read(&self.ca)?)),
            client,
            Peers::new(peers),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
    }

    fn files(peers: &[(&str, PathBuf)]) -> TlsFiles {
        TlsFiles {
            mode: crate::rpc::SecurityMode::Mtls,
            peer_mode: PeerMode::Certificates,
            ca: fixture("ca.crt"),
            certificate: fixture("server.crt"),
            private_key: fixture("server.key"),
            server_name: "auto".into(),
            peers: peers
                .iter()
                .map(|(role, path)| ((*role).to_string(), path.clone()))
                .collect(),
        }
    }

    #[test]
    fn node_peers_and_auto_server_name_load() {
        let tls = files(&[("node:node-1", fixture("server.der"))]);
        assert!(tls.load().is_ok());
    }

    #[test]
    fn invalid_peer_role_is_rejected_before_listening() {
        let tls = files(&[("unknown-role", fixture("server.der"))]);
        assert!(tls.load().is_err());
    }

    #[test]
    fn component_aliases_are_ignored_for_node_identity() {
        let tls = files(&[
            ("node:node-1", fixture("server.der")),
            ("coordinator", fixture("server.der")),
            ("apiserver", fixture("server.der")),
        ]);
        assert!(tls.load().is_ok());
    }

    #[test]
    fn component_aliases_only_use_certificate_mapping() {
        let tls = files(&[
            ("apiserver", fixture("server.der")),
            ("ingress", fixture("server.der")),
        ]);
        assert!(tls.load().is_ok());
    }

    #[test]
    fn component_aliases_only_require_readable_der_in_certificates_mode() {
        let tls = files(&[("coordinator", PathBuf::from("/nonexistent/coordinator.der"))]);
        assert!(tls.load().is_err());
    }

    #[test]
    fn component_aliases_only_ignore_der_in_explicit_ca_only_mode() {
        let mut tls = files(&[("coordinator", PathBuf::from("/nonexistent/coordinator.der"))]);
        tls.peer_mode = PeerMode::CaOnly;
        assert!(tls.load().is_ok());
    }

    #[test]
    fn one_der_cannot_map_to_two_nodes() {
        let tls = files(&[
            ("node:node-1", fixture("server.der")),
            ("node:node-2", fixture("server.der")),
        ]);
        let error = tls.load().err().expect("load must fail").to_string();
        assert!(error.contains("conflicting node identities"), "{error}");
    }

    #[test]
    fn empty_peer_set_requires_explicit_ca_only_mode() {
        let error = files(&[]).load().err().expect("load must fail").to_string();
        assert!(error.contains("tls.peer_mode: ca_only"), "{error}");

        let mut tls = files(&[]);
        tls.peer_mode = PeerMode::CaOnly;
        assert!(tls.load().is_ok());
    }

    #[test]
    fn certificate_and_private_key_must_match() {
        let error = validate_identity(
            &fixture("ca.crt"),
            &fixture("server.crt"),
            &fixture("other.key"),
            true,
            true,
        )
        .expect_err("mismatched key must fail");
        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn server_only_certificate_is_rejected_for_client_identity() {
        let error = validate_identity(
            &fixture("server-only.crt"),
            &fixture("server-only.crt"),
            &fixture("server-only.key"),
            false,
            true,
        )
        .expect_err("server-only material must fail client validation");
        assert!(
            error.to_string().contains("client authentication"),
            "{error}"
        );
    }

    #[test]
    fn client_only_certificate_is_rejected_for_server_identity() {
        let error = validate_identity(
            &fixture("client-only.crt"),
            &fixture("client-only.crt"),
            &fixture("client-only.key"),
            true,
            false,
        )
        .expect_err("client-only material must fail server validation");
        assert!(
            error.to_string().contains("server authentication"),
            "{error}"
        );
    }

    #[test]
    fn dual_identity_requires_both_ekus() {
        validate_identity(
            &fixture("ca.crt"),
            &fixture("server.crt"),
            &fixture("server.key"),
            true,
            true,
        )
        .expect("the shared fixture must carry both EKUs");
    }

    #[test]
    fn peer_material_must_be_a_der_certificate() {
        let tls = files(&[("node:node-1", fixture("server.key"))]);
        let error = tls.load().err().expect("load must fail").to_string();
        assert!(error.contains("certificate"), "{error}");
    }

    #[test]
    fn explicit_and_auto_server_names_are_distinguished() {
        assert!(is_auto_server_name("auto"));
        assert!(is_auto_server_name("TARGET"));
        assert!(!is_auto_server_name("10.0.0.10"));
        assert!(grpc_client_config(
            fixture("ca.crt"),
            fixture("server.crt"),
            fixture("server.key"),
            "10.0.0.10"
        )
        .is_ok());
        assert!(grpc_client_config(
            fixture("ca.crt"),
            fixture("server.crt"),
            fixture("server.key"),
            "auto"
        )
        .is_ok());
    }
}
