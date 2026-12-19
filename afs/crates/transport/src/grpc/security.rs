//! AFS 所有 gRPC 链路共用的 Plain、双向 TLS 与节点身份策略。
//!
//! `SecurityManager` shares authenticated socket setup and optional sustained encryption.
//! Callers still own routing, connection pools, retries and business lifecycles.

use std::{collections::HashSet, fs, net::Ipv4Addr, path::PathBuf, sync::Arc};

use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

use crate::GrpcError;

/// Client 和 Server 共用的 TLS 配置枚举。
///
/// 枚举保证只能选择一种合法模式；不会出现 `tls_enabled=true` 但证书字段缺失的
/// 半配置状态。`#[default]` 指定 `Disabled` 是 derive(Default) 的默认分支。
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum TlsConfig {
    #[default]
    Disabled,
    /// Plain TCP with Node identity derived from the actual peer IP.
    Plain { allowed_node_ips: Vec<Ipv4Addr> },
    /// 双向 TLS：双方都要出示证书，并由同一个 CA 信任链校验。
    MutualTls {
        /// Continue encrypting application bytes after mutual certificate authentication.
        encryption_enabled: bool,
        /// 用于校验对端证书的 CA PEM 文件。
        ca_certificate: PathBuf,
        /// 本端证书 PEM；Client/Server 都使用同一数据结构。
        identity_certificate: PathBuf,
        /// 与本端证书配套的私钥 PEM。
        identity_private_key: PathBuf,
        /// Non-loopback cluster IPs accepted from verified peer certificates.
        allowed_node_ips: Vec<Ipv4Addr>,
    },
}

/// 保存一份已经完成静态校验的安全策略。
#[derive(Clone)]
pub struct SecurityManager {
    config: TlsConfig,
    authenticated: Option<Arc<super::authenticated::AuthenticatedTransport>>,
}

impl std::fmt::Debug for SecurityManager {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SecurityManager")
            .field("config", &self.config)
            .field("authenticated", &self.authenticated.is_some())
            .finish()
    }
}

impl SecurityManager {
    /// 校验配置和本地证书材料，并创建安全策略；这里不发生网络 I/O。
    pub fn new(config: TlsConfig) -> Result<Self, GrpcError> {
        Self::with_local_node_ip(config, None)
    }

    /// Validates the local identity against the node IP derived by AFS startup.
    pub fn new_for_node(
        config: TlsConfig,
        local_node_ip: Option<Ipv4Addr>,
    ) -> Result<Self, GrpcError> {
        Self::with_local_node_ip(config, local_node_ip)
    }

    fn with_local_node_ip(
        config: TlsConfig,
        local_node_ip: Option<Ipv4Addr>,
    ) -> Result<Self, GrpcError> {
        let allowed_node_ips = match &config {
            TlsConfig::Plain { allowed_node_ips }
            | TlsConfig::MutualTls {
                allowed_node_ips, ..
            } => Some(allowed_node_ips),
            TlsConfig::Disabled => None,
        };
        if let Some(allowed_node_ips) = allowed_node_ips {
            if matches!(config, TlsConfig::Plain { .. }) && allowed_node_ips.is_empty() {
                return Err(GrpcError::InvalidTlsConfiguration(
                    "plain identity requires cluster node IPs".into(),
                ));
            }
            let mut seen = HashSet::new();
            for ip in allowed_node_ips {
                if ip.is_unspecified() || !seen.insert(*ip) {
                    return Err(GrpcError::InvalidTlsConfiguration(format!(
                        "invalid or duplicate node IP: {ip}"
                    )));
                }
            }
            if let Some(local) = local_node_ip
                && !allowed_node_ips.is_empty()
                && !allowed_node_ips.contains(&local)
            {
                return Err(GrpcError::InvalidTlsConfiguration(format!(
                    "local node IP {local} is not present in cluster node IPs"
                )));
            }
        }
        let authenticated = match &config {
            TlsConfig::MutualTls { .. } => Some(Arc::new(
                super::authenticated::AuthenticatedTransport::new(&config, local_node_ip)
                    .map_err(|error| GrpcError::InvalidTlsConfiguration(error.to_string()))?,
            )),
            TlsConfig::Disabled | TlsConfig::Plain { .. } => None,
        };
        Ok(Self {
            config,
            authenticated,
        })
    }
    /// Reuse the verified node identity and client CA for standard HTTPS.
    /// HTTP keeps TLS active even when gRPC only encrypts the handshake.
    pub fn http_tls_acceptor(&self) -> Option<tokio_rustls::TlsAcceptor> {
        let mut server = self.authenticated.as_ref()?.server.as_ref().clone();
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        Some(tokio_rustls::TlsAcceptor::from(Arc::new(server)))
    }

    /// Normalises a configured URI to match the transport's plain or encrypted mode.
    pub fn endpoint_uri(&self, uri: &str) -> String {
        match &self.config {
            TlsConfig::MutualTls {
                encryption_enabled: false,
                ..
            }
            | TlsConfig::Plain { .. } => uri.replacen("https://", "http://", 1),
            TlsConfig::Disabled => uri.to_owned(),
            TlsConfig::MutualTls { .. } => uri.replacen("http://", "https://", 1),
        }
    }

    fn configure_client(&self, endpoint: Endpoint) -> Result<Endpoint, GrpcError> {
        let TlsConfig::MutualTls {
            ca_certificate,
            identity_certificate,
            identity_private_key,
            allowed_node_ips,
            ..
        } = &self.config
        else {
            return Ok(endpoint);
        };
        let server_name = endpoint.uri().host().ok_or_else(|| {
            GrpcError::InvalidTlsConfiguration(
                "peer endpoint host is required when mutual TLS is enabled".into(),
            )
        })?;
        let allowed = allowed_node_ips.iter().copied().collect();
        super::authenticated::validate_server_host(server_name, &allowed)
            .map_err(|error| GrpcError::InvalidTlsConfiguration(error.to_string()))?;
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(read_file(ca_certificate)?))
            .identity(Identity::from_pem(
                read_file(identity_certificate)?,
                read_file(identity_private_key)?,
            ))
            .domain_name(server_name);
        Ok(endpoint.tls_config(tls)?)
    }

    /// One common client path for all AFS relations; there is no automatic mode fallback.
    pub fn connect_lazy(&self, endpoint: Endpoint) -> Result<tonic::transport::Channel, GrpcError> {
        match &self.config {
            TlsConfig::Disabled => Ok(endpoint.connect_lazy()),
            TlsConfig::Plain { allowed_node_ips } => {
                validate_plain_endpoint(&endpoint, allowed_node_ips)?;
                Ok(endpoint.connect_lazy())
            }
            TlsConfig::MutualTls {
                encryption_enabled: false,
                ..
            } => Ok(self.authenticated()?.connect_lazy(endpoint)),
            TlsConfig::MutualTls { .. } => Ok(self.configure_client(endpoint)?.connect_lazy()),
        }
    }
    pub async fn connect(
        &self,
        endpoint: Endpoint,
    ) -> Result<tonic::transport::Channel, GrpcError> {
        match &self.config {
            TlsConfig::Disabled => Ok(endpoint.connect().await?),
            TlsConfig::Plain { allowed_node_ips } => {
                validate_plain_endpoint(&endpoint, allowed_node_ips)?;
                Ok(endpoint.connect().await?)
            }
            TlsConfig::MutualTls {
                encryption_enabled: false,
                ..
            } => Ok(self.authenticated()?.connect(endpoint).await?),
            TlsConfig::MutualTls { .. } => Ok(self.configure_client(endpoint)?.connect().await?),
        }
    }
    /// Bounded concurrent handshakes: one slow client cannot block every accept.
    /// Invalid handshakes are logged and rejected before any business handler.
    pub fn incoming<S>(
        &self,
        incoming: S,
    ) -> Result<
        impl futures_util::Stream<Item = std::io::Result<super::AuthenticatedIo>> + Send + 'static,
        GrpcError,
    >
    where
        S: futures_util::Stream<Item = std::io::Result<tokio::net::TcpStream>> + Send + 'static,
    {
        use futures_util::StreamExt;
        let authentication = self.authenticated.clone();
        let plain_node_ips = match &self.config {
            TlsConfig::Plain { allowed_node_ips } => Some(std::sync::Arc::new(
                allowed_node_ips.iter().copied().collect::<HashSet<_>>(),
            )),
            _ => None,
        };
        Ok(incoming.map(move |socket| {
            let authentication = authentication.clone();
            let plain_node_ips = plain_node_ips.clone();
            async move {
                // Preserve listener errors; only a per-client handshake rejection
                // may be skipped. Otherwise FD/socket failure could hot-loop.
                let socket = match socket { Ok(socket) => socket, Err(error) => return Some(Err(error)) };
                let accepted = match authentication {
                    Some(policy) => policy.accept(socket).await,
                    None => match plain_node_ips {
                        Some(allowed) => super::AuthenticatedIo::plain_identified(socket, &allowed),
                        None => super::AuthenticatedIo::plain(socket),
                    },
                };
                match accepted {
                    Ok(socket) => Some(Ok(socket)),
                    Err(error) => { afs_logging::warn!("afs.transport.rejected"; "error"=>error.to_string()); None }
                }
            }
        }).buffer_unordered(32).filter_map(futures_util::future::ready))
    }
}

impl SecurityManager {
    fn authenticated(
        &self,
    ) -> Result<&Arc<super::authenticated::AuthenticatedTransport>, GrpcError> {
        self.authenticated
            .as_ref()
            .ok_or_else(|| GrpcError::InvalidTlsConfiguration("mTLS identity absent".into()))
    }
}

fn validate_plain_endpoint(
    endpoint: &Endpoint,
    allowed_node_ips: &[Ipv4Addr],
) -> Result<(), GrpcError> {
    let host = endpoint.uri().host().ok_or_else(|| {
        GrpcError::InvalidTlsConfiguration("peer endpoint host is required in plain mode".into())
    })?;
    let allowed = allowed_node_ips.iter().copied().collect();
    super::authenticated::validate_server_host(host, &allowed)
        .map(|_| ())
        .map_err(|error| GrpcError::InvalidTlsConfiguration(error.to_string()))
}

fn read_file(path: &PathBuf) -> Result<Vec<u8>, GrpcError> {
    fs::read(path).map_err(|source| GrpcError::ReadTlsFile {
        path: path.display().to_string(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn tls_files(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf) {
        let ca = dir.join("ca.pem");
        let cert = dir.join("client.pem");
        let key = dir.join("client.key");
        fs::write(&ca, super::super::authenticated::test_tls::CA_PEM).unwrap();
        fs::write(
            &cert,
            super::super::authenticated::test_tls::CLIENT_CERT_PEM,
        )
        .unwrap();
        fs::write(&key, super::super::authenticated::test_tls::CLIENT_KEY_PEM).unwrap();
        (ca, cert, key)
    }

    #[tokio::test]
    async fn unified_transport_preserves_listener_errors() {
        use futures_util::StreamExt;
        let security = SecurityManager::new(TlsConfig::Disabled).unwrap();
        let incoming = security
            .incoming(futures_util::stream::iter([
                Err::<tokio::net::TcpStream, _>(std::io::Error::other("listener failed")),
            ]))
            .unwrap();
        tokio::pin!(incoming);
        let item = incoming
            .next()
            .await
            .expect("listener error must not be swallowed");
        assert_eq!(item.err().unwrap().to_string(), "listener failed");
    }
    #[test]
    fn mutual_tls_rejects_invalid_cluster_ips() {
        let error = SecurityManager::new(TlsConfig::MutualTls {
            encryption_enabled: true,
            ca_certificate: "ca.pem".into(),
            identity_certificate: "client.pem".into(),
            identity_private_key: "client.key".into(),
            allowed_node_ips: vec![Ipv4Addr::UNSPECIFIED],
        })
        .expect_err("unspecified cluster identity must be rejected before connecting");
        assert!(matches!(error, GrpcError::InvalidTlsConfiguration(_)));
    }

    #[test]
    fn plain_mode_requires_cluster_ips_and_uses_http_endpoints() {
        let security = SecurityManager::new(TlsConfig::Plain {
            allowed_node_ips: vec![Ipv4Addr::new(10, 0, 0, 11)],
        })
        .unwrap();
        assert_eq!(
            security.endpoint_uri("https://10.0.0.11:7400"),
            "http://10.0.0.11:7400"
        );
        let endpoint = Endpoint::from_shared("http://10.0.0.12:7400").unwrap();
        assert!(security.connect_lazy(endpoint).is_err());
        assert!(
            SecurityManager::new(TlsConfig::Plain {
                allowed_node_ips: vec![],
            })
            .is_err()
        );
        assert!(
            SecurityManager::new_for_node(
                TlsConfig::Plain {
                    allowed_node_ips: vec![Ipv4Addr::new(10, 0, 0, 11)],
                },
                Some(Ipv4Addr::new(10, 0, 0, 12)),
            )
            .is_err()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn plain_transport_binds_peer_ip_and_transfers_body() {
        use crate::grpc::authenticated;
        use futures_util::StreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tonic::transport::server::Connected;

        let security = SecurityManager::new(TlsConfig::Plain {
            allowed_node_ips: vec![Ipv4Addr::LOCALHOST],
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let incoming = security
                .incoming(futures_util::stream::once(async move { Ok(socket) }))
                .unwrap();
            tokio::pin!(incoming);
            let mut io = incoming.next().await.unwrap().unwrap();
            let mut request = tonic::Request::new(());
            request.extensions_mut().insert(io.connect_info());
            assert_eq!(
                authenticated::peer_node_id(&request).as_deref(),
                Some("node-127-0-0-1")
            );
            let mut body = vec![0; 64 * 1024];
            io.read_exact(&mut body).await.unwrap();
            assert!(body.iter().all(|byte| *byte == 42));
            io.write_all(&body).await.unwrap();
            io.flush().await.unwrap();
        });

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        let body = vec![42; 64 * 1024];
        client.write_all(&body).await.unwrap();
        client.flush().await.unwrap();
        let mut echoed = vec![0; body.len()];
        client.read_exact(&mut echoed).await.unwrap();
        assert_eq!(echoed, body);
        server.await.unwrap();
    }

    #[test]
    fn encrypted_endpoints_use_https() {
        let dir = tempfile::tempdir().unwrap();
        let (ca, cert, key) = tls_files(dir.path());
        let security = SecurityManager::new(TlsConfig::MutualTls {
            encryption_enabled: true,
            ca_certificate: ca,
            identity_certificate: cert,
            identity_private_key: key,
            allowed_node_ips: vec![],
        })
        .unwrap();
        assert_eq!(
            security.endpoint_uri("http://192.168.2.101:18310"),
            "https://192.168.2.101:18310"
        );
        assert_eq!(
            security.endpoint_uri("https://192.168.2.101:18310"),
            "https://192.168.2.101:18310"
        );
    }

    #[test]
    fn authentication_only_mode_keeps_the_socket_plaintext() {
        let dir = tempfile::tempdir().unwrap();
        let (ca, cert, key) = tls_files(dir.path());
        let security = SecurityManager::new(TlsConfig::MutualTls {
            encryption_enabled: false,
            ca_certificate: ca,
            identity_certificate: cert,
            identity_private_key: key,
            allowed_node_ips: vec![],
        })
        .unwrap();
        assert_eq!(
            security.endpoint_uri("https://192.168.2.101:18310"),
            "http://192.168.2.101:18310"
        );
    }

    #[test]
    fn mutual_tls_rejects_identity_without_client_auth_eku() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        let cert = dir.path().join("server.pem");
        let key = dir.path().join("server.key");
        fs::write(&ca, super::super::authenticated::test_tls::CA_PEM).unwrap();
        fs::write(
            &cert,
            super::super::authenticated::test_tls::SERVER_CERT_PEM,
        )
        .unwrap();
        fs::write(&key, super::super::authenticated::test_tls::SERVER_KEY_PEM).unwrap();

        let error = SecurityManager::new(TlsConfig::MutualTls {
            encryption_enabled: true,
            ca_certificate: ca,
            identity_certificate: cert,
            identity_private_key: key,
            allowed_node_ips: vec![Ipv4Addr::LOCALHOST],
        })
        .expect_err("mTLS identity must allow client authentication");
        assert!(error.to_string().contains("clientAuth"));
    }

    #[test]
    fn mutual_tls_file_errors_include_the_configured_path() {
        let error = SecurityManager::new(TlsConfig::MutualTls {
            encryption_enabled: true,
            ca_certificate: "/missing/ca.pem".into(),
            identity_certificate: "/missing/node.pem".into(),
            identity_private_key: "/missing/node.key".into(),
            allowed_node_ips: vec![],
        })
        .expect_err("missing CA must fail during startup validation");
        assert!(error.to_string().contains("/missing/ca.pem"));
    }

    #[test]
    fn mutual_tls_rejects_identity_for_another_node() {
        let dir = tempfile::tempdir().unwrap();
        let (ca, cert, key) = tls_files(dir.path());
        let error = SecurityManager::new_for_node(
            TlsConfig::MutualTls {
                encryption_enabled: true,
                ca_certificate: ca,
                identity_certificate: cert,
                identity_private_key: key,
                allowed_node_ips: vec![],
            },
            Some(Ipv4Addr::new(10, 0, 0, 11)),
        )
        .expect_err("identity certificate must contain the local node IP");
        assert!(error.to_string().contains("required IP 10.0.0.11"));
    }

    #[test]
    fn disabled_tls_leaves_the_uri_untouched() {
        let security = SecurityManager::new(TlsConfig::Disabled).unwrap();
        assert_eq!(
            security.endpoint_uri("http://127.0.0.1:9000"),
            "http://127.0.0.1:9000"
        );
    }
}
