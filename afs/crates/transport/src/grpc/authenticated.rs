//! Connection authentication with optional sustained TLS encryption.
use super::TlsConfig;
use rustls::{
    client::WebPkiServerVerifier,
    client::danger::ServerCertVerifier,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
    server::WebPkiClientVerifier,
};
use std::{
    collections::HashSet,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tonic::transport::{Channel, Endpoint, server::Connected};

const MAGIC: [u8; 4] = *b"AFS1";
#[derive(Clone)]
pub struct AuthenticatedConnection {
    certificates: Arc<Vec<CertificateDer<'static>>>,
    remote: SocketAddr,
    node_id: Option<String>,
}
#[derive(Clone)]
pub(super) struct AuthenticatedTransport {
    encrypted: bool,
    client: Arc<rustls::ClientConfig>,
    pub(super) server: Arc<rustls::ServerConfig>,
    server_verifier: Arc<WebPkiServerVerifier>,
    allowed_node_ips: Arc<HashSet<Ipv4Addr>>,
}
fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}
fn certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let file = std::fs::File::open(path).map_err(|error| {
        invalid(format!(
            "failed to read certificate {}: {error}",
            path.display()
        ))
    })?;
    rustls_pemfile::certs(&mut std::io::BufReader::new(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            invalid(format!(
                "failed to parse certificate {}: {error}",
                path.display()
            ))
        })
}
fn private_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    let file = std::fs::File::open(path).map_err(|error| {
        invalid(format!(
            "failed to read private key {}: {error}",
            path.display()
        ))
    })?;
    rustls_pemfile::private_key(&mut std::io::BufReader::new(file))
        .map_err(|error| {
            invalid(format!(
                "failed to parse private key {}: {error}",
                path.display()
            ))
        })?
        .ok_or_else(|| invalid(format!("private key {} is empty", path.display())))
}
impl AuthenticatedTransport {
    pub(super) fn new(tls: &TlsConfig, expected_node_ip: Option<Ipv4Addr>) -> io::Result<Self> {
        let TlsConfig::MutualTls {
            ca_certificate,
            identity_certificate,
            identity_private_key,
            encryption_enabled,
            allowed_node_ips,
        } = tls
        else {
            return Err(invalid("authenticated transport requires mTLS credentials"));
        };
        let mut roots = rustls::RootCertStore::empty();
        for c in certificates(ca_certificate)? {
            roots.add(c).map_err(|error| {
                invalid(format!(
                    "failed to load root CA file {}: {error}",
                    ca_certificate.display()
                ))
            })?;
        }
        if roots.is_empty() {
            return Err(invalid(format!(
                "root CA file {} contains no certificates",
                ca_certificate.display()
            )));
        }
        let certs = certificates(identity_certificate)?;
        if certs.is_empty() {
            return Err(invalid(format!(
                "identity certificate chain {} is empty",
                identity_certificate.display()
            )));
        }
        let key = private_key(identity_private_key)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let leaf = certs
            .first()
            .ok_or_else(|| invalid("identity certificate chain is empty"))?;
        let server_verifier =
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots.clone()), provider.clone())
                .build()
                .map_err(|error| {
                    invalid(format!(
                        "failed to build root CA verifier from {}: {error}",
                        ca_certificate.display()
                    ))
                })?;
        if let Some(expected) = expected_node_ip {
            server_verifier
                .verify_server_cert(
                    leaf,
                    &certs[1..],
                    &ServerName::IpAddress(expected.into()),
                    &[],
                    UnixTime::now(),
                )
                .map_err(|error| {
                    invalid(format!(
                        "identity certificate is not valid for required IP {expected}: {error}"
                    ))
                })?;
        }
        if !allowed_node_ips.is_empty() {
            let client_verifier = WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots.clone()),
                provider.clone(),
            )
            .build()
            .map_err(|error| {
                invalid(format!(
                    "failed to build root CA verifier from {}: {error}",
                    ca_certificate.display()
                ))
            })?;
            client_verifier
                .verify_client_cert(leaf, &certs[1..], UnixTime::now())
                .map_err(|error| {
                    invalid(format!(
                        "identity certificate clientAuth verification failed: {error}"
                    ))
                })?;
        }
        let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(certs.clone(), key.clone_key())
            .map_err(|error| {
                invalid(format!(
                    "identity certificate chain {} and private key {} are unusable: {error}",
                    identity_certificate.display(),
                    identity_private_key.display()
                ))
            })?;
        client.alpn_protocols = vec![b"h2".to_vec()];
        client.resumption = rustls::client::Resumption::disabled();
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .map_err(io::Error::other)?;
        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|error| {
                invalid(format!(
                    "identity certificate chain {} and private key {} are unusable: {error}",
                    identity_certificate.display(),
                    identity_private_key.display()
                ))
            })?;
        server.alpn_protocols = vec![b"h2".to_vec()];
        // No encrypted post-handshake tickets may remain after the cutover.
        server.send_tls13_tickets = 0;
        Ok(Self {
            encrypted: *encryption_enabled,
            client: Arc::new(client),
            server: Arc::new(server),
            server_verifier,
            allowed_node_ips: Arc::new(allowed_node_ips.iter().copied().collect()),
        })
    }
    pub(super) async fn accept(&self, socket: TcpStream) -> io::Result<AuthenticatedIo> {
        tokio::time::timeout(Duration::from_secs(5), self.accept_inner(socket))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer handshake deadline"))?
    }
    async fn accept_inner(&self, socket: TcpStream) -> io::Result<AuthenticatedIo> {
        let remote = socket.peer_addr()?;
        let mut tls = TlsAcceptor::from(self.server.clone())
            .accept(socket)
            .await?;
        let certificates = Arc::new(
            tls.get_ref()
                .1
                .peer_certificates()
                .ok_or_else(|| invalid("verified peer certificate missing"))?
                .to_vec(),
        );
        let node_id = authenticated_peer_node_id(
            &certificates,
            remote,
            &self.allowed_node_ips,
            &self.server_verifier,
        )?;
        let identity = AuthenticatedConnection {
            certificates,
            remote,
            node_id,
        };
        let mut first = [0];
        tls.read_exact(&mut first).await?;
        if first[0] == b'P' && self.encrypted {
            // Ordinary TLS control clients send the HTTP/2 preface. Keep TLS,
            // replay the one consumed byte, and retain the same peer identity.
            log_identity(&identity, true);
            return Ok(AuthenticatedIo {
                inner: Wire::Tls(Box::new(tls)),
                identity,
                prefix: Some(b'P'),
            });
        }
        let mut hello = [0; 5];
        hello[0] = first[0];
        tls.read_exact(&mut hello[1..]).await?;
        if hello[..4] != MAGIC || hello[4] != u8::from(self.encrypted) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer bulk mode mismatch",
            ));
        }
        tls.write_all(&hello).await?;
        tls.flush().await?;
        // The client waits for this authenticated ACK before sending any raw
        // bytes; neither side can pre-read clear HTTP/2 into a TLS record buffer.
        let inner = if self.encrypted {
            Wire::Tls(Box::new(tls))
        } else {
            Wire::Plain(tls.into_inner().0)
        };
        let mut peer = AuthenticatedIo {
            inner,
            identity,
            prefix: None,
        };
        // Wait until the client has consumed the encrypted ACK and detached its
        // TLS parser. Only then may hyper send clear server SETTINGS frames.
        let mut ready = [0; 2];
        peer.read_exact(&mut ready).await?;
        if &ready != b"GO" {
            return Err(invalid("peer cutover barrier differs"));
        }
        log_identity(&peer.identity, self.encrypted);
        Ok(peer)
    }
    async fn connect_socket(
        &self,
        uri: tonic::codegen::http::Uri,
    ) -> io::Result<hyper_util::rt::TokioIo<WireClient>> {
        let host = uri
            .host()
            .ok_or_else(|| invalid("peer endpoint host absent"))?
            .to_string();
        let port = uri
            .port_u16()
            .ok_or_else(|| invalid("peer endpoint port absent"))?;
        let server_name = authenticated_server_name(&host, self.allowed_node_ips.as_ref())?;
        let socket = TcpStream::connect((host.as_str(), port)).await?;
        socket.set_nodelay(true)?;
        let mut tls = TlsConnector::from(self.client.clone())
            .connect(server_name, socket)
            .await?;
        let mut hello = [0; 5];
        hello[..4].copy_from_slice(&MAGIC);
        hello[4] = u8::from(self.encrypted);
        tls.write_all(&hello).await?;
        tls.flush().await?;
        let mut reply = [0; 5];
        tls.read_exact(&mut reply).await?;
        if reply != hello {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer bulk ACK differs",
            ));
        }
        let mut io = if self.encrypted {
            WireClient::Tls(Box::new(tls))
        } else {
            WireClient::Plain(tls.into_inner().0)
        };
        io.write_all(b"GO").await?;
        io.flush().await?;
        Ok(hyper_util::rt::TokioIo::new(io))
    }
    fn connector(
        self: Arc<Self>,
    ) -> impl tower::Service<
        tonic::codegen::http::Uri,
        Response = hyper_util::rt::TokioIo<WireClient>,
        Error = io::Error,
        Future = ConnectFuture,
    > + Clone {
        let config = self.clone();
        tower::service_fn(move |uri| -> ConnectFuture {
            let config = config.clone();
            Box::pin(async move { config.connect_socket(uri).await })
        })
    }
    pub(super) fn connect_lazy(self: &Arc<Self>, endpoint: Endpoint) -> Channel {
        endpoint.connect_with_connector_lazy(self.clone().connector())
    }
    pub(super) async fn connect(
        self: &Arc<Self>,
        endpoint: Endpoint,
    ) -> Result<Channel, tonic::transport::Error> {
        endpoint
            .connect_with_connector(self.clone().connector())
            .await
    }
}
type ConnectFuture = Pin<
    Box<dyn std::future::Future<Output = io::Result<hyper_util::rt::TokioIo<WireClient>>> + Send>,
>;
fn log_identity(identity: &AuthenticatedConnection, encrypted: bool) {
    if let Some(leaf) = identity.certificates.first() {
        afs_logging::info!("afs.transport.authenticated"; "encryption_enabled"=>encrypted, "peer"=>identity.remote.to_string(), "peer_der_hash"=>blake3::hash(leaf.as_ref()).to_hex().to_string());
    }
}

enum Wire {
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
    Plain(TcpStream),
}
pub struct AuthenticatedIo {
    inner: Wire,
    identity: AuthenticatedConnection,
    prefix: Option<u8>,
}
impl Connected for AuthenticatedIo {
    type ConnectInfo = AuthenticatedConnection;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.identity.clone()
    }
}
impl AsyncRead for AuthenticatedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if out.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if let Some(b) = self.prefix.take() {
            out.put_slice(&[b]);
            return Poll::Ready(Ok(()));
        }
        match &mut self.inner {
            Wire::Tls(s) => Pin::new(s).poll_read(cx, out),
            Wire::Plain(s) => Pin::new(s).poll_read(cx, out),
        }
    }
}
macro_rules! write_io {
    ($ty:ty, $field:ident, $enum:ident) => {
        impl AsyncWrite for $ty {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                b: &[u8],
            ) -> Poll<io::Result<usize>> {
                match &mut self.$field {
                    $enum::Tls(s) => Pin::new(s).poll_write(cx, b),
                    $enum::Plain(s) => Pin::new(s).poll_write(cx, b),
                }
            }
            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                match &mut self.$field {
                    $enum::Tls(s) => Pin::new(s).poll_flush(cx),
                    $enum::Plain(s) => Pin::new(s).poll_flush(cx),
                }
            }
            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                match &mut self.$field {
                    $enum::Tls(s) => Pin::new(s).poll_shutdown(cx),
                    $enum::Plain(s) => Pin::new(s).poll_shutdown(cx),
                }
            }
            fn is_write_vectored(&self) -> bool {
                match &self.$field {
                    $enum::Tls(s) => s.is_write_vectored(),
                    $enum::Plain(s) => s.is_write_vectored(),
                }
            }
            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                b: &[io::IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                match &mut self.$field {
                    $enum::Tls(s) => Pin::new(s).poll_write_vectored(cx, b),
                    $enum::Plain(s) => Pin::new(s).poll_write_vectored(cx, b),
                }
            }
        }
    };
}
write_io!(AuthenticatedIo, inner, Wire);
enum WireClient {
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Plain(TcpStream),
}
impl AsyncRead for WireClient {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_read(cx, out),
            Self::Plain(s) => Pin::new(s).poll_read(cx, out),
        }
    }
}
impl AsyncWrite for WireClient {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_write(cx, b),
            Self::Plain(s) => Pin::new(s).poll_write(cx, b),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tls(s) => s.is_write_vectored(),
            Self::Plain(s) => s.is_write_vectored(),
        }
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        b: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(s) => Pin::new(s).poll_write_vectored(cx, b),
            Self::Plain(s) => Pin::new(s).poll_write_vectored(cx, b),
        }
    }
}

impl AuthenticatedIo {
    pub(super) fn plain(socket: TcpStream) -> io::Result<Self> {
        Self::plain_with_node_id(socket, None)
    }

    pub(super) fn plain_identified(
        socket: TcpStream,
        allowed_node_ips: &HashSet<Ipv4Addr>,
    ) -> io::Result<Self> {
        let remote = socket.peer_addr()?;
        let node_id = peer_node_id_for_allowed_ip(remote, allowed_node_ips)?
            .ok_or_else(|| invalid("plain transport requires cluster node IPs"))?;
        Self::plain_with_node_id(socket, Some(node_id))
    }

    fn plain_with_node_id(socket: TcpStream, node_id: Option<String>) -> io::Result<Self> {
        let remote = socket.peer_addr()?;
        Ok(Self {
            inner: Wire::Plain(socket),
            identity: AuthenticatedConnection {
                certificates: Arc::new(Vec::new()),
                remote,
                node_id,
            },
            prefix: None,
        })
    }
}
/// Certificate identity from this actual accepted connection, never request metadata.
pub fn peer_certificates<T>(
    request: &tonic::Request<T>,
) -> Option<Arc<Vec<CertificateDer<'static>>>> {
    request.peer_certs().or_else(|| {
        request
            .extensions()
            .get::<AuthenticatedConnection>()
            .filter(|identity| !identity.certificates.is_empty())
            .map(|identity| identity.certificates.clone())
    })
}
pub fn peer_node_id<T>(request: &tonic::Request<T>) -> Option<String> {
    request
        .extensions()
        .get::<AuthenticatedConnection>()
        .and_then(|identity| identity.node_id.clone())
}

fn authenticated_peer_node_id(
    certificates: &[CertificateDer<'static>],
    remote: SocketAddr,
    allowed_node_ips: &HashSet<Ipv4Addr>,
    server_verifier: &WebPkiServerVerifier,
) -> io::Result<Option<String>> {
    let node_id = peer_node_id_for_allowed_ip(remote, allowed_node_ips)?;
    if node_id.is_none() {
        return Ok(None);
    }
    let remote_ip = ipv4_peer_ip(remote)?;
    let leaf = certificates
        .first()
        .ok_or_else(|| invalid("verified peer certificate missing"))?;
    server_verifier
        .verify_server_cert(
            leaf,
            &certificates[1..],
            &ServerName::IpAddress(remote_ip.into()),
            &[],
            UnixTime::now(),
        )
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("verified peer certificate is not valid for peer IP {remote_ip}: {error}"),
            )
        })?;
    Ok(node_id)
}

fn peer_node_id_for_allowed_ip(
    remote: SocketAddr,
    allowed_node_ips: &HashSet<Ipv4Addr>,
) -> io::Result<Option<String>> {
    if allowed_node_ips.is_empty() {
        return Ok(None);
    }
    let remote_ip = ipv4_peer_ip(remote)?;
    if !allowed_node_ips.contains(&remote_ip) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("peer IP {remote_ip} is not an allowed cluster node"),
        ));
    }
    Ok(Some(node_id_for_ipv4(remote_ip)))
}

fn ipv4_peer_ip(remote: SocketAddr) -> io::Result<Ipv4Addr> {
    match remote.ip() {
        IpAddr::V4(ip) => Ok(ip),
        IpAddr::V6(ip) => ip
            .to_ipv4_mapped()
            .ok_or_else(|| invalid("AFS node identity requires an IPv4 TCP peer address")),
    }
}

fn authenticated_server_name(
    host: &str,
    allowed_node_ips: &HashSet<Ipv4Addr>,
) -> io::Result<ServerName<'static>> {
    if let Some(ip) = validate_server_host(host, allowed_node_ips)? {
        return Ok(ServerName::IpAddress(ip.into()));
    }
    match host.parse::<IpAddr>() {
        Ok(ip) => Ok(ServerName::IpAddress(ip.into())),
        Err(_) => ServerName::try_from(host.to_owned()).map_err(io::Error::other),
    }
}

pub(super) fn validate_server_host(
    host: &str,
    allowed_node_ips: &HashSet<Ipv4Addr>,
) -> io::Result<Option<Ipv4Addr>> {
    if allowed_node_ips.is_empty() {
        return Ok(None);
    }
    let ip = host.parse::<Ipv4Addr>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("mTLS peer endpoint must use an IPv4 literal: {host}"),
        )
    })?;
    if !allowed_node_ips.contains(&ip) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("mTLS peer endpoint IP {ip} is not an allowed cluster node"),
        ));
    }
    Ok(Some(ip))
}

pub fn node_id_for_ipv4(ip: Ipv4Addr) -> String {
    format!("node-{}", ip.to_string().replace('.', "-"))
}

#[cfg(test)]
#[path = "test_tls.rs"]
pub(super) mod test_tls;
#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    fn policy(dir: &Path, encrypted: bool, server: bool) -> Arc<AuthenticatedTransport> {
        let ca = dir.join("ca.pem");
        std::fs::write(&ca, super::test_tls::CA_PEM).unwrap();
        let cert = dir.join(if server { "server.pem" } else { "client.pem" });
        let key = dir.join(if server { "server.key" } else { "client.key" });
        std::fs::write(
            &cert,
            if server {
                super::test_tls::SERVER_CERT_PEM
            } else {
                super::test_tls::CLIENT_CERT_PEM
            },
        )
        .unwrap();
        std::fs::write(
            &key,
            if server {
                super::test_tls::SERVER_KEY_PEM
            } else {
                super::test_tls::CLIENT_KEY_PEM
            },
        )
        .unwrap();
        Arc::new(
            AuthenticatedTransport::new(
                &TlsConfig::MutualTls {
                    encryption_enabled: encrypted,
                    ca_certificate: ca,
                    identity_certificate: cert,
                    identity_private_key: key,
                    allowed_node_ips: vec![],
                },
                None,
            )
            .unwrap(),
        )
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unified_transport_modes_authenticate_and_transfer_full_body() {
        for encrypted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let server = policy(dir.path(), encrypted, true);
            let client = policy(dir.path(), encrypted, false);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let task = tokio::spawn(async move {
                let mut io = server
                    .accept(listener.accept().await.unwrap().0)
                    .await
                    .unwrap();
                assert!(!io.identity.certificates.is_empty());
                let mut request = tonic::Request::new(());
                request.extensions_mut().insert(io.connect_info());
                assert!(peer_certificates(&request).is_some());
                let mut body = vec![0; 131072];
                io.read_exact(&mut body).await.unwrap();
                assert!(body.iter().all(|&b| b == 71));
                io.write_all(&body).await.unwrap();
                io.flush().await.unwrap();
            });
            let uri = format!("http://127.0.0.1:{}", addr.port()).parse().unwrap();
            let mut io = client.connect_socket(uri).await.unwrap().into_inner();
            io.write_all(&vec![71; 131072]).await.unwrap();
            io.flush().await.unwrap();
            let mut body = vec![0; 131072];
            io.read_exact(&mut body).await.unwrap();
            assert!(body.iter().all(|&b| b == 71));
            task.await.unwrap();
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unified_transport_mode_mismatch_does_not_downgrade() {
        for encrypted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let server = policy(dir.path(), encrypted, true);
            let client = policy(dir.path(), !encrypted, false);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let task = tokio::spawn(async move {
                assert!(
                    server
                        .accept(listener.accept().await.unwrap().0)
                        .await
                        .is_err()
                );
            });
            assert!(
                client
                    .connect_socket(format!("http://127.0.0.1:{}", addr.port()).parse().unwrap())
                    .await
                    .is_err()
            );
            task.await.unwrap();
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unified_transport_invalid_identity_is_rejected_in_both_modes() {
        for encrypted in [false, true] {
            for fault in ["missing-client", "wrong-ca"] {
                let dir = tempfile::tempdir().unwrap();
                let server = policy(dir.path(), encrypted, true);
                let mut client = (*policy(dir.path(), encrypted, false)).clone();
                let mut roots = rustls::RootCertStore::empty();
                let pem = if fault == "wrong-ca" {
                    super::test_tls::CLIENT_CERT_PEM
                } else {
                    super::test_tls::CA_PEM
                };
                for c in rustls_pemfile::certs(&mut std::io::BufReader::new(pem.as_bytes())) {
                    roots.add(c.unwrap()).unwrap();
                }
                let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots);
                let mut config = if fault == "missing-client" {
                    builder.with_no_client_auth()
                } else {
                    let certs = certificates(&dir.path().join("client.pem")).unwrap();
                    let key = rustls_pemfile::private_key(&mut std::io::BufReader::new(
                        std::fs::File::open(dir.path().join("client.key")).unwrap(),
                    ))
                    .unwrap()
                    .unwrap();
                    builder.with_client_auth_cert(certs, key).unwrap()
                };
                config.alpn_protocols = vec![b"h2".to_vec()];
                client.client = Arc::new(config);
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let task = tokio::spawn(async move {
                    assert!(
                        server
                            .accept(listener.accept().await.unwrap().0)
                            .await
                            .is_err()
                    );
                });
                assert!(
                    client
                        .connect_socket(
                            format!("http://localhost:{}", addr.port()).parse().unwrap()
                        )
                        .await
                        .is_err(),
                    "{fault}"
                );
                task.await.unwrap();
            }
        }
    }
    #[test]
    fn unified_transport_auth_only_requires_real_credentials() {
        assert!(AuthenticatedTransport::new(&TlsConfig::Disabled, None).is_err());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unified_transport_slow_handshake_does_not_block_another_connection() {
        let dir = tempfile::tempdir().unwrap();
        let server = policy(dir.path(), false, true);
        let client = policy(dir.path(), false, false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cfg = TlsConfig::MutualTls {
            encryption_enabled: false,
            ca_certificate: dir.path().join("ca.pem"),
            identity_certificate: dir.path().join("server.pem"),
            identity_private_key: dir.path().join("server.key"),
            allowed_node_ips: vec![],
        };
        let incoming = super::super::SecurityManager::new(cfg)
            .unwrap()
            .incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .unwrap();
        let task = tokio::spawn(async move {
            tokio::pin!(incoming);
            let first = tokio::time::timeout(Duration::from_secs(2), incoming.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(!first.identity.certificates.is_empty());
        });
        let _slow = TcpStream::connect(addr).await.unwrap();
        client
            .connect_socket(format!("http://127.0.0.1:{}", addr.port()).parse().unwrap())
            .await
            .unwrap();
        task.await.unwrap();
        drop(server);
    }

    #[test]
    fn connection_identity_uses_remote_ip_and_certificate_ip_san() {
        let certificates = rustls_pemfile::certs(&mut std::io::BufReader::new(
            super::test_tls::SERVER_CERT_PEM.as_bytes(),
        ))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let transport = policy(dir.path(), true, true);
        let allowed = HashSet::from([Ipv4Addr::new(127, 0, 0, 1)]);
        let node_id = authenticated_peer_node_id(
            &certificates,
            "127.0.0.1:41000".parse().unwrap(),
            &allowed,
            &transport.server_verifier,
        )
        .unwrap();
        assert_eq!(node_id.as_deref(), Some("node-127-0-0-1"));

        let wrong_remote = "10.0.0.11:41000".parse().unwrap();
        assert!(
            authenticated_peer_node_id(
                &certificates,
                wrong_remote,
                &allowed,
                &transport.server_verifier,
            )
            .is_err(),
            "certificate SAN must match the actual peer IP"
        );
    }

    #[test]
    fn plain_identity_uses_only_the_actual_peer_ip() {
        let allowed = HashSet::from([Ipv4Addr::new(10, 0, 0, 11)]);
        let node_id =
            peer_node_id_for_allowed_ip("10.0.0.11:41000".parse().unwrap(), &allowed).unwrap();
        assert_eq!(node_id.as_deref(), Some("node-10-0-0-11"));

        let error =
            peer_node_id_for_allowed_ip("10.0.0.12:41000".parse().unwrap(), &allowed).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn peer_node_id_is_reused_from_the_connection_context() {
        let mut request = tonic::Request::new(());
        request.extensions_mut().insert(AuthenticatedConnection {
            certificates: Arc::new(Vec::new()),
            remote: "10.0.0.11:41000".parse().unwrap(),
            node_id: Some("node-10-0-0-11".into()),
        });
        for _ in 0..1_000 {
            assert_eq!(peer_node_id(&request).as_deref(), Some("node-10-0-0-11"));
        }
    }

    #[test]
    fn client_rejects_destinations_outside_cluster_nodes() {
        let allowed = HashSet::from([Ipv4Addr::new(10, 0, 0, 11)]);
        assert!(
            authenticated_server_name("10.0.0.11", &allowed).is_ok(),
            "cluster destination must be accepted"
        );
        assert!(
            authenticated_server_name("10.0.0.12", &allowed).is_err(),
            "out-of-cluster destination must be rejected"
        );
        assert!(
            authenticated_server_name("afs-meta", &allowed).is_err(),
            "cluster destinations must be IPv4 literals"
        );
    }
}
