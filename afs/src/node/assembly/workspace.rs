use afs_transport::grpc::SecurityManager;
use axum::serve::Listener;
use std::{net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

struct TlsListener {
    tcp: TcpListener,
    acceptor: TlsAcceptor,
    pending: JoinSet<Option<(TlsStream<TcpStream>, SocketAddr)>>,
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        // A slow or unauthenticated peer must not stall the entire listener.
        loop {
            tokio::select! {
                result = self.pending.join_next(), if !self.pending.is_empty() => {
                    if let Some(Ok(Some(connection))) = result {
                        return connection;
                    }
                }
                (socket, addr) = Listener::accept(&mut self.tcp), if self.pending.len() < 64 => {
                    let acceptor = self.acceptor.clone();
                    self.pending.spawn(async move {
                        let tls = tokio::time::timeout(Duration::from_secs(5), acceptor.accept(socket))
                            .await.ok()?.ok()?;
                        Some((tls, addr))
                    });
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.tcp.local_addr()
    }
}

pub(super) async fn serve(
    listener: TcpListener,
    router: axum::Router,
    security: SecurityManager,
    stop: watch::Receiver<bool>,
) -> crate::runtime::ServiceResult {
    let shutdown = crate::runtime::cancelled(stop);
    if let Some(acceptor) = security.http_tls_acceptor() {
        let listener = TlsListener {
            tcp: listener,
            acceptor,
            pending: JoinSet::new(),
        };
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .await?;
    } else {
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use afs_transport::grpc::TlsConfig;
    use std::{
        fs,
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    #[tokio::test]
    async fn workspace_listener_requires_client_certificate_only_in_mtls_mode() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../crates/transport/tests/fixtures");
        let tls = TlsConfig::MutualTls {
            encryption_enabled: false,
            ca_certificate: dir.join("ca.crt"),
            identity_certificate: dir.join("server.crt"),
            identity_private_key: dir.join("server.key"),
            allowed_node_ips: vec![],
        };
        let _ = rustls::crypto::ring::default_provider().install_default();
        let root = reqwest::Certificate::from_pem(&fs::read(dir.join("ca.crt")).unwrap()).unwrap();
        let client = || {
            reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .tls_certs_only([root.clone()])
        };
        let anonymous = client().build().unwrap();
        let authenticated = |name: &str| {
            let pem = format!(
                "{}\n{}",
                fs::read_to_string(dir.join(format!("{name}.crt"))).unwrap(),
                fs::read_to_string(dir.join(format!("{name}.key"))).unwrap()
            );
            client()
                .identity(reqwest::Identity::from_pem(pem.as_bytes()).unwrap())
                .build()
                .unwrap()
        };
        for config in [
            TlsConfig::Plain {
                allowed_node_ips: vec![std::net::Ipv4Addr::LOCALHOST],
            },
            tls,
        ] {
            let mtls = matches!(config, TlsConfig::MutualTls { .. });
            let security = SecurityManager::new(config).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let handled = calls.clone();
            let router = axum::Router::new().route(
                "/healthz",
                axum::routing::get(move || async move {
                    handled.fetch_add(1, Ordering::Relaxed);
                    "ready"
                }),
            );
            let (stop, rx) = watch::channel(false);
            let server = tokio::spawn(serve(listener, router, security, rx));
            let plain = anonymous
                .get(format!("http://{address}/healthz"))
                .send()
                .await;
            if mtls {
                assert!(!plain.unwrap_err().is_timeout());
                let url = format!("https://{address}/healthz");
                for client in [
                    &anonymous,
                    &authenticated("client-only"),
                    &authenticated("server-only"),
                ] {
                    assert!(!client.get(&url).send().await.unwrap_err().is_timeout());
                }
                assert_eq!(calls.load(Ordering::Relaxed), 0);
                let _stalled = TcpStream::connect(address).await.unwrap();
                let response = authenticated("server").get(url).send().await.unwrap();
                assert_eq!(response.text().await.unwrap(), "ready");
            } else {
                assert_eq!(plain.unwrap().text().await.unwrap(), "ready");
            }
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            stop.send(true).unwrap();
            server.await.unwrap().unwrap();
        }
    }
}
