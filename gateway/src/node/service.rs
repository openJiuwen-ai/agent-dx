//! One service lifecycle for standalone and embedded Relay deployment.
use super::{bind_route_control, serve_health, ActivityTracker, Relay};
use crate::common::{listener::accept_with_backoff, protocol::GatewayPolicy};
use crate::config::{IngressNodeSecurityMode, RelayConfig};
use crate::egress_host::EgressHost;
use std::{future::Future, path::PathBuf, sync::Arc};
use tokio::{
    net::{TcpListener, UnixListener},
    sync::watch,
    task::JoinSet,
};
use tokio_rustls::TlsAcceptor;
type ServiceError = Box<dyn std::error::Error + Send + Sync>;

pub struct RelayService {
    config: RelayConfig,
    listener: TcpListener,
    health: TcpListener,
    route: UnixListener,
    gateway: Arc<Relay>,
    tracker: Arc<ActivityTracker>,
    tls: Option<Arc<TlsAcceptor>>,
    /// The Egress data plane hosted by this process. It shares the
    /// service's lifetime: the process stops when either stops.
    egress: Option<EgressHost>,
}
impl RelayService {
    /// Bind every listener before the owner advertises readiness. Bindings start
    /// unavailable and only the Adxlet's complete sync opens admission.
    pub async fn bind(config: RelayConfig) -> Result<Self, ServiceError> {
        adx_transport::install_crypto_provider();
        let dir = config
            .activity_uds_dir
            .as_ref()
            .filter(|p| !p.is_empty())
            .ok_or("Relay control socket directory required")?;
        let tls = if config.ingress_security_mode == IngressNodeSecurityMode::Mtls {
            if config.mtls_client_ca.is_empty() {
                return Err("Relay mTLS client CA required".into());
            }
            Some(Arc::new(load_tls_acceptor(
                &config.tls_cert,
                &config.tls_key,
                &config.mtls_client_ca,
            )?))
        } else {
            None
        };
        let listener = TcpListener::bind(config.bind).await?;
        let health = TcpListener::bind(config.health_bind).await?;
        let route = bind_route_control(
            std::path::Path::new(dir)
                .join("route.sock")
                .to_str()
                .ok_or("invalid route path")?,
        )
        .await?;
        let tracker = Arc::new(ActivityTracker::new(config.gateway_epoch.clone()));
        let gateway = Arc::new(
            Relay::new(GatewayPolicy::new(config.allowed_target_networks.clone()))
                .with_transfer_policy(config.transfer_observation.clone())
                .with_max_active_streams(config.max_streams)
                .with_activity_tracker(tracker.clone())
                .with_route_enforcement(),
        );
        gateway.set_bindings_ready(false);
        Ok(Self {
            config,
            listener,
            health,
            route,
            gateway,
            tracker,
            tls,
            egress: None,
        })
    }
    /// Host the given Egress data plane next to Relay. The data plane is
    /// bound already; take it before `serve`.
    pub fn with_egress(mut self, egress: EgressHost) -> Self {
        self.egress = Some(egress);
        self
    }
    pub fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }
    pub async fn serve(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServiceError> {
        let Self {
            config,
            listener,
            health,
            route,
            gateway,
            tracker,
            tls,
            egress,
        } = self;
        let (stop, stopped) = watch::channel(false);
        let health_stopping = stopped.clone();
        let mut services = JoinSet::<Result<(), ServiceError>>::new();
        if let Some(egress) = egress {
            let mut egress_stop = stop.subscribe();
            services.spawn(async move {
                egress
                    .run(async move {
                        let _ = egress_stop.changed().await;
                    })
                    .await?;
                Ok(())
            });
        }
        let route_gateway = gateway.clone();
        let mut route_stop = stopped.clone();
        services.spawn(async move {
            super::route_control::serve_route_control_until(route_gateway, route, async move {
                let _ = route_stop.changed().await;
            })
            .await?;
            Ok(())
        });
        let health_gateway = gateway.clone();
        services.spawn(async move {
            serve_health(health_gateway, health, health_stopping).await?;
            Ok(())
        });
        let path = std::path::Path::new(
            config
                .activity_uds_dir
                .as_ref()
                .ok_or("Relay control socket directory required")?,
        )
        .join("adxlet.sock")
        .to_string_lossy()
        .into_owned();
        let mut activity_stop = stop.subscribe();
        services.spawn(async move {
            tokio::select! {_=super::run_activity_publisher(tracker,path,config.activity_interval)=>{},_=activity_stop.changed()=>{}}
            Ok(())
        });
        let mut connections = JoinSet::new();
        tokio::pin!(shutdown);
        tracing::info!(bind=%listener.local_addr()?,health=%config.health_bind,"Relay serving");
        let failure = loop {
            tokio::select! {
                biased;
                _=&mut shutdown=>break None,
                ended=services.join_next()=>break Some(format!("Relay background service stopped: {ended:?}")),
                // Reap finished connection tasks while the service is running.
                _=connections.join_next(),if !connections.is_empty()=>{},
                (stream,peer)=accept_with_backoff(&listener,"node-h2")=>{
                    if !config.peer_allowed(peer.ip()) {
                        tracing::warn!(target: "adx_audit", event="ingress_acl", decision="deny", %peer,
                            reason="source_outside_allowed_cidrs", "Relay peer denied");
                        continue
                    }
                    if let Err(error) = stream.set_nodelay(true) {
                        tracing::warn!(%peer, %error, "Relay TCP_NODELAY configuration failed");
                        continue;
                    }
                    let gateway=gateway.clone();let tls=tls.clone();
                    connections.spawn(async move {
                        let result=match tls {
                            Some(acceptor)=>match acceptor.accept(stream).await {
                                Ok(stream)=>gateway.serve_h2(stream).await,
                                Err(error)=>{tracing::debug!(%peer,%error,"Relay TLS handshake rejected");return;}
                            },
                            None=>gateway.serve_h2(stream).await,
                        };
                        if let Err(error)=result{tracing::debug!(%peer,%error,"Relay H2 connection closed");}
                    });
                }
            }
        };
        drop(listener);
        gateway.start_drain();
        let deadline = tokio::time::Instant::now() + config.drain_timeout;
        while gateway.active_streams() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep_until(
                (tokio::time::Instant::now() + std::time::Duration::from_millis(10)).min(deadline),
            )
            .await;
        }
        connections.shutdown().await;
        let _ = stop.send(true);
        let joined = async {
            while let Some(result) = services.join_next().await {
                result??;
            }
            Ok::<(), ServiceError>(())
        };
        // A stuck local RPC must not keep its owning process alive indefinitely.
        let cleanup = tokio::time::timeout(std::time::Duration::from_secs(1), joined).await;
        // Await cancellation too: embedded owners must not inherit detached
        // control or publisher tasks after a bounded shutdown fails.
        services.shutdown().await;
        cleanup??;
        if let Some(error) = failure {
            return Err(error.into());
        }
        Ok(())
    }
}

fn load_tls_acceptor(
    cert_path: &str,
    key_path: &str,
    mtls_client_ca: &str,
) -> Result<TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
    adx_transport::tls::http_server_acceptor(
        cert_path,
        key_path,
        (!mtls_client_ca.is_empty()).then(|| PathBuf::from(mtls_client_ca)),
        vec![b"h2".to_vec()],
    )
}

#[cfg(all(test, feature = "mock-e2e"))]
mod tests {
    use super::*;
    use crate::common::protocol::ConnectTarget;
    use crate::ingress::{DataPlaneL4Connector, H2PoolConfig};
    use crate::node::route_control::proto::{self as pb, relay_service_client::RelayServiceClient};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpStream, UnixStream};
    use tokio::time::{timeout, Duration, Instant};

    #[tokio::test]
    async fn external_shutdown_preserves_configured_drain_timeout() {
        let root = tempfile::Builder::new()
            .prefix("adx-drain-")
            .tempdir_in("/tmp")
            .unwrap();
        let config = RelayConfig {
            transfer_observation: Default::default(),
            bind: "127.0.0.1:0".parse().unwrap(),
            advertise_address: String::new(),
            health_bind: "127.0.0.1:0".parse().unwrap(),
            allowed_target_networks: vec!["127.0.0.0/8".parse().unwrap()],
            allowed_ingress_networks: vec![],
            allow_any_ingress: true,
            max_streams: 32,
            ingress_security_mode: IngressNodeSecurityMode::Network,
            tls_cert: String::new(),
            tls_key: String::new(),
            mtls_client_ca: String::new(),
            activity_uds_dir: Some(root.path().to_string_lossy().into_owned()),
            activity_interval: Duration::from_secs(30),
            gateway_epoch: "drain-test".into(),
            drain_timeout: Duration::from_millis(250),
        };
        let mut service = RelayService::bind(config).await.unwrap();
        service.gateway = Arc::new(
            Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
                .parse()
                .unwrap()]))
            .with_route_enforcement()
            .with_activity_tracker(service.tracker.clone()),
        );
        let gateway = service.gateway.clone();
        let address = service.local_addr().unwrap();
        let health = service.health.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(service.serve(async {
            let _ = stopped.await;
        }));
        let path = root.path().join("route.sock");
        let channel = tonic::transport::Endpoint::from_static("http://local")
            .connect_with_connector(tower::service_fn(move |_| {
                let path = path.clone();
                async move {
                    UnixStream::connect(path)
                        .await
                        .map(hyper_util::rt::TokioIo::new)
                }
            }))
            .await
            .unwrap();
        let mut client = RelayServiceClient::new(channel);
        let state = client
            .get_binding_state(pb::GetBindingStateRequest {})
            .await
            .unwrap()
            .into_inner();
        let state = client.begin_bindings(state).await.unwrap().into_inner();
        client
            .replace_bindings(pb::BindingSnapshot {
                proxy_session_id: state.proxy_session_id.clone(),
                sync_epoch: state.sync_epoch,
                bindings: vec![pb::UpdateBindingRequest {
                    proxy_session_id: state.proxy_session_id,
                    sync_epoch: state.sync_epoch,
                    environment_id: "env".into(),
                    ownership_generation: 1,
                    binding_revision: 1,
                    runtime_unavailable: false,
                    binding: Some(pb::update_binding_request::Binding::Active(
                        pb::RuntimeTarget {
                            runtime_id: "runtime".into(),
                            ip: "127.0.0.1".into(),
                        },
                    )),
                }],
            })
            .await
            .unwrap();
        let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_address = backend.local_addr().unwrap();
        let connector = DataPlaneL4Connector::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        });
        let (_cancel, cancelled) = watch::channel(false);
        let mut stream = connector
            .connect_stream(
                &address.to_string(),
                &ConnectTarget {
                    instance_id: "env".into(),
                    workload_id: "runtime".into(),
                    target_ip: backend_address.ip(),
                    target_port: backend_address.port(),
                    request_id: "drain".into(),
                },
                cancelled,
            )
            .await
            .unwrap();
        let (_backend_stream, _) = backend.accept().await.unwrap();
        let mut activity = client
            .watch_activity(pb::GetBindingStateRequest {})
            .await
            .unwrap()
            .into_inner();
        activity.message().await.unwrap().unwrap();
        let started = Instant::now();
        stop.send(()).unwrap();
        timeout(Duration::from_millis(200), async {
            while gateway.ready() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        for (path, status) in [("healthz", "200"), ("readyz", "503"), ("metrics", "200")] {
            let mut probe = TcpStream::connect(health).await.unwrap();
            probe
                .write_all(
                    format!("GET /{path} HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = String::new();
            timeout(
                Duration::from_millis(200),
                probe.read_to_string(&mut response),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
        }
        timeout(Duration::from_secs(2), task)
            .await
            .expect("Relay failed to exit")
            .unwrap()
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(250));
        timeout(Duration::from_millis(200), async {
            while gateway.active_streams() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("drain leaked active streams");
        assert!(matches!(
            stream.read_to_end(&mut Vec::new()).await,
            Ok(0) | Err(_)
        ));
        assert!(activity.message().await.unwrap().is_none());
    }
}
