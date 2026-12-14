//! One service lifecycle for standalone and embedded Relay deployment.
use super::{bind_route_control, serve_health, ActivityTracker, Relay};
use crate::common::{listener::accept_with_backoff, protocol::GatewayPolicy};
use crate::config::{IngressNodeSecurityMode, RelayConfig};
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
        })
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
        } = self;
        let (stop, stopped) = watch::channel(false);
        let mut services = JoinSet::<Result<(), ServiceError>>::new();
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
            serve_health(health_gateway, health, stopped).await?;
            Ok(())
        });
        let path = std::path::Path::new(config.activity_uds_dir.as_ref().unwrap())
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
        gateway.start_drain();
        let deadline = tokio::time::Instant::now() + config.drain_timeout;
        while gateway.active_streams() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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
        tokio::time::timeout(
            config.drain_timeout.max(std::time::Duration::from_secs(1)),
            joined,
        )
        .await??;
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
