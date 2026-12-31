//! One Ingress lifecycle shared by standalone and API Server embedded deployment.
use super::{
    coordinator_routes::{ControlConfig, CoordinatorConnection},
    extension::IngressExtension,
    CommandWatchConfig, DataPlaneL4Connector, Ingress, IngressAuthenticator, IngressRouteResolver,
    RouteChange, RouteStore,
};
use crate::config::IngressConfig;
use std::{future::Future, pin::Pin, sync::Arc};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{broadcast, watch},
    task::{JoinError, JoinSet},
};
use tokio_rustls::TlsAcceptor;

pub type ServiceError = Box<dyn std::error::Error + Send + Sync>;

type ExtraListener = Box<
    dyn FnOnce(
            watch::Receiver<bool>,
        ) -> Pin<Box<dyn Future<Output = Result<(), ServiceError>> + Send>>
        + Send,
>;

pub struct IngressService {
    config: IngressConfig,
    public_listeners: Vec<(TcpListener, super::ListenerConfig)>,
    health_listener: TcpListener,
    tls_acceptor: Option<TlsAcceptor>,
    gateway: Arc<Ingress>,
    watcher: Arc<CoordinatorConnection>,
    store: Arc<RouteStore>,
    route_changes: broadcast::Receiver<RouteChange>,
    extra_listeners: Vec<ExtraListener>,
}

impl IngressService {
    /// Bind all public listeners before the owning process reports readiness.
    pub async fn bind(config: IngressConfig, control: ControlConfig) -> Result<Self, ServiceError> {
        Self::bind_inner(config, control, None).await
    }

    /// Bind with an external Ingress extension (e.g. `recipes/adx-run` gateway routes).
    pub async fn bind_with_extension(
        config: IngressConfig,
        control: ControlConfig,
        extension: Arc<dyn IngressExtension>,
    ) -> Result<Self, ServiceError> {
        Self::bind_inner(config, control, Some(extension)).await
    }

    async fn bind_inner(
        config: IngressConfig,
        control: ControlConfig,
        extension: Option<Arc<dyn IngressExtension>>,
    ) -> Result<Self, ServiceError> {
        let options = config.listener_options();
        let mut public_listeners = Vec::with_capacity(options.len());
        for option in options {
            option.validate()?;
            let socket = if option.listen.is_ipv4() {
                TcpSocket::new_v4()?
            } else {
                TcpSocket::new_v6()?
            };
            #[cfg(not(windows))]
            socket.set_reuseaddr(true)?;
            socket.bind(option.listen)?;
            // Allow a burst of SDK connections while the accept loop is busy.
            // The kernel caps this at somaxconn. Admission limits still apply.
            public_listeners.push((socket.listen(4096)?, option));
        }
        let health_listener = TcpListener::bind(config.health_bind).await?;
        let tls_acceptor = if public_listeners.iter().any(|(_, option)| option.tls) {
            Some(load_tls_acceptor(&config.tls_cert, &config.tls_key)?)
        } else {
            None
        };
        let store = Arc::new(RouteStore::new());
        let route_changes = store.subscribe();
        let unauthenticated_tenant = control.unauthenticated_tenant.clone();
        let watcher = Arc::new(CoordinatorConnection::new(control).map_err(send_error)?);
        let resolver = Arc::new(
            IngressRouteResolver::new(store.clone())
                .stream_only()
                .with_demand_resolver(watcher.clone()),
        );
        let connector = DataPlaneL4Connector::new(config.h2_pool_config()?);
        let authenticator = match unauthenticated_tenant {
            Some(tenant) => IngressAuthenticator::for_unauthenticated_tenant(tenant)?,
            None => IngressAuthenticator::with_verifier(watcher.clone()),
        };
        let file_access = if let Ok(path) = std::env::var("ADX_ENVIRONMENT_FILES_CONFIG") {
            let settings: super::environment_files::FileAccessConfig =
                adx_core::compat::from_slice(&std::fs::read(path)?)
                    .map_err(|_| "invalid Environment file configuration")?;
            if settings.port != config.default_direct_port {
                return Err("Environment file port must match Ingress direct port".into());
            }
            Some(settings.build()?)
        } else {
            None
        };
        let gateway = Ingress::new(
            resolver,
            connector,
            authenticator,
            config.default_direct_port,
            config.default_tunnel_port,
            config.frontend_address.clone(),
            config.control_plane_routes.clone(),
        )
        .with_transfer_policy(config.transfer_observation.clone())
        .with_port_host_domain(config.port_host_domain.clone())
        .with_e2b_enabled(config.e2b_enabled)
        .with_e2b_allow_http(config.e2b_allow_http)
        .with_backend_http_pool_config(config.backend_http_pool_config())
        .with_reverse_proxy_config(
            config.reverse_proxy.clone(),
            config.control_plane_ca_file.as_deref(),
        )?
        .with_proxy_routes(config.proxy_routes.clone())
        .with_command_watch_config(CommandWatchConfig {
            max_subscriptions_per_connection: config.command_watch_max_subscriptions,
            queue_capacity: config.command_watch_queue_capacity,
            max_frame_bytes: config.command_watch_max_frame_bytes,
            ping_interval: config.command_watch_ping_interval,
        })
        .with_client_acl(
            config.allowed_client_networks.clone(),
            config.allow_any_client,
        )
        .with_ws_drain_mode(config.ws_drain_mode);
        let gateway = match file_access {
            Some(access) => gateway.with_execd_access(access),
            None => gateway,
        };
        let gateway = match extension {
            Some(ext) => gateway.with_extension(ext),
            None => gateway,
        };
        let gateway = Arc::new(gateway);
        Ok(Self {
            config,
            public_listeners,
            health_listener,
            tls_acceptor,
            gateway,
            watcher,
            store,
            route_changes,
            extra_listeners: Vec::new(),
        })
    }

    pub fn gateway(&self) -> Arc<Ingress> {
        self.gateway.clone()
    }

    pub fn add_listener<F, Fut>(&mut self, listener: F)
    where
        F: FnOnce(watch::Receiver<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), ServiceError>> + Send + 'static,
    {
        self.extra_listeners
            .push(Box::new(move |shutdown| Box::pin(listener(shutdown))));
    }

    /// Narrow readiness view of the bound (not yet served) Ingress, for
    /// hosts that must fold the Ingress's admission state into their own
    /// probe — e.g. the API Server embedding the Ingress reports
    /// `/readyz = directory sync && embedded Ingress readiness`.
    pub fn readiness(&self) -> IngressReadiness {
        IngressReadiness {
            gateway: self.gateway.clone(),
        }
    }

    pub async fn serve(
        self,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), ServiceError> {
        let listener_addresses = self
            .public_listeners
            .iter()
            .map(|(listener, options)| {
                let scheme = if options.tls { "https" } else { "http" };
                listener
                    .local_addr()
                    .map(|address| format!("{scheme}://{address}"))
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        let health_address = self.health_listener.local_addr()?;
        let Self {
            config,
            public_listeners,
            health_listener,
            tls_acceptor,
            gateway,
            watcher,
            store,
            route_changes,
            extra_listeners,
        } = self;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let watcher_task = tokio::spawn(watcher.run(store));
        let route_reconciler_task =
            tokio::spawn(gateway.clone().run_route_reconciler(route_changes));
        let mut listeners = JoinSet::new();
        for extra in extra_listeners {
            listeners.spawn(extra(shutdown_rx.clone()));
        }
        for (listener, options) in public_listeners {
            let gateway = gateway.clone();
            let shutdown = shutdown_rx.clone();
            let acceptor = if options.tls {
                tls_acceptor.clone()
            } else {
                None
            };
            listeners.spawn(async move {
                gateway
                    .serve_listener(listener, options, acceptor, shutdown)
                    .await
                    .map_err(service_error)
            });
        }
        let gateway_for_health = gateway.clone();
        // The health listener has its own shutdown signal: it must keep
        // serving /readyz and the drain metrics through the whole drain
        // window (start_drain → wait_drained), so the release side can
        // observe that the withdrawal took effect.
        let (health_shutdown_tx, health_shutdown_rx) = watch::channel(false);
        listeners.spawn(async move {
            gateway_for_health
                .serve_health(health_listener, health_shutdown_rx)
                .await
                .map_err(service_error)
        });
        tracing::info!(
            listeners = ?listener_addresses,
            frontend = %config.frontend_address,
            health = %health_address,
            "Data Plane Ingress serving"
        );

        tokio::pin!(shutdown);
        let failure = tokio::select! {
            _ = &mut shutdown => None,
            result = listeners.join_next() => Some(listener_failure(result)),
        };
        // Record the drain budget before the shutdown broadcast so every
        // drain-aware path (built-in SSH terminals under
        // ContinueUntilDeadline) reads a cut instant, not just the signal.
        let drain_deadline = tokio::time::Instant::now() + config.drain_timeout;
        gateway.start_drain_at(drain_deadline);
        let _ = shutdown_tx.send(true);
        gateway.wait_drained(drain_deadline).await;
        // The drain finished: the health listener retires last, after having
        // served /readyz (reporting draining) and the drain metrics
        // throughout the window above.
        let _ = health_shutdown_tx.send(true);
        watcher_task.abort();
        route_reconciler_task.abort();
        if failure.is_some() {
            listeners.abort_all();
        }
        let mut shutdown_error = None;
        while let Some(result) = listeners.join_next().await {
            if let Ok(Err(error)) = result {
                shutdown_error.get_or_insert(error);
            }
        }
        failure.or(shutdown_error).map_or(Ok(()), Err)
    }
}

fn load_tls_acceptor(cert_path: &str, key_path: &str) -> Result<TlsAcceptor, ServiceError> {
    adx_transport::tls::http_server_acceptor(
        cert_path,
        key_path,
        None,
        vec![b"h2".to_vec(), b"http/1.1".to_vec()],
    )
}

/// Readiness handle to a bound Ingress service, valid before and after
/// `serve` consumes the service (the handle clones the gateway Arc).
#[derive(Clone)]
pub struct IngressReadiness {
    gateway: Arc<Ingress>,
}

impl IngressReadiness {
    /// The Ingress's own admission readiness: route store synchronized,
    /// enabled entry paths initialized, and not draining.
    pub fn ready(&self) -> bool {
        self.gateway.ready()
    }
}

fn send_error(error: Box<dyn std::error::Error>) -> ServiceError {
    std::io::Error::other(error.to_string()).into()
}

fn service_error(error: std::io::Error) -> ServiceError {
    Box::new(error)
}

fn listener_failure(result: Option<Result<Result<(), ServiceError>, JoinError>>) -> ServiceError {
    match result {
        Some(Ok(Err(error))) => error,
        Some(Ok(Ok(()))) => "Ingress listener stopped unexpectedly".into(),
        Some(Err(error)) => std::io::Error::other(error.to_string()).into(),
        None => "Ingress listener set stopped unexpectedly".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::IngressNodeSecurityMode,
        ingress::{parse_static_routes, ReverseProxyConfig},
    };
    use adx_transport::tls::TlsFiles;
    use std::{collections::BTreeMap, path::PathBuf, time::Duration};

    pub(super) fn settings() -> (IngressConfig, ControlConfig) {
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let certificate = fixture.join("ingress-cert.pem");
        let private_key = fixture.join("ingress-key.pem");
        // The public ingress listener uses the server-only fixture above; the
        // shared control-plane identity must carry both server and client EKUs.
        let internal_fixture =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../crates/transport/tests/fixtures");
        let internal_ca = internal_fixture.join("ca.crt");
        let internal_certificate = internal_fixture.join("server.crt");
        let internal_private_key = internal_fixture.join("server.key");
        let internal_peer = internal_fixture.join("server.der");
        let config = IngressConfig {
            transfer_observation: Default::default(),
            etcd_endpoints: Vec::new(),
            listeners: None,
            tls_bind: "127.0.0.1:0".parse().unwrap(),
            plain_bind: "127.0.0.1:0".parse().unwrap(),
            health_bind: "127.0.0.1:0".parse().unwrap(),
            tls_cert: certificate.display().to_string(),
            tls_key: private_key.display().to_string(),
            frontend_address: "127.0.0.1:8888".into(),
            control_plane_ca_file: None,
            reverse_proxy: ReverseProxyConfig {
                max_idle_connections: 8,
                idle_timeout: Duration::from_secs(1),
                connect_timeout: Duration::from_secs(1),
            },
            proxy_routes: Vec::new(),
            control_plane_routes: parse_static_routes("exact:/healthz").unwrap(),
            validate_iam: false,
            iam_address: String::new(),
            auth_cache_ttl: Duration::from_secs(1),
            default_direct_port: 50_090,
            default_tunnel_port: 8_765,
            port_host_domain: None,
            e2b_enabled: false,
            e2b_allow_http: false,
            node_security_mode: IngressNodeSecurityMode::Network,
            node_tls_ca: String::new(),
            node_tls_server_name: String::new(),
            node_tls_client_cert: String::new(),
            node_tls_client_key: String::new(),
            connections_per_node: 1,
            max_connections_per_node: 1,
            backend_http_max_connections_per_endpoint: 1,
            backend_http_max_idle_connections: 1,
            backend_http_max_idle_connections_per_endpoint: 1,
            backend_http_idle_timeout: Duration::from_secs(1),
            backend_http_acquire_timeout: Duration::from_secs(1),
            drain_timeout: Duration::from_millis(10),
            ws_drain_mode: crate::config::WsDrainMode::ContinueUntilDeadline,
            allowed_client_networks: vec!["127.0.0.1/32".parse().unwrap()],
            allow_any_client: false,
            command_watch_max_subscriptions: 1,
            command_watch_queue_capacity: 1,
            command_watch_max_frame_bytes: 1_024,
            command_watch_ping_interval: Duration::from_secs(1),
            etcd_tls_ca: String::new(),
            etcd_tls_cert: String::new(),
            etcd_tls_key: String::new(),
            etcd_tls_domain: String::new(),
            etcd_username: String::new(),
            etcd_password: String::new(),
        };
        let control = ControlConfig {
            unauthenticated_tenant: None,
            redis_url: "redis://127.0.0.1:1/".into(),
            redis_password_env: None,
            namespace: "ingress-service-test".into(),
            tls: TlsFiles {
                mode: Default::default(),
                peer_mode: Default::default(),
                ca: internal_ca,
                certificate: internal_certificate,
                private_key: internal_private_key,
                server_name: "localhost".into(),
                peers: BTreeMap::from([("coordinator".into(), internal_peer)]),
            },
            rpc_timeout_seconds: 1,
            refresh_seconds: 1,
            auth_cache_seconds: 1,
            auth_cache_entries: 1,
        };

        (config, control)
    }

    #[cfg_attr(
        not(target_os = "linux"),
        ignore = "requires Linux net.core.somaxconn >= 160"
    )]
    #[tokio::test]
    async fn public_listener_buffers_bursts_while_accept_is_busy() {
        use std::io::Write;

        const BURST: usize = 160;
        // Bypass libtest capture and write each record as a single line.
        let report = |line: String| std::io::stderr().write_all(line.as_bytes()).unwrap();
        let limit = std::fs::read_to_string("/proc/sys/net/core/somaxconn")
            .unwrap_or_else(|err| format!("unavailable ({err})"));
        let limit = limit.trim();
        if !limit.parse::<usize>().is_ok_and(|n| n >= BURST) {
            report(format!(
                "SKIP Ingress burst: net.core.somaxconn={limit:?} (required >= {BURST}), \
                 cannot verify queue capacity, no connections attempted\n"
            ));
            return;
        }
        let (config, control) = settings();
        let service = IngressService::bind(config, control).await.unwrap();
        let addr = service.public_listeners[0].0.local_addr().unwrap();
        // Hold connections open without scheduling the accept loop.
        let mut clients = Vec::with_capacity(BURST);
        tokio::time::timeout(Duration::from_secs(4), async {
            for _ in 0..BURST {
                clients.push(tokio::net::TcpStream::connect(addr).await.unwrap());
            }
        })
        .await
        .expect("public listener exhausted its pending connection queue");
        report(format!(
            "Ingress burst: net.core.somaxconn={limit}, connected {}/{BURST} before accept\n",
            clients.len()
        ));
    }

    #[tokio::test]
    async fn shared_service_binds_and_stops_cleanly() {
        let (config, control) = settings();
        IngressService::bind(config.clone(), control.clone())
            .await
            .unwrap()
            .serve(async {})
            .await
            .unwrap();
        let mut http_only = config;
        http_only.listeners = Some(vec![
            super::super::ListenerConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                tls: false,
                allow_http_credentials: true,
                allowed_routes: None,
            },
            super::super::ListenerConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                tls: false,
                allow_http_credentials: true,
                allowed_routes: Some(Vec::new()),
            },
        ]);
        http_only.tls_cert.clear();
        http_only.tls_key.clear();
        let service = IngressService::bind(http_only, control).await.unwrap();
        assert_eq!(service.public_listeners.len(), 2);
        assert!(service.tls_acceptor.is_none());
        service.serve(async {}).await.unwrap();
    }
}
