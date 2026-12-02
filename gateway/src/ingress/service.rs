//! One Ingress lifecycle shared by standalone and API Server embedded deployment.
use super::{
    coordinator_routes::{ControlConfig, CoordinatorConnection},
    CommandWatchConfig, DataPlaneL4Connector, Ingress, IngressAuthenticator, IngressRouteResolver,
    RouteChange, RouteStore,
};
use crate::config::IngressConfig;
use std::{future::Future, sync::Arc};
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
    task::{JoinError, JoinSet},
};
use tokio_rustls::TlsAcceptor;

#[cfg(feature = "agent-api")]
type EnvironmentOverride = Option<(
    Arc<dyn adx_agent_core::environment::Environment>,
    Arc<dyn super::environment_files::EnvironmentDirectory>,
    Arc<std::sync::atomic::AtomicBool>,
)>;
#[cfg(not(feature = "agent-api"))]
type EnvironmentOverride = ();

pub type ServiceError = Box<dyn std::error::Error + Send + Sync>;

pub struct IngressService {
    config: IngressConfig,
    public_listeners: Vec<(TcpListener, super::ListenerConfig)>,
    health_listener: TcpListener,
    tls_acceptor: Option<TlsAcceptor>,
    gateway: Arc<Ingress>,
    watcher: Arc<CoordinatorConnection>,
    store: Arc<RouteStore>,
    route_changes: broadcast::Receiver<RouteChange>,
    #[cfg(feature = "agent-api")]
    ssh: Option<super::ssh::SshListener>,
    #[cfg(all(feature = "agent-api", unix))]
    digitalmate_background: Option<super::digitalmategateway::ingestion::IngestionRuntime>,
    /// 适配器自有的业务观测（指标 + 活跃落库）；未配置时为 None。
    #[cfg(feature = "agent-api")]
    observation: Option<Arc<super::digitalmategateway::observation::Observation>>,
}

impl IngressService {
    /// Bind all public listeners before the owning process reports readiness.
    pub async fn bind(config: IngressConfig, control: ControlConfig) -> Result<Self, ServiceError> {
        #[cfg(feature = "agent-api")]
        let injected = None;
        #[cfg(not(feature = "agent-api"))]
        let injected = ();
        Self::bind_inner(config, control, injected).await
    }

    /// Use the embedding API Server's Environment application service for Agent lifecycle calls.
    /// `draining` is the host's shutdown flag, threaded to the embedded
    /// Activator's member condition (see `AgentApi::new_embedded`).
    #[cfg(feature = "agent-api")]
    pub async fn bind_with_environment_service(
        config: IngressConfig,
        control: ControlConfig,
        service: Arc<dyn adx_agent_core::environment::Environment>,
        directory: Arc<dyn super::environment_files::EnvironmentDirectory>,
        draining: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Self, ServiceError> {
        Self::bind_inner(config, control, Some((service, directory, draining))).await
    }

    async fn bind_inner(
        config: IngressConfig,
        control: ControlConfig,
        injected: EnvironmentOverride,
    ) -> Result<Self, ServiceError> {
        #[cfg(not(feature = "agent-api"))]
        let () = injected;
        #[cfg(not(feature = "agent-api"))]
        if std::env::var_os("ADX_ENVIRONMENT_FILES_CONFIG").is_some()
            || std::env::var_os("ADX_AGENT_CONFIG").is_some()
            || std::env::var_os("ADX_SSH_CONFIG").is_some()
            || std::env::var_os("ADX_JIUWEN_CONFIG").is_some()
        {
            return Err(
                "Environment, Agent, Jiuwen and SSH configuration require a Gateway built with --features agent-api".into(),
            );
        }
        let options = config.listener_options();
        let mut public_listeners = Vec::with_capacity(options.len());
        for option in options {
            option.validate()?;
            public_listeners.push((TcpListener::bind(option.listen).await?, option));
        }
        let health_listener = TcpListener::bind(config.health_bind).await?;
        let tls_acceptor = if public_listeners.iter().any(|(_, option)| option.tls) {
            Some(load_tls_acceptor(&config.tls_cert, &config.tls_key)?)
        } else {
            None
        };
        let store = Arc::new(RouteStore::new());
        let route_changes = store.subscribe();
        let watcher = Arc::new(CoordinatorConnection::new(control).map_err(send_error)?);
        let resolver = Arc::new(
            IngressRouteResolver::new(store.clone())
                .stream_only()
                .with_demand_resolver(watcher.clone()),
        );
        let connector = DataPlaneL4Connector::new(config.h2_pool_config()?);
        let authenticator = IngressAuthenticator::with_verifier(watcher.clone());
        #[cfg(feature = "agent-api")]
        let file_access = if let Ok(path) = std::env::var("ADX_ENVIRONMENT_FILES_CONFIG") {
            let settings: super::environment_files::FileAccessConfig =
                serde_json::from_slice(&std::fs::read(path)?)
                    .map_err(|_| "invalid Environment file configuration")?;
            if settings.port != config.default_direct_port {
                return Err("Environment file port must match Ingress direct port".into());
            }
            Some(settings.build(injected.as_ref().map(|(_, directory, _)| directory.clone()))?)
        } else {
            None
        };
        #[cfg(feature = "agent-api")]
        let agent_api = if let Ok(path) = std::env::var("ADX_AGENT_CONFIG") {
            use super::agent_api::{AgentApi, AgentConfig};
            let settings: AgentConfig = serde_json::from_slice(&std::fs::read(path)?)
                .map_err(|_| "invalid Agent configuration")?;
            let api = if settings.embedded.is_some() {
                let (service, draining) = injected
                    .as_ref()
                    .map(|(service, _, draining)| (service.clone(), draining.clone()))
                    .ok_or("embedded Activator requires a Environment service")?;
                AgentApi::new_embedded(settings, service, draining)
                    .await
                    .map_err(send_error)?
            } else {
                AgentApi::new(settings).map_err(send_error)?
            };
            Some(Arc::new(api))
        } else {
            None
        };
        #[cfg(feature = "agent-api")]
        let digitalmate_settings = if let Ok(path) = std::env::var("ADX_JIUWEN_CONFIG") {
            Some(
                serde_json::from_slice::<
                    super::digitalmategateway::entrypoint::DigitalMateGatewayConfig,
                >(&std::fs::read(path)?)
                .map_err(|_| "invalid DigitalMateGateway configuration")?,
            )
        } else {
            None
        };
        #[cfg(feature = "agent-api")]
        let accounts = if let Ok(path) = std::env::var("ADX_ACCOUNT_CONFIG") {
            let settings: super::accounts::AccountConfig =
                serde_json::from_slice(&std::fs::read(path)?)
                    .map_err(|_| "invalid account configuration")?;
            let namespace = super::accounts::admin::model_namespace(
                digitalmate_settings
                    .as_ref()
                    .map(|settings| settings.tenant.as_str()),
                settings.model_namespace.as_deref(),
            )?
            .to_owned();
            let enabled = settings
                .admin
                .as_ref()
                .is_some_and(|admin| !admin.grants.is_empty());
            Some((
                Arc::new(super::accounts::AccountService::connect(settings, &namespace).await?),
                enabled,
            ))
        } else {
            None
        };
        #[cfg(feature = "agent-api")]
        let observation = super::digitalmategateway::observation::Observation::from_env(
            digitalmate_settings.is_some(),
        )
        .await
        .map_err(|error| send_error(Box::new(std::io::Error::other(error))))?;
        #[cfg(feature = "agent-api")]
        let digitalmategateway_api = if let Some(settings) = digitalmate_settings {
            use super::digitalmategateway::entrypoint::DigitalMateGatewayApi;
            let agent = agent_api
                .as_ref()
                .ok_or("DigitalMateGateway requires ADX_AGENT_CONFIG")?;
            if file_access.is_none() {
                return Err("DigitalMateGateway requires ADX_ENVIRONMENT_FILES_CONFIG".into());
            }
            let auth = accounts
                .as_ref()
                .ok_or("DigitalMateGateway requires ADX_ACCOUNT_CONFIG")?
                .0
                .clone();
            Some(Arc::new(
                DigitalMateGatewayApi::build(settings, agent.managed.clone(), auth)
                    .await?
                    .with_observation(Arc::clone(&observation)),
            ))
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
        #[cfg(feature = "agent-api")]
        let gateway = match file_access {
            Some(access) => gateway.with_execd_access(access),
            None => gateway,
        };
        #[cfg(feature = "agent-api")]
        let gateway = if let Some(api) = &agent_api {
            gateway.with_agent_api(api.clone())
        } else {
            gateway
        };
        #[cfg(feature = "agent-api")]
        let gateway = if let Some(api) = &digitalmategateway_api {
            gateway.with_digitalmategateway_api(api.clone())
        } else {
            gateway
        };
        #[cfg(feature = "agent-api")]
        let gateway = match accounts {
            Some((service, true)) => gateway.with_accounts_admin(service),
            _ => gateway,
        };
        #[cfg(feature = "agent-api")]
        let gateway = if digitalmategateway_api.is_some() {
            // 业务指标只有 Jiuwen 适配器会生产；未启用时不要挂一个永远为零的
            // extension，避免 /metrics 出现无意义的业务族。
            gateway.with_metrics_extension(Some(
                observation.clone() as Arc<dyn super::server::MetricsExtension>
            ))
        } else {
            gateway
        };
        let gateway = Arc::new(gateway);
        #[cfg(all(feature = "agent-api", unix))]
        let digitalmate_background = match &digitalmategateway_api {
            Some(api) => api.background_service(gateway.clone())?,
            None => None,
        };
        #[cfg(feature = "agent-api")]
        let ssh = if let Ok(path) = std::env::var("ADX_SSH_CONFIG") {
            let settings = serde_json::from_slice(&std::fs::read(path)?)
                .map_err(|_| "invalid SSH configuration")?;
            Some(super::ssh::SshListener::bind(settings, gateway.clone()).await?)
        } else {
            None
        };
        Ok(Self {
            #[cfg(feature = "agent-api")]
            ssh,
            #[cfg(all(feature = "agent-api", unix))]
            digitalmate_background,
            #[cfg(feature = "agent-api")]
            observation: Some(observation),
            config,
            public_listeners,
            health_listener,
            tls_acceptor,
            gateway,
            watcher,
            store,
            route_changes,
        })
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
            #[cfg(feature = "agent-api")]
            ssh,
            #[cfg(all(feature = "agent-api", unix))]
            digitalmate_background,
            #[cfg(feature = "agent-api")]
            observation,
        } = self;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let watcher_task = tokio::spawn(watcher.run(store));
        let route_reconciler_task =
            tokio::spawn(gateway.clone().run_route_reconciler(route_changes));
        let mut listeners = JoinSet::new();
        #[cfg(all(feature = "agent-api", unix))]
        if let Some(background) = digitalmate_background {
            let shutdown = shutdown_rx.clone();
            listeners.spawn(async move {
                background
                    .serve(shutdown)
                    .await
                    .map_err(|error| Box::new(error) as ServiceError)
            });
        }
        // 活跃落库任务使用独立的停机信号：等长连接 drain 完再发最后一次 flush，
        // 并等待任务退出，避免进程先退出丢掉最后一批。
        #[cfg(feature = "agent-api")]
        let mut activity_sink: Option<(watch::Sender<bool>, tokio::task::JoinHandle<()>)> = None;
        #[cfg(feature = "agent-api")]
        if let Some(observation) = observation {
            if let Some(sink) = observation.activity() {
                let (sink_shutdown, sink_rx) = watch::channel(false);
                let task = tokio::spawn(async move { sink.run(sink_rx).await });
                activity_sink = Some((sink_shutdown, task));
            }
        }
        #[cfg(feature = "agent-api")]
        if let Some(ssh) = ssh {
            let shutdown = shutdown_rx.clone();
            listeners.spawn(async move {
                ssh.serve(shutdown)
                    .await
                    .map_err(|error| Box::new(error) as ServiceError)
            });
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
        // 所有 listener / 后台任务退出后，不会再有新的活跃记录；此时才做
        // 最后一次 flush，避免最后一批准入记录落在 flush 之后丢失。
        #[cfg(feature = "agent-api")]
        if let Some((sink_shutdown, task)) = activity_sink {
            let _ = sink_shutdown.send(true);
            match tokio::time::timeout(std::time::Duration::from_secs(10), task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(%error, "activity sink task exited with an error");
                }
                Err(_) => {
                    tracing::warn!("activity sink shutdown timed out; last batch may be lost");
                }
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

#[cfg(all(test, unix, feature = "agent-api"))]
#[path = "digitalmategateway_startup_tests.rs"]
mod digitalmategateway_startup_tests;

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
            redis_url: "redis://127.0.0.1:1/".into(),
            namespace: "ingress-service-test".into(),
            tls: TlsFiles {
                mode: Default::default(),
                ca: certificate.clone(),
                certificate: certificate.clone(),
                private_key,
                server_name: "localhost".into(),
                peers: BTreeMap::from([("coordinator".into(), certificate)]),
            },
            rpc_timeout_seconds: 1,
            refresh_seconds: 1,
            auth_cache_seconds: 1,
            auth_cache_entries: 1,
        };

        (config, control)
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
