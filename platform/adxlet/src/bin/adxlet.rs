use adx_core::scheduling::NODE_HOST_UUID_LABEL;
use adx_process::{read_config, shutdown};
use adx_protocol::control as pb;
use adx_transport::rpc::{RpcChannel, RpcClient};
use adx_transport::tls::TlsFiles;
use adxlet::resources::{PressureGate, PressurePolicy, PressureResources, ResourceSource};
use adxlet::{
    jiuwenbox::Jiuwenbox,
    readiness::ExecdReadiness,
    routes::UdsRoutes,
    rpc::{CoordinatorStateSink, NodeRpc},
    runtime_logs::{RuntimeLogPolicy, RuntimeLogs},
    runtime_router::RuntimeRouter,
    sandboxd::{connect_when_ready, Config as RuntimeConfig},
    Adxlet,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[path = "adxlet/observations.rs"]
mod observations;

const DMI_HOST_UUID_PATH: &str = "/sys/class/dmi/id/product_uuid";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    node_id: String,
    #[serde(default)]
    labels: HashMap<String, String>,
    #[serde(default)]
    storage_mounts: std::collections::BTreeMap<String, adx_core::volumes::StorageMount>,
    listen: SocketAddr,
    advertised_address: String,
    proxy_address: String,
    #[serde(default)]
    coordinator_address: Option<String>,
    #[serde(default)]
    discovery: Option<Discovery>,
    tls: TlsFiles,
    #[serde(default)]
    admin_socket: Option<PathBuf>,
    #[serde(default)]
    sandboxd_socket: Option<PathBuf>,
    #[serde(default)]
    jiuwenbox: Option<adxlet::jiuwenbox::Config>,
    #[serde(default)]
    runtime_logs: RuntimeLogPolicy,
    proxy_socket: PathBuf,
    #[serde(default)]
    proxy_mode: adxlet::proxy::ProxyMode,
    #[serde(default)]
    capacity_file: Option<PathBuf>,
    #[serde(default)]
    resource_source: Option<ResourceSource>,
    #[serde(default)]
    pressure: Option<PressureConfig>,
    #[serde(default)]
    metrics_listen: Option<SocketAddr>,
    #[serde(default)]
    execd_health_failure_threshold: Option<u32>,
    #[serde(default)]
    checkpoint_dir: Option<PathBuf>,
    #[serde(default = "default_max_concurrent_checkpoints")]
    max_concurrent_checkpoints: usize,
    #[serde(default)]
    checkpoint_storage: Option<adxlet::checkpoint::StorageConfig>,
    #[serde(default)]
    degradation_journal: Option<PathBuf>,
    report_interval_seconds: u64,
    #[serde(default = "reconciliation_full_interval")]
    reconciliation_full_interval_seconds: u64,
    #[serde(default = "reconciliation_batch_size")]
    reconciliation_batch_size: usize,
    #[serde(default = "sandboxd_health_failure_threshold")]
    sandboxd_health_failure_threshold: u32,
    #[serde(default = "sandboxd_health_failure_seconds")]
    sandboxd_health_failure_seconds: u64,
    #[serde(default = "metrics_interval")]
    metrics_interval_seconds: u64,
    rpc_timeout_seconds: u64,
    #[serde(default = "runtime_ready_timeout")]
    runtime_ready_timeout_seconds: u64,
    execd_port: u16,
    #[serde(default)]
    runtime_control: Option<adxlet::control_stream::StreamConfig>,
    #[serde(default)]
    runtime_profile: Option<adx_core::runtime_profile::RuntimeProfile>,
    #[serde(default)]
    checkpoint_runtime_binaries: BTreeMap<String, PathBuf>,
    #[serde(default)]
    execd_command: Vec<String>,
    #[serde(default)]
    execd_env: HashMap<String, String>,
    #[serde(default)]
    network_baseline: Option<adxlet::network_baseline::NetworkBaseline>,
    #[serde(default)]
    network_peer_aliases: BTreeMap<String, ipnet::Ipv4Net>,
    #[serde(default)]
    platform_ingress_sources: Option<Vec<ipnet::Ipv4Net>>,
    #[serde(default)]
    egress: Option<EgressNodeConfig>,
}
fn reconciliation_full_interval() -> u64 {
    60
}
fn reconciliation_batch_size() -> usize {
    128
}

fn default_max_concurrent_checkpoints() -> usize {
    adxlet::DEFAULT_MAX_CONCURRENT_CHECKPOINTS
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Discovery {
    redis_url: String,
    namespace: String,
}
/// Node-local Egress assembly (Egress requirement, module M9): the fence
/// endpoint fenced runtimes are admitted towards, the audit sinks for
/// egress decisions, the credential providers this node can resolve
/// references through, the local lease-check cadence, the TLS
/// termination material for diverted HTTPS connections (m11; absent means
/// such connections fail closed), and the deployment-registered remote
/// traffic monitors merged with the compile-time built-ins into the
/// monitor registry (m13).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EgressNodeConfig {
    /// Listener address of this node's Egress enforcement endpoint.
    endpoint: String,
    /// Deployment-registered audit sinks for egress decisions and
    /// outcomes (M5): one entry per sink, multiple entries dual-write.
    /// "file" is the built-in kind; an empty list fails the node.
    audit_sinks: Vec<adxlet::egress_audit::AuditSinkConfig>,
    /// Deployment-registered credential providers (M3).
    #[serde(default)]
    providers: Vec<adx_credential_provider::ProviderConfig>,
    #[serde(default = "egress_lease_tick_seconds")]
    lease_tick_seconds: u64,
    /// Egress CA and upstream-root material for TLS termination and
    /// re-encryption (M6-补 stage 2; design document m11), plus the node
    /// directory that receives the public CA certificate for sandboxes.
    #[serde(default)]
    tls: Option<adxlet::egress_tls::EgressTlsConfig>,
    /// Deployment-registered remote traffic monitors (module M13): one
    /// entry per node-local plugin endpoint; compile-time built-ins
    /// register without config. A name clash between the sources fails
    /// the node at startup.
    #[serde(default)]
    monitors: Vec<adxlet::egress_monitor::MonitorConfig>,
    /// Node-internal endpoints exempt from egress adjudication: diverted
    /// connections to them are relayed verbatim. The runtime control listener
    /// is added automatically when its `listen` address is concrete; nodes
    /// that advertise it through a wildcard bind or a hostname must list the
    /// dialable address here.
    #[serde(default)]
    internal_endpoints: Vec<String>,
}
fn egress_lease_tick_seconds() -> u64 {
    10
}
#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PressureConfig {
    memory_enabled: bool,
    disk_enabled: bool,
    disk_path: Option<PathBuf>,
    thresholds: PressurePolicy,
    pause: PressurePauseConfig,
}

impl Default for PressureConfig {
    fn default() -> Self {
        Self {
            memory_enabled: true,
            disk_enabled: true,
            disk_path: None,
            thresholds: PressurePolicy::default(),
            pause: PressurePauseConfig::default(),
        }
    }
}

impl PressureConfig {
    fn resources(&self) -> PressureResources {
        PressureResources {
            memory_enabled: self.memory_enabled,
            disk_enabled: self.disk_enabled,
        }
    }

    fn gate(&self) -> adx_core::Result<Option<PressureGate>> {
        if !self.resources().any_enabled() {
            return Ok(None);
        }
        if self.disk_enabled && self.disk_path.is_none() {
            return Err(adx_core::Error::Invalid(
                "pressure disk_path is required when disk_enabled is true".into(),
            ));
        }
        PressureGate::with_resources(self.thresholds.clone(), self.resources()).map(Some)
    }
}
#[derive(Deserialize, Clone)]
#[serde(default, deny_unknown_fields)]
struct PressurePauseConfig {
    enabled: bool,
    min_idle_seconds: u64,
    freshness_seconds: u64,
    budget: u32,
    in_flight_cap: usize,
    escalate_checkpoint_storage: adxlet::EscalationMode,
}
impl Default for PressurePauseConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            min_idle_seconds: 300,
            freshness_seconds: 90,
            budget: 1,
            in_flight_cap: 1,
            escalate_checkpoint_storage: adxlet::EscalationMode::default(),
        }
    }
}
impl From<PressurePauseConfig> for adxlet::PressurePauseOptions {
    fn from(config: PressurePauseConfig) -> Self {
        Self {
            enabled: config.enabled,
            min_idle_seconds: config.min_idle_seconds,
            freshness_seconds: config.freshness_seconds,
            budget: config.budget,
            in_flight_cap: config.in_flight_cap,
            escalate_checkpoint_storage: config.escalate_checkpoint_storage,
        }
    }
}
fn metrics_interval() -> u64 {
    15
}
fn runtime_ready_timeout() -> u64 {
    120
}
fn sandboxd_health_failure_threshold() -> u32 {
    3
}
fn sandboxd_health_failure_seconds() -> u64 {
    30
}
fn execd_ready_poll_interval() -> Duration {
    Duration::from_millis(10)
}

fn read_host_uuid(path: &Path) -> std::io::Result<uuid::Uuid> {
    let value = std::fs::read_to_string(path)?;
    let id = value.trim().parse::<uuid::Uuid>().map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "malformed DMI product UUID",
        )
    })?;
    if id.is_nil() || id.as_u128() == u128::MAX {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "placeholder DMI product UUID",
        ));
    }
    Ok(id)
}
async fn sample_capabilities(
    runtime: &RuntimeRouter,
    configured: BTreeMap<String, adx_core::volumes::StorageMount>,
    timeout: Duration,
) -> (
    BTreeMap<String, adx_core::volumes::StorageMount>,
    adx_core::Result<Vec<String>>,
) {
    let (mounts, classes) = tokio::join!(
        tokio::time::timeout(timeout, adxlet::managed_mounts::mounted_storage(configured)),
        tokio::time::timeout(timeout, runtime.available_runtime_classes()),
    );
    (
        mounts.ok().and_then(Result::ok).unwrap_or_default(),
        classes
            .map_err(|_| {
                adx_core::Error::Unavailable("runtime capability observation timed out".into())
            })
            .and_then(|result| result),
    )
}

fn coordinator_channel(
    transport: &RpcClient,
    address: &str,
    timeout: Duration,
) -> Result<RpcChannel, std::io::Error> {
    // ForwardCreate can wait for new capacity beyond the ordinary RPC budget.
    // Response deadlines belong to each call; keep connection setup bounded.
    Ok(transport.wrap(
        transport
            .endpoint(address)?
            .connect_timeout(timeout)
            .connect_lazy(),
    ))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config: Config = read_config()?;
    let mut preserve =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())?;
    if let Some(baseline) = &config.network_baseline {
        baseline.validate()?;
    }
    adxlet::network_baseline::validate_peer_aliases(&config.network_peer_aliases)?;
    if config
        .platform_ingress_sources
        .as_ref()
        .is_some_and(|sources| sources.is_empty())
    {
        return Err("platform_ingress_sources must not be empty".into());
    }
    if config.sandboxd_socket.is_none() && config.jiuwenbox.is_none() {
        return Err("configure sandboxd_socket and/or jiuwenbox".into());
    }
    if config.runtime_control.is_none() {
        return Err("runtime_control is required for event-driven lifecycle observations".into());
    }
    for mount in config.storage_mounts.values() {
        mount.validate()?;
    }
    let mut sandboxd_health = observations::SandboxdHealth::new(
        config.sandboxd_health_failure_threshold,
        Duration::from_secs(config.sandboxd_health_failure_seconds),
    )?;
    let runtime_logs = RuntimeLogs::new(config.runtime_logs.clone())?;
    // Embedded Proxy and Adxlet share this process-wide subscriber and
    // tracer provider; standalone Proxy initializes the same library itself.
    let _logging_guard = adx_observability::logging::init("adxlet", false)?;
    if config.node_id.is_empty()
        || config.report_interval_seconds == 0
        || config.metrics_interval_seconds == 0
        || config.rpc_timeout_seconds == 0
        || config.runtime_ready_timeout_seconds == 0
    {
        return Err("node identity and positive intervals required".into());
    }
    let source = match (config.capacity_file.clone(), config.resource_source.clone()) {
        (Some(path), None) => ResourceSource::File { path },
        (None, Some(source)) => source,
        _ => return Err("configure exactly one of capacity_file and resource_source".into()),
    };
    let mut pressure_gate = match &config.pressure {
        Some(pressure) => pressure.gate()?,
        None => None,
    };
    let (server_tls, client_tls, peers) = config
        .tls
        .load_rpc(adx_protocol::auth::Principal::Node(config.node_id.clone()))?;
    let timeout = Duration::from_secs(config.rpc_timeout_seconds);
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let discovery = match (&config.coordinator_address, &config.discovery) {
        (Some(_), None) => None,
        (None, Some(d)) => Some(adx_discovery::RedisDiscovery::new(
            &d.redis_url,
            &d.namespace,
            timeout,
        )?),
        _ => return Err("configure exactly one of coordinator_address and discovery".into()),
    };
    let mut endpoint = loop {
        if let Some(address) = &config.coordinator_address {
            break address.clone();
        }
        match discovery
            .as_ref()
            .expect("missing Coordinator address implies configured discovery")
            .lookup()
            .await
        {
            Ok(found) => break found.address,
            Err(_) => {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(config.report_interval_seconds)) => {}
                    _ = shutdown() => return Ok(()),
                }
            }
        }
    };
    let channel = coordinator_channel(&client_tls, &endpoint, timeout)?;
    let session_id = uuid::Uuid::new_v4().to_string();
    // Leave part of the operation deadline for a durable fallback after RPC timeout.
    let commit_timeout = if config.degradation_journal.is_some() {
        timeout / 2
    } else {
        timeout
    };
    let sink = Arc::new(
        CoordinatorStateSink::with_rpc_channel(channel.clone(), commit_timeout)?
            .with_session(session_id.clone()),
    );
    let journal = config
        .degradation_journal
        .map(|path| Arc::new(adxlet::journal::JournalSink::new(path, sink.clone())));
    let state_sink: Arc<dyn adxlet::StateSink> = match &journal {
        Some(journal) => journal.clone(),
        None => sink.clone(),
    };
    let mut coordinator = pb::coordinator_service_client::CoordinatorServiceClient::new(channel);
    let mut env = config.execd_env;
    if config.checkpoint_dir.is_some() || config.checkpoint_storage.is_some() {
        env.entry("ADX_EXECD_CONTROL_SOCKET_PATH".into())
            .or_insert_with(|| "/tmp/adx".into());
    } else if env
        .get("ADX_EXECD_CONTROL_SOCKET_PATH")
        .is_some_and(|v| !v.is_empty())
    {
        return Err("checkpoint socket requires checkpoint storage".into());
    }
    env.insert("EXECD_HTTP_PORT".into(), config.execd_port.to_string());
    let token = env.get("EXECD_HTTP_TOKEN").cloned();
    let stream_setup = config
        .runtime_control
        .as_ref()
        .map(|config| -> adx_core::Result<_> {
            let secret = config.load_key()?;
            env.insert(
                "ADX_RUNTIME_CONTROL_ADDRESS".into(),
                config.advertised_address.clone(),
            );
            // Host-only input to the Start adapter; removed before runtime injection.
            env.insert(
                "ADX_RUNTIME_CONTROL_SECRET".into(),
                String::from_utf8(secret.clone()).map_err(|_| {
                    adx_core::Error::Invalid("runtime control key must be UTF-8".into())
                })?,
            );
            Ok((
                config.listen,
                adxlet::control_stream::RuntimeControlHub::new(secret, timeout)?,
            ))
        })
        .transpose()?;
    // Design m11 core 丙: the public Egress CA material is published before
    // the node admits any sandbox, so the first access-managed sandbox
    // already finds it. An unusable distribution directory fails the node
    // at startup.
    let egress_ca_distribution = match config
        .egress
        .as_ref()
        .and_then(|egress| egress.tls.as_ref())
    {
        Some(tls) => Some(adxlet::egress_tls::CaDistribution::publish(tls)?),
        None => None,
    };
    let runtime_config = RuntimeConfig {
        runtime_profile: config.runtime_profile,
        checkpoint_runtime_binaries: config.checkpoint_runtime_binaries,
        command: config.execd_command,
        env,
        cwd: "/".into(),
        rpc_timeout: timeout,
        runtime_logs: Some(config.runtime_logs.clone()),
        network_baseline: config.network_baseline,
        network_peer_aliases: config.network_peer_aliases,
        platform_ingress_sources: config.platform_ingress_sources,
        // Listener address of this node's Egress proxy. When set, each sandbox
        // start carries it as `StartRequest.egress.egress_proxy_address` so
        // sandboxd installs a REDIRECT rule that stays open for the sandbox's
        // lifetime; `None` on nodes without egress leaves the sandbox's network
        // direct.
        egress_listener_address: config.egress.as_ref().map(|egress| egress.endpoint.clone()),
        // Public Egress CA material for the access-managed sandbox starts
        // that carry the diversion above.
        egress_ca_distribution,
    };
    let jiuwenbox = match config.jiuwenbox {
        Some(backend) => Some(Jiuwenbox::connect(backend, runtime_config.clone()).await?),
        None => None,
    };
    let sandboxd_configured = config.sandboxd_socket.is_some();
    let sandboxd = match config.sandboxd_socket {
        Some(socket) => Some(tokio::select! {
            result = connect_when_ready(socket, runtime_config,
                Duration::from_secs(config.runtime_ready_timeout_seconds),
                Duration::from_secs(config.report_interval_seconds)) => result?,
            _ = shutdown() => return Ok(()),
        }),
        None => None,
    };
    let runtime = Arc::new(RuntimeRouter::new(sandboxd, jiuwenbox)?);
    // The sandboxd network plugin may create the configured bridge during
    // initialization. Bind only after backend readiness, before admitting work.
    let stream_listener = if let Some((listen, _)) = &stream_setup {
        Some(tokio::net::TcpListener::bind(listen).await?)
    } else {
        None
    };
    let mut control =
        adxlet::runtime_control::RuntimeControlClient::new(config.execd_port, timeout)?;
    if let Some(token) = &token {
        control = control.with_token(token)?;
    }
    if let Some((_, hub)) = &stream_setup {
        control = control.with_stream(hub.clone());
    }
    let readiness = ExecdReadiness::with_client(
        runtime.clone(),
        control.clone(),
        execd_ready_poll_interval(),
        timeout,
        timeout,
    )?;
    // Egress assembly (M9): the execution face (M6) over this node's
    // credential providers, audit journal and adapter registry; the fence
    // (M8) sequences driver fences against it and reports confirmations
    // through the Coordinator RPC sink. Adapter registration is node-local
    // code; unregistered names fail closed as UNSUPPORTED.
    let (egress_fence, egress_proxy) = match &config.egress {
        Some(egress) => {
            if egress.lease_tick_seconds == 0 {
                return Err("egress lease_tick_seconds must be positive".into());
            }
            let providers =
                adx_credential_provider::ProviderRegistry::from_config(&egress.providers)?;
            let audit = adxlet::egress_audit::assemble_sink(&egress.audit_sinks)?;
            let face = Arc::new(adxlet::egress_manager::EgressManager::new(
                providers,
                audit,
                adxlet::egress_adapter::AdapterRegistry::new(),
            ));
            let endpoint = adxlet::egress_fence::EgressEndpoint::new(egress.endpoint.clone());
            // M2-补: the shared egress source registry. The EgressFence (M8)
            // registers the sandbox IP → runtime → environment mapping at
            // install; the EgressProxy (M9 data-plane front door) resolves
            // diverted connections against the same registry before the
            // execution face adjudicates them.
            let registry = Arc::new(adxlet::egress_source::SourceRegistry::new());
            let fence = Arc::new(adxlet::egress_fence::EgressFence::new(
                face.clone(),
                registry.clone(),
                sink.clone(),
            ));
            // M6-补 / M2-补: the data-plane front door. The EgressProxy listens
            // on the fence endpoint, recovers each diverted connection's
            // original destination (SocketOriginalDst on Linux), attributes it
            // to its environment through the shared SourceRegistry, and
            // forwards authorized requests upstream through the execution face.
            // Bind at startup so a listener conflict fails the node rather than
            // silently running without a data plane.
            let listener = tokio::net::TcpListener::bind(&egress.endpoint).await?;
            // M11: TLS termination material. Loading it eagerly means an
            // unreadable CA or unusable roots fail the node at startup
            // instead of degrading the data plane mid-flight; without it,
            // diverted TLS connections fail closed at the handshake.
            let tls = match &egress.tls {
                Some(tls) => Some(Arc::new(adxlet::egress_tls::EgressTls::from_config(tls)?)),
                None => None,
            };
            // M13 (assembly slice): the monitor registry merging the two
            // registration sources — compile-time built-ins plus the
            // node's configured remote monitors. A name clash between
            // them is a configuration error that fails the node here,
            // before any traffic flows.
            let monitors = Arc::new(adxlet::egress_monitor::MonitorRegistry::from_config(
                &egress.monitors,
            )?);
            let resolver: Arc<dyn adxlet::egress_source::SourceResolver> = registry.clone();
            let original_dst: Arc<dyn adxlet::egress_proxy::OriginalDst> =
                Arc::new(adxlet::egress_proxy::SocketOriginalDst);
            // Node-internal endpoints are exempt from egress adjudication:
            // the runtime control channel originates inside the sandbox, so
            // an access-managed sandbox could never register it (and report
            // ready) if that connection were subject to policy. A wildcard
            // or hostname-advertised listener cannot be derived from the
            // bind address, so those deployments list it explicitly.
            let mut internal: Vec<SocketAddr> = Vec::new();
            if let Some(control) = &config.runtime_control {
                if !control.listen.ip().is_unspecified() && !internal.contains(&control.listen) {
                    internal.push(control.listen);
                }
            }
            for entry in &egress.internal_endpoints {
                let address: SocketAddr = entry.parse().map_err(|_| {
                    format!("egress internal_endpoints entry is not a socket address: {entry}")
                })?;
                if !internal.contains(&address) {
                    internal.push(address);
                }
            }
            let proxy = adxlet::egress_proxy::EgressProxy::new(
                face,
                resolver,
                original_dst,
                endpoint,
                tls,
                monitors,
            )
            .with_internal_endpoints(internal);
            (Some(fence), Some((proxy, listener)))
        }
        None => (None, None),
    };
    let mut manager = Adxlet::new(
        config.node_id.clone(),
        runtime.clone(),
        Arc::new(readiness),
        Arc::new(UdsRoutes::new(config.proxy_socket.clone(), timeout)?),
        state_sink,
    )
    .with_runtime_control(control.clone())?
    .with_upgrade_control(
        config.proxy_socket.with_file_name("upgrade-control.json"),
        session_id.clone(),
    )?
    .with_operation_timeout(timeout)?
    .with_reconciliation_policy(
        Duration::from_secs(config.reconciliation_full_interval_seconds),
        config.reconciliation_batch_size,
    )?
    .with_max_concurrent_checkpoints(config.max_concurrent_checkpoints)?
    .with_health_check(config.execd_health_failure_threshold)?;
    if let Some(fence) = egress_fence.clone() {
        manager = manager.with_egress(fence)?;
    }
    let checkpoint_storage = match (config.checkpoint_dir, config.checkpoint_storage) {
        (Some(root), None) => Some(adxlet::checkpoint::StorageConfig::Local { root }),
        (None, storage) => storage,
        (Some(_), Some(_)) => {
            return Err("configure only one of checkpoint_dir and checkpoint_storage".into())
        }
    };
    let mut checkpoint_scopes = Vec::new();
    if let Some(storage) = checkpoint_storage {
        let storage = storage.build_for_node(config.node_id.clone(), session_id.clone())?;
        checkpoint_scopes.extend(storage.shared_scope().map(str::to_owned));
        manager = manager
            .with_checkpointing(storage, Arc::new(control.clone()))?
            .with_snapshot_catalog(sink.clone())?;
    }
    if let Some(pressure) = config.pressure.as_ref().filter(|_| pressure_gate.is_some()) {
        manager = manager.with_pressure_pause_options(pressure.pause.clone().into())?;
        manager.mark_pressure_configured(pressure.resources());
    }
    let manager = Arc::new(manager);
    if std::env::var("ADX_NODE_UPGRADE_ISOLATED").as_deref() == Ok("true") {
        manager.isolate_upgrade_bootstrap()?;
    }
    manager.pause_lifecycle().await;
    let (o, valid) = loop {
        match source.sample(timeout).await {
            Ok(sample) => break sample,
            Err(error) => {
                adx_observability::warn!("waiting for first valid capacity observation: {error}");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(config.report_interval_seconds)) => {}
                    _ = shutdown() => return Ok(()),
                }
            }
        }
    };
    manager.update_capacity(o.capacity, valid)?;
    manager.update_devices(o.devices.clone(), valid)?;
    let embedded = if config.proxy_mode == adxlet::proxy::ProxyMode::Embedded {
        adx_process::resource::raise_nofile_soft_limit_from_env()?;
        Some(
            adxlet::proxy::EmbeddedProxy::start(
                data_plane_gateway::config::RelayConfig::from_env()?,
                &config.proxy_socket,
            )
            .await?,
        )
    } else {
        None
    };
    let mut labels = config.labels;
    labels.retain(|key, _| !key.starts_with("ADX_RECOVERY_") && key != "ADX_CHECKPOINT_SCOPE");
    labels.extend(runtime.recovery_labels());
    if let Some(scope) = checkpoint_scopes.first() {
        labels.insert("ADX_CHECKPOINT_SCOPE".into(), scope.clone());
    }
    labels.remove(NODE_HOST_UUID_LABEL);
    match read_host_uuid(Path::new(DMI_HOST_UUID_PATH)) {
        Ok(host_uuid) => {
            labels.insert(NODE_HOST_UUID_LABEL.into(), host_uuid.to_string());
        }
        Err(error) => adx_observability::warn!(
            node_id = %config.node_id,
            path = DMI_HOST_UUID_PATH,
            %error,
            "worker host UUID unavailable; registration will preserve any existing scheduling pause"
        ),
    }
    if let Some(alias) = manager.checkpoint_storage_alias() {
        labels.insert("ADX_CHECKPOINT_STORAGE".into(), alias.into());
    }
    let registration = pb::RegisterNodeRequest {
        storage_mounts: Default::default(),
        node_id: config.node_id.clone(),
        node_address: config.advertised_address,
        proxy_address: config.proxy_address,
        capacity: Some(o.capacity.into()),
        devices: o.devices.iter().cloned().map(Into::into).collect(),
        labels,
        accepting_allocations: false,
        session_id: session_id.clone(),
        heartbeat_sequence: 0,
        reconciling: true,
        runtime_classes: vec![],
        checkpoint_scopes,
        pressure: None,
        pressure_disposition: Default::default(),
        admission_blockers: vec![pb::NodeAdmissionBlocker::Reconciling as i32],
    };
    // Bind before registration so dispatch cannot race an unbound address.
    let node_rpc = NodeRpc::new(manager.clone(), peers, session_id.clone())
        .with_local_creation((*sink).clone());
    let claim_retries = async {
        let mut interval =
            tokio::time::interval(Duration::from_secs(config.report_interval_seconds));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            node_rpc.retry_local_claims().await;
        }
    };
    let mut builder = tonic::transport::Server::builder();
    if let Some(tls) = server_tls {
        builder = builder.tls_config(tls)?;
    }
    let server = builder
        .add_service(pb::node_service_server::NodeServiceServer::new(
            node_rpc.clone(),
        ))
        .serve_with_incoming(adx_transport::rpc::server_tcp_incoming(listener)?);
    tokio::pin!(server);
    let admin = async {
        if let Some(path) = &config.admin_socket {
            adxlet::admin::serve(manager.clone(), path).await?;
        } else {
            std::future::pending::<()>().await;
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    };
    let period = Duration::from_secs(config.report_interval_seconds);
    let sample_timeout = timeout.min(period);
    // Seed registration with measured capabilities. The durable session identity
    // must contain the first inventory before periodic, memory-only reports begin.
    let (observed, latest) = tokio::sync::watch::channel(observations::Snapshot::new(o));
    manager.update_runtime_classes(vec![])?;
    let (mounts, classes) =
        sample_capabilities(&runtime, config.storage_mounts.clone(), sample_timeout).await;
    observations::publish_capabilities(&manager, &observed, mounts, classes)?;
    let capacity_samples = observations::observe(
        period,
        || source.sample(sample_timeout),
        |result| {
            if let Ok((capacity, valid)) = result {
                manager.update_capacity(capacity.capacity, valid)?;
                manager.update_devices(capacity.devices.clone(), valid)?;
                observed.send_modify(|snapshot| snapshot.capacity = capacity);
            }
            Ok(())
        },
    );
    let capability_samples = observations::observe(
        period,
        || sample_capabilities(&runtime, config.storage_mounts.clone(), sample_timeout),
        |(mounts, classes)| {
            observations::publish_capabilities(&manager, &observed, mounts, classes)
        },
    );
    let sandboxd_health_samples = async {
        if sandboxd_configured {
            observations::observe(
                period,
                || async {
                    tokio::time::timeout(sample_timeout, runtime.check_health())
                        .await
                        .map_err(|_| {
                            adx_core::Error::Unavailable("sandboxd health check timed out".into())
                        })?
                },
                |result| {
                    if let Err(error) = &result {
                        adx_observability::warn!(%error, "sandboxd health check failed");
                    }
                    sandboxd_health.update(&manager, result.is_ok())
                },
            )
            .await
        } else {
            std::future::pending::<adx_core::Result<()>>().await
        }
    };
    let pressure_samples = async {
        if let (Some(config), Some(gate)) = (&config.pressure, &mut pressure_gate) {
            observations::observe(
                period,
                || {
                    let path = config.disk_path.clone();
                    let resources = config.resources();
                    tokio::task::spawn_blocking(move || {
                        adxlet::resources::pressure(resources, path.as_deref())
                    })
                },
                |result| {
                    let update = match result {
                        Ok(Ok(pressure)) => gate.update(pressure),
                        Ok(Err(error)) => {
                            adx_observability::warn!(%error, "pressure sample failed; pressure gate is open");
                            gate.fail()
                        }
                        Err(error) => {
                            adx_observability::warn!(%error, "pressure sampling task failed; pressure gate is open");
                            gate.fail()
                        }
                    };
                    manager.set_pressure_state(&update);
                    Ok(())
                },
            )
            .await
        } else {
            std::future::pending::<adx_core::Result<()>>().await
        }
    };
    let sampling = async {
        tokio::try_join!(
            capacity_samples,
            capability_samples,
            sandboxd_health_samples,
            pressure_samples
        )?;
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let (reporting, reporting_task) = adxlet::node_reconciliation::NodeReporting::new(
        (*manager).clone(),
        coordinator.clone(),
        registration.clone(),
        timeout,
        period,
    )?;
    let mut reporting_tasks = tokio::task::JoinSet::new();
    reporting_tasks
        .spawn(reporting_task.run(move |registration| latest.borrow().apply(registration)));
    let reconciliation = async {
        let mut interval =
            tokio::time::interval(Duration::from_secs(config.report_interval_seconds));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            manager.wait_for_reconciliation(&mut interval).await;
            if let Some(discovery) = &discovery {
                match discovery.lookup().await {
                    Ok(found) if found.address != endpoint => {
                        let channel = coordinator_channel(&client_tls, &found.address, timeout)?;
                        sink.reconnect(channel.clone())?;
                        coordinator =
                            pb::coordinator_service_client::CoordinatorServiceClient::new(channel);
                        reporting.reconnect(coordinator.clone()).await?;
                        endpoint = found.address;
                    }
                    // Existing channel may remain useful while Redis is unavailable.
                    _ => (),
                }
            }
            // Every poll receives complete authority. Unchanged versions reuse
            // converted records; local events and budgeted audits select work.
            match adxlet::node_reconciliation::reconcile_node(
                &mut coordinator,
                &reporting,
                &manager,
                journal.as_deref(),
                timeout,
                Duration::from_secs(config.report_interval_seconds),
            )
            .await
            {
                Ok(()) => (),
                Err(error) => {
                    adx_observability::warn!(accepting_allocations=manager.accepting_allocations(), %error, "authoritative node reconciliation incomplete")
                }
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let metrics = async {
        if let Some(bind) = config.metrics_listen {
            adxlet::metrics::serve(manager.clone(), bind).await?;
        } else {
            std::future::pending::<()>().await;
        }
        Ok::<(), std::io::Error>(())
    };
    let monitoring = async {
        let mut interval =
            tokio::time::interval(Duration::from_secs(config.metrics_interval_seconds));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if let Err(error) = manager.sample_metrics().await {
                adx_observability::warn!("environment observation incomplete: {error}");
            }
        }
    };
    let log_gc = async {
        let mut interval =
            tokio::time::interval(Duration::from_secs(runtime_logs.interval_seconds()));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let Some(active) = manager.retained_runtime_ids() else {
                continue;
            };
            let logs = runtime_logs.clone();
            match tokio::task::spawn_blocking(move || {
                logs.collect(&active, std::time::SystemTime::now())
            })
            .await
            {
                Ok(Ok(_)) => (),
                Ok(Err(error)) => adx_observability::warn!("runtime log GC failed: {error}"),
                Err(error) => adx_observability::warn!("runtime log GC task failed: {error}"),
            }
        }
    };
    adx_observability::info!("adxlet RPC listener ready");
    // Access watch (M9): stream the Coordinator's resolved access
    // configuration into the fence, and drive local lease expiry. Both run
    // for the process lifetime; interruption only reconnects, and an
    // expired lease closes every install locally without a round trip.
    let watch_fence = egress_fence.clone();
    let watch_sink = sink.clone();
    let access_watch = async move {
        if let Some(fence) = watch_fence {
            adxlet::egress_watch::AccessWatch::new(fence, watch_sink, period)
                .run()
                .await;
        }
    };
    let lease_ticks = async move {
        if let (Some(fence), Some(egress)) = (egress_fence, &config.egress) {
            adxlet::egress_watch::run_lease_ticks(
                fence,
                Duration::from_secs(egress.lease_tick_seconds),
            )
            .await;
        }
    };
    // EgressProxy (M6-补): the data-plane front door. The listener was bound at
    // startup; this task serves diverted connections for the process lifetime.
    let egress_proxy_task = async move {
        if let Some((proxy, listener)) = egress_proxy {
            let _ = proxy.serve(listener).await;
        }
    };
    let control_server = async {
        if let (Some(listener), Some((_, hub))) = (stream_listener, &stream_setup) {
            hub.clone().serve(listener).await?;
        } else {
            std::future::pending::<()>().await;
        }
        Ok::<(), tonic::transport::Error>(())
    };
    let services = async {
        tokio::select! {
            result = control_server => result?,
            result = &mut server => result?,
            result = reconciliation => result?,
            result = reporting_tasks.join_next() => {
                result.ok_or("node reporting task missing")???;
            },
            result = metrics => result?,
            _ = claim_retries => {}
            _ = monitoring => {}
            _ = log_gc => {}
            _ = access_watch => {}
            _ = lease_ticks => {}
            _ = egress_proxy_task => {}
            result = admin => result.map_err(|error| -> Box<dyn std::error::Error> { error })?,
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let shutdown = async {
        tokio::select! {
            _ = preserve.recv() => adxlet::proxy::ShutdownMode::Preserve,
            _ = shutdown() => adxlet::proxy::ShutdownMode::Drain,
        }
    };
    let services = observations::serve(services, sampling);
    let outcome = adxlet::proxy::serve_until_shutdown(&manager, embedded, services, shutdown).await;
    // Join cancellation before departure; an independently scheduled reporter
    // must not send another registration after unregister begins.
    reporting_tasks.abort_all();
    while reporting_tasks.join_next().await.is_some() {}
    let mode = outcome?;
    if let Err(error) = adxlet::node_reconciliation::finish_shutdown(
        mode,
        &mut coordinator,
        &registration,
        timeout.min(Duration::from_secs(5)),
    )
    .await
    {
        adx_observability::warn!(%error, "planned node departure unconfirmed; heartbeat expiry remains active");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_only_pressure_configuration_omits_disk_path() {
        let config = serde_json::from_value::<PressureConfig>(serde_json::json!({
            "memory_enabled": true,
            "disk_enabled": false,
            "thresholds": {"memory_high_percent": 90, "memory_low_percent": 80}
        }))
        .expect("memory-only pressure needs no disk path");
        assert!(config.memory_enabled);
        assert!(!config.disk_enabled);
        assert!(config.disk_path.is_none());
        assert!(config.gate().unwrap().is_some());
    }

    #[test]
    fn disabled_pressure_configuration_omits_disk_path() {
        let config = serde_json::from_value::<PressureConfig>(serde_json::json!({
            "memory_enabled": false,
            "disk_enabled": false
        }))
        .expect("disabled pressure needs no disk path");
        assert!(config.gate().unwrap().is_none());
    }

    #[test]
    fn default_pressure_configuration_enables_both_resources_and_requires_disk_path() {
        let config: PressureConfig = serde_json::from_value(serde_json::json!({
            "disk_path": "/opt/adx/data"
        }))
        .unwrap();
        assert!(config.memory_enabled && config.disk_enabled);
        assert!(config.gate().unwrap().is_some());
        let missing_path: PressureConfig = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(missing_path.gate().is_err());
        let missing_path: PressureConfig = serde_json::from_value(serde_json::json!({
            "memory_enabled": false, "disk_enabled": true
        }))
        .unwrap();
        assert!(missing_path.gate().is_err());
    }

    #[test]
    fn dmi_host_uuid_is_normalized() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("product_uuid");
        std::fs::write(&path, "ABCDEF12-3456-4789-ABCD-EF1234567890\n").unwrap();
        assert_eq!(
            read_host_uuid(&path).unwrap().to_string(),
            "abcdef12-3456-4789-abcd-ef1234567890"
        );
    }

    #[test]
    fn dmi_host_uuid_distinguishes_missing_and_invalid_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("product_uuid");
        assert_eq!(
            read_host_uuid(&path).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        for value in [
            "not a UUID",
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ] {
            std::fs::write(&path, value).unwrap();
            assert_eq!(
                read_host_uuid(&path).unwrap_err().kind(),
                std::io::ErrorKind::InvalidData
            );
        }
    }

    // A single-method service probes the production Coordinator channel without
    // requiring Redis or reproducing Coordinator scheduling in this fixture.
    struct DelayedResponse;

    #[tonic::async_trait]
    impl pb::auth_service_server::AuthService for DelayedResponse {
        async fn verify_api_key(
            &self,
            _: tonic::Request<pb::VerifyApiKeyRequest>,
        ) -> Result<tonic::Response<pb::VerifyApiKeyResponse>, tonic::Status> {
            tokio::time::sleep(Duration::from_millis(250)).await;
            Ok(tonic::Response::new(pb::VerifyApiKeyResponse::default()))
        }
    }

    #[tokio::test]
    async fn coordinator_channel_honors_long_and_short_request_deadlines() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(pb::auth_service_server::AuthServiceServer::new(
                    DelayedResponse,
                ))
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    async {
                        let _ = stopped.await;
                    },
                )
                .await
                .unwrap();
        });
        let transport = RpcClient::network(adx_protocol::auth::Principal::Node("n".into()));
        let channel =
            coordinator_channel(&transport, &address.to_string(), Duration::from_millis(100))
                .unwrap();
        let mut client = pb::auth_service_client::AuthServiceClient::new(channel);

        // ForwardCreate already supplies its full remaining create budget.
        // The channel must allow a response later than the ordinary RPC cap.
        let mut long = tonic::Request::new(pb::VerifyApiKeyRequest::default());
        long.set_timeout(Duration::from_secs(2));
        let long_result = client.verify_api_key(long).await;

        // Removing the channel cap must still respect each short RPC deadline.
        let mut short = tonic::Request::new(pb::VerifyApiKeyRequest::default());
        short.set_timeout(Duration::from_millis(50));
        let short_result = client.verify_api_key(short).await;
        let _ = stop.send(());
        server.await.unwrap();

        assert!(
            long_result.is_ok(),
            "long request was cut short: {long_result:?}"
        );
        let error = short_result.unwrap_err();
        assert!(
            matches!(
                error.code(),
                tonic::Code::Cancelled | tonic::Code::DeadlineExceeded
            ),
            "{error}"
        );
    }

    #[test]
    fn jiuwenbox_example_configures_a_node_without_sandboxd() {
        let config: Config = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node-jiuwenbox.json"
        )))
        .unwrap();
        assert!(config.sandboxd_socket.is_none());
        config.jiuwenbox.as_ref().unwrap().validate().unwrap();
        assert!(matches!(
            config.resource_source,
            Some(ResourceSource::Auto { .. })
        ));
        assert!(config.checkpoint_dir.is_none());
    }

    #[test]
    fn egress_example_assembles_the_access_fence() {
        let config: Config = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node.json"
        )))
        .unwrap();
        let egress = config
            .egress
            .expect("node.json documents the egress assembly");
        assert!(!egress.endpoint.trim().is_empty());
        assert!(egress.lease_tick_seconds > 0);
        assert!(!egress.audit_sinks.is_empty());
        adx_credential_provider::ProviderRegistry::from_config(&egress.providers)
            .expect("example providers assemble");
        adxlet::egress_monitor::MonitorRegistry::from_config(&egress.monitors)
            .expect("example monitors assemble");
        let tls = egress
            .tls
            .as_ref()
            .expect("node.json documents the Egress CA provisioning");
        assert!(tls.ca_distribution_dir.is_absolute());
        assert_ne!(
            tls.ca_distribution_dir,
            tls.ca_cert
                .parent()
                .expect("example CA certificate has a parent directory"),
            "the distribution directory holds published material only, never the CA key"
        );
    }

    #[test]
    fn execd_readiness_poll_keeps_startup_jitter_below_twenty_milliseconds() {
        assert!(execd_ready_poll_interval() <= Duration::from_millis(20));
    }
}
