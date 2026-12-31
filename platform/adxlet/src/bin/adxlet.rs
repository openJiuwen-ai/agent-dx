use adx_core::scheduling::{NODE_HOST_UUID_LABEL, NODE_INLINE_ACCESS_LABEL};
use adx_process::{read_config, shutdown};
use adx_protocol::{capabilities, control as pb};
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
    #[serde(default)]
    scaling_observation: Option<adxlet::metrics::scaling::Observation>,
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
    execd_cache_bytes: Option<u64>,
    #[serde(default)]
    execd_command: Vec<String>,
    #[serde(default)]
    execd_env: HashMap<String, String>,
    #[serde(default)]
    network_baseline: Option<adxlet::network_baseline::NetworkBaseline>,
    #[serde(default)]
    network_peer_aliases: BTreeMap<String, ipnet::Ipv4Net>,
    #[serde(default)]
    access_peer_cidrs: BTreeMap<String, Vec<ipnet::Ipv4Net>>,
    #[serde(default)]
    platform_ingress_sources: Option<Vec<ipnet::Ipv4Net>>,
    /// Egress data plane of this node; absent on nodes without one.
    #[serde(default)]
    egress: Option<adxlet::egress_config::EgressSection>,
}
fn reconciliation_full_interval() -> u64 {
    60
}
fn reconciliation_batch_size() -> usize {
    128
}

impl Config {
    fn sandbox_cgroup_parent(&self) -> Option<PathBuf> {
        self.sandboxd_socket.as_ref()?;
        let pressure = self.pressure.as_ref().filter(|p| p.memory_enabled)?;
        let name = pressure
            .sandbox_cgroup_root
            .as_deref()?
            .trim_start_matches('/');
        // Only accept a non-root cgroup name relative to the cgroup v2 mount.
        if name.contains('\0')
            || name
                .split('/')
                .any(|part| matches!(part.trim(), "" | "." | ".."))
        {
            return None;
        }
        Some(Path::new("/sys/fs/cgroup").join(name))
    }

    fn execd_cache_bytes(&self) -> u64 {
        if let Some(bytes) = self.execd_cache_bytes {
            return bytes;
        }
        let runsc_bind = self.runtime_profile.as_ref().is_some_and(|profile| {
            profile.rootfs.runtime_class == "runsc" && profile.bootstrap.r#type == "bind"
        });
        // Filesystem stores derive their scope from the mount when opened.
        let shared = self.checkpoint_storage.as_ref().is_some_and(|storage| {
            matches!(
                storage,
                adxlet::checkpoint::StorageConfig::DistributedFs { .. }
            ) || storage.shared_scope().is_some()
        });
        if runsc_bind && shared {
            512 * 1024 * 1024
        } else {
            0
        }
    }
}

fn default_max_concurrent_checkpoints() -> usize {
    adxlet::DEFAULT_MAX_CONCURRENT_CHECKPOINTS
}

#[derive(Deserialize)]
struct Discovery {
    redis_url: String,
    namespace: String,
}
#[derive(Deserialize)]
#[serde(default)]
struct PressureConfig {
    sandbox_cgroup_root: Option<String>,
    memory_enabled: bool,
    disk_enabled: bool,
    disk_path: Option<PathBuf>,
    disk_paths: Option<Vec<PathBuf>>,
    require_distinct_mounts: bool,
    thresholds: PressurePolicy,
    pause: PressurePauseConfig,
}

impl Default for PressureConfig {
    fn default() -> Self {
        Self {
            sandbox_cgroup_root: None,
            memory_enabled: true,
            disk_enabled: true,
            disk_path: None,
            disk_paths: None,
            require_distinct_mounts: false,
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

    fn paths(&self) -> Option<&[PathBuf]> {
        self.disk_paths.as_deref().filter(|_| self.disk_enabled)
    }

    fn gate(&self) -> adx_core::Result<Option<PressureGate>> {
        use adx_core::Error::Invalid;
        use std::path::Component::ParentDir;
        if self.disk_path.is_some() && self.disk_paths.is_some() {
            return Err(Invalid("use only disk_path or disk_paths".into()));
        }
        if self.disk_enabled && self.require_distinct_mounts && self.disk_paths.is_none() {
            return Err(Invalid("require_distinct_mounts needs disk_paths".into()));
        }
        if !self.resources().any_enabled() {
            return Ok(None);
        }
        if self.disk_enabled && self.disk_path.is_none() {
            let paths = self.disk_paths.as_deref().unwrap_or_default();
            if paths.is_empty() {
                return Err(Invalid("pressure requires disk_path or disk_paths".into()));
            }
            let mut seen = std::collections::BTreeSet::new();
            for (i, path) in paths.iter().enumerate() {
                if !path.is_absolute()
                    || path.components().any(|c| c == ParentDir)
                    || path.as_os_str().as_encoded_bytes().contains(&0)
                    || !seen.insert(path)
                {
                    return Err(Invalid(format!("pressure.disk_paths[{i}] must be a unique absolute path without '..' or NUL")));
                }
            }
        }
        PressureGate::with_resources(self.thresholds.clone(), self.resources()).map(Some)
    }
}
#[derive(Deserialize, Clone)]
#[serde(default)]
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
    let execd_cache_bytes = config.execd_cache_bytes();
    adx_core::checkpoint::validate_execd_cache_bytes(execd_cache_bytes)?;
    let mut preserve =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())?;
    if let Some(baseline) = &config.network_baseline {
        baseline.validate()?;
    }
    adxlet::network_baseline::validate_peer_aliases(&config.network_peer_aliases)?;
    adxlet::network_baseline::validate_access_peer_cidrs(&config.access_peer_cidrs)?;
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
    let sandbox_parent = config.sandbox_cgroup_parent();
    let mut pressure_gate = match &config.pressure {
        Some(pressure) => pressure.gate()?,
        None => None,
    };
    let (server_tls, client_tls, peers) = config
        .tls
        .load_rpc(adx_protocol::auth::Principal::Node(config.node_id.clone()))?;
    let timeout = Duration::from_secs(config.rpc_timeout_seconds);
    let period = Duration::from_secs(config.report_interval_seconds);
    // A stale Coordinator must not hold up rediscovery for a full business RPC timeout.
    let report_timeout = timeout.min(period);
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let discovery = match (&config.coordinator_address, &config.discovery) {
        (Some(_), None) => None,
        (None, Some(d)) => Some(adx_discovery::RedisDiscovery::new(
            &d.redis_url,
            &d.namespace,
            report_timeout,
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
                    _ = tokio::time::sleep(period) => {}
                    _ = shutdown() => return Ok(()),
                }
            }
        }
    };
    let channel = coordinator_channel(&client_tls, &endpoint, report_timeout)?;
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
            config.validate()?;
            env.insert(
                "ADX_RUNTIME_CONTROL_ADDRESS".into(),
                config.advertised_address.clone(),
            );
            Ok((
                config.listen,
                adxlet::control_stream::RuntimeControlHub::new(timeout)?,
            ))
        })
        .transpose()?;
    // The Egress data plane is hosted by Relay: in the embedded form this
    // process starts it next to the relay service, in the standalone form
    // the `adx-relay` process hosts it. Either way the node process drives
    // it through the control socket of the `egress_control` contract, never
    // by an in-process call.
    let node_egress = match config.egress.as_ref() {
        Some(section) => Some(match config.proxy_mode {
            adxlet::proxy::ProxyMode::Embedded => {
                section.embedded(&config.proxy_socket, Vec::new())?
            }
            adxlet::proxy::ProxyMode::Standalone => section.standalone(&config.proxy_socket)?,
        }),
        None => None,
    };
    let egress_control = match &node_egress {
        Some(egress) => Some(Arc::new(adxlet::egress_control::EgressControl::new(
            egress.control_socket().to_path_buf(),
            timeout,
        )?)),
        None => None,
    };
    let runtime_config = RuntimeConfig {
        runtime_profile: config.runtime_profile,
        checkpoint_runtime_binaries: config.checkpoint_runtime_binaries,
        execd_cache_bytes,
        command: config.execd_command,
        env,
        cwd: "/".into(),
        rpc_timeout: timeout,
        runtime_logs: Some(config.runtime_logs.clone()),
        network_baseline: config.network_baseline,
        network_peer_aliases: config.network_peer_aliases,
        access_peer_cidrs: config.access_peer_cidrs,
        platform_ingress_sources: config.platform_ingress_sources,
    };
    let jiuwenbox = match config.jiuwenbox {
        Some(backend) => Some(Jiuwenbox::connect(backend, runtime_config.clone()).await?),
        None => None,
    };
    let sandboxd = match config.sandboxd_socket {
        Some(socket) => Some(tokio::select! {
            result = connect_when_ready(socket, runtime_config,
                Duration::from_secs(config.runtime_ready_timeout_seconds),
                period) => result?,
            _ = shutdown() => return Ok(()),
        }),
        None => None,
    };
    let sandboxd_configured = sandboxd.is_some();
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
        let mode = config
            .runtime_control
            .as_ref()
            .ok_or("runtime_control required")?
            .auth_mode;
        control = control.with_stream(hub.clone()).with_auth_mode(mode);
        adx_observability::info!(
            event = "runtime_control_configured",
            auth_mode = mode.as_str(),
            "effective runtime control authentication for new executions"
        );
    }
    let readiness = ExecdReadiness::with_client(
        runtime.clone(),
        control.clone(),
        execd_ready_poll_interval(),
        timeout,
        timeout,
    )?;
    let mut manager = Adxlet::new(
        config.node_id.clone(),
        runtime.clone(),
        Arc::new(readiness),
        Arc::new(UdsRoutes::new(config.proxy_socket.clone(), timeout)?),
        state_sink,
    )
    .with_admin(
        session_id.clone(),
        config.proxy_mode,
        config.admin_socket.as_deref(),
    )?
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
    if let Some(control) = &egress_control {
        manager = manager.with_egress(control.clone())?;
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
        manager.configure_pressure(pressure.resources(), pressure.paths().unwrap_or_default());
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
                    _ = tokio::time::sleep(period) => {}
                    _ = shutdown() => return Ok(()),
                }
            }
        }
    };
    manager.update_capacity(o.capacity, valid)?;
    manager.update_devices(o.devices.clone(), valid)?;
    let embedded = if config.proxy_mode == adxlet::proxy::ProxyMode::Embedded {
        adx_process::resource::raise_nofile_soft_limit_from_env()?;
        // The embedded Relay hosts the Egress data plane of this node: it
        // is bound before Relay serves and shares Relay's lifetime.
        let egress = match &node_egress {
            Some(egress) => Some(
                egress
                    .data_plane()
                    .cloned()
                    .ok_or("the embedded Egress data plane was not assembled")?,
            ),
            None => None,
        };
        Some(
            adxlet::proxy::EmbeddedProxy::start(
                data_plane_gateway::config::RelayConfig::from_env()?,
                &config.proxy_socket,
                egress,
            )
            .await?,
        )
    } else {
        None
    };
    // Do not gate ordinary node admission on an optional Egress listener.
    let mut labels = config.labels;
    labels.retain(|key, _| !key.starts_with("ADX_RECOVERY_") && key != "ADX_CHECKPOINT_SCOPE");
    labels.extend(runtime.recovery_labels());
    if let Some(scope) = checkpoint_scopes.first() {
        labels.insert("ADX_CHECKPOINT_SCOPE".into(), scope.clone());
    }
    labels.remove(NODE_HOST_UUID_LABEL);
    labels.remove(NODE_INLINE_ACCESS_LABEL);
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
    let mut sampler = config
        .scaling_observation
        .map(|source| {
            source.sampler(
                labels
                    .get("ADX_NODE_UID")
                    .map(String::as_str)
                    .unwrap_or_default(),
            )
        })
        .transpose()?;
    let registration = pb::RegisterNodeRequest {
        capabilities: capabilities::advertised(capabilities::ADXLET),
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
        resource_usage: None,
        admission_blockers: vec![pb::NodeAdmissionBlocker::Reconciling as i32],
    };
    // Bind before registration so dispatch cannot race an unbound address.
    let node_rpc = NodeRpc::new(manager.clone(), peers, session_id.clone())
        .with_local_creation((*sink).clone());
    let claim_retries = async {
        let mut interval = tokio::time::interval(period);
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
        .add_service(
            pb::node_service_server::NodeServiceServer::with_interceptor(
                node_rpc.clone(),
                capabilities::interceptor(capabilities::ADXLET),
            ),
        )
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
    // Seed registration with measured capabilities. The durable session identity
    // must contain the first inventory before periodic, memory-only reports begin.
    let (observed, latest) = tokio::sync::watch::channel(observations::Snapshot::new(o));
    manager.update_runtime_classes(vec![])?;
    let (mounts, classes) =
        sample_capabilities(&runtime, config.storage_mounts.clone(), report_timeout).await;
    observations::publish_capabilities(&manager, &observed, mounts, classes)?;
    let capacity_samples = observations::observe(
        period,
        || source.sample(report_timeout),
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
        || sample_capabilities(&runtime, config.storage_mounts.clone(), report_timeout),
        |(mounts, classes)| {
            observations::publish_capabilities(&manager, &observed, mounts, classes)
        },
    );
    // Forward only the latest health response. A slow cgroup read must not
    // delay the next health check or build up a backlog of sampling work.
    let (parents, parent_updates) =
        tokio::sync::watch::channel(observations::SandboxParent::default());
    let sandboxd_health_samples = async {
        if sandboxd_configured {
            observations::observe(
                period,
                || async {
                    tokio::time::timeout(report_timeout, runtime.check_health())
                        .await
                        .map_err(|_| {
                            adx_core::Error::Unavailable("sandboxd health check timed out".into())
                        })?
                },
                |result| {
                    if let Err(error) = &result {
                        adx_observability::warn!(%error, "sandboxd health check failed");
                    }
                    sandboxd_health.update(&manager, result.is_ok())?;
                    if let Some(parent) = sandbox_parent.as_deref() {
                        observations::publish_sandbox_parent(
                            &manager,
                            &parents,
                            result.ok().map(|()| parent),
                        );
                    }
                    Ok(())
                },
            )
            .await
        } else {
            std::future::pending::<adx_core::Result<()>>().await
        }
    };
    let egress_replay = async {
        let Some(control) = &egress_control else {
            return std::future::pending::<adx_core::Result<()>>().await;
        };
        let mut previous = None;
        loop {
            // sandboxd periodically probes Relay, so readiness may arrive after
            // the first node report. Only publish the runtime label after both agree.
            let classes = runtime.selective_egress_classes().await;
            let ready = match control.listener().await {
                Ok(state) if !classes.is_empty() => {
                    if previous == Some(state.instance) {
                        true
                    } else if let Err(error) = manager.replay_egress_adoption().await {
                        adx_observability::warn!(%error, "egress binding replay failed");
                        false
                    } else {
                        previous = Some(state.instance);
                        true
                    }
                }
                _ => false,
            };
            observed.send_modify(|snapshot| {
                snapshot.selective_egress = if ready { classes } else { vec![] }
            });
            tokio::time::sleep(period).await;
        }
    };
    let pressure_samples = async {
        if let (Some(config), Some(gate)) = (&config.pressure, &mut pressure_gate) {
            if let Some(paths) = config.paths() {
                use adxlet::resources::DiskSamples;
                let strict = config.require_distinct_mounts;
                return observations::observe(
                    period,
                    || DiskSamples::collect(paths.to_vec(), strict, config.memory_enabled),
                    |samples| {
                        manager.set_disk_pressure(gate, samples);
                        Ok(())
                    },
                )
                .await;
            }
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
                    match result {
                        Ok(Ok(pressure)) => manager.record_pressure(gate, pressure),
                        Ok(Err(error)) => {
                            adx_observability::warn!(%error, "pressure sample failed; pressure gate is open");
                            manager.set_pressure_state(&gate.fail())
                        }
                        Err(error) => {
                            adx_observability::warn!(%error, "pressure sampling task failed; pressure gate is open");
                            manager.set_pressure_state(&gate.fail())
                        }
                    }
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
            observations::observe_sandbox_memory(
                &manager,
                parent_updates,
                period,
                |path| async move {
                    tokio::task::spawn_blocking(move || {
                        adxlet::resources::SandboxMemory::read(&path, Path::new("/proc"))
                    })
                    .await
                    .map_err(|error| {
                        adx_observability::warn!(%error, "sandbox memory sampling task failed");
                        adx_core::Error::Unavailable(error.to_string())
                    })?
                },
            ),
            egress_replay,
            pressure_samples
        )?;
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let (mut reporting, reporting_task) = adxlet::node_reconciliation::NodeReporting::new(
        (*manager).clone(),
        coordinator.clone(),
        registration.clone(),
        report_timeout,
        period,
    )?;
    let mut reporting_tasks = tokio::task::JoinSet::new();
    reporting_tasks
        .spawn(reporting_task.run(move |registration| latest.borrow().apply(registration)));
    let reconciliation = async {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            manager.wait_for_reconciliation(&mut interval).await;
            if let Some(discovery) = &discovery {
                match discovery.lookup().await {
                    Ok(found) if found.address != endpoint => {
                        let channel =
                            coordinator_channel(&client_tls, &found.address, report_timeout)?;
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
            // The cycle logs its typed result before returning the RPC status.
            let _ = adxlet::node_reconciliation::reconcile_node(
                &mut coordinator,
                &mut reporting,
                &manager,
                journal.as_deref(),
                report_timeout,
                period,
            )
            .await;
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
            let result = match &mut sampler {
                Some(sampler) => sampler.sample(&manager).await,
                None => manager.sample_metrics().await,
            };
            if let Err(error) = result {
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
            result = admin => result.map_err(|error| -> Box<dyn std::error::Error> { error })?,
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let shutdown = async {
        tokio::select! {
            _ = preserve.recv() => adxlet::proxy::ShutdownMode::Preserve,
            _ = manager.wait_for_preserve_exit() => adxlet::proxy::ShutdownMode::Preserve,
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
    fn sandbox_sampling_requires_a_backend_memory_and_a_non_root_cgroup() {
        let mut config: Config = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node.json"
        )))
        .unwrap();
        assert_eq!(config.sandbox_cgroup_parent(), None);
        for root in [
            "",
            "  ",
            "/",
            "/.",
            "./",
            "/a/../b",
            "bad\0name",
            "//../pool",
        ] {
            config.pressure.as_mut().unwrap().sandbox_cgroup_root = Some(root.into());
            assert_eq!(config.sandbox_cgroup_parent(), None, "{root:?}");
        }
        for root in ["tenant/pool", "/tenant/pool"] {
            config.pressure = Some(
                serde_json::from_value(serde_json::json!({
                    "disk_enabled": false, "sandbox_cgroup_root": root,
                }))
                .unwrap(),
            );
            assert_eq!(
                config.sandbox_cgroup_parent(),
                Some(PathBuf::from("/sys/fs/cgroup/tenant/pool"))
            );
        }
        config.pressure.as_mut().unwrap().memory_enabled = false;
        assert_eq!(config.sandbox_cgroup_parent(), None);
        config.pressure.as_mut().unwrap().memory_enabled = true;
        config.sandboxd_socket = None;
        assert_eq!(config.sandbox_cgroup_parent(), None);
    }

    #[test]
    fn pressure_validates_disk_lists_without_probing_mounts() {
        use serde_json::json;
        for (value, field) in [
            (json!({"disk_path":"/a","disk_paths":["/a"]}), "disk_path"),
            (json!({"disk_paths":[]}), "disk_paths"),
            (json!({"disk_paths":[""]}), "disk_paths[0]"),
            (json!({"disk_paths":["/a","relative"]}), "disk_paths[1]"),
            (json!({"disk_paths":["/a/../b"]}), "disk_paths[0]"),
            (json!({"disk_paths":["/a/b","/a//./b/"]}), "disk_paths[1]"),
            (json!({"require_distinct_mounts":true}), "disk_paths"),
            (
                json!({"disk_paths":["/a"],"thresholds":{"disk_low_percent":90}}),
                "thresholds",
            ),
        ] {
            let config: PressureConfig = serde_json::from_value(value).unwrap();
            let error = config.gate().err().expect("invalid configuration");
            assert!(error.to_string().contains(field), "{error}");
        }
    }

    #[test]
    fn disabled_disk_ignores_strict_mounts_and_paths() {
        for memory_enabled in [true, false] {
            let config = PressureConfig {
                memory_enabled,
                disk_enabled: false,
                disk_paths: Some(vec!["/a".into(), "/b".into()]),
                require_distinct_mounts: true,
                ..Default::default()
            };
            assert!(config.paths().is_none());
            assert_eq!(config.gate().unwrap().is_some(), memory_enabled);
        }
    }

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
    fn nested_node_extensions_preserve_source_and_pressure_validation() {
        let mut node: serde_json::Value =
            serde_json::from_str(include_str!("../../../../build/config/examples/node.json"))
                .unwrap();
        node["pressure"]["new_window"] = 12.into();
        node["resource_source"]["future"] = true.into();
        let _: Config = adx_core::compat::from_value(node.clone()).unwrap();
        let mut positional = node.clone();
        positional["resource_source"] = serde_json::json!(["file", "/tmp/path"]);
        assert!(adx_core::compat::from_value::<Config>(positional).is_err());
        for (section, key, value) in [
            ("pressure", "memory_enabled", serde_json::json!(42)),
            ("resource_source", "disk_path", serde_json::json!("/other")),
            ("resource_source", "disk_path", serde_json::Value::Null),
        ] {
            let mut bad = node.clone();
            bad[section][key] = value;
            assert!(adx_core::compat::from_value::<Config>(bad).is_err());
        }
    }

    #[test]
    fn execd_history_defaults_to_shared_runsc_storage() {
        let mut node: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node.json"
        )))
        .unwrap();
        let budget = |value| {
            serde_json::from_value::<Config>(value)
                .unwrap()
                .execd_cache_bytes()
        };
        assert_eq!(budget(node.clone()), 0);
        node["checkpoint_dir"] = serde_json::Value::Null;
        assert_eq!(budget(node.clone()), 0);
        node["checkpoint_storage"] = serde_json::json!({"kind":"local","root":"/tmp/local"});
        assert_eq!(budget(node.clone()), 0);
        node["checkpoint_storage"] = serde_json::json!({
            "kind":"distributed_fs", "alias":"shared", "mount_root":"/mnt", "prefix":"snapshots"
        });
        assert_eq!(budget(node.clone()), 512 * 1024 * 1024);
        node["checkpoint_storage"] = serde_json::json!({
            "kind":"s3", "alias":"shared", "bucket":"test", "region":"us-east-1",
            "root":"/tmp/cache", "prefix":"snapshots"
        });
        assert_eq!(budget(node.clone()), 0);
        node["checkpoint_storage"]["endpoint"] = "https://storage.example".into();
        assert_eq!(budget(node.clone()), 512 * 1024 * 1024);
        let mut other = node.clone();
        other["runtime_profile"]["rootfs"]["runtime_class"] = "runc".into();
        assert_eq!(budget(other), 0);
        let mut erofs = node.clone();
        erofs["runtime_profile"]["bootstrap"]["type"] = "erofs".into();
        assert_eq!(budget(erofs), 0);
        node["execd_cache_bytes"] = 0.into();
        assert_eq!(budget(node.clone()), 0);
        node["execd_cache_bytes"] = 134_217_728.into();
        assert_eq!(budget(node), 134_217_728);
    }

    #[test]
    fn jiuwenbox_example_configures_a_node_without_sandboxd() {
        let config: Config = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node-jiuwenbox.json"
        )))
        .unwrap();
        assert!(config.sandboxd_socket.is_none());
        let backend = config.jiuwenbox.as_ref().unwrap();
        backend.validate().unwrap();
        let profile = config.runtime_profile.unwrap();
        profile.validate().unwrap();
        assert_eq!(profile.bootstrap.r#type, "bind");
        assert!(matches!(
            config.resource_source,
            Some(ResourceSource::Auto { .. })
        ));
        assert!(config.checkpoint_dir.is_none());
    }

    #[test]
    fn egress_example_names_the_control_contract_of_a_standalone_relay() {
        let config: Config = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node.json"
        )))
        .unwrap();
        assert!(config.proxy_mode == adxlet::proxy::ProxyMode::Standalone);
        let section = config
            .egress
            .expect("node.json documents the egress section");
        let egress = section.standalone(&config.proxy_socket).unwrap();
        // The default control socket sits next to the relay route socket.
        assert_eq!(
            egress.control_socket(),
            Path::new("/opt/adx/run/egress-control.sock")
        );
        assert!(egress.data_plane().is_none());
    }

    #[test]
    fn a_node_without_an_egress_section_assembles_no_data_plane() {
        let config: Config = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node-jiuwenbox.json"
        )))
        .unwrap();
        assert!(config.egress.is_none());
    }

    #[test]
    fn execd_readiness_poll_keeps_startup_jitter_below_twenty_milliseconds() {
        assert!(execd_ready_poll_interval() <= Duration::from_millis(20));
    }

    #[test]
    fn access_peer_cidrs_defaults_empty_and_deserializes_from_node_config() {
        let mut node: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../build/config/examples/node.json"
        )))
        .unwrap();
        let default: Config = serde_json::from_value(node.clone()).unwrap();
        assert!(default.access_peer_cidrs.is_empty());

        node["access_peer_cidrs"] = serde_json::json!({
            "api.internal.example": ["192.0.2.10/32", "192.0.2.0/24"]
        });
        let configured: Config = serde_json::from_value(node).unwrap();
        adxlet::network_baseline::validate_access_peer_cidrs(&configured.access_peer_cidrs)
            .unwrap();
        assert_eq!(
            configured.access_peer_cidrs["api.internal.example"],
            vec![
                "192.0.2.10/32".parse::<ipnet::Ipv4Net>().unwrap(),
                "192.0.2.0/24".parse::<ipnet::Ipv4Net>().unwrap(),
            ]
        );
    }
}
