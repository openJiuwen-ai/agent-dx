//! sandboxd PR #56 adapter. The RPC task outlives a canceled caller so cleanup
//! cannot race its client task. Failed starts are terminal; ambiguous outcomes
//! retain targeted cleanup retries until their backend can be removed.
use crate::{CaptureFailure, CaptureResult, RuntimeDriver};
use adx_core::checkpoint::{RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256};
use adx_core::{EnvironmentSpec, Error, Result, UnsupportedCapability};
use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request};
use tower::service_fn;

mod overlaybd;
pub(crate) mod recovery;
mod runsc_mounts;
use overlaybd::OverlaybdConnector;

pub mod proto {
    tonic::include_proto!("runtime.v1");
}
use proto::sandbox_service_client::SandboxServiceClient;

/// The node directory that received the public Egress CA material, which
/// access-managed sandboxd sandboxes mount read-only. The Egress data plane
/// (hosted by Relay) publishes the material; the node control plane only
/// hands the mount to sandboxd.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EgressCaDistribution {
    directory: PathBuf,
    java_truststore: bool,
}

impl EgressCaDistribution {
    /// Describe a published distribution directory. `java_truststore`
    /// states whether the data plane also published the Java trust store
    /// [`adx_core::egress_ca::JAVA_TRUSTSTORE_FILE`] in it.
    pub fn new(directory: PathBuf, java_truststore: bool) -> Self {
        Self {
            directory,
            java_truststore,
        }
    }

    /// The node directory to mount.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Whether a Java trust store is published in the directory.
    pub fn java_truststore(&self) -> bool {
        self.java_truststore
    }
}

#[derive(Clone)]
pub struct Config {
    pub runtime_profile: Option<adx_core::runtime_profile::RuntimeProfile>,
    /// Exact backend executable paths configured in sandboxd; never inferred from PATH.
    pub checkpoint_runtime_binaries: BTreeMap<String, PathBuf>,
    /// Per-node history budget for runsc bind. Zero disables archive and restore preparation.
    pub execd_cache_bytes: u64,
    pub command: Vec<String>,
    pub env: HashMap<String, String>,
    pub cwd: String,
    pub rpc_timeout: Duration,
    pub runtime_logs: Option<crate::runtime_logs::RuntimeLogPolicy>,
    pub network_baseline: Option<crate::network_baseline::NetworkBaseline>,
    /// Resolve traffic peers on the destination node, independently of policy ceilings.
    pub network_peer_aliases: BTreeMap<String, ipnet::Ipv4Net>,
    /// Optional stable IPv4 CIDR coverage for Access targets so selective egress
    /// proxying does not depend on active DNS observation TTLs.
    pub access_peer_cidrs: BTreeMap<String, Vec<ipnet::Ipv4Net>>,
    /// None keeps legacy exceptions; configured CIDRs constrain host-originated control traffic.
    pub platform_ingress_sources: Option<Vec<ipnet::Ipv4Net>>,
    /// The node directory holding the public Egress CA material. On a node
    /// with an Egress data plane every access-managed sandboxd sandbox start
    /// mounts it read-only at [`adx_core::egress_ca::SANDBOX_CA_DIR`] and
    /// receives the trust-guide environment variables, so sandbox clients can
    /// verify the certificate the data plane presents. `None` mounts nothing.
    pub egress_ca_distribution: Option<EgressCaDistribution>,
}

impl Config {
    fn vm_artifacts(&self) -> Option<(&str, &str)> {
        let profile = self.runtime_profile.as_ref()?;
        let boot = &profile.bootstrap;
        let drive = profile
            .vm_bootstrap
            .as_deref()
            .or_else(|| (boot.r#type == "erofs").then_some(boot.root.as_str()))?;
        Some((&profile.rootfs.path, drive))
    }

    pub(crate) fn add_execd_labels(&self, labels: &mut BTreeMap<String, String>) {
        if let Some(profile) = &self.runtime_profile {
            let bootstrap = &profile.bootstrap;
            if let Some((_, drive)) = self.vm_artifacts() {
                labels.insert(adx_core::checkpoint::VM_BOOTSTRAP.into(), drive.into());
            }
            if let Some(digest) = bootstrap.execd_digest() {
                labels.insert(RECOVERY_EXECD_BIND.into(), bootstrap.root.clone());
                labels.insert(RECOVERY_EXECD_SHA256.into(), digest.into());
            }
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            runtime_profile: None,
            checkpoint_runtime_binaries: BTreeMap::new(),
            execd_cache_bytes: 0,
            command: vec!["/usr/local/bin/adx-execd".into()],
            env: HashMap::from([("EXECD_HTTP_PORT".into(), "50090".into())]),
            cwd: "/".into(),
            rpc_timeout: Duration::from_secs(30),
            runtime_logs: None,
            network_baseline: None,
            network_peer_aliases: BTreeMap::new(),
            access_peer_cidrs: BTreeMap::new(),
            platform_ingress_sources: None,
            egress_ca_distribution: None,
        }
    }
}

enum StartState {
    Idle,
    Started(IpAddr),
    Settled,
    Failed,
    UncertainStart,
    // Checkpoint may still be executing after its transport failed.
    Uncertain,
}
type Cell = Arc<tokio::sync::Mutex<StartState>>;

#[derive(Clone)]
pub struct Sandboxd {
    history: Option<Arc<crate::execd_history::History>>,
    client: SandboxServiceClient<Channel>,
    config: Config,
    rootfs_identity: Option<crate::RuntimeRootfsIdentity>,
    recovery_profiles: BTreeMap<String, BTreeMap<String, String>>,
    starts: Arc<Mutex<BTreeMap<String, Cell>>>,
    backend_ids: Arc<Mutex<BTreeMap<String, String>>>,
    overlaybd_connector: Option<Arc<OverlaybdConnector>>,
    /// Current proxy targets of policy-managed environments, maintained by
    /// the node from resolved access configurations.
    access_targets: Arc<crate::egress_targets::AccessTargets>,
}

fn apply_prepared_rootfs(request: &mut proto::StartRequest, path: PathBuf) -> Result<()> {
    if !request.inject_entrypoint.is_empty() {
        return Err(Error::Invalid(
            "managed OverlayBD rootfs requires an explicit startup command".into(),
        ));
    }
    let path = path
        .to_str()
        .filter(|_| path.is_absolute())
        .ok_or_else(|| Error::Invalid("managed rootfs path must be absolute UTF-8".into()))?;
    let rootfs = request
        .rootfs
        .as_mut()
        .ok_or_else(|| Error::Invalid("managed rootfs requires an image request".into()))?;
    rootfs.r#type = proto::RootfsSrcType::Local as i32;
    rootfs.source = Some(proto::rootfs_config::Source::Path(path.into()));
    Ok(())
}

async fn overlaybd_request(
    client: &reqwest::Client,
    action: &str,
    runtime_id: &str,
    image: Option<&str>,
    acquire_deadline_ms: Option<u64>,
) -> Result<reqwest::Response> {
    let body = serde_json::to_vec(&serde_json::json!({
        "runtime_id": runtime_id,
        "image": image,
        "acquire_deadline_ms": acquire_deadline_ms,
    }))
    .map_err(unavailable)?;
    client
        .post(format!("http://localhost/{action}"))
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(unavailable)
}

#[cfg(test)]
#[test]
fn prepared_overlaybd_rootfs_uses_existing_local_rpc_contract() {
    let mut request = proto::StartRequest {
        rootfs: Some(proto::RootfsConfig {
            r#type: proto::RootfsSrcType::Image as i32,
            source: Some(proto::rootfs_config::Source::ImageUrl(
                "repo/test:v1".into(),
            )),
            readonly: false,
            writable_layer_size_bytes: 1024,
        }),
        command: vec!["/usr/local/bin/adx-execd".into()],
        ..Default::default()
    };
    apply_prepared_rootfs(&mut request, PathBuf::from("/managed/rootfs")).unwrap();
    let rootfs = request.rootfs.unwrap();
    assert_eq!(rootfs.r#type, proto::RootfsSrcType::Local as i32);
    assert_eq!(
        rootfs.source,
        Some(proto::rootfs_config::Source::Path("/managed/rootfs".into()))
    );
    assert!(!rootfs.readonly);
    assert_eq!(rootfs.writable_layer_size_bytes, 1024);
    assert_eq!(request.command, ["/usr/local/bin/adx-execd"]);
}

fn rootfs_identity(
    profile: Option<&adx_core::runtime_profile::RuntimeProfile>,
) -> Result<Option<crate::RuntimeRootfsIdentity>> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let Some(profile) = profile.filter(|profile| profile.rootfs.r#type == "local") else {
        return Ok(None);
    };
    let mut file = std::fs::File::open(&profile.rootfs.path).map_err(unavailable)?;
    if !file.metadata().map_err(unavailable)?.is_file() {
        return Err(Error::Invalid(
            "runtime rootfs must be a regular file".into(),
        ));
    }
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 65536];
    loop {
        let count = file.read(&mut buffer).map_err(unavailable)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    Ok(Some(crate::RuntimeRootfsIdentity {
        path: profile.rootfs.path.clone(),
        sha256: format!("{:x}", digest.finalize()),
    }))
}

fn unavailable(error: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("sandboxd: {error}"))
}

/// Wait for an externally managed sandboxd without publishing this node for admission.
/// Invalid local configuration still fails immediately; transport and readiness failures
/// are retried until the caller cancels this future during process shutdown.
pub async fn connect_when_ready(
    path: PathBuf,
    config: Config,
    readiness_timeout: Duration,
    retry_interval: Duration,
) -> Result<Sandboxd> {
    if readiness_timeout.is_zero() || retry_interval.is_zero() {
        return Err(Error::Invalid(
            "sandboxd readiness and retry intervals must be positive".into(),
        ));
    }
    loop {
        let unavailable = match Sandboxd::connect(path.clone(), config.clone()).await {
            Ok(runtime) => match runtime.wait_ready_with_timeout(readiness_timeout).await {
                Ok(()) => return Ok(runtime),
                Err(error @ Error::Unavailable(_)) => error,
                Err(error) => return Err(error),
            },
            Err(error @ Error::Unavailable(_)) => error,
            Err(error) => return Err(error),
        };
        adx_observability::warn!(error=%unavailable, "sandboxd unavailable; node admission remains closed");
        tokio::time::sleep(retry_interval).await;
    }
}

impl Sandboxd {
    /// Measured, immutable node-session evidence for declared recovery backends.
    pub fn recovery_labels(&self) -> BTreeMap<String, String> {
        let mut labels: BTreeMap<_, _> = self
            .recovery_profiles
            .values()
            .flat_map(|profile| profile.clone())
            .collect();
        if let Some(history) = &self.history {
            labels.insert(
                adx_core::checkpoint::RECOVERY_EXECD_HISTORY.into(),
                history.root.display().to_string(),
            );
        }
        if !labels.is_empty() {
            labels.insert(adx_core::checkpoint::RECOVERY_OCI_NODE.into(), "1".into());
        }
        self.config.add_execd_labels(&mut labels);
        labels
    }

    /// Discover live execution backends through sandboxd's Unix socket.
    pub async fn available_runtime_classes(&self) -> Result<Vec<String>> {
        let response = self
            .client
            .clone()
            .list_available_runtimes(self.request(proto::ListAvailableRuntimesRequest {}))
            .await
            .map_err(unavailable)?
            .into_inner();
        let mut classes = response.runtime_classes;
        classes.extend(
            response
                .runtimes
                .into_iter()
                .map(|runtime| runtime.runtime_class),
        );
        classes.retain(|class| !class.trim().is_empty());
        classes.sort();
        classes.dedup();
        Ok(classes)
    }

    pub async fn connect(path: PathBuf, config: Config) -> Result<Self> {
        let overlaybd_connector = std::env::var_os("ADX_OVERLAYBD_ROOTFS_SOCKET")
            .map(PathBuf::from)
            .map(|path| OverlaybdConnector::new(path, config.rpc_timeout))
            .transpose()?;
        if (config.command.is_empty() && config.runtime_profile.is_none())
            || config.rpc_timeout.is_zero()
        {
            return Err(Error::Invalid(
                "sandboxd command and positive RPC timeout are required".into(),
            ));
        }
        if let Some(e) = &config.runtime_profile {
            e.validate()?;
            if e.rootfs.r#type == "local" {
                let bootstrap = &e.bootstrap;
                let separate = (bootstrap.r#type == "erofs" && bootstrap.root != e.rootfs.path)
                    .then_some(&bootstrap.root);
                for path in std::iter::once(&e.rootfs.path)
                    .chain(separate)
                    .chain(&e.vm_bootstrap)
                {
                    let metadata = std::fs::metadata(path).map_err(|error| {
                        Error::Invalid(format!("runtime artifact {path}: {error}"))
                    })?;
                    if !metadata.is_file() {
                        return Err(Error::Invalid(
                            "runtime artifact must be a regular EROFS file".into(),
                        ));
                    }
                    use std::io::{Read, Seek, SeekFrom};
                    let mut f = std::fs::File::open(path).map_err(unavailable)?;
                    let mut magic = [0; 4];
                    f.seek(SeekFrom::Start(1024)).map_err(unavailable)?;
                    f.read_exact(&mut magic).map_err(unavailable)?;
                    if magic != [0xe2, 0xe1, 0xf5, 0xe0] {
                        return Err(Error::Invalid(format!(
                            "runtime artifact {path} is not EROFS"
                        )));
                    }
                }
            }
        }
        if let Some(policy) = &config.runtime_logs {
            policy
                .validate()
                .map_err(|error| Error::Invalid(error.to_string()))?;
            crate::runtime_logs::RuntimeLogs::new(policy.clone()).map_err(unavailable)?;
        }
        // Deployment rootfs files must remain immutable for the process lifetime.
        // Hash bytes once off the async executor; a changed image requires a new session.
        let (config, rootfs_identity, recovery_profiles, history) =
            tokio::task::spawn_blocking(move || {
                let profile = config.runtime_profile.as_ref();
                let identity = rootfs_identity(profile)?;
                let history = if let Some(p) = profile.filter(|p| p.bootstrap.r#type == "bind") {
                    recovery::verify_execd(&p.bootstrap)?;
                    recovery::bind_digest(&p.bootstrap, "init", "adx-init")?;
                    crate::execd_history::History::open(&p.bootstrap, config.execd_cache_bytes)?
                } else {
                    None
                };
                let profiles = recovery::profiles(identity.as_ref(), &config)?;
                Ok::<_, Error>((config, identity, profiles, history))
            })
            .await
            .map_err(unavailable)??;
        let channel = Endpoint::from_static("http://localhost")
            .connect_timeout(config.rpc_timeout)
            .connect_with_connector(service_fn(move |_| {
                let path = path.clone();
                async move { UnixStream::connect(path).await.map(TokioIo::new) }
            }))
            .await
            .map_err(unavailable)?;
        if let Some(connector) = &overlaybd_connector {
            connector.start_replay();
        }
        Ok(Self {
            client: SandboxServiceClient::new(channel),
            history,
            config,
            rootfs_identity,
            recovery_profiles,
            starts: Arc::default(),
            backend_ids: Arc::default(),
            overlaybd_connector,
            access_targets: Arc::new(crate::egress_targets::AccessTargets::new()),
        })
    }

    /// Share the node's policy-target registry with this runtime driver.
    pub fn with_access_targets(
        mut self,
        access_targets: Arc<crate::egress_targets::AccessTargets>,
    ) -> Self {
        self.access_targets = access_targets;
        self
    }

    /// Do not publish node admission before sandboxd's own housekeeping and
    /// resource/image recovery report readiness. A bound UDS alone is insufficient.
    pub async fn wait_ready(&self) -> Result<()> {
        self.wait_ready_with_timeout(self.config.rpc_timeout).await
    }

    pub async fn wait_ready_with_timeout(&self, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
            loop {
                match self
                    .client
                    .clone()
                    .list_available_runtimes(self.request(proto::ListAvailableRuntimesRequest {}))
                    .await
                {
                    Ok(_) => return Ok(()),
                    Err(e) if e.code() == Code::Unimplemented => return Ok(()),
                    Err(e) if e.code() == Code::Unavailable => {
                        tokio::time::sleep(Duration::from_millis(200)).await
                    }
                    Err(e) => return Err(unavailable(e)),
                }
            }
        })
        .await
        .map_err(|_| unavailable("backend readiness timed out"))?
    }
    pub(crate) async fn selective_egress_classes(&self) -> Result<Vec<String>> {
        let response = self
            .client
            .clone()
            .list_available_runtimes(self.request(proto::ListAvailableRuntimesRequest {}))
            .await
            .map_err(unavailable)?
            .into_inner();
        Ok(response
            .runtimes
            .into_iter()
            .filter(|info| info.selective_egress_v1)
            .map(|info| info.runtime_class)
            .collect())
    }
    async fn capabilities(&self, runtime: &str) -> Result<Option<proto::RuntimeInfo>> {
        match self
            .client
            .clone()
            .list_available_runtimes(self.request(proto::ListAvailableRuntimesRequest {}))
            .await
        {
            Ok(r) => {
                let snapshot = r.into_inner();
                // Older servers can list classes without capability records.
                // A missing class is different from an advertised legacy runtime.
                Ok(snapshot
                    .runtimes
                    .into_iter()
                    .find(|r| r.runtime_class == runtime)
                    .or_else(|| {
                        snapshot
                            .runtime_classes
                            .iter()
                            .any(|name| name == runtime)
                            .then(proto::RuntimeInfo::default)
                    }))
            }
            Err(e) if e.code() == Code::Unimplemented => Ok(Some(proto::RuntimeInfo::default())),
            Err(e) => Err(unavailable(e)),
        }
    }
    // This adjustment is private to replay and measurement. Ordinary Start
    // continues to require the complete deployment bootstrap, including B.
    fn recovery_config(&self, spec: &EnvironmentSpec) -> Result<Config> {
        let mut config = self.config.clone();
        if let (Some(history), Some(bind), Some(deployed)) = (
            &self.history,
            spec.execd_bind(),
            &mut config.runtime_profile,
        ) {
            history.validate(bind)?;
            deployed.bootstrap.root.clone_from(&bind.root);
        }
        Ok(config)
    }

    async fn replace_network(
        &self,
        runtime_id: &str,
        network_policy: Option<proto::NetworkPolicy>,
    ) -> Result<()> {
        let id = self.physical_id(runtime_id).await?.ok_or(Error::NotFound)?;
        self.client
            .clone()
            .set_network_policy(self.request(proto::SetNetworkPolicyRequest {
                sandbox_id: id,
                network_policy,
            }))
            .await
            .map_err(unavailable)?;
        Ok(())
    }
    async fn execution_request(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        reuse_binding: bool,
    ) -> Result<Request<proto::StartRequest>> {
        let spec = launch.spec;
        let mut config = if reuse_binding {
            self.recovery_config(spec)?
        } else {
            self.config.clone()
        };
        // Runtime capability metadata owns the guest paths. Never inherit caller
        // values that could redirect the privileged checkpoint handoff.
        config
            .env
            .insert("ADX_CHECKPOINT_HANDOFF_FILE".into(), String::new());
        config.env.insert("ADX_ENV_FILE".into(), String::new());
        let capabilities = self.capabilities(&spec.runtime_class).await?;
        if spec.access_managed()
            && !capabilities
                .as_ref()
                .is_some_and(|info| info.selective_egress_v1)
        {
            return Err(Error::Unavailable(
                "sandboxd selective egress is unavailable".into(),
            ));
        }
        if capabilities.is_none() && spec.execution.mounts.iter().any(|m| m.create_if_missing) {
            return Err(Error::Unavailable(format!(
                "sandboxd runtime {} is unavailable for HostPath creation",
                spec.runtime_class
            )));
        }
        let delegate_creation = capabilities
            .as_ref()
            .is_some_and(|info| info.supports_host_path_creation);
        if let Some(info) = capabilities {
            if info.supports_checkpoint_restore {
                config.env.insert(
                    "ADX_CHECKPOINT_HANDOFF_FILE".into(),
                    info.checkpoint_handoff_path,
                );
                config
                    .env
                    .insert("ADX_ENV_FILE".into(), info.restore_env_path);
            }
        }
        let targets = self.access_targets.for_environment(&spec.id);
        let mut request =
            start_request_with_targets(launch, runtime_id, generation, devices, &config, &targets)?;
        let delegated = if delegate_creation {
            align_delegated_host_paths(&mut request.mounts)
        } else {
            // Legacy sandboxd only accepts prepared sources. Never retry a failed
            // delegated operation locally: the worker may have rejected its backing mount.
            crate::managed_mounts::prepare(spec).await?;
            for mount in &mut request.mounts {
                mount.create_if_missing = false;
                mount.create_options = None;
            }
            HashSet::new()
        };
        runsc_mounts::normalize(&mut request, delegated).await?;
        Ok(self.request(request))
    }

    async fn restore_request(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        source: crate::RestoreSource<'_>,
    ) -> Result<Request<proto::StartRequest>> {
        let spec = launch.spec;
        let path = source.path;
        let origin = source.origin;
        self.checkpoint_supported(&spec.runtime_class).await?;
        if !path.is_absolute() {
            return Err(Error::Invalid("absolute checkpoint path required".into()));
        }
        let mut request = self
            .execution_request(launch, runtime_id, generation, devices, true)
            .await?;
        if let Some(origin) = origin {
            let context = adx_core::runtime::RuntimeRestore {
                target: adx_core::runtime::RuntimeIdentity {
                    environment_id: spec.id.clone(),
                    runtime_id: runtime_id.into(),
                    ownership_generation: generation,
                },
                origin: Some(origin.clone()),
            };
            context.validate(origin)?;
            request.get_mut().envs.insert(
                "ADX_RESTORE_ORIGIN".into(),
                serde_json::to_string(origin).map_err(unavailable)?,
            );
        }
        request.get_mut().checkpoint_info = Some(proto::CheckpointInfo {
            checkpoint_dir: path
                .to_str()
                .ok_or_else(|| Error::Invalid("checkpoint path is not UTF-8".into()))?
                .into(),
        });
        Ok(request)
    }
    async fn execute_start(
        &self,
        runtime_id: &str,
        request: Request<proto::StartRequest>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<IpAddr> {
        let mut state = self.cell(runtime_id).lock_owned().await;
        if let StartState::Started(ip) = *state {
            return Ok(ip);
        }
        if matches!(*state, StartState::Failed) {
            return Err(Error::Conflict);
        }
        if matches!(*state, StartState::Uncertain | StartState::UncertainStart) {
            return Err(unavailable("start outcome requires reconciliation"));
        }
        *state = StartState::Failed;
        let mut client = self.client.clone();
        let backend_ids = self.backend_ids.clone();
        let logical_id = runtime_id.to_string();
        let overlaybd_connector = self.overlaybd_connector.clone();
        // The spawned task starts with an empty task-local context; keep the
        // sandbox.create trace on the identity-mapping log emitted below.
        tokio::spawn(adx_observability::trace::with_current_context(async move {
            let mut request = request;
            if let (Some(connector), Some(proto::rootfs_config::Source::ImageUrl(image))) = (
                overlaybd_connector.as_ref(),
                request
                    .get_ref()
                    .rootfs
                    .as_ref()
                    .and_then(|rootfs| rootfs.source.as_ref()),
            ) {
                if let Some(path) = connector.acquire(&logical_id, image).await? {
                    apply_prepared_rootfs(request.get_mut(), path)?;
                }
            }
            if let Some(deadline) = deadline {
                request.set_timeout(
                    adx_transport::deadline::remaining(deadline, Duration::MAX).ok_or_else(
                        || {
                            Error::DeadlineExceeded(
                                "backend preparation/runtime start deadline exceeded".into(),
                            )
                        },
                    )?,
                );
            }
            let response = match client.start(request).await {
                Ok(response) => response.into_inner(),
                Err(error) => {
                    if error.code() == Code::DeadlineExceeded
                        && error
                            .metadata()
                            .get("sandboxd-start-failure")
                            .is_some_and(|value| value == "true")
                    {
                        return Err(Error::DeadlineExceeded(format!(
                            "sandboxd: {}",
                            error.message()
                        )));
                    }
                    if !matches!(
                        error.code(),
                        Code::InvalidArgument
                            | Code::Unimplemented
                            | Code::PermissionDenied
                            | Code::Unauthenticated
                    ) && error
                        .metadata()
                        .get("sandboxd-start-settled")
                        .is_none_or(|value| value != "true")
                    {
                        *state = StartState::UncertainStart;
                    }
                    if error.code() == Code::DeadlineExceeded
                        && deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now())
                    {
                        return Err(Error::DeadlineExceeded(format!(
                            "sandboxd Start deadline exceeded: {error}"
                        )));
                    }
                    return Err(adx_protocol::backend_error(error));
                }
            };
            if !response.id.is_empty() {
                adx_observability::info!(
                    event = "environment_identity_mapped",
                    runtime_id = %logical_id,
                    backend_id = %response.id,
                    "sandboxd physical identity mapped to ADX runtime"
                );
                backend_ids
                    .lock()
                    .expect("shared state lock poisoned")
                    .insert(logical_id, response.id.clone());
            }
            if response.code != 0 {
                return Err(unavailable(response.message));
            }
            if response.id.is_empty() {
                return Err(unavailable("Start returned no backend identity"));
            }
            let ip: IpAddr = response
                .sandbox_ip
                .parse()
                .map_err(|_| unavailable("Start did not return a valid environment IP"))?;
            if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
                return Err(unavailable("Start returned a non-routable environment IP"));
            }
            *state = StartState::Started(ip);
            Ok(ip)
        }))
        .await
        .map_err(unavailable)?
    }

    fn cell(&self, id: &str) -> Cell {
        self.starts
            .lock()
            .expect("shared state lock poisoned")
            .entry(id.into())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(StartState::Idle)))
            .clone()
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.set_timeout(self.config.rpc_timeout);
        request
    }

    // Platform execution IDs and backend IDs are independent. Labels rebuild
    // the in-memory mapping after restart; no backend naming convention is assumed.
    async fn list_id(&self, logical_id: &str) -> Result<Vec<proto::SandboxStatus>> {
        let physical = self
            .backend_ids
            .lock()
            .expect("shared state lock poisoned")
            .get(logical_id)
            .cloned();
        let selector = if !logical_id.is_empty() && physical.is_none() {
            HashMap::from([("adx.runtime_id".into(), logical_id.into())])
        } else {
            HashMap::new()
        };
        let response = self
            .client
            .clone()
            .list(self.request(proto::ListSandboxesRequest {
                id: physical.clone().unwrap_or_default(),
                selector,
            }))
            .await;
        let mut environments = match response {
            Ok(response) => response.into_inner().sandboxes,
            Err(error) if physical.is_some() && error.code() == Code::NotFound => {
                return Ok(Vec::new());
            }
            Err(error) => return Err(unavailable(error)),
        };
        let mut discovered = BTreeMap::new();
        for backend in &mut environments {
            if !backend.labels.contains_key("adx.environment_id") {
                continue;
            }
            let environment = &backend.labels["adx.environment_id"];
            let generation = backend
                .labels
                .get("adx.generation")
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| unavailable("managed runtime has no valid generation"))?;
            let logical = backend
                .labels
                .get("adx.runtime_id")
                .filter(|id| adx_core::valid_runtime_id(environment, generation, id))
                .ok_or_else(|| unavailable("managed runtime has invalid execution labels"))?;
            if backend.id.is_empty()
                || environment.is_empty()
                || (!logical_id.is_empty() && logical != logical_id)
                || discovered
                    .insert(logical.clone(), backend.id.clone())
                    .is_some()
            {
                return Err(unavailable("ambiguous managed runtime identity"));
            }
            backend.id = logical.clone();
        }
        let mut ids = self.backend_ids.lock().expect("shared state lock poisoned");
        for (logical, physical) in &discovered {
            if ids
                .get(logical)
                .is_some_and(|previous| previous != physical)
            {
                return Err(unavailable("backend identity changed during execution"));
            }
        }
        ids.extend(discovered);
        Ok(environments)
    }
    async fn physical_id(&self, logical_id: &str) -> Result<Option<String>> {
        if let Some(id) = self
            .backend_ids
            .lock()
            .expect("shared state lock poisoned")
            .get(logical_id)
            .cloned()
        {
            return Ok(Some(id));
        }
        self.list_id(logical_id).await?;
        Ok(self
            .backend_ids
            .lock()
            .expect("shared state lock poisoned")
            .get(logical_id)
            .cloned())
    }

    pub async fn has_managed_environments(&self) -> Result<bool> {
        Ok(self
            .list_id("")
            .await?
            .iter()
            .any(|s| s.labels.contains_key("adx.environment_id")))
    }

    pub async fn is_running(&self, id: &str) -> Result<bool> {
        Ok(self
            .list_id(id)
            .await?
            .iter()
            .any(|x| x.id == id && x.state == proto::SandboxState::Running as i32))
    }

    pub async fn observe(&self, id: &str) -> Result<crate::RuntimeStatus> {
        use adx_core::{RuntimeFailure, RuntimeFailureReason};
        let environments = self.list_id(id).await?;
        let Some(status) = environments.iter().find(|status| status.id == id) else {
            return Ok(crate::RuntimeStatus {
                running: false,
                failure: Some(RuntimeFailure {
                    probe_failure: None,
                    reason: RuntimeFailureReason::Missing,
                    exit_code: None,
                    message: "backend execution is absent".into(),
                    quota: None,
                }),
            });
        };
        match proto::SandboxState::try_from(status.state) {
            Ok(proto::SandboxState::Running) => Ok(crate::RuntimeStatus {
                running: true,
                failure: None,
            }),
            Ok(proto::SandboxState::Exited) => {
                let physical = self.physical_id(id).await?.ok_or(Error::NotFound)?;
                // Wait is called only for an already-exited execution. Preserve
                // its terminal reason before controller cleanup deletes it.
                let result = self
                    .client
                    .clone()
                    .wait(self.request(proto::WaitRequest { id: physical }))
                    .await
                    .map_err(unavailable)?;
                Ok(crate::RuntimeStatus {
                    running: false,
                    failure: Some(runtime_failure(result)),
                })
            }
            _ => Err(unavailable("backend execution state is unknown")),
        }
    }

    pub async fn check_health(&self) -> Result<()> {
        self.client
            .clone()
            .list_available_runtimes(self.request(proto::ListAvailableRuntimesRequest {}))
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    pub async fn stats(&self, id: &str) -> Result<proto::StatsResponse> {
        Ok(self
            .client
            .clone()
            .stats(self.request(proto::StatsRequest {
                id: self.physical_id(id).await?.ok_or(Error::NotFound)?,
            }))
            .await
            .map_err(unavailable)?
            .into_inner())
    }
}

pub fn start_request(
    launch: crate::RuntimeLaunch<'_>,
    runtime_id: &str,
    ownership_generation: u64,
    devices: &[adx_core::scheduling::DeviceAllocation],
    config: &Config,
) -> Result<proto::StartRequest> {
    start_request_with_targets(
        launch,
        runtime_id,
        ownership_generation,
        devices,
        config,
        &[],
    )
}

fn start_request_with_targets(
    launch: crate::RuntimeLaunch<'_>,
    runtime_id: &str,
    ownership_generation: u64,
    devices: &[adx_core::scheduling::DeviceAllocation],
    config: &Config,
    policy_targets: &[crate::egress_targets::ProxyTarget],
) -> Result<proto::StartRequest> {
    let spec = launch.spec;
    let mut request = build_start_request(
        launch,
        runtime_id,
        ownership_generation,
        devices,
        config,
        true,
        policy_targets,
    )?;
    request.process_user = spec
        .execution
        .numeric_process_user()?
        .map(|user| proto::ProcessUser {
            uid: user.uid,
            gid: user.gid,
        });
    if spec.access_managed() {
        inject_egress_ca(&mut request, config)?;
    }
    Ok(request)
}

/// Make an access-managed sandbox trust the Egress CA. The data plane
/// presents certificates signed by that CA to selectively delivered TLS
/// connections, so the sandbox needs its certificate before the first
/// handshake:
///
/// * the node's CA distribution directory is mounted read-only at
///   [`adx_core::egress_ca::SANDBOX_CA_DIR`], after every environment mount
///   so nothing can shadow it;
/// * trust-guide environment variables point sandbox runtimes at the
///   published certificate.
///
/// Only access-managed sandboxes are selectively delivered to the data
/// plane, so only their starts receive the material. A node whose data
/// plane publishes no CA material has nothing to mount.
fn inject_egress_ca(request: &mut proto::StartRequest, config: &Config) -> Result<()> {
    use adx_core::egress_ca::{CA_CERT_FILE, JAVA_TRUSTSTORE_FILE, JAVA_TRUSTSTORE_PASSWORD};
    const JVM_OPTIONS_KEYS: [&str; 3] = ["JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"];
    let Some(distribution) = &config.egress_ca_distribution else {
        return Ok(());
    };
    for mount in &request.mounts {
        if paths_overlap(&mount.target, adx_core::egress_ca::SANDBOX_CA_DIR) {
            return Err(Error::Invalid(format!(
                "Egress CA mount point {} conflicts with the mount at {}",
                adx_core::egress_ca::SANDBOX_CA_DIR,
                mount.target
            )));
        }
    }
    request.mounts.push(proto::Mount {
        r#type: "bind".into(),
        target: adx_core::egress_ca::SANDBOX_CA_DIR.into(),
        options: vec!["ro".into(), "rbind".into()],
        source: Some(proto::mount::Source::HostPath(
            distribution.directory().to_string_lossy().into_owned(),
        )),
        ..Default::default()
    });
    let certificate = format!("{}/{CA_CERT_FILE}", adx_core::egress_ca::SANDBOX_CA_DIR);
    for key in ["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"] {
        request.envs.insert(key.into(), certificate.clone());
    }
    if distribution.java_truststore() {
        let truststore = format!(
            "{}/{JAVA_TRUSTSTORE_FILE}",
            adx_core::egress_ca::SANDBOX_CA_DIR
        );
        let guide = format!(
            "-Djavax.net.ssl.trustStore={truststore} -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword={JAVA_TRUSTSTORE_PASSWORD}"
        );
        for key in JVM_OPTIONS_KEYS {
            let options = request
                .envs
                .get(key)
                .map(String::as_str)
                .unwrap_or_default()
                .trim();
            // The first variable is the platform's own channel and is always
            // set; the other two are extended only when the environment (or
            // the deployment environment) already uses them.
            if key != JVM_OPTIONS_KEYS[0] && options.is_empty() {
                continue;
            }
            let options = if options.is_empty() {
                guide.clone()
            } else {
                format!("{options} {guide}")
            };
            request.envs.insert(key.into(), options);
        }
    }
    Ok(())
}

/// Whether two mount targets are the same path or one contains the other,
/// compared component by component so that an equivalent spelling cannot
/// hide a conflict. A target with a parent reference is treated as
/// conflicting.
fn paths_overlap(left: &str, right: &str) -> bool {
    fn components(path: &str) -> Option<Vec<&str>> {
        let parts: Vec<&str> = path
            .split('/')
            .filter(|part| !part.is_empty() && *part != ".")
            .collect();
        if parts.contains(&"..") {
            return None;
        }
        Some(parts)
    }
    fn contains(ancestor: &[&str], descendant: &[&str]) -> bool {
        descendant.len() >= ancestor.len() && descendant[..ancestor.len()] == *ancestor
    }
    match (components(left), components(right)) {
        (Some(left), Some(right)) => contains(&left, &right) || contains(&right, &left),
        (None, _) | (_, None) => true,
    }
}

pub(crate) fn build_start_request(
    launch: crate::RuntimeLaunch<'_>,
    runtime_id: &str,
    ownership_generation: u64,
    devices: &[adx_core::scheduling::DeviceAllocation],
    config: &Config,
    omit_profile_path_for_custom_rootfs: bool,
    policy_targets: &[crate::egress_targets::ProxyTarget],
) -> Result<proto::StartRequest> {
    let spec = launch.spec;
    spec.validate()?;
    adx_core::scheduling::validate_device_assignment(&spec.scheduling.devices, devices)?;
    if runtime_id.is_empty()
        || ownership_generation == 0
        || (config.command.is_empty() && config.runtime_profile.is_none())
    {
        return Err(Error::Invalid(
            "runtime identity and command are required".into(),
        ));
    }
    // sandboxd's resource map is f64: reject lossy integer conversions.
    if spec.resources.cpu_millis > 1 << 53 || spec.resources.memory_bytes > 1 << 53 {
        return Err(Error::Invalid(
            "resource value exceeds sandboxd numeric precision".into(),
        ));
    }
    if !deployment_environment_accepts(spec, config.runtime_profile.as_ref()) {
        return Err(Error::Invalid(
            "environment runtime environment differs from this node deployment".into(),
        ));
    }
    if spec.execd_bind().is_some()
        && !spec.execution.extra_config.is_empty()
        && serde_json::from_str::<serde_json::Value>(&spec.execution.extra_config)
            .map_err(|_| Error::Invalid("invalid sandboxd extra_config".into()))?
            .get("managedRuntimeProfile")
            .is_some()
    {
        return Err(Error::Invalid(
            "managedRuntimeProfile requires the configured EROFS bootstrap".into(),
        ));
    }
    validate_protected_ingress(spec)?;
    let environment = spec.runtime_profile.as_ref();
    let options = &spec.execution;
    let custom_rootfs = spec.custom_rootfs();
    let mut envs: HashMap<String, String> = spec.env.clone().into_iter().collect();
    if let Some(e) = environment {
        for (key, value) in &e.env {
            if key == "PATH" && custom_rootfs && omit_profile_path_for_custom_rootfs {
                continue;
            }
            envs.insert(key.clone(), value.clone());
        }
    }
    // Deployment configuration owns control ports, tokens, and execution identity.
    envs.extend(config.env.clone());
    // User specs cannot enable/redirect the control stream or supply credentials.
    envs.remove("ADX_RUNTIME_CONTROL_ADDRESS");
    envs.remove("ADX_RUNTIME_CONTROL_TOKEN");
    envs.remove("ADX_RUNTIME_CONTROL_SECRET");
    // Privileged bootstrap settings come only from the trusted node profile;
    // the optional common service config owns enabling and instance credentials.
    const ENVD_CONFIGURATION_KEYS: [&str; 6] = [
        "ADX_ENVD_PATH",
        "ADX_ENVD_SHA256",
        "ADX_ENVD_ARGS",
        "ADX_ENVD_DEFAULT_USER",
        "ADX_ENVD_DEFAULT_WORKDIR",
        "ADX_ENVD_FREEZE_ON_CHECKPOINT",
    ];
    for key in ENVD_CONFIGURATION_KEYS.into_iter().chain([
        "ADX_ENVD_ACCESS_TOKEN",
        "ADX_ENVD_GATEWAY_AUTH",
        "ADX_ENVD_VERSION",
    ]) {
        envs.remove(key);
    }
    if let Some(service) = &spec.envd {
        let profile = config.runtime_profile.as_ref().ok_or_else(|| {
            Error::Invalid("envd service requires a trusted runtime profile".into())
        })?;
        for key in ENVD_CONFIGURATION_KEYS {
            if let Some(value) = profile.env.get(key) {
                envs.insert(key.into(), value.clone());
            }
        }
        if envs.get("ADX_ENVD_PATH").is_none_or(|path| path.is_empty()) {
            return Err(Error::Invalid(
                "envd service requires a trusted artifact path".into(),
            ));
        }
        envs.insert("ADX_ENVD_VERSION".into(), service.version.clone());
        if service.gateway_auth {
            envs.insert("ADX_ENVD_GATEWAY_AUTH".into(), "true".into());
        } else if let Some(token) = &service.access_token {
            envs.insert("ADX_ENVD_ACCESS_TOKEN".into(), token.clone());
        }
    }
    if let Some(address) = config.env.get("ADX_RUNTIME_CONTROL_ADDRESS") {
        let token = launch
            .control_token
            .ok_or_else(|| Error::Invalid("runtime control requires an execution token".into()))?;
        envs.insert("ADX_RUNTIME_CONTROL_ADDRESS".into(), address.clone());
        envs.insert("ADX_RUNTIME_CONTROL_TOKEN".into(), token.to_owned());
    }
    envs.remove("ADX_RESTORE_ORIGIN");
    envs.insert("ADX_ENVIRONMENT_ID".into(), spec.id.clone());
    envs.insert("ADX_RUNTIME_ID".into(), runtime_id.into());
    envs.insert(
        "ADX_OWNERSHIP_GENERATION".into(),
        ownership_generation.to_string(),
    );
    let mut xpu = std::collections::BTreeMap::<String, Vec<u32>>::new();
    for d in devices {
        let kind = match d.kind {
            adx_core::scheduling::DeviceKind::Gpu => "gpu",
            adx_core::scheduling::DeviceKind::Npu => "npu",
        };
        xpu.entry(kind.into()).or_default().push(d.id);
    }
    options.validate_tunnel_network(options.network.as_ref())?;
    envs.retain(|key, _| !key.starts_with("EXECD_TUNNEL_"));
    if let Some(port) = options.tunnel_http_port {
        envs.insert("EXECD_TUNNEL_HTTP_PORT".into(), port.to_string());
        envs.insert("EXECD_TUNNEL_WS_PORT".into(), (port - 1).to_string());
    }
    if let Some(limit) = options.tunnel_max_inflight {
        envs.insert("ADX_TUNNEL_MAX_INFLIGHT".into(), limit.to_string());
    }
    if let Some(seconds) = options.tunnel_http_timeout_seconds {
        envs.insert("ADX_TUNNEL_HTTP_TIMEOUT".into(), seconds.to_string());
    }
    // Only the typed constructor option may configure runtime initialization.
    envs.remove("ADX_ENVIRONMENT_CWD");
    if let Some(cwd) = &options.cwd {
        adx_core::execution::validate_cwd(cwd)?;
        envs.insert("ADX_ENVIRONMENT_CWD".into(), cwd.clone());
    }
    let mut mounts = options
        .mounts
        .iter()
        .map(environment_mount)
        .collect::<Result<Vec<_>>>()?;
    if custom_rootfs || environment.is_some_and(|p| p.bootstrap.r#type != "image") {
        mounts.extend(environment.map_or_else(Vec::new, |e| {
            vec![proto::Mount {
                r#type: if e.bootstrap.r#type == "image" {
                    "bind".into()
                } else {
                    e.bootstrap.r#type.clone()
                },
                target: e.bootstrap.target.clone(),
                options: match e.bootstrap.r#type.as_str() {
                    "image" => vec!["ro".into(), "rbind".into()],
                    "bind" => vec!["ro".into(), "bind".into()],
                    _ => vec!["ro".into()],
                },
                source: Some(if e.bootstrap.r#type == "image" {
                    proto::mount::Source::ImageUrl(e.bootstrap.image.clone())
                } else {
                    proto::mount::Source::HostPath(e.bootstrap.root.clone())
                }),
                ..Default::default()
            }]
        }));
    }
    if let Some(bind) = spec.execd_bind().filter(|_| spec.runtime_class == "runsc") {
        let runtime = bind
            .runtime_dir()
            .ok_or_else(|| Error::Invalid("missing init root".into()))?;
        let mut mount = |name: &str, target: &str| {
            mounts.push(proto::Mount {
                r#type: "bind".into(),
                target: target.into(),
                source: Some(proto::mount::Source::HostPath(
                    runtime.join(name).display().to_string(),
                )),
                options: vec!["ro".into(), "bind".into()],
                ..Default::default()
            });
        };
        mount("init", "/__adx_init");
        if spec.envd_bind().is_some() {
            mount("envd", "/__envd");
            envs.insert("ADX_ENVD_PATH".into(), "/__envd/envd".into());
        }
    }
    // Kata's default OCI spec mounts /dev as tmpfs but omits devpts. Execd
    // allocates terminals inside the guest, without CAP_SYS_ADMIN to mount it.
    // Let the runtime prepare a private PTY filesystem at container creation.
    if spec.runtime_class == "kata" && !mounts.iter().any(|mount| mount.target == "/dev/pts") {
        mounts.push(proto::Mount {
            r#type: "devpts".into(),
            target: "/dev/pts".into(),
            options: [
                "nosuid",
                "noexec",
                "newinstance",
                "ptmxmode=0666",
                "mode=0620",
                "gid=5",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            source: Some(proto::mount::Source::HostPath("devpts".into())),
            ..Default::default()
        });
    }
    let image_process_config = environment.map_or(
        adx_core::runtime_profile::DEFAULT_IMAGE_PROCESS_CONFIG,
        |value| value.bootstrap.image_process_config.as_str(),
    );
    envs.remove(adx_core::probes::CONFIG_ENV);
    if options.readiness_probe.is_some() || options.healthcheck_probe.is_some() {
        envs.insert(
            adx_core::probes::CONFIG_ENV.into(),
            serde_json::to_string(&options.probe_config())
                .map_err(|e| Error::Invalid(e.to_string()))?,
        );
    }
    envs.remove(adx_core::execution::WORKLOAD_PROCESS_ENV);
    if let Some(process) = &options.process {
        process.validate()?;
        envs.insert(
            adx_core::execution::WORKLOAD_PROCESS_ENV.into(),
            serde_json::to_string(process).map_err(|error| Error::Invalid(error.to_string()))?,
        );
    }
    if options.inherit_entrypoint {
        envs.insert(
            "ADX_IMAGE_PROCESS_CONFIG".into(),
            image_process_config.into(),
        );
    }
    let cpu_limit = options.limits.cpu_millis.max(spec.resources.cpu_millis);
    let memory_limit = options.limits.memory_bytes.max(spec.resources.memory_bytes);
    let disk_limit = options.limits.disk_bytes.max(spec.resources.disk_bytes);
    let (stdout, stderr) = config
        .runtime_logs
        .as_ref()
        .map(|policy| {
            policy
                .paths(runtime_id)
                .map_err(|error| Error::Invalid(error.to_string()))
        })
        .transpose()?
        .unwrap_or_default();
    Ok(proto::StartRequest {
        prefer_image_path: options.prefer_image_path.unwrap_or(false),
        xpu_allocations: xpu
            .into_iter()
            .map(|(kind, mut device_ids)| {
                device_ids.sort();
                proto::XpuAllocation {
                    r#type: kind,
                    device_ids,
                }
            })
            .collect(),
        sandbox_id: String::new(),
        runtime: spec.runtime_class.clone(),
        rootfs: Some(if let Some(rootfs) = &options.rootfs {
            environment_rootfs(rootfs)?
        } else if let Some(e) = environment.filter(|_| spec.image.is_empty()) {
            if e.rootfs.r#type == "image" {
                proto::RootfsConfig {
                    readonly: e.rootfs.readonly,
                    r#type: proto::RootfsSrcType::Image as i32,
                    source: Some(proto::rootfs_config::Source::ImageUrl(
                        e.rootfs.image.clone(),
                    )),
                    writable_layer_size_bytes: 0,
                }
            } else {
                proto::RootfsConfig {
                    readonly: e.rootfs.readonly,
                    r#type: proto::RootfsSrcType::Local as i32,
                    source: Some(proto::rootfs_config::Source::Path(e.rootfs.path.clone())),
                    writable_layer_size_bytes: 0,
                }
            }
        } else {
            proto::RootfsConfig {
                readonly: false,
                r#type: proto::RootfsSrcType::Image as i32,
                source: Some(proto::rootfs_config::Source::ImageUrl(spec.image.clone())),
                writable_layer_size_bytes: 0,
            }
        }),
        mounts,
        command: environment
            .map(|e| e.bootstrap.entrypoint.clone())
            .unwrap_or_else(|| config.command.clone()),
        cwd: config.cwd.clone(),
        envs,
        stdout,
        stderr,
        resources: HashMap::from([
            ("CPU".into(), cpu_limit as f64),
            ("Memory".into(), memory_limit as f64 / 1_048_576.0),
        ]),
        labels: HashMap::from([
            ("adx.environment_id".into(), spec.id.clone()),
            ("adx.tenant_id".into(), spec.tenant_id.clone()),
            ("adx.runtime_id".into(), runtime_id.into()),
            ("adx.generation".into(), ownership_generation.to_string()),
        ]),
        metric_labels: HashMap::from([
            ("environment_id".into(), spec.id.clone()),
            ("runtime_id".into(), runtime_id.into()),
            ("tenantid".into(), spec.tenant_id.clone()),
        ]),
        writable_layer_limit_bytes: disk_limit,
        extra_config: options.extra_config.clone(),
        network_policy: effective_network(spec, config, policy_targets)?,
        inject_entrypoint: if options.inherit_entrypoint {
            image_process_config.into()
        } else {
            String::new()
        },
        ..Default::default()
    })
}

pub(crate) fn validate_protected_ingress(spec: &EnvironmentSpec) -> Result<()> {
    spec.execution
        .validate_protected_ingress(spec.execution.network.as_ref())?;
    spec.execution.validate_private_service_ports()?;
    if !spec.execution.protected_ingress.is_empty()
        && !matches!(
            spec.runtime_class.as_str(),
            "runsc" | "firecracker" | "firecracker-pvm"
        )
    {
        return Err(Error::Invalid(
            "protected ingress requires an ACL-capable runtime".into(),
        ));
    }
    Ok(())
}

fn deployment_environment_accepts(
    spec: &EnvironmentSpec,
    configured: Option<&adx_core::runtime_profile::RuntimeProfile>,
) -> bool {
    match (spec.runtime_profile.as_ref(), configured) {
        (None, None) => true,
        (Some(requested), Some(configured)) => {
            // Environment rootfs settings are an overlay on the trusted node
            // deployment. The caller may select the runtime and read-only
            // behavior, but cannot redirect the deployment-owned source,
            // bootstrap executable, or environment.
            let same_root = requested.rootfs.r#type == configured.rootfs.r#type
                && requested.rootfs.path == configured.rootfs.path
                && requested.rootfs.image == configured.rootfs.image;
            let same_bootstrap = if configured.bootstrap.r#type == "bind"
                && configured.rootfs.runtime_class != spec.runtime_class
            {
                let mut selected = configured.clone();
                selected.select_runtime(&spec.runtime_class);
                requested.bootstrap == selected.bootstrap
            } else {
                requested.bootstrap == configured.bootstrap
            };
            requested.env == configured.env
                && same_bootstrap
                && (same_root || (spec.custom_rootfs() && spec.execd_bind().is_some()))
        }
        _ => false,
    }
}

fn environment_s3(value: &adx_core::execution::S3Source) -> proto::S3Config {
    proto::S3Config {
        endpoint: value.endpoint.clone(),
        bucket: value.bucket.clone(),
        object: value.object.clone(),
        access_key_id: value.access_key_id.clone(),
        access_key_secret: value.access_key_secret.clone(),
    }
}

fn environment_rootfs(value: &adx_core::execution::Rootfs) -> Result<proto::RootfsConfig> {
    use adx_core::execution::StorageSource;
    let (kind, source) = match &value.source {
        StorageSource::Image(value) => (
            proto::RootfsSrcType::Image,
            proto::rootfs_config::Source::ImageUrl(value.clone()),
        ),
        StorageSource::S3(value) => (
            proto::RootfsSrcType::S3,
            proto::rootfs_config::Source::S3Config(environment_s3(value)),
        ),
        StorageSource::Local(value) => (
            proto::RootfsSrcType::Local,
            proto::rootfs_config::Source::Path(value.clone()),
        ),
    };
    Ok(proto::RootfsConfig {
        readonly: value.readonly,
        r#type: kind as i32,
        source: Some(source),
        writable_layer_size_bytes: 0,
    })
}

// A creator names a validated directory. Only for that directory may a
// consumer drop trailing slashes. Keep file binds and interior components
// untouched, and use the same spelling for runsc inspection and the RPC.
fn align_delegated_host_paths(mounts: &mut [proto::Mount]) -> HashSet<String> {
    let delegated: HashSet<_> = mounts
        .iter()
        .filter(|mount| mount.create_if_missing && mount.r#type == "bind")
        .filter_map(|mount| match &mount.source {
            Some(proto::mount::Source::HostPath(path)) => Some(path.clone()),
            _ => None,
        })
        .collect();
    if delegated.is_empty() {
        return delegated;
    }
    for mount in mounts
        .iter_mut()
        .filter(|m| !m.create_if_missing && m.r#type == "bind")
    {
        if let Some(proto::mount::Source::HostPath(path)) = &mut mount.source {
            let directory = path.trim_end_matches('/');
            if directory.len() != path.len() && delegated.contains(directory) {
                path.truncate(directory.len());
            }
        }
    }
    delegated
}

fn environment_mount(value: &adx_core::execution::Mount) -> Result<proto::Mount> {
    use adx_core::execution::StorageSource;
    let inline = value.source.inline()?;
    let source = match inline {
        StorageSource::Image(value) => proto::mount::Source::ImageUrl(value.clone()),
        StorageSource::S3(value) => proto::mount::Source::S3Config(environment_s3(value)),
        StorageSource::Local(value) => proto::mount::Source::HostPath(value.clone()),
    };
    let mut options = value.options.clone();
    // OCI bind mounts require an explicit mount flag as well as type="bind".
    // Public Local mount options describe access flags such as ro/rw.
    if value.kind == "bind"
        && matches!(inline, StorageSource::Local(_))
        && !options.iter().any(|flag| flag == "bind" || flag == "rbind")
    {
        options.push("rbind".into());
    }
    Ok(proto::Mount {
        r#type: value.kind.clone(),
        target: value.target.clone(),
        options,
        source: Some(source),
        create_if_missing: value.create_if_missing,
        create_options: match &value.create_options {
            Some(options) => Some(proto::HostPathCreateOptions {
                uid: options.uid,
                gid: options.gid,
                mode: options.mode_bits()?,
            }),
            None => None,
        },
    })
}

fn is_exact_egress_tcp_port(
    existing: &proto::TrafficRule,
    peer: &proto::NetworkEndpoint,
    port: u32,
) -> bool {
    peer.port_range
        .as_ref()
        .is_some_and(|range| range.first == port && range.last == port)
        && existing.direction == proto::NetworkDirection::Egress as i32
        && existing.protocol == proto::NetworkProtocol::Tcp as i32
        && existing.sandbox_port_range.is_none()
}

fn matched_access_cidr(
    existing: &proto::TrafficRule,
    peer: &proto::NetworkEndpoint,
    port: u32,
    peer_cidrs: &[ipnet::Ipv4Net],
) -> Option<ipnet::Ipv4Net> {
    if !is_exact_egress_tcp_port(existing, peer, port)
        || peer.cidr.is_empty()
        || !peer.address.is_empty()
    {
        return None;
    }
    let cidr = peer
        .cidr
        .parse::<ipnet::Ipv4Net>()
        .ok()
        .or_else(|| {
            peer.cidr
                .parse::<std::net::Ipv4Addr>()
                .ok()
                .map(ipnet::Ipv4Net::from)
        })?
        .trunc();
    peer_cidrs.contains(&cidr).then_some(cidr)
}

fn peer_ipv4_net(peer: &proto::NetworkEndpoint) -> ipnet::Ipv4Net {
    if !peer.cidr.is_empty() && peer.address.is_empty() {
        peer.cidr
            .parse::<ipnet::Ipv4Net>()
            .ok()
            .or_else(|| {
                peer.cidr
                    .parse::<std::net::Ipv4Addr>()
                    .ok()
                    .map(ipnet::Ipv4Net::from)
            })
            .map(|net| net.trunc())
            .unwrap_or_else(|| ipnet::Ipv4Net::new_assert(std::net::Ipv4Addr::UNSPECIFIED, 0))
    } else if !peer.address.is_empty() && peer.cidr.is_empty() {
        peer.address
            .parse::<std::net::Ipv4Addr>()
            .ok()
            .map(ipnet::Ipv4Net::from)
            .unwrap_or_else(|| ipnet::Ipv4Net::new_assert(std::net::Ipv4Addr::UNSPECIFIED, 0))
    } else {
        ipnet::Ipv4Net::new_assert(std::net::Ipv4Addr::UNSPECIFIED, 0)
    }
}

fn ipv4_nets_intersect(a: ipnet::Ipv4Net, b: ipnet::Ipv4Net) -> bool {
    a.contains(&b.network()) || b.contains(&a.network())
}

fn runtime_control_target(
    control: Option<&proto::NetworkEndpoint>,
) -> Option<(std::net::Ipv4Addr, u32)> {
    let peer = control?;
    let ip = peer.cidr.parse::<ipnet::Ipv4Net>().ok()?.addr();
    let port = peer.port_range.as_ref()?.first;
    Some((ip, port))
}

fn cidr_conflicts_with_control(
    cidr: ipnet::Ipv4Net,
    port: u32,
    control: Option<(std::net::Ipv4Addr, u32)>,
) -> bool {
    control.is_some_and(|(control_ip, control_port)| {
        port == control_port && cidr.contains(&control_ip)
    })
}

/// Translate the ACL first, including any node-local aliases. Access targets
/// keep their domain selectors and, when configured in `access_peer_cidrs`,
/// also receive static IPv4 CIDR selectors so selective proxying does not
/// depend on active DNS observations.
fn effective_network(
    spec: &EnvironmentSpec,
    config: &Config,
    policy_targets: &[crate::egress_targets::ProxyTarget],
) -> Result<Option<proto::NetworkPolicy>> {
    use adx_core::execution::{NetworkAction, TrafficMode, TrafficPolicy};
    use proto::{NetworkDirection, NetworkPolicyAction, NetworkProtocol, TrafficDelivery};
    crate::network_baseline::validate_access_peer_cidrs(&config.access_peer_cidrs)?;
    let options = &spec.execution;
    let (targets, access_denied): (Vec<(String, u16)>, bool) = if let Some(access) = &spec.access {
        if access.rules().is_empty() {
            return Err(Error::Invalid(
                "selective egress requires nonempty access rules".into(),
            ));
        }
        access.validate()?;
        (
            access
                .rules()
                .iter()
                .map(|rule| (rule.r#match.host.clone(), rule.r#match.port))
                .collect(),
            false,
        )
    } else if spec.policy_access.is_some() {
        let targets = policy_targets
            .iter()
            .map(|target| (target.host.clone(), target.port))
            .collect::<Vec<_>>();
        let access_denied = targets.is_empty();
        (targets, access_denied)
    } else {
        return optional_network_policy(
            options.network.as_ref(),
            &options.ports,
            options.tunnel_http_port,
            config,
        );
    };
    let mut value = options.network.clone().unwrap_or_default();
    if config.network_baseline.is_none() {
        value.traffic.get_or_insert_with(|| TrafficPolicy {
            ingress_default_action: NetworkAction::Allow,
            egress_default_action: if access_denied {
                NetworkAction::Deny
            } else {
                NetworkAction::Allow
            },
            mode: TrafficMode::Stateful,
            rules: vec![],
        });
    }
    if access_denied {
        if let Some(traffic) = value.traffic.as_mut() {
            if traffic.mode == TrafficMode::Stateful {
                traffic.egress_default_action = NetworkAction::Deny;
            }
        }
    }
    let mut policy =
        environment_network_policy(&value, &options.ports, options.tunnel_http_port, config)?;
    let traffic = policy
        .traffic
        .as_mut()
        .filter(|t| t.mode == proto::TrafficPolicyMode::Stateful as i32)
        .ok_or_else(|| {
            Error::Invalid("selective egress requires stateful traffic policy".into())
        })?;
    let proxy = Some(TrafficDelivery::Proxy as i32);
    let control = runtime_control_peer(config)?;
    let control_target = runtime_control_target(control.as_ref());
    if let Some(peer) = &control {
        // Keep Execd's platform-owned control stream DIRECT. Stateful
        // tracking covers replies; only application targets use PROXY.
        if let Some(rule) = traffic
            .rules
            .iter_mut()
            .find(|r| r.priority == u32::MAX && r.peer.as_ref() == Some(peer))
        {
            rule.direction = NetworkDirection::Egress as i32;
        }
    }
    let open = traffic.egress_default_action == NetworkPolicyAction::Allow as i32;
    for (host, port) in targets {
        let port = u32::from(port);
        if port == 53 {
            return Err(Error::Invalid("access conflicts with managed DNS".into()));
        }
        let peer_cidrs =
            crate::network_baseline::resolve_access_peer_cidrs(&config.access_peer_cidrs, &host);
        let mut domain_marked = false;
        let mut marked_cidrs = std::collections::BTreeSet::new();
        let mut domain_overlaps = false;
        let mut unmatched_ip_permits = Vec::new();
        for existing in &mut traffic.rules {
            if existing.priority == u32::MAX
                || existing.direction == NetworkDirection::Ingress as i32
                || existing.action != NetworkPolicyAction::Allow as i32
                || !matches!(
                    existing.protocol(),
                    NetworkProtocol::Tcp | NetworkProtocol::Any
                )
            {
                continue;
            }
            let Some(peer) = existing.peer.as_ref() else {
                continue;
            };
            if peer
                .port_range
                .as_ref()
                .is_some_and(|range| port < range.first || port > range.last)
            {
                continue;
            }
            if !peer.domain.is_empty() {
                if !crate::network_baseline::domain_subset(&host, &peer.domain) {
                    continue;
                }
                if peer
                    .domain
                    .trim_end_matches('.')
                    .eq_ignore_ascii_case(&host)
                    && is_exact_egress_tcp_port(existing, peer, port)
                {
                    existing.delivery = proxy;
                    domain_marked = true;
                } else {
                    domain_overlaps = true;
                }
            } else if let Some(cidr) = matched_access_cidr(existing, peer, port, &peer_cidrs) {
                if cidr_conflicts_with_control(cidr, port, control_target) {
                    return Err(Error::Invalid(
                        "access peer CIDR conflicts with runtime control endpoint".into(),
                    ));
                }
                existing.delivery = proxy;
                marked_cidrs.insert(cidr);
            } else {
                unmatched_ip_permits.push(peer_ipv4_net(peer));
            }
        }
        let ip_conflict = if peer_cidrs.is_empty() {
            !unmatched_ip_permits.is_empty()
        } else {
            peer_cidrs.iter().any(|target_cidr| {
                !marked_cidrs.contains(target_cidr)
                    && unmatched_ip_permits
                        .iter()
                        .any(|permit| ipv4_nets_intersect(*permit, *target_cidr))
            })
        };
        // With default DENY we can only decorate an existing exact permit.
        // Never proxy a whole subnet or wildcard, or invent a new allowance.
        if !open {
            if !domain_marked && (domain_overlaps || ip_conflict) {
                return Err(Error::Invalid(
                    "default DENY requires an exact egress TCP domain or configured peer CIDR permit for the access endpoint".into(),
                ));
            }
            continue;
        }
        // A priority-1 selector cannot override a DENY (ties deny).
        if !domain_marked {
            traffic.rules.push(proto::TrafficRule {
                action: NetworkPolicyAction::Allow as i32,
                direction: NetworkDirection::Egress as i32,
                protocol: NetworkProtocol::Tcp as i32,
                peer: Some(proto::NetworkEndpoint {
                    domain: host.to_ascii_lowercase(),
                    port_range: Some(proto::PortRange {
                        first: port,
                        last: port,
                    }),
                    ..Default::default()
                }),
                priority: 1,
                delivery: proxy,
                ..Default::default()
            });
        }
        for cidr in peer_cidrs {
            if marked_cidrs.contains(&cidr) {
                continue;
            }
            if cidr_conflicts_with_control(cidr, port, control_target) {
                return Err(Error::Invalid(
                    "access peer CIDR conflicts with runtime control endpoint".into(),
                ));
            }
            traffic.rules.push(proto::TrafficRule {
                action: NetworkPolicyAction::Allow as i32,
                direction: NetworkDirection::Egress as i32,
                protocol: NetworkProtocol::Tcp as i32,
                peer: Some(proto::NetworkEndpoint {
                    cidr: cidr.to_string(),
                    port_range: Some(proto::PortRange {
                        first: port,
                        last: port,
                    }),
                    ..Default::default()
                }),
                priority: 1,
                delivery: proxy,
                ..Default::default()
            });
        }
    }
    if traffic.rules.len() > 256 {
        return Err(Error::Invalid(
            "selective egress exceeds the sandboxd traffic rule limit".into(),
        ));
    }
    Ok(Some(policy))
}

fn optional_network_policy(
    value: Option<&adx_core::execution::NetworkPolicy>,
    ports: &[u16],
    tunnel_http_port: Option<u16>,
    config: &Config,
) -> Result<Option<proto::NetworkPolicy>> {
    match (value, config.network_baseline.as_ref()) {
        (Some(value), _) => {
            environment_network_policy(value, ports, tunnel_http_port, config).map(Some)
        }
        (None, Some(baseline)) => {
            environment_network_policy(&baseline.enforce(None)?, ports, tunnel_http_port, config)
                .map(Some)
        }
        (None, None) => Ok(None),
    }
}

pub(crate) fn environment_network_policy(
    value: &adx_core::execution::NetworkPolicy,
    ports: &[u16],
    tunnel_http_port: Option<u16>,
    config: &Config,
) -> Result<proto::NetworkPolicy> {
    use adx_core::execution as model;
    crate::network_baseline::validate_peer_aliases(&config.network_peer_aliases)?;
    let mut resolved = value.clone();
    if let Some(traffic) = &mut resolved.traffic {
        for rule in &mut traffic.rules {
            if rule.peer.domain.is_empty() {
                continue;
            }
            if let Some(cidr) = crate::network_baseline::resolve_peer_alias(
                &config.network_peer_aliases,
                &rule.peer.domain,
            ) {
                if !rule.peer.address.is_empty() || !rule.peer.cidr.is_empty() {
                    return Err(Error::Invalid(
                        "network peer alias cannot be combined with an address or CIDR".into(),
                    ));
                }
                rule.peer.domain.clear();
                rule.peer.cidr = cidr.to_string();
            }
        }
    }
    let enforced = config
        .network_baseline
        .as_ref()
        .map(|baseline| baseline.enforce(Some(&resolved)))
        .transpose()?;
    let value = enforced.as_ref().unwrap_or(&resolved);
    if config
        .platform_ingress_sources
        .as_ref()
        .is_some_and(|sources| sources.is_empty())
    {
        return Err(Error::Invalid(
            "platform_ingress_sources must not be empty".into(),
        ));
    }
    if config.platform_ingress_sources.is_some()
        && value
            .traffic
            .as_ref()
            .is_none_or(|traffic| traffic.mode != model::TrafficMode::Stateful)
    {
        return Err(Error::Invalid(
            "source-bounded platform exceptions require stateful traffic policy".into(),
        ));
    }
    model::ExecutionOptions {
        tunnel_http_port,
        ports: ports.to_vec(),
        ..Default::default()
    }
    .validate_tunnel_network(Some(value))?;
    let action = |value| match value {
        model::NetworkAction::Allow => proto::NetworkPolicyAction::Allow as i32,
        model::NetworkAction::Deny => proto::NetworkPolicyAction::Deny as i32,
    };
    let execd_port = config
        .env
        .get("EXECD_HTTP_PORT")
        .map(|v| v.parse::<u16>())
        .transpose()
        .map_err(|_| Error::Invalid("invalid Execd control port".into()))?
        .unwrap_or(50090);
    if execd_port == 0 {
        return Err(Error::Invalid(
            "positive Execd control port required".into(),
        ));
    }
    let control_peer = runtime_control_peer(config)?;
    let traffic = value.traffic.as_ref().map(|traffic| {
        let mut rules: Vec<_> = traffic
            .rules
            .iter()
            .map(|rule| proto::TrafficRule {
                action: action(rule.action),
                direction: match rule.direction {
                    model::NetworkDirection::Ingress => proto::NetworkDirection::Ingress as i32,
                    model::NetworkDirection::Egress => proto::NetworkDirection::Egress as i32,
                    model::NetworkDirection::Both => proto::NetworkDirection::Both as i32,
                },
                protocol: match rule.protocol {
                    model::NetworkProtocol::Any => proto::NetworkProtocol::Any as i32,
                    model::NetworkProtocol::Tcp => proto::NetworkProtocol::Tcp as i32,
                    model::NetworkProtocol::Udp => proto::NetworkProtocol::Udp as i32,
                    model::NetworkProtocol::Icmp => proto::NetworkProtocol::Icmp as i32,
                },
                peer: Some(proto::NetworkEndpoint {
                    address: rule.peer.address.clone(),
                    port: rule.peer.port,
                    cidr: rule.peer.cidr.clone(),
                    domain: rule.peer.domain.clone(),
                    port_range: rule.peer.port_range.as_ref().map(|range| proto::PortRange {
                        first: range.first,
                        last: range.last,
                    }),
                }),
                sandbox_port: rule.environment_port,
                sandbox_port_range: rule.environment_port_range.as_ref().map(|range| {
                    proto::PortRange {
                        first: range.first,
                        last: range.last,
                    }
                }),
                priority: rule.priority,
                delivery: None,
            })
            .collect();
        // Control traffic and declared public ports remain reachable under a
        // deny-by-default user policy. UINT32_MAX is reserved by the public
        // contract for these platform-owned rules.
        let sources = config.platform_ingress_sources.as_ref().map_or_else(
            || vec![proto::NetworkEndpoint::default()],
            |sources| {
                sources
                    .iter()
                    .map(|source| proto::NetworkEndpoint {
                        cidr: source.to_string(),
                        ..Default::default()
                    })
                    .collect()
            },
        );
        for port in std::iter::once(execd_port).chain(ports.iter().copied()) {
            for source in &sources {
                rules.push(proto::TrafficRule {
                    action: proto::NetworkPolicyAction::Allow as i32,
                    // Execd control replies must not depend on a conntrack entry
                    // from the previous policy generation. Configured platform
                    // CIDRs also bound this bidirectional control-port exception.
                    // Stateless published ports need an explicit return path.
                    direction: if port == execd_port
                        || (config.platform_ingress_sources.is_none()
                            && traffic.mode == model::TrafficMode::Stateless)
                    {
                        proto::NetworkDirection::Both as i32
                    } else {
                        proto::NetworkDirection::Ingress as i32
                    },
                    protocol: proto::NetworkProtocol::Tcp as i32,
                    peer: Some(source.clone()),
                    // sandboxd schema v2 forbids the legacy scalar
                    // `sandbox_port`. An exact port is represented as a one-value
                    // range, including platform-owned EXECD and published-port
                    // exceptions.
                    sandbox_port_range: Some(proto::PortRange {
                        first: u32::from(port),
                        last: u32::from(port),
                    }),
                    priority: u32::MAX,
                    ..Default::default()
                });
            }
        }
        // Only a new inbound handshake may establish the tunnel return path.
        // A Both rule would allow arbitrary outbound TCP with this source port.
        if let Some(port) = tunnel_http_port {
            for source in &sources {
                rules.push(proto::TrafficRule {
                    action: proto::NetworkPolicyAction::Allow as i32,
                    direction: proto::NetworkDirection::Ingress as i32,
                    protocol: proto::NetworkProtocol::Tcp as i32,
                    peer: Some(source.clone()),
                    sandbox_port_range: Some(proto::PortRange {
                        first: u32::from(port - 1),
                        last: u32::from(port - 1),
                    }),
                    priority: u32::MAX,
                    ..Default::default()
                });
            }
        }
        // Execd initiates this connection. Preserve only the node-owned TCP
        // endpoint, including its replies under stateless policies. User env
        // cannot widen the destination or port, and schema v2 uses CIDR/ranges.
        if let Some(peer) = &control_peer {
            rules.push(proto::TrafficRule {
                action: proto::NetworkPolicyAction::Allow as i32,
                direction: proto::NetworkDirection::Both as i32,
                protocol: proto::NetworkProtocol::Tcp as i32,
                peer: Some(peer.clone()),
                priority: u32::MAX,
                ..Default::default()
            });
        }
        proto::TrafficPolicy {
            ingress_default_action: action(traffic.ingress_default_action),
            egress_default_action: action(traffic.egress_default_action),
            rules,
            mode: match traffic.mode {
                model::TrafficMode::Stateless => proto::TrafficPolicyMode::Stateless as i32,
                model::TrafficMode::Stateful => proto::TrafficPolicyMode::Stateful as i32,
            },
            ..Default::default()
        }
    });
    Ok(proto::NetworkPolicy {
        traffic,
        dns: value.dns.as_ref().map(|dns| proto::DnsPolicy {
            default_action: action(dns.default_action),
            rules: dns
                .rules
                .iter()
                .map(|rule| proto::DnsRule {
                    action: action(rule.action),
                    pattern: rule.pattern.clone(),
                })
                .collect(),
        }),
        schema_version: 2,
    })
}

fn runtime_control_peer(config: &Config) -> Result<Option<proto::NetworkEndpoint>> {
    let Some(address) = config.env.get("ADX_RUNTIME_CONTROL_ADDRESS") else {
        return Ok(None);
    };
    let endpoint = Endpoint::from_shared(address.clone())
        .map_err(|_| Error::Invalid("invalid runtime control address".into()))?;
    let host = endpoint
        .uri()
        .host()
        .and_then(|host| host.parse::<std::net::Ipv4Addr>().ok())
        .ok_or_else(|| {
            Error::Invalid(
                "runtime control requires a node IPv4 address for network isolation".into(),
            )
        })?;
    let port = u32::from(endpoint.uri().port_u16().unwrap_or(80));
    Ok(Some(proto::NetworkEndpoint {
        cidr: format!("{host}/32"),
        port_range: Some(proto::PortRange {
            first: port,
            last: port,
        }),
        ..Default::default()
    }))
}

#[async_trait]
impl RuntimeDriver for Sandboxd {
    fn execd_history(&self) -> Option<&Arc<crate::execd_history::History>> {
        self.history.as_ref()
    }
    fn recovery_profile(
        &self,
        spec: &EnvironmentSpec,
        tree: Option<&crate::execd_history::VerifiedTree>,
    ) -> Result<BTreeMap<String, String>> {
        let image = adx_core::checkpoint::immutable_oci_rootfs(spec);
        if !deployment_environment_accepts(
            spec,
            self.recovery_config(spec)?.runtime_profile.as_ref(),
        ) {
            return Err(Error::Invalid(
                "checkpoint runtime deployment differs from this node".into(),
            ));
        }
        if let Some(profile) = spec.envd_bind() {
            recovery::verify_envd(profile)?;
        }
        let bind = spec.execd_bind();
        let published = self.recovery_profiles.get(&spec.runtime_class);
        if bind.is_none() && (published.is_none() || (spec.custom_rootfs() && image.is_none())) {
            return Ok(BTreeMap::new());
        }

        // A custom bind uses the execution image instead of the node's default EROFS.
        let mut profile = BTreeMap::new();
        if bind.is_none() || !spec.custom_rootfs() {
            // Local-only bind profiles use the immutable session root. Portable
            // recovery remeasures the image against the published fingerprint.
            if published.is_some()
                && rootfs_identity(self.config.runtime_profile.as_ref())? != self.rootfs_identity
            {
                return Err(Error::Unavailable(
                    "rootfs changed during node session".into(),
                ));
            }
            let root = self
                .rootfs_identity
                .as_ref()
                .ok_or_else(|| Error::Invalid("missing default root".into()))?;
            profile.insert("ADX_RECOVERY_ROOTFS_PATH".into(), root.path.clone());
            profile.insert("ADX_RECOVERY_ROOTFS_SHA256".into(), root.sha256.clone());
        }
        if let Some(path) = self
            .config
            .checkpoint_runtime_binaries
            .get(&spec.runtime_class)
        {
            let key = format!("ADX_RECOVERY_RUNTIME_{}", spec.runtime_class);
            let digest = recovery::binary_digest(path, std::env::consts::ARCH)?;
            if published.and_then(|p| p.get(&key)) != Some(&digest) {
                return Err(Error::Unavailable(
                    "recovery backend changed during node session".into(),
                ));
            }
            profile.insert(key, digest);
        }
        if let Some(bootstrap) = bind {
            let digest = match tree {
                Some(proof) => proof.recheck(bootstrap)?,
                None => recovery::verify_execd(bootstrap)?,
            };
            profile.insert(RECOVERY_EXECD_BIND.into(), bootstrap.root.clone());
            profile.insert(RECOVERY_EXECD_SHA256.into(), digest);
        }
        if let Some(image) = image {
            profile.insert(
                adx_core::checkpoint::RECOVERY_OCI_ROOTFS.into(),
                image.into(),
            );
        }
        Ok(profile)
    }

    async fn sandbox_id(&self, runtime_id: &str) -> Option<String> {
        self.physical_id(runtime_id).await.ok().flatten()
    }
    fn vm_artifacts(&self) -> Option<(&str, &str)> {
        self.config.vm_artifacts()
    }

    fn runtime_rootfs_identity(&self) -> Option<crate::RuntimeRootfsIdentity> {
        self.rootfs_identity.clone()
    }

    async fn stats(&self, runtime_id: &str) -> Result<crate::metrics::RuntimeUsage> {
        let value = Sandboxd::stats(self, runtime_id).await?;
        Ok(crate::metrics::RuntimeUsage {
            cpu_usage_ns: value.cpu_usage_ns,
            memory_usage_bytes: value.memory_usage_bytes,
            memory_limit_bytes: value.memory_limit_bytes,
        })
    }
    async fn checkpoint_supported(&self, runtime: &str) -> Result<()> {
        self.checkpoint_capabilities(runtime).await.map(drop)
    }

    async fn running_capture_policy(
        &self,
        class: &str,
        runtime_id: &str,
    ) -> Result<crate::CapturePolicy> {
        use crate::CapturePolicy;
        use proto::CheckpointInputPolicy;
        let info = self.checkpoint_capabilities(class).await?;
        match CheckpointInputPolicy::try_from(info.checkpoint_input_policy) {
            Ok(CheckpointInputPolicy::Unspecified) => Ok(CapturePolicy::Keep),
            Ok(CheckpointInputPolicy::Independent) => Ok(CapturePolicy::Independent),
            Ok(CheckpointInputPolicy::DeclaredV1) => Ok(CapturePolicy::DeclaredV1 {
                execution: self.physical_id(runtime_id).await?.ok_or(Error::NotFound)?,
            }),
            Err(_) => Err(Error::UnsupportedCapability(
                UnsupportedCapability::CheckpointRestore,
            )),
        }
    }
    async fn checkpoint(&self, runtime_id: &str, path: &Path, duration: Duration) -> Result<()> {
        self.capture_checkpoint(runtime_id, path, duration, false)
            .await
            .map_err(|failure| match failure {
                CaptureFailure::NotStarted(error) | CaptureFailure::Uncertain(error) => error,
            })
    }
    async fn checkpoint_running(
        &self,
        runtime_id: &str,
        path: &Path,
        duration: Duration,
    ) -> CaptureResult {
        self.capture_checkpoint(runtime_id, path, duration, true)
            .await
    }
    async fn restore(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        path: &Path,
    ) -> Result<IpAddr> {
        self.restore_from(launch, runtime_id, generation, devices, path, None)
            .await
    }
    async fn restore_from(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        path: &Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
    ) -> Result<IpAddr> {
        let started = tokio::time::Instant::now();
        let request = self
            .restore_request(
                launch,
                runtime_id,
                generation,
                devices,
                crate::RestoreSource { path, origin },
            )
            .await?;
        let request_ms = started.elapsed().as_secs_f64() * 1_000.0;
        let start = tokio::time::Instant::now();
        let result = self.execute_start(runtime_id, request, None).await;
        adx_observability::info!(
            event = "environment_backend_restore_stages", environment_id = %launch.spec.id,
            %runtime_id, request_ms, start_rpc_ms = start.elapsed().as_secs_f64() * 1_000.0,
            total_ms = started.elapsed().as_secs_f64() * 1_000.0,
            success = result.is_ok(), "backend restore stages completed"
        );
        result
            .map_err(|error| recovery::restore_error(launch.spec.execution.rootfs.as_ref(), error))
    }
    async fn restore_from_with_deadline(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        source: crate::RestoreSource<'_>,
        deadline: tokio::time::Instant,
    ) -> Result<IpAddr> {
        let request = self
            .restore_request(launch, runtime_id, generation, devices, source)
            .await?;
        self.execute_start(runtime_id, request, Some(deadline))
            .await
            .map_err(|error| recovery::restore_error(launch.spec.execution.rootfs.as_ref(), error))
    }
    async fn inventory(&self) -> Result<Vec<crate::RuntimeObservation>> {
        self.list_id("")
            .await?
            .into_iter()
            .filter(|s| s.labels.contains_key("adx.environment_id"))
            .map(|s| {
                let environment_id = s.labels["adx.environment_id"].clone();
                let tenant_id = s
                    .labels
                    .get("adx.tenant_id")
                    .cloned()
                    .ok_or_else(|| unavailable("managed runtime has no tenant"))?;
                let generation = s
                    .labels
                    .get("adx.generation")
                    .and_then(|v| v.parse::<u64>().ok())
                    .filter(|v| *v > 0)
                    .ok_or_else(|| unavailable("managed runtime has invalid identity"))?;
                Ok(crate::RuntimeObservation {
                    environment_id,
                    tenant_id,
                    generation,
                    runtime_id: s.id,
                    running: s.state == proto::SandboxState::Running as i32,
                })
            })
            .collect()
    }

    async fn is_running(&self, runtime_id: &str) -> Result<bool> {
        Sandboxd::is_running(self, runtime_id).await
    }
    async fn wait_exit(&self, runtime_id: &str) -> Result<adx_core::RuntimeFailure> {
        let id = self.physical_id(runtime_id).await?.ok_or(Error::NotFound)?;
        let result = self
            .client
            .clone()
            .wait(Request::new(proto::WaitRequest { id }))
            .await
            .map_err(unavailable)?;
        Ok(runtime_failure(result))
    }
    async fn observe(&self, runtime_id: &str) -> Result<crate::RuntimeStatus> {
        Sandboxd::observe(self, runtime_id).await
    }
    async fn apply_network(&self, id: &str, spec: &EnvironmentSpec) -> Result<()> {
        if spec.access_managed()
            && !self
                .capabilities(&spec.runtime_class)
                .await?
                .is_some_and(|info| info.selective_egress_v1)
        {
            return Err(Error::Unavailable(
                "sandboxd selective egress is unavailable".into(),
            ));
        }
        let targets = self.access_targets.for_environment(&spec.id);
        self.replace_network(id, effective_network(spec, &self.config, &targets)?)
            .await
    }
    async fn set_network_policy(
        &self,
        runtime_id: &str,
        policy: Option<&adx_core::execution::NetworkPolicy>,
        ports: &[u16],
        tunnel_http_port: Option<u16>,
    ) -> Result<()> {
        self.replace_network(
            runtime_id,
            optional_network_policy(policy, ports, tunnel_http_port, &self.config)?,
        )
        .await
    }
    async fn start(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        ownership_generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<IpAddr> {
        let request = self
            .execution_request(launch, runtime_id, ownership_generation, devices, false)
            .await?;
        self.execute_start(runtime_id, request, None).await
    }

    async fn restart_with_execd(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        record: &adx_core::EnvironmentRecord,
        tree: &crate::execd_history::VerifiedTree,
        deadline: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        tree.recheck_restart(launch.spec.execd_bind().ok_or(Error::Conflict)?)
            .await?;
        let id = &record.runtime.id;
        let owner = &record.assignment;
        let request = self
            .execution_request(launch, id, owner.generation, &owner.devices, true)
            .await?;
        self.execute_start(id, request, Some(deadline)).await
    }

    async fn start_with_deadline(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        runtime_id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        deadline: tokio::time::Instant,
    ) -> Result<IpAddr> {
        let request = self
            .execution_request(launch, runtime_id, generation, devices, false)
            .await?;
        self.execute_start(runtime_id, request, Some(deadline))
            .await
    }

    async fn remove(&self, runtime_id: &str) -> Result<()> {
        let mut state = self.cell(runtime_id).lock_owned().await;
        let failed_start = matches!(*state, StartState::Failed | StartState::UncertainStart);
        if matches!(*state, StartState::UncertainStart) {
            // A failed create is terminal locally, not proof that backend work
            // stopped. Remove what is visible now; periodic inventory will find
            // late instances even after this controller or process is gone.
            *state = StartState::Failed;
        }
        if matches!(*state, StartState::Uncertain) {
            if self.list_id(runtime_id).await?.is_empty() {
                return Err(unavailable(
                    "cannot confirm cleanup while checkpoint outcome is unknown",
                ));
            }
            *state = if failed_start {
                StartState::Failed
            } else {
                StartState::Settled
            };
        }
        if let Some(physical) = self.physical_id(runtime_id).await? {
            match self
                .client
                .clone()
                .delete(self.request(proto::DeleteRequest {
                    id: physical,
                    timeout: 0,
                }))
                .await
            {
                Ok(_) => (),
                Err(error) if error.code() == Code::NotFound => (),
                Err(error) if error.code() == Code::DeadlineExceeded => {
                    return Err(Error::DeadlineExceeded(format!("sandboxd Delete: {error}")));
                }
                Err(error) => return Err(unavailable(error)),
            }
        }
        if self
            .list_id(runtime_id)
            .await?
            .iter()
            .any(|x| x.id == runtime_id)
        {
            return Err(unavailable("runtime remains after Delete"));
        }
        self.backend_ids
            .lock()
            .expect("shared state lock poisoned")
            .remove(runtime_id);
        if let Some(connector) = &self.overlaybd_connector {
            connector.release_after_delete(runtime_id).await?;
        }
        // A failed create cannot become successful through a retry of the same
        // execution. Keep its identity terminal so a later backend is cleanup-only.
        *state = if failed_start {
            StartState::Failed
        } else {
            StartState::Idle
        };
        Ok(())
    }
}

impl Sandboxd {
    async fn checkpoint_capabilities(&self, runtime: &str) -> Result<proto::RuntimeInfo> {
        match self.capabilities(runtime).await? {
            Some(info)
                if info.supports_checkpoint_restore
                    && !info.checkpoint_handoff_path.is_empty()
                    && !info.restore_env_path.is_empty() =>
            {
                Ok(info)
            }
            _ => Err(Error::UnsupportedCapability(
                UnsupportedCapability::CheckpointRestore,
            )),
        }
    }
    async fn capture_checkpoint(
        &self,
        runtime_id: &str,
        path: &Path,
        duration: Duration,
        leave_running: bool,
    ) -> CaptureResult {
        if !path.is_absolute() || duration.is_zero() {
            return Err(CaptureFailure::NotStarted(Error::Invalid(
                "absolute checkpoint directory and positive timeout required".into(),
            )));
        }
        let mut state = self.cell(runtime_id).lock_owned().await;
        if matches!(*state, StartState::Uncertain | StartState::UncertainStart) {
            return Err(unavailable("execution outcome requires reconciliation").into());
        }
        if matches!(*state, StartState::Failed) {
            return Err(Error::Conflict.into());
        }
        let id = self.physical_id(runtime_id).await?.ok_or(Error::NotFound)?;
        let capture = proto::CheckpointRequest {
            id,
            checkpoint_dir: path
                .to_str()
                .ok_or_else(|| Error::Invalid("checkpoint path is not UTF-8".into()))?
                .into(),
            timeout_seconds: duration
                .as_secs()
                .try_into()
                .map_err(|_| Error::Invalid("checkpoint timeout overflow".into()))?,
            compress: false,
            leave_running,
            snapshot_type: "Full".into(),
        };
        let deadline = tokio::time::Instant::now() + duration;
        let request = move |remaining: Duration| {
            let mut body = capture.clone();
            body.timeout_seconds = body.timeout_seconds.min(
                u32::try_from(remaining.as_secs())
                    .unwrap_or(u32::MAX)
                    .max(1),
            );
            let mut req = Request::new(body);
            req.metadata_mut().insert(
                "x-checkpoint-retention",
                tonic::metadata::MetadataValue::from_static("execution-v2"),
            );
            req.set_timeout(remaining);
            req
        };
        let mut client = self.client.clone();
        // Retain the operation guard on caller cancellation, as with Start.
        *state = StartState::Uncertain;
        tokio::spawn(async move {
            // Only an acknowledged pending stop permits replay. A lost
            // transport reply never authorizes a second capture.
            let mut result = client.checkpoint(request(duration)).await;
            let mut delay = Duration::from_millis(50);
            while !leave_running
                && result.as_ref().is_err_and(|s| {
                    s.code() == Code::FailedPrecondition
                        && s.message().starts_with("CHECKPOINT_RETRY_RESERVED:")
                })
            {
                if tokio::time::Instant::now() + delay >= deadline {
                    break;
                }
                tokio::time::sleep(delay).await;
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                result = client.checkpoint(request(remaining)).await;
                delay = (delay * 2).min(Duration::from_secs(1));
            }
            match result {
                Ok(_) => {
                    *state = StartState::Settled;
                    Ok(())
                }
                Err(error) => {
                    // Only a single, explicit sandboxd preflight response
                    // authorizes aborting the prepared guest. Never infer it
                    // from a status code, status text, or broken transport.
                    if leave_running
                        && !matches!(error.code(), Code::Cancelled | Code::DeadlineExceeded)
                        && error
                            .metadata()
                            .get_all("x-checkpoint-outcome")
                            .iter()
                            .map(|v| v.as_bytes())
                            .eq([b"not-started-v1".as_slice()])
                    {
                        *state = StartState::Settled;
                        return Err(CaptureFailure::NotStarted(unavailable(error)));
                    }
                    if !leave_running
                        && matches!(
                            error.code(),
                            Code::InvalidArgument
                                | Code::Unimplemented
                                | Code::PermissionDenied
                                | Code::Unauthenticated
                        )
                    {
                        *state = StartState::Settled;
                    }
                    Err(CaptureFailure::Uncertain(unavailable(error)))
                }
            }
        })
        .await
        .map_err(unavailable)?
    }
}

fn runtime_failure(response: tonic::Response<proto::WaitResponse>) -> adx_core::RuntimeFailure {
    use adx_core::RuntimeFailureReason::{Exited, OomKilled, RuntimeStopped};
    let result = response.get_ref();
    let (reason, message) = match response.metadata().get("sandboxd-exit-reason") {
        Some(value) if value == "runtime_stopped" => (
            RuntimeStopped,
            "environment backend stopped before reporting the workload exit status",
        ),
        Some(value) if value == "oom_killed" => (OomKilled, "environment backend was OOM-killed"),
        None if result.message
            == "sandbox was oom-killed by the kernel (memory cgroup limit exceeded)" =>
        {
            (OomKilled, "environment backend was OOM-killed")
        }
        _ => (Exited, "environment backend exited"),
    };
    adx_core::RuntimeFailure {
        probe_failure: None,
        reason,
        exit_code: Some(result.exit_code),
        message: message.into(),
        quota: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn vm_bootstrap_advertises_the_selected_drive_alongside_bind() {
        let tree = format!("/opt/runtime/execd/{}", "a".repeat(64));
        let mut config = Config {
            runtime_profile: Some(serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc","type":"local","path":"/root.img"},
                "bootstrap":{"type":"bind","root":tree,"target":"/__adx","entrypoint":["/__adx_init/adx-init"]},
                "vm_bootstrap":"/boot.img"
            })).unwrap()),
            ..Default::default()
        };
        let mut labels = BTreeMap::new();
        config.add_execd_labels(&mut labels);
        assert_eq!(labels[RECOVERY_EXECD_BIND], tree);
        assert_eq!(labels[adx_core::checkpoint::VM_BOOTSTRAP], "/boot.img");
        config
            .runtime_profile
            .as_mut()
            .unwrap()
            .select_runtime("kata");
        labels.clear();
        config.add_execd_labels(&mut labels);
        assert!(!labels.contains_key(RECOVERY_EXECD_BIND));
        assert_eq!(labels[adx_core::checkpoint::VM_BOOTSTRAP], "/boot.img");
    }

    #[test]
    fn only_consumers_of_the_delegated_directory_drop_trailing_slashes() {
        let bind = |path: &str| proto::Mount {
            r#type: "bind".into(),
            source: Some(proto::mount::Source::HostPath(path.into())),
            ..Default::default()
        };
        let mut mounts = [
            bind("/data/leaf/"),
            bind("/data/leaf"),
            bind("/data//leaf/"),
            bind("/data/other/../leaf/"),
            bind("/data/leaf/child/"),
            bind("/data/file/"),
            bind("/data/leaf/"),
        ];
        mounts[1].create_if_missing = true;
        mounts[6].r#type = "tmpfs".into();
        let mut expected = mounts.clone();
        expected[0] = bind("/data/leaf");
        align_delegated_host_paths(&mut mounts);
        assert_eq!(mounts, expected);
    }

    fn selective_spec() -> EnvironmentSpec {
        let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"selective", "tenant_id":"tenant", "runtime_class":"runsc",
            "image":"image", "priority":0,
            "resources":{"cpu_millis":1000,"memory_bytes":1024,"disk_bytes":0},
        }))
        .unwrap();
        spec.access = Some(
            serde_json::from_value(serde_json::json!({"inlinePolicy":{"rules":[
                {"match":{"host":"model.test","method":"GET"}},
                {"match":{"host":"MODEL.test","method":"POST"}}
            ]}}))
            .unwrap(),
        );
        spec
    }

    #[test]
    fn selective_delivery_reuses_only_exact_domain_permissions() {
        use adx_core::execution::*;
        let mut spec = selective_spec();
        let config = Config::default();
        let permit = NetworkRule {
            action: NetworkAction::Allow,
            direction: NetworkDirection::Egress,
            protocol: NetworkProtocol::Tcp,
            peer: NetworkPeer {
                domain: "Model.Test.".into(),
                port_range: Some(PortRange {
                    first: 80,
                    last: 80,
                }),
                ..Default::default()
            },
            environment_port: 0,
            environment_port_range: None,
            priority: 42,
        };
        let mut other = permit.clone();
        other.peer.domain = "docs.test".into();
        let mut deny = permit.clone();
        deny.action = NetworkAction::Deny;
        deny.priority = 43;
        let mut policy = NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Deny,
                egress_default_action: NetworkAction::Deny,
                mode: TrafficMode::Stateful,
                rules: vec![permit, other, deny],
            }),
            dns: Some(DnsPolicy {
                default_action: NetworkAction::Deny,
                rules: vec![],
            }),
        };
        spec.execution.network = Some(policy.clone());
        let mut expected = environment_network_policy(&policy, &[], None, &config).unwrap();
        expected.traffic.as_mut().unwrap().rules[0].delivery =
            Some(proto::TrafficDelivery::Proxy as i32);
        assert_eq!(
            effective_network(&spec, &config, &[]).unwrap(),
            Some(expected)
        );
        assert_eq!(spec.execution.network.as_ref(), Some(&policy));

        // Only an unrelated host is allowed: Access must not add a permit.
        policy.traffic.as_mut().unwrap().rules.remove(0);
        spec.execution.network = Some(policy.clone());
        assert_eq!(
            effective_network(&spec, &config, &[]).unwrap(),
            Some(environment_network_policy(&policy, &[], None, &config).unwrap())
        );
        policy.traffic.as_mut().unwrap().rules[0].peer.domain = "*.test".into();
        spec.execution.network = Some(policy);
        assert!(effective_network(&spec, &config, &[]).is_err());
    }

    #[test]
    fn selective_delivery_preserves_network_defaults_and_control_direction() {
        use adx_core::execution::{NetworkAction, NetworkPolicy, TrafficMode, TrafficPolicy};
        let mut spec = selective_spec();
        let mut config = Config::default();
        let mut ordinary = spec.clone();
        ordinary.access = None;
        assert!(effective_network(&ordinary, &config, &[])
            .unwrap()
            .is_none());
        config.env.insert(
            "ADX_RUNTIME_CONTROL_ADDRESS".into(),
            "http://10.88.0.1:19003".into(),
        );
        config
            .env
            .insert("ADX_RUNTIME_CONTROL_SECRET".into(), "test".into());
        let original = effective_network(&spec, &config, &[]).unwrap().unwrap();
        let traffic = original.traffic.as_ref().unwrap();
        assert_eq!(
            traffic.egress_default_action,
            proto::NetworkPolicyAction::Allow as i32
        );
        let selected: Vec<_> = traffic
            .rules
            .iter()
            .filter(|r| r.delivery == Some(proto::TrafficDelivery::Proxy as i32))
            .collect();
        assert_eq!(selected.len(), 1, "only the distinct HTTP endpoint");
        assert!(selected
            .iter()
            .all(|r| r.direction == proto::NetworkDirection::Egress as i32));
        assert!(selected
            .iter()
            .any(|r| r.priority == 1 && r.peer.as_ref().unwrap().domain == "model.test"));
        // Node-local ACL aliases are not a source of Access destinations.
        config
            .network_peer_aliases
            .insert("model.test".into(), "192.0.2.9/32".parse().unwrap());
        assert_eq!(
            effective_network(&spec, &config, &[]).unwrap().unwrap(),
            original
        );
        let control = traffic
            .rules
            .iter()
            .find(|r| r.priority == u32::MAX && r.peer.as_ref().unwrap().cidr == "10.88.0.1/32")
            .unwrap();
        assert_eq!(control.direction, proto::NetworkDirection::Egress as i32);
        assert_eq!(control.delivery, None);
        assert!(spec.execution.network.is_none());
        config.network_baseline = Some(crate::network_baseline::NetworkBaseline {
            policy: NetworkPolicy {
                traffic: Some(TrafficPolicy {
                    ingress_default_action: NetworkAction::Deny,
                    egress_default_action: NetworkAction::Deny,
                    rules: vec![],
                    mode: TrafficMode::Stateful,
                }),
                dns: None,
            },
            peer_aliases: Default::default(),
        });
        let restricted = effective_network(&spec, &config, &[])
            .unwrap()
            .unwrap()
            .traffic
            .unwrap();
        assert_eq!(
            restricted.egress_default_action,
            proto::NetworkPolicyAction::Deny as i32
        );
        assert!(restricted.rules.iter().all(|r| r.priority == u32::MAX));
        assert!(restricted.rules.iter().all(|r| r.delivery.is_none()));
        spec.runtime_class = "runc".into();
        assert_eq!(
            effective_network(&spec, &config, &[])
                .unwrap()
                .unwrap()
                .traffic
                .unwrap(),
            restricted
        );
    }

    #[test]
    fn selective_delivery_adds_deduplicated_cidr_selectors_under_default_allow() {
        use adx_core::execution::*;
        let mut spec = selective_spec();
        let mut config = Config::default();
        config.access_peer_cidrs.insert(
            "MODEL.TEST.".into(),
            vec![
                "192.0.2.10/32".parse().unwrap(),
                "192.0.2.15/24".parse().unwrap(),
                "192.0.2.10/32".parse().unwrap(),
            ],
        );

        // Ordinary sandboxes without Access receive no synthetic CIDR rules.
        let mut ordinary = spec.clone();
        ordinary.access = None;
        assert!(effective_network(&ordinary, &config, &[])
            .unwrap()
            .is_none());

        // Under default ALLOW, both GET model.test and POST MODEL.test share one
        // domain selector and one canonical CIDR selector per configured network.
        let policy = effective_network(&spec, &config, &[]).unwrap().unwrap();
        let traffic = policy.traffic.unwrap();
        assert_eq!(
            traffic.egress_default_action,
            proto::NetworkPolicyAction::Allow as i32
        );
        let selected: Vec<_> = traffic
            .rules
            .iter()
            .filter(|r| r.delivery == Some(proto::TrafficDelivery::Proxy as i32))
            .collect();
        assert_eq!(selected.len(), 3);
        assert!(selected.iter().all(|r| r.priority == 1
            && r.action == proto::NetworkPolicyAction::Allow as i32
            && r.direction == proto::NetworkDirection::Egress as i32
            && r.protocol == proto::NetworkProtocol::Tcp as i32
            && r.sandbox_port_range.is_none()
            && r.peer
                .as_ref()
                .and_then(|p| p.port_range.as_ref())
                .is_some_and(|range| range.first == 80 && range.last == 80)));
        assert_eq!(
            selected
                .iter()
                .map(|r| {
                    let peer = r.peer.as_ref().unwrap();
                    (peer.domain.as_str(), peer.cidr.as_str())
                })
                .collect::<Vec<_>>(),
            vec![
                ("model.test", ""),
                ("", "192.0.2.0/24"),
                ("", "192.0.2.10/32"),
            ]
        );
        assert!(spec.execution.network.is_none());

        // Under default ALLOW with an existing exact domain permit and explicit
        // DENY on one CIDR, decorate the domain permit and still add priority-1
        // CIDR selectors so explicit DENY continues to win ties/higher priority.
        spec.execution.network = Some(NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Allow,
                egress_default_action: NetworkAction::Allow,
                mode: TrafficMode::Stateful,
                rules: vec![
                    NetworkRule {
                        action: NetworkAction::Allow,
                        direction: NetworkDirection::Egress,
                        protocol: NetworkProtocol::Tcp,
                        peer: NetworkPeer {
                            domain: "model.test".into(),
                            port_range: Some(PortRange {
                                first: 80,
                                last: 80,
                            }),
                            ..Default::default()
                        },
                        environment_port: 0,
                        environment_port_range: None,
                        priority: 50,
                    },
                    NetworkRule {
                        action: NetworkAction::Deny,
                        direction: NetworkDirection::Egress,
                        protocol: NetworkProtocol::Tcp,
                        peer: NetworkPeer {
                            cidr: "192.0.2.10/32".into(),
                            port_range: Some(PortRange {
                                first: 80,
                                last: 80,
                            }),
                            ..Default::default()
                        },
                        environment_port: 0,
                        environment_port_range: None,
                        priority: 1,
                    },
                ],
            }),
            dns: None,
        });
        let mixed = effective_network(&spec, &config, &[]).unwrap().unwrap();
        let rules = mixed.traffic.unwrap().rules;
        assert_eq!(rules[0].priority, 50);
        assert_eq!(
            rules[0].delivery,
            Some(proto::TrafficDelivery::Proxy as i32)
        );
        assert_eq!(rules[1].action, proto::NetworkPolicyAction::Deny as i32);
        assert_eq!(rules[1].delivery, None);
        let cidr_proxies: Vec<_> = rules[2..]
            .iter()
            .filter(|r| r.delivery == Some(proto::TrafficDelivery::Proxy as i32))
            .map(|r| (r.priority, r.peer.as_ref().unwrap().cidr.as_str()))
            .collect();
        assert_eq!(
            cidr_proxies,
            vec![(1, "192.0.2.0/24"), (1, "192.0.2.10/32")]
        );
    }

    #[test]
    fn selective_delivery_decorates_configured_cidr_permits_without_weakening_default_deny() {
        use adx_core::execution::*;
        let mut spec = selective_spec();
        let mut config = Config::default();
        config.access_peer_cidrs.insert(
            "model.test".into(),
            vec![
                "192.0.2.10/32".parse().unwrap(),
                "192.0.2.11/32".parse().unwrap(),
            ],
        );
        let cidr_permit = |cidr: &str, priority: u32| NetworkRule {
            action: NetworkAction::Allow,
            direction: NetworkDirection::Egress,
            protocol: NetworkProtocol::Tcp,
            peer: NetworkPeer {
                cidr: cidr.into(),
                port_range: Some(PortRange {
                    first: 80,
                    last: 80,
                }),
                ..Default::default()
            },
            environment_port: 0,
            environment_port_range: None,
            priority,
        };
        let deny_policy = |rules| NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Deny,
                egress_default_action: NetworkAction::Deny,
                mode: TrafficMode::Stateful,
                rules,
            }),
            dns: Some(DnsPolicy {
                default_action: NetworkAction::Deny,
                rules: vec![],
            }),
        };

        // Empty default-DENY policy remains empty: no CIDR allowance is synthesized.
        spec.execution.network = Some(deny_policy(vec![]));
        let empty = effective_network(&spec, &config, &[]).unwrap().unwrap();
        assert!(empty
            .traffic
            .unwrap()
            .rules
            .iter()
            .all(|r| r.priority == u32::MAX && r.delivery.is_none()));

        // A single matching exact CIDR permit is decorated without inventing the second CIDR.
        let one_policy = deny_policy(vec![cidr_permit("192.0.2.10/32", 42)]);
        spec.execution.network = Some(one_policy.clone());
        let mut expected = environment_network_policy(&one_policy, &[], None, &config).unwrap();
        expected.traffic.as_mut().unwrap().rules[0].delivery =
            Some(proto::TrafficDelivery::Proxy as i32);
        assert_eq!(
            effective_network(&spec, &config, &[]).unwrap(),
            Some(expected)
        );

        // When all configured CIDRs are decorated, an unrelated CIDR permit stays DIRECT.
        let all_policy = deny_policy(vec![
            cidr_permit("192.0.2.10/32", 42),
            cidr_permit("192.0.2.11/32", 42),
            cidr_permit("198.51.100.20/32", 42),
        ]);
        spec.execution.network = Some(all_policy.clone());
        let mut expected = environment_network_policy(&all_policy, &[], None, &config).unwrap();
        expected.traffic.as_mut().unwrap().rules[0].delivery =
            Some(proto::TrafficDelivery::Proxy as i32);
        expected.traffic.as_mut().unwrap().rules[1].delivery =
            Some(proto::TrafficDelivery::Proxy as i32);
        assert_eq!(
            effective_network(&spec, &config, &[]).unwrap(),
            Some(expected)
        );

        // A single matching exact CIDR permit alongside an unrelated IP permit
        // keeps the matched CIDR proxied, leaves the unrelated permit DIRECT,
        // and grants nothing to the second configured CIDR.
        let partial_with_unrelated = deny_policy(vec![
            cidr_permit("192.0.2.10/32", 42),
            cidr_permit("198.51.100.20/32", 42),
        ]);
        spec.execution.network = Some(partial_with_unrelated.clone());
        let mut expected =
            environment_network_policy(&partial_with_unrelated, &[], None, &config).unwrap();
        expected.traffic.as_mut().unwrap().rules[0].delivery =
            Some(proto::TrafficDelivery::Proxy as i32);
        assert_eq!(
            effective_network(&spec, &config, &[]).unwrap(),
            Some(expected)
        );

        // Missing one configured CIDR alongside a broader subnet permit is rejected.
        spec.execution.network = Some(deny_policy(vec![
            cidr_permit("192.0.2.10/32", 42),
            cidr_permit("192.0.2.0/24", 42),
        ]));
        assert!(effective_network(&spec, &config, &[]).is_err());

        // A wildcard domain permit without an exact domain permit is still rejected.
        spec.execution.network = Some(deny_policy(vec![
            cidr_permit("192.0.2.10/32", 42),
            cidr_permit("192.0.2.11/32", 42),
            NetworkRule {
                action: NetworkAction::Allow,
                direction: NetworkDirection::Egress,
                protocol: NetworkProtocol::Tcp,
                peer: NetworkPeer {
                    domain: "*.test".into(),
                    port_range: Some(PortRange {
                        first: 80,
                        last: 80,
                    }),
                    ..Default::default()
                },
                environment_port: 0,
                environment_port_range: None,
                priority: 42,
            },
        ]));
        assert!(effective_network(&spec, &config, &[]).is_err());

        // Invalid access_peer_cidrs fails validation even before emitting rules.
        config
            .access_peer_cidrs
            .insert("*.invalid".into(), vec!["192.0.2.10/32".parse().unwrap()]);
        spec.execution.network = Some(deny_policy(vec![]));
        assert!(effective_network(&spec, &config, &[]).is_err());
    }

    #[test]
    fn selective_delivery_rejects_cidr_selectors_conflicting_with_runtime_control() {
        use adx_core::execution::*;
        let mut config = Config::default();
        config.env.insert(
            "ADX_RUNTIME_CONTROL_ADDRESS".into(),
            "http://10.88.0.1:19003".into(),
        );
        config
            .env
            .insert("ADX_RUNTIME_CONTROL_SECRET".into(), "test".into());
        config
            .access_peer_cidrs
            .insert("model.test".into(), vec!["10.88.0.0/24".parse().unwrap()]);

        let access_on_port = |port: u16| {
            let mut spec = selective_spec();
            spec.access = Some(
                serde_json::from_value(serde_json::json!({
                    "inlinePolicy": {
                        "rules": [
                            {"match": {"host": "model.test", "port": port, "method": "POST"}}
                        ]
                    }
                }))
                .unwrap(),
            );
            spec
        };

        // Under default ALLOW, a containing subnet on the runtime-control port is rejected.
        let conflict = access_on_port(19003);
        let error = effective_network(&conflict, &config, &[]).unwrap_err();
        assert!(error.to_string().contains("runtime control"), "{error}");

        // Under default DENY, marking a matching CIDR permit on the control port is also rejected.
        let mut deny_conflict = access_on_port(19003);
        deny_conflict.execution.network = Some(NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Deny,
                egress_default_action: NetworkAction::Deny,
                mode: TrafficMode::Stateful,
                rules: vec![NetworkRule {
                    action: NetworkAction::Allow,
                    direction: NetworkDirection::Egress,
                    protocol: NetworkProtocol::Tcp,
                    peer: NetworkPeer {
                        cidr: "10.88.0.0/24".into(),
                        port_range: Some(PortRange {
                            first: 19003,
                            last: 19003,
                        }),
                        ..Default::default()
                    },
                    environment_port: 0,
                    environment_port_range: None,
                    priority: 42,
                }],
            }),
            dns: None,
        });
        let error = effective_network(&deny_conflict, &config, &[]).unwrap_err();
        assert!(error.to_string().contains("runtime control"), "{error}");

        // The same subnet on a different port does not conflict with runtime control.
        let safe = access_on_port(8080);
        let translated = effective_network(&safe, &config, &[]).unwrap().unwrap();
        let rules = translated.traffic.unwrap().rules;
        assert!(rules.iter().any(|rule| {
            rule.delivery == Some(proto::TrafficDelivery::Proxy as i32)
                && rule.peer.as_ref().is_some_and(|peer| {
                    peer.cidr == "10.88.0.0/24"
                        && peer
                            .port_range
                            .as_ref()
                            .is_some_and(|range| range.first == 8080 && range.last == 8080)
                })
        }));
    }

    #[test]
    fn field_four_is_the_environment_ip() {
        let decoded = proto::StartResponse::decode(&b"\x22\x0810.0.0.2"[..]).unwrap();
        assert_eq!(decoded.sandbox_ip, "10.0.0.2");
        assert_eq!(
            proto::StartResponse::decode(&b""[..]).unwrap().sandbox_ip,
            ""
        );
    }

    #[test]
    fn default_local_rootfs_keeps_explicit_workload_without_image_injection() {
        let profile: adx_core::runtime_profile::RuntimeProfile =
            serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc","type":"local","path":"/opt/adx/runtime.img"},
                "bootstrap":{"type":"erofs","root":"/opt/adx/runtime.img",
                    "target":"/__adx","entrypoint":["/__adx/usr/local/bin/adx-execd"]}
            }))
            .unwrap();
        let process = adx_core::execution::WorkloadProcess {
            commands: Some(vec![vec![
                "/opt/python/bin/python".into(),
                "-m".into(),
                "agentserver".into(),
            ]]),
            cwd: Some("/home/agentos".into()),
            ..Default::default()
        };
        let spec = EnvironmentSpec {
            id: "local-workload".into(),
            tenant_id: "tenant".into(),
            image: String::new(),
            runtime_class: "runsc".into(),
            runtime_profile: Some(profile.clone()),
            access: None,
            policy_access: None,
            run_policy: None,
            envd: None,
            compatibility: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            scheduling: Default::default(),
            resources: adx_core::Resources {
                cpu_millis: 1000,
                memory_bytes: 512 * 1024 * 1024,
                disk_bytes: 0,
            },
            priority: 0,
            execution: adx_core::execution::ExecutionOptions {
                process: Some(process.clone()),
                ..Default::default()
            },
        };
        let request = start_request(
            (&spec).into(),
            "local-workload-1",
            1,
            &[],
            &Config {
                runtime_profile: Some(profile),
                ..Config::default()
            },
        )
        .unwrap();
        assert_eq!(request.runtime, "runsc");
        assert_eq!(
            request.rootfs.unwrap().source,
            Some(proto::rootfs_config::Source::Path(
                "/opt/adx/runtime.img".into()
            ))
        );
        assert!(request.inject_entrypoint.is_empty());
        assert!(!request.envs.contains_key("ADX_IMAGE_PROCESS_CONFIG"));
        assert_eq!(
            serde_json::from_str::<adx_core::execution::WorkloadProcess>(
                &request.envs[adx_core::execution::WORKLOAD_PROCESS_ENV]
            )
            .unwrap(),
            process
        );
    }

    #[test]
    fn deployment_envd_payload_is_enabled_without_compatibility_identity() {
        let profile: adx_core::runtime_profile::RuntimeProfile = serde_json::from_value(serde_json::json!({
            "rootfs":{"runtime_class":"runc","type":"local","path":"/opt/adx/runtime.img","readonly":false},
            "bootstrap":{"type":"erofs","root":"/opt/adx/runtime.img","target":"/__adx","entrypoint":["/__adx/usr/local/bin/adx-execd"]},
            "env":{"ADX_ENVD_PATH":"/usr/local/bin/envd","ADX_ENVD_SHA256":"a".repeat(64),"ADX_ENVD_DEFAULT_USER":"user","ADX_ENVD_DEFAULT_WORKDIR":"/home/user","ADX_ENVD_FREEZE_ON_CHECKPOINT":"false"}
        })).unwrap();
        let mut spec = EnvironmentSpec {
            run_policy: None,
            envd: None,
            compatibility: None,
            runtime_profile: Some(profile.clone()),
            access: None,
            policy_access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: [
                ("ADX_ENVD_FREEZE_ON_CHECKPOINT".into(), "true".into()),
                ("ADX_ENVD_PATH".into(), "/untrusted/envd".into()),
                ("ADX_ENVD_VERSION".into(), "untrusted".into()),
                ("ADX_ENVD_ACCESS_TOKEN".into(), "untrusted".into()),
            ]
            .into(),
            scheduling: Default::default(),
            id: "compat-switch".into(),
            tenant_id: "tenant".into(),
            image: String::new(),
            runtime_class: "runc".into(),
            resources: adx_core::Resources {
                cpu_millis: 1000,
                memory_bytes: 512 * 1024 * 1024,
                disk_bytes: 0,
            },
            priority: 0,
            execution: Default::default(),
        };
        let config = Config {
            runtime_profile: Some(profile),
            ..Config::default()
        };
        let native = start_request((&spec).into(), "compat-switch-1", 1, &[], &config).unwrap();
        assert!(!native.envs.contains_key("ADX_ENVD_PATH"));
        assert!(!native.envs.contains_key("ADX_ENVD_ACCESS_TOKEN"));
        assert!(!native.envs.contains_key("ADX_ENVD_FREEZE_ON_CHECKPOINT"));
        assert!(!native.envs.contains_key("ADX_ENVD_VERSION"));
        spec.envd = Some(adx_core::envd::EnvdServiceConfig {
            version: "0.9.0".into(),
            access_token: Some("t".repeat(32)),
            gateway_auth: false,
            ingress_sources: Vec::new(),
        });
        let compatible = start_request((&spec).into(), "compat-switch-2", 2, &[], &config).unwrap();
        assert_eq!(compatible.envs["ADX_ENVD_PATH"], "/usr/local/bin/envd");
        assert_eq!(compatible.envs["ADX_ENVD_VERSION"], "0.9.0");
        assert!(spec.compatibility.is_none());
        assert_eq!(compatible.envs["ADX_ENVD_ACCESS_TOKEN"], "t".repeat(32));
        assert_eq!(compatible.envs["ADX_ENVD_FREEZE_ON_CHECKPOINT"], "false");
        assert!(!compatible.envs.contains_key("ADX_ENVD_GATEWAY_AUTH"));
        spec.runtime_profile = None;
        assert!(start_request(
            (&spec).into(),
            "missing-profile-1",
            1,
            &[],
            &Config::default()
        )
        .is_err());
        let directory = tempfile::tempdir().unwrap();
        let mut profile = config.runtime_profile.unwrap();
        profile.rootfs.path = directory.path().join("root.img").to_string_lossy().into();
        profile.bootstrap.root = profile.rootfs.path.clone();
        std::fs::write(&profile.rootfs.path, b"first").unwrap();
        let first = rootfs_identity(Some(&profile)).unwrap().unwrap();
        std::fs::write(&profile.rootfs.path, b"second").unwrap();
        assert_ne!(first, rootfs_identity(Some(&profile)).unwrap().unwrap());
    }

    #[test]
    fn protected_ingress_is_generic_and_cannot_be_overridden_by_published_ports() {
        use adx_core::execution::{
            NetworkAction, NetworkDirection, NetworkPeer, NetworkPolicy, NetworkProtocol,
            NetworkRule, TrafficMode, TrafficPolicy,
        };
        let protected = vec![NetworkRule {
            action: NetworkAction::Deny,
            direction: NetworkDirection::Ingress,
            protocol: NetworkProtocol::Tcp,
            peer: NetworkPeer::default(),
            environment_port: 8081,
            environment_port_range: None,
            priority: 10,
        }];
        let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"private-service", "tenant_id":"tenant", "runtime_class":"runsc",
            "image":"image", "priority":0,
            "resources":{"cpu_millis":1000,"memory_bytes":1024,"disk_bytes":0},
        }))
        .unwrap();
        spec.execution.protected_ingress = protected.clone();
        spec.execution.network = Some(NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Allow,
                egress_default_action: NetworkAction::Allow,
                rules: protected,
                mode: TrafficMode::Stateful,
            }),
            dns: None,
        });
        assert!(validate_protected_ingress(&spec).is_ok());
        spec.execution.ports.push(8081);
        assert!(validate_protected_ingress(&spec).is_err());
        spec.execution.ports.clear();
        spec.runtime_class = "runc".into();
        assert!(validate_protected_ingress(&spec).is_err());
        spec.runtime_class = "runsc".into();
        spec.execution
            .network
            .as_mut()
            .unwrap()
            .traffic
            .as_mut()
            .unwrap()
            .rules[0]
            .action = NetworkAction::Allow;
        assert!(validate_protected_ingress(&spec).is_err());
        spec.execution.network = None;
        assert!(validate_protected_ingress(&spec).is_err());
    }

    #[test]
    fn request_preserves_execution_identity_image_and_resource_units() {
        let spec = EnvironmentSpec {
            run_policy: None,
            envd: None,
            compatibility: None,
            runtime_profile: None,
            access: None,
            policy_access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: [
                ("USER_VALUE".into(), "preserved".into()),
                ("ADX_ENVIRONMENT_ID".into(), "spoofed-by-spec".into()),
                ("ADX_RESTORE_ORIGIN".into(), "spoofed-origin".into()),
            ]
            .into(),
            scheduling: Default::default(),
            id: "i".into(),
            tenant_id: "t".into(),
            image: "image:tag".into(),
            runtime_class: "runsc".into(),
            resources: adx_core::Resources {
                cpu_millis: 1500,
                memory_bytes: 2 * 1024 * 1024 * 1024,
                disk_bytes: 5 * 1024 * 1024 * 1024,
            },
            priority: 0,
            execution: Default::default(),
        };
        let default_request =
            start_request((&spec).into(), "i-7", 7, &[], &Config::default()).unwrap();
        assert!(!default_request.envs.contains_key("EXECD_HTTP_ONLY"));
        assert!(
            default_request.ports.is_empty(),
            "ADX forwarding must not publish host DNAT ports"
        );
        assert_eq!(default_request.envs["EXECD_HTTP_PORT"], "50090");
        let config = Config {
            env: HashMap::from([
                ("ADX_ENVIRONMENT_ID".into(), "spoofed".into()),
                ("USER_ENV".into(), "kept".into()),
            ]),
            ..Config::default()
        };
        let request = start_request((&spec).into(), "i-7", 7, &[], &config).unwrap();
        assert!(!request.envs.contains_key("ADX_RESTORE_ORIGIN"));
        assert_eq!(request.envs["ADX_ENVIRONMENT_ID"], "i");
        assert_eq!(request.envs["ADX_RUNTIME_ID"], "i-7");
        assert_eq!(request.envs["ADX_OWNERSHIP_GENERATION"], "7");
        assert_eq!(request.envs["USER_ENV"], "kept");
        assert_eq!(request.envs["USER_VALUE"], "preserved");
        assert!(start_request((&spec).into(), "i-7", 0, &[], &config).is_err());
        let deployment_default = Config {
            env: HashMap::from([("ADX_TUNNEL_HTTP_TIMEOUT".into(), "900".into())]),
            ..Config::default()
        };
        let mut tunneled = spec.clone();
        tunneled.execution.tunnel_http_port = Some(8766);
        let inherited =
            start_request((&tunneled).into(), "i-7", 7, &[], &deployment_default).unwrap();
        assert_eq!(inherited.envs["ADX_TUNNEL_HTTP_TIMEOUT"], "900");
        tunneled.execution.tunnel_http_timeout_seconds = Some(3600);
        let explicit =
            start_request((&tunneled).into(), "i-7", 7, &[], &deployment_default).unwrap();
        assert_eq!(explicit.envs["ADX_TUNNEL_HTTP_TIMEOUT"], "3600");
        tunneled.execution.tunnel_max_inflight = Some(32);
        let explicit =
            start_request((&tunneled).into(), "i-7", 7, &[], &deployment_default).unwrap();
        assert_eq!(explicit.envs["ADX_TUNNEL_MAX_INFLIGHT"], "32");
        tunneled.execution.tunnel_max_inflight = Some(65);
        assert!(start_request((&tunneled).into(), "i-7", 7, &[], &deployment_default).is_err());
        tunneled.execution.tunnel_max_inflight = Some(32);
        tunneled.execution.tunnel_http_timeout_seconds = Some(0);
        assert!(start_request((&tunneled).into(), "i-7", 7, &[], &deployment_default).is_err());
        assert!(request.sandbox_id.is_empty());
        assert_eq!(request.labels["adx.runtime_id"], "i-7");
        assert_eq!(request.labels["adx.generation"], "7");
        assert_eq!(request.metric_labels["environment_id"], "i");
        assert_eq!(request.metric_labels["runtime_id"], "i-7");
        assert_eq!(request.metric_labels["tenantid"], "t");
        assert_eq!(request.runtime, "runsc");
        assert_eq!(request.resources["CPU"], 1500.0);
        assert_eq!(request.resources["Memory"], 2048.0);
        assert_eq!(request.writable_layer_limit_bytes, 5 * 1024 * 1024 * 1024);
        assert_eq!(
            request.rootfs.unwrap().source,
            Some(proto::rootfs_config::Source::ImageUrl("image:tag".into()))
        );
    }

    #[test]
    fn node_peer_aliases_preserve_requested_access_without_a_ceiling() {
        use adx_core::execution::{
            DnsPolicy, NetworkAction, NetworkDirection, NetworkPeer, NetworkPolicy,
            NetworkProtocol, NetworkRule, TrafficMode, TrafficPolicy,
        };
        let policy = NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Deny,
                egress_default_action: NetworkAction::Deny,
                mode: TrafficMode::Stateful,
                rules: vec![
                    NetworkRule {
                        action: NetworkAction::Allow,
                        direction: NetworkDirection::Egress,
                        protocol: NetworkProtocol::Tcp,
                        peer: NetworkPeer {
                            domain: "ingress.node.invalid".into(),
                            port: 8080,
                            ..Default::default()
                        },
                        environment_port: 0,
                        environment_port_range: None,
                        priority: 300,
                    },
                    NetworkRule {
                        action: NetworkAction::Allow,
                        direction: NetworkDirection::Egress,
                        protocol: NetworkProtocol::Tcp,
                        peer: NetworkPeer {
                            domain: "model.example".into(),
                            port: 18046,
                            ..Default::default()
                        },
                        environment_port: 0,
                        environment_port_range: None,
                        priority: 300,
                    },
                ],
            }),
            dns: Some(DnsPolicy {
                default_action: NetworkAction::Deny,
                rules: Vec::new(),
            }),
        };
        for bridge in ["10.88.4.1/32", "10.99.0.1/32"] {
            let config = Config {
                network_peer_aliases: BTreeMap::from([(
                    "ingress.node.invalid".into(),
                    bridge.parse().unwrap(),
                )]),
                platform_ingress_sources: Some(vec![bridge.parse().unwrap()]),
                ..Default::default()
            };
            // Creation and policy updates share this translation; replay on a new
            // node must use that node's address without changing the stored spec.
            let translated = environment_network_policy(&policy, &[18092], None, &config).unwrap();
            let traffic = translated.traffic.unwrap();
            assert_eq!(
                traffic.egress_default_action,
                proto::NetworkPolicyAction::Deny as i32
            );
            assert_eq!(
                traffic.ingress_default_action,
                proto::NetworkPolicyAction::Deny as i32
            );
            let ingress = traffic.rules[0].peer.as_ref().unwrap();
            assert_eq!(ingress.cidr, bridge);
            assert!(ingress.domain.is_empty());
            assert_eq!(ingress.port, 8080);
            let model = traffic.rules[1].peer.as_ref().unwrap();
            assert_eq!(model.domain, "model.example");
            assert_eq!(model.port, 18046);
            assert_eq!(traffic.rules[1].priority, 300);
            assert_eq!(
                translated.dns.unwrap().default_action,
                proto::NetworkPolicyAction::Deny as i32
            );
            let platform_rules = &traffic.rules[2..];
            assert_eq!(platform_rules.len(), 2);
            assert_eq!(
                platform_rules[0].direction,
                proto::NetworkDirection::Both as i32
            );
            assert_eq!(
                platform_rules[0].sandbox_port_range.as_ref().unwrap().first,
                50090
            );
            assert_eq!(
                platform_rules[1].direction,
                proto::NetworkDirection::Ingress as i32
            );
            assert_eq!(
                platform_rules[1].sandbox_port_range.as_ref().unwrap().first,
                18092
            );
            for rule in platform_rules {
                assert_eq!(rule.peer.as_ref().unwrap().cidr, bridge);
                assert_eq!(rule.protocol, proto::NetworkProtocol::Tcp as i32);
            }
            assert!(optional_network_policy(None, &[], None, &config)
                .unwrap()
                .is_none());
            let mut malformed = policy.clone();
            malformed.traffic.as_mut().unwrap().rules[0].peer.cidr = "192.0.2.0/24".into();
            assert!(environment_network_policy(&malformed, &[], None, &config).is_err());
        }
        assert_eq!(
            policy.traffic.unwrap().rules[0].peer.domain,
            "ingress.node.invalid"
        );
    }

    #[test]
    fn source_bounded_workload_ports_do_not_allow_outbound_source_port_bypass() {
        use adx_core::execution::{NetworkAction, NetworkPolicy, TrafficMode, TrafficPolicy};
        let mut policy = NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Deny,
                egress_default_action: NetworkAction::Deny,
                rules: Vec::new(),
                mode: TrafficMode::Stateful,
            }),
            dns: None,
        };
        let config = Config {
            platform_ingress_sources: Some(vec!["10.88.4.1/32".parse().unwrap()]),
            ..Default::default()
        };
        let translated =
            environment_network_policy(&policy, &[18092], Some(8766), &config).unwrap();
        let rules = translated.traffic.unwrap().rules;
        assert_eq!(rules.len(), 3);
        let expected = [
            (50090, proto::NetworkDirection::Both),
            (18092, proto::NetworkDirection::Ingress),
            (8765, proto::NetworkDirection::Ingress),
        ];
        for (rule, (port, direction)) in rules.iter().zip(expected) {
            assert_eq!(rule.direction, direction as i32);
            assert_eq!(rule.peer.as_ref().unwrap().cidr, "10.88.4.1/32");
            assert_eq!(rule.protocol, proto::NetworkProtocol::Tcp as i32);
            let range = rule.sandbox_port_range.as_ref().unwrap();
            assert_eq!((range.first, range.last), (port, port));
        }
        policy.traffic.as_mut().unwrap().mode = TrafficMode::Stateless;
        assert!(environment_network_policy(&policy, &[], None, &config).is_err());
        assert!(environment_network_policy(&policy, &[], None, &Config::default()).is_ok());
    }
    #[test]
    fn runtime_control_credentials_are_scoped_and_host_secret_is_not_injected() {
        let mut spec = EnvironmentSpec {
            run_policy: None,
            envd: None,
            compatibility: None,
            id: "i".into(),
            tenant_id: "t".into(),
            image: "image".into(),
            runtime_class: "runsc".into(),
            resources: adx_core::Resources {
                cpu_millis: 100,
                memory_bytes: 1024,
                disk_bytes: 1024,
            },
            runtime_profile: None,
            access: None,
            policy_access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            scheduling: Default::default(),
            priority: 0,
            execution: Default::default(),
        };
        spec.env.insert(
            "ADX_RUNTIME_CONTROL_ADDRESS".into(),
            "http://attacker:1".into(),
        );
        spec.env
            .insert("ADX_RUNTIME_CONTROL_SECRET".into(), "user-secret".into());
        spec.env
            .insert("ADX_RUNTIME_CONTROL_TOKEN".into(), "user-token".into());
        let request = start_request((&spec).into(), "i-7", 7, &[], &Config::default()).unwrap();
        assert!(!request.envs.contains_key("ADX_RUNTIME_CONTROL_ADDRESS"));
        assert!(!request.envs.contains_key("ADX_RUNTIME_CONTROL_TOKEN"));
        assert!(!request.envs.contains_key("ADX_RUNTIME_CONTROL_SECRET"));
        let config = Config {
            env: HashMap::from([(
                "ADX_RUNTIME_CONTROL_ADDRESS".into(),
                "http://node:19003".into(),
            )]),
            ..Config::default()
        };
        assert!(start_request((&spec).into(), "i-7", 7, &[], &config).is_err());
        let token = "af".repeat(32);
        let launch = crate::RuntimeLaunch {
            spec: &spec,
            control_token: Some(&token),
        };
        let request = start_request(launch, "i-7", 7, &[], &config).unwrap();
        assert_eq!(
            request.envs["ADX_RUNTIME_CONTROL_ADDRESS"],
            "http://node:19003"
        );
        assert_eq!(request.envs["ADX_RUNTIME_CONTROL_TOKEN"], token);
        assert!(!request.envs.contains_key("ADX_RUNTIME_CONTROL_SECRET"));
    }
    #[test]
    fn workload_probe_configuration_is_node_owned_and_preserves_init_budget() {
        let workload = EnvironmentSpec {
            run_policy: None,
            envd: None,
            compatibility: None,
            execution: adx_core::execution::ExecutionOptions {
                inherit_entrypoint: true,
                rootfs: Some(adx_core::execution::Rootfs {
                    readonly: false,
                    source: adx_core::execution::StorageSource::Image("server".into()),
                }),
                init_timeout_seconds: 120,
                readiness_probe: Some(adx_core::probes::ProbeSpec {
                    action: adx_core::probes::ProbeAction::TcpSocket { port: 8080 },
                    initial_delay_seconds: 0,
                    period_seconds: 2,
                    timeout_seconds: 1,
                    failure_threshold: 1,
                }),
                ..Default::default()
            },
            id: "i".into(),
            tenant_id: "t".into(),
            image: "image".into(),
            runtime_class: "runsc".into(),
            resources: adx_core::Resources {
                cpu_millis: 100,
                memory_bytes: 1024,
                disk_bytes: 1024,
            },
            runtime_profile: None,
            access: None,
            policy_access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            scheduling: Default::default(),
            priority: 0,
        };
        let mut config = Config::default();
        config
            .env
            .insert(adx_core::probes::CONFIG_ENV.into(), "spoofed".into());
        let request = start_request((&workload).into(), "i-7", 7, &[], &config).unwrap();
        let probes: adx_core::probes::ProbeConfig =
            serde_json::from_str(&request.envs[adx_core::probes::CONFIG_ENV]).unwrap();
        assert_eq!(probes.init_timeout_seconds, 120);
        assert_eq!(probes.readiness, workload.execution.readiness_probe);
        let mut plain = workload;
        plain.execution.readiness_probe = None;
        let without_probes = start_request((&plain).into(), "i-8", 8, &[], &config).unwrap();
        assert!(!without_probes
            .envs
            .contains_key(adx_core::probes::CONFIG_ENV));
    }

    // --- Egress CA provisioning on access-managed sandboxd starts ---

    fn spec_for_start_request() -> adx_core::EnvironmentSpec {
        serde_json::from_value(serde_json::json!({
            "id":"env-eg","tenant_id":"tenant","runtime_class":"runsc","image":"image",
            "priority":0,
            "resources":{"cpu_millis":1000,"memory_bytes":1024,"disk_bytes":0}
        }))
        .unwrap()
    }

    fn managed_spec() -> adx_core::EnvironmentSpec {
        let mut spec = spec_for_start_request();
        spec.policy_access = Some(Default::default());
        spec
    }

    fn tls_node_config(java_truststore: bool) -> Config {
        Config {
            egress_ca_distribution: Some(EgressCaDistribution::new(
                PathBuf::from("/work/egress-ca"),
                java_truststore,
            )),
            ..Config::default()
        }
    }

    fn environment_bind(target: &str) -> adx_core::execution::Mount {
        adx_core::execution::Mount {
            kind: "bind".into(),
            target: target.into(),
            options: vec!["ro".into()],
            source: adx_core::execution::StorageSource::Local("/srv/workspace".into()).into(),
            create_if_missing: false,
            create_options: None,
        }
    }

    const TRUST_GUIDE_KEYS: [&str; 6] = [
        "SSL_CERT_FILE",
        "REQUESTS_CA_BUNDLE",
        "NODE_EXTRA_CA_CERTS",
        "JAVA_TOOL_OPTIONS",
        "JDK_JAVA_OPTIONS",
        "_JAVA_OPTIONS",
    ];
    const JAVA_GUIDE: &str = "-Djavax.net.ssl.trustStore=/etc/adx/egress-truststore.p12 \
                              -Djavax.net.ssl.trustStoreType=PKCS12 \
                              -Djavax.net.ssl.trustStorePassword=changeit";

    fn assert_no_ca_material(request: &proto::StartRequest) {
        assert!(
            !request
                .mounts
                .iter()
                .any(|mount| mount.target == adx_core::egress_ca::SANDBOX_CA_DIR),
            "no CA mount: {:?}",
            request.mounts
        );
        for key in TRUST_GUIDE_KEYS {
            assert!(
                !request.envs.contains_key(key),
                "{key} must not be injected"
            );
        }
    }

    #[test]
    fn a_start_mounts_the_ca_distribution_and_sets_the_guide_variables() {
        let request = start_request(
            (&managed_spec()).into(),
            "rt-ca",
            1,
            &[],
            &tls_node_config(false),
        )
        .unwrap();
        let mount = request
            .mounts
            .iter()
            .find(|mount| mount.target == adx_core::egress_ca::SANDBOX_CA_DIR)
            .expect("an access-managed start on the node mounts the CA distribution");
        assert_eq!(mount.r#type, "bind");
        assert_eq!(mount.options, vec!["ro".to_string(), "rbind".to_string()]);
        assert!(matches!(
            &mount.source,
            Some(proto::mount::Source::HostPath(path)) if path == "/work/egress-ca"
        ));
        let certificate = "/etc/adx/egress-ca.crt";
        for key in ["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"] {
            assert_eq!(
                request.envs.get(key).map(String::as_str),
                Some(certificate),
                "{key}"
            );
        }
        assert!(
            !request.envs.contains_key("JAVA_TOOL_OPTIONS"),
            "no Java guide without a published trust store"
        );
    }

    #[test]
    fn java_guide_is_injected_only_with_a_published_truststore() {
        let request = start_request(
            (&managed_spec()).into(),
            "rt-java",
            1,
            &[],
            &tls_node_config(true),
        )
        .unwrap();
        assert_eq!(
            request.envs.get("JAVA_TOOL_OPTIONS").map(String::as_str),
            Some(JAVA_GUIDE)
        );
        for key in ["JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"] {
            assert!(
                !request.envs.contains_key(key),
                "{key} is not created for an environment that does not use it"
            );
        }
    }

    #[test]
    fn java_guide_is_appended_to_the_other_jvm_options_variables_the_environment_sets() {
        let business = "-Xmx128m -Djavax.net.ssl.trustStore=/workspace/team.p12";
        let mut spec = managed_spec();
        for key in ["JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"] {
            spec.env.insert(key.into(), business.into());
        }
        let request = start_request(
            (&spec).into(),
            "rt-java-multi",
            1,
            &[],
            &tls_node_config(true),
        )
        .unwrap();
        let expected = format!("{business} {JAVA_GUIDE}");
        for key in ["JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"] {
            assert_eq!(
                request.envs.get(key).map(String::as_str),
                Some(expected.as_str()),
                "{key}"
            );
        }
    }

    #[test]
    fn a_start_is_provisioned_for_inline_and_policy_access_managed_environments() {
        let request = start_request(
            (&managed_spec()).into(),
            "rt-inline",
            1,
            &[],
            &tls_node_config(true),
        )
        .unwrap();
        assert!(
            request
                .mounts
                .iter()
                .any(|mount| mount.target == adx_core::egress_ca::SANDBOX_CA_DIR),
            "the CA distribution is mounted"
        );
        assert_eq!(
            request.envs.get("JAVA_TOOL_OPTIONS").map(String::as_str),
            Some(JAVA_GUIDE)
        );
        assert_eq!(
            request.envs.get("SSL_CERT_FILE").map(String::as_str),
            Some("/etc/adx/egress-ca.crt")
        );
        let inline = selective_spec();
        let request = start_request(
            (&inline).into(),
            "rt-inline-only",
            1,
            &[],
            &tls_node_config(false),
        )
        .unwrap();
        assert!(
            request
                .mounts
                .iter()
                .any(|mount| mount.target == adx_core::egress_ca::SANDBOX_CA_DIR),
            "the CA distribution is mounted"
        );
    }

    #[test]
    fn a_start_without_access_is_not_provisioned() {
        let request = start_request(
            (&spec_for_start_request()).into(),
            "rt-unmanaged",
            1,
            &[],
            &tls_node_config(true),
        )
        .unwrap();
        assert_no_ca_material(&request);
    }

    #[test]
    fn a_node_whose_data_plane_publishes_no_ca_material_injects_nothing() {
        let request = start_request(
            (&managed_spec()).into(),
            "rt-no-tls",
            1,
            &[],
            &Config::default(),
        )
        .unwrap();
        assert_no_ca_material(&request);
    }

    #[test]
    fn guide_variables_replace_values_from_the_environment_and_the_deployment() {
        let mut spec = managed_spec();
        for key in ["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"] {
            spec.env.insert(key.into(), "/workspace/team-ca.pem".into());
        }
        spec.env.insert("TEAM_SETTING".into(), "kept".into());
        let mut config = tls_node_config(false);
        config
            .env
            .insert("REQUESTS_CA_BUNDLE".into(), "/etc/node-bundle.pem".into());
        let request = start_request((&spec).into(), "rt-user", 1, &[], &config).unwrap();
        for key in ["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"] {
            assert_eq!(
                request.envs.get(key).map(String::as_str),
                Some("/etc/adx/egress-ca.crt"),
                "{key} carries the platform value whatever the environment or the deployment set"
            );
        }
        assert_eq!(
            request.envs.get("TEAM_SETTING").map(String::as_str),
            Some("kept"),
            "variables unrelated to trust are not touched"
        );
    }

    #[test]
    fn java_guide_appends_the_truststore_options_to_the_environment_value() {
        let business = "-Xmx256m -Djavax.net.ssl.trustStore=/workspace/team.p12";
        let mut spec = managed_spec();
        spec.env.insert("JAVA_TOOL_OPTIONS".into(), business.into());
        let request = start_request(
            (&spec).into(),
            "rt-java-user",
            1,
            &[],
            &tls_node_config(true),
        )
        .unwrap();
        let expected = format!("{business} {JAVA_GUIDE}");
        assert_eq!(
            request.envs.get("JAVA_TOOL_OPTIONS").map(String::as_str),
            Some(expected.as_str())
        );
    }

    #[test]
    fn java_guide_stands_alone_for_an_empty_environment_value() {
        for blank in ["", "   "] {
            let mut spec = managed_spec();
            spec.env.insert("JAVA_TOOL_OPTIONS".into(), blank.into());
            let request = start_request(
                (&spec).into(),
                "rt-java-blank",
                1,
                &[],
                &tls_node_config(true),
            )
            .unwrap();
            assert_eq!(
                request.envs.get("JAVA_TOOL_OPTIONS").map(String::as_str),
                Some(JAVA_GUIDE),
                "{blank:?}"
            );
        }
    }

    #[test]
    fn ca_mount_follows_environment_mounts_and_rejects_overlapping_targets() {
        let mut spec = managed_spec();
        spec.execution.mounts = vec![environment_bind("/srv/workspace")];
        let request =
            start_request((&spec).into(), "rt-mounts", 1, &[], &tls_node_config(false)).unwrap();
        let targets: Vec<&str> = request
            .mounts
            .iter()
            .map(|mount| mount.target.as_str())
            .collect();
        assert_eq!(
            targets,
            vec!["/srv/workspace", "/etc/adx"],
            "the CA mount comes last, so no environment mount can shadow it"
        );

        for target in ["/etc/adx", "/etc/adx/workspace", "/etc"] {
            let mut spec = managed_spec();
            spec.execution.mounts = vec![environment_bind(target)];
            let error = start_request(
                (&spec).into(),
                "rt-overlap",
                1,
                &[],
                &tls_node_config(false),
            )
            .expect_err("a mount overlapping the CA mount point is rejected");
            assert!(error.to_string().contains("Egress CA"), "{target}: {error}");
        }
    }

    #[test]
    fn ca_injection_is_confined_to_sandboxd_starts() {
        let request = build_start_request(
            (&managed_spec()).into(),
            "rt-jx",
            1,
            &[],
            &tls_node_config(false),
            false,
            &[],
        )
        .unwrap();
        assert_no_ca_material(&request);
    }

    #[test]
    fn empty_policy_targets_fail_closed_with_an_egress_default_deny() {
        use adx_core::execution::{NetworkAction, NetworkPolicy, TrafficMode, TrafficPolicy};
        let mut spec = spec_for_start_request();
        spec.policy_access = Some(Default::default());
        let baseline = crate::network_baseline::NetworkBaseline {
            policy: NetworkPolicy {
                traffic: Some(TrafficPolicy {
                    ingress_default_action: NetworkAction::Deny,
                    egress_default_action: NetworkAction::Deny,
                    rules: Vec::new(),
                    mode: TrafficMode::Stateful,
                }),
                dns: None,
            },
            peer_aliases: Default::default(),
        };
        for network_baseline in [None, Some(baseline)] {
            let config = Config {
                network_baseline,
                ..Config::default()
            };
            let policy = effective_network(&spec, &config, &[])
                .unwrap()
                .expect("managed policy is materialized");
            assert_eq!(
                policy.traffic.unwrap().egress_default_action,
                proto::NetworkPolicyAction::Deny as i32
            );
        }
    }

    #[test]
    fn ca_mount_conflict_survives_equivalent_path_spellings() {
        for target in ["/etc/adx/", "/etc//adx", "/etc/./adx"] {
            let mut spec = managed_spec();
            spec.execution.mounts = vec![environment_bind(target)];
            assert!(
                start_request(
                    (&spec).into(),
                    "rt-spelling",
                    1,
                    &[],
                    &tls_node_config(false)
                )
                .is_err(),
                "{target} is the CA mount point"
            );
        }
        let mut spec = managed_spec();
        spec.execution.mounts = vec![environment_bind("/etc/adx-workspace")];
        let request = start_request(
            (&spec).into(),
            "rt-sibling",
            1,
            &[],
            &tls_node_config(false),
        )
        .unwrap();
        assert_eq!(request.mounts.len(), 2);
    }
}
