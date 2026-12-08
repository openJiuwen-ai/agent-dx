use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf, time::Duration};
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Discovery {
    pub redis_url: String,
    pub namespace: String,
    #[serde(default = "poll")]
    pub poll_seconds: u64,
}
fn poll() -> u64 {
    2
}
fn unknown_create_retention() -> u64 {
    600
}
fn shutdown_timeout_seconds() -> u64 {
    15
}
#[derive(Clone, Copy, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CreateMode {
    #[default]
    Central,
    LocalFirst,
}
#[derive(Clone, Copy, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IngressMode {
    #[default]
    Embedded,
    Standalone,
}
fn workspace_affinity_timeout() -> u64 {
    3
}
/// Behavior when the Workspace directory cannot answer ownership queries.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAffinityErrorPolicy {
    /// Reject the request instead of placing an Environment without affinity.
    FailClosed,
    /// Fall back to ordinary scheduling when ownership cannot be resolved.
    #[default]
    FailOpen,
}
/// Optional Workspace ownership affinity; disabled when the section is absent.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceAffinity {
    /// Directory prefix that contains one child directory per Workspace owner.
    pub root: PathBuf,
    /// Workspace directory endpoints, tried in order. Empty selects the local node.
    #[serde(default)]
    pub endpoints: Vec<String>,
    #[serde(default = "workspace_affinity_timeout")]
    pub timeout_seconds: u64,
    /// Behavior when ownership lookup fails; defaults to `fail_open`.
    #[serde(default)]
    pub on_error: WorkspaceAffinityErrorPolicy,
}
/// Cluster-wide ratios used by API Server for fresh Environment reservations.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Oversubscription {
    pub cpu: f64,
    pub memory: f64,
    pub disk: f64,
}
impl Default for Oversubscription {
    fn default() -> Self {
        Self {
            cpu: 1.0,
            memory: 1.0,
            disk: 1.0,
        }
    }
}
impl Oversubscription {
    pub fn validate(&self) -> Result<(), &'static str> {
        if [self.cpu, self.memory, self.disk]
            .iter()
            .any(|ratio| !ratio.is_finite() || *ratio < 1.0)
        {
            return Err("oversubscription ratios must be finite and at least 1");
        }
        Ok(())
    }

    /// Round up in the control-plane base unit; a positive limit reserves at least one unit.
    pub(crate) fn request(limit: u64, ratio: f64) -> u64 {
        if ratio == 1.0 || limit == 0 {
            return limit;
        }
        if ratio >= u64::MAX as f64 {
            return 1;
        }
        // Configuration validation guarantees a finite ratio >= 1. Convert its
        // round-trip decimal representation to a fraction, so e.g. 1260 / 1.4
        // is exactly 900 rather than a floating-point value just above 900.
        let decimal = ratio.to_string();
        let scale = decimal
            .split_once('.')
            .map_or(0, |(_, digits)| digits.len());
        let denominator = 10_u128.pow(scale as u32);
        let numerator = decimal
            .bytes()
            .filter(|digit| *digit != b'.')
            .fold(0_u128, |value, digit| value * 10 + u128::from(digit - b'0'));
        // For 1 < ratio < 2^64, Display uses decimal digits with at most 16
        // fractional places. Thus limit * denominator fits u128, and the
        // ceiling is in 1..=limit, so its conversion back to u64 is exact.
        (u128::from(limit) * denominator).div_ceil(numerator) as u64
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// An explicit object enables limit-derived requests; absence preserves caller requests.
    #[serde(default)]
    pub oversubscription: Option<Oversubscription>,
    #[serde(default)]
    pub e2b: Option<crate::e2b::Config>,
    #[serde(default)]
    pub runtime_profile: Option<adx_core::runtime_profile::RuntimeProfile>,
    /// Deployment-owned parent directories for explicit Local rootfs sources.
    #[serde(default)]
    pub allowed_local_rootfs_dirs: Vec<String>,
    /// Allowed source paths and their descendants for caller-supplied host mounts.
    /// A `*` entry permits every valid source path.
    /// Empty or absent denies every caller-supplied Local mount source.
    #[serde(default)]
    pub allowed_host_paths: Vec<String>,
    pub listen: SocketAddr,
    /// Private Prometheus listener, independent of the public HTTP API.
    #[serde(default)]
    pub metrics_listen: Option<SocketAddr>,
    /// Optional plain-HTTP `/readyz` listener for kubelet probes, for mtls
    /// deployments where the main listener requires client certificates an
    /// httpGet probe cannot present. Serves the same admission semantics as
    /// the main listener's `/readyz`.
    #[serde(default)]
    pub readiness_listen: Option<SocketAddr>,
    #[serde(default)]
    pub create_mode: CreateMode,
    /// Persist a pre-execution Claim when local-first placement is enabled.
    #[serde(default)]
    pub persist_local_claim: bool,
    #[serde(default)]
    pub loopback_http: bool,
    /// Explicit HTTP listener; user authentication is configured independently.
    #[serde(default)]
    pub allow_http_credentials: bool,
    /// Trusted single-tenant deployment: all requests use this tenant with administrator access.
    #[serde(default)]
    pub unauthenticated_tenant: Option<String>,
    #[serde(default)]
    pub coordinator_address: String,
    pub discovery: Option<Discovery>,
    #[serde(default)]
    pub internal_security: adx_transport::rpc::SecurityMode,
    #[serde(default)]
    pub ca: PathBuf,
    #[serde(default)]
    pub certificate: PathBuf,
    #[serde(default)]
    pub private_key: PathBuf,
    #[serde(default)]
    pub server_name: String,
    pub rpc_timeout_seconds: u64,
    pub cache_entries: usize,
    #[serde(default = "unknown_create_retention")]
    pub create_unknown_retention_seconds: u64,
    pub auth_cache_ttl_seconds: u64,
    /// Graceful shutdown budget for in-flight management HTTP connections
    /// and (when `ingress_mode: "embedded"`) the embedded Ingress drain.
    /// Must cover the embedded Ingress `drain_timeout` in co-process deployments.
    #[serde(default = "shutdown_timeout_seconds")]
    pub shutdown_timeout_seconds: u64,
    #[serde(default)]
    pub agent_address: String,
    #[serde(default)]
    pub ingress_mode: IngressMode,
    #[serde(default)]
    pub ingress_control: Option<data_plane_gateway::ingress::coordinator_routes::ControlConfig>,
    #[serde(default)]
    pub workspace_affinity: Option<WorkspaceAffinity>,
}
impl Config {
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(oversubscription) = &self.oversubscription {
            oversubscription.validate()?;
        }
        if self
            .unauthenticated_tenant
            .as_ref()
            .is_some_and(|tenant| tenant.is_empty() || tenant != tenant.trim())
        {
            return Err(
                "unauthenticated_tenant must be nonempty without surrounding whitespace".into(),
            );
        }
        if let Some(e2b) = &self.e2b {
            if let Err(error) = e2b.validate(self.runtime_profile.as_ref()) {
                return Err(error.message.into());
            }
        }
        if let Some(e) = &self.runtime_profile {
            e.validate()?;
        }
        if self.allowed_local_rootfs_dirs.iter().any(|path| {
            !crate::contract::canonical_local_path(path) || path[1..].split('/').any(str::is_empty)
        }) {
            return Err(
                "allowed_local_rootfs_dirs requires normalized absolute directories other than /"
                    .into(),
            );
        }
        if self.allowed_host_paths.iter().any(|path| {
            path != "*"
                && (!crate::contract::canonical_local_path(path)
                    || path != "/" && path[1..].split('/').any(str::is_empty))
        }) {
            return Err("allowed_host_paths requires '*' or normalized absolute paths".into());
        }
        if self.coordinator_address.is_empty() == self.discovery.is_none()
            || (self.internal_security == adx_transport::rpc::SecurityMode::Mtls
                && self.server_name.is_empty())
            || self.rpc_timeout_seconds == 0
            || self.auth_cache_ttl_seconds == 0
            || self.cache_entries == 0
            || self.create_unknown_retention_seconds == 0
            || self.shutdown_timeout_seconds == 0
            || self.discovery.as_ref().is_some_and(|d| d.poll_seconds == 0)
        {
            return Err("positive RPC/cache bounds, TLS name and exactly one Coordinator discovery source required".into());
        }
        if self.loopback_http && !self.listen.ip().is_loopback() {
            return Err("loopback_http requires literal loopback listen address".into());
        }
        match (self.ingress_mode, self.ingress_control.is_some()) {
            (IngressMode::Embedded, false) => {
                return Err("embedded Ingress requires ingress_control".into())
            }
            (IngressMode::Standalone, true) => {
                return Err("standalone Ingress must not configure ingress_control".into())
            }
            _ => {}
        }
        if self
            .ingress_control
            .as_ref()
            .is_some_and(|control| control.unauthenticated_tenant != self.unauthenticated_tenant)
        {
            return Err(
                "embedded Ingress and API Server must use the same unauthenticated_tenant".into(),
            );
        }
        if !self.agent_address.is_empty() {
            let url = url::Url::parse(&self.agent_address)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err("invalid Agent endpoint".into());
            }
        }
        if let Some(affinity) = &self.workspace_affinity {
            // A bare root would turn every absolute local mount into an owner.
            if !affinity.root.is_absolute() || affinity.root.as_os_str() == "/" {
                return Err("Workspace affinity root must be a concrete absolute directory".into());
            }
            if affinity.timeout_seconds == 0 {
                return Err("Workspace affinity requires a positive timeout".into());
            }
            for endpoint in &affinity.endpoints {
                let url = url::Url::parse(endpoint)?;
                if !matches!(url.scheme(), "http" | "https")
                    || url.host().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                {
                    return Err("invalid Workspace directory endpoint".into());
                }
            }
        }
        Ok(())
    }
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.rpc_timeout_seconds)
    }
    pub fn shutdown_timeout(&self) -> Duration {
        Duration::from_secs(self.shutdown_timeout_seconds)
    }
}
