use crate::{Error, Result};
use serde::{Deserialize, Serialize};

/// E2B reserves all runtime prefixes, including ADX_TOKEN.
pub fn has_runtime_env_prefix(key: &str) -> bool {
    key.starts_with("ADX_") || key.starts_with("EXECD_") || key.starts_with("RRT_")
}

/// Native ADX applications may supply their own ADX_TOKEN.
pub fn is_reserved_env_key(key: &str) -> bool {
    key != "ADX_TOKEN" && has_runtime_env_prefix(key)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Source {
    pub endpoint: String,
    pub bucket: String,
    pub object: String,
    #[serde(default)]
    pub access_key_id: String,
    #[serde(default)]
    pub access_key_secret: String,
}

impl S3Source {
    pub fn validate(&self) -> Result<()> {
        if [&self.endpoint, &self.bucket, &self.object]
            .iter()
            .any(|value| value.trim().is_empty())
        {
            return Err(Error::Invalid(
                "S3 endpoint, bucket and object are required".into(),
            ));
        }
        if self.access_key_id.is_empty() != self.access_key_secret.is_empty() {
            return Err(Error::Invalid(
                "S3 access key and secret must be supplied together".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "MountSource")]
pub enum StorageSource {
    Image(String),
    S3(S3Source),
    Local(String),
}

impl StorageSource {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Image(value) | Self::Local(value) if value.trim().is_empty() => {
                Err(Error::Invalid("storage source is required".into()))
            }
            Self::S3(value) => value.validate(),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rootfs {
    pub readonly: bool,
    pub source: StorageSource,
}

impl Rootfs {
    pub fn validate(&self) -> Result<()> {
        self.source.validate()
    }
}

/// Creation attributes for a new Local bind source; existing directories are unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateOptions {
    pub uid: u32,
    pub gid: u32,
    /// Four octal digits, from "0000" through "0777".
    pub mode: String,
}

impl CreateOptions {
    /// Validate numeric ownership and return the requested Unix permission bits.
    /// Invalid IDs or a mode outside 0000..0777 return Invalid.
    pub fn mode_bits(&self) -> Result<u32> {
        if self.uid == u32::MAX || self.gid == u32::MAX {
            return Err(Error::Invalid(
                "create_options uid/gid must be below 4294967295".into(),
            ));
        }
        if self.mode.len() != 4
            || !self.mode.starts_with('0')
            || !self.mode.bytes().all(|value| matches!(value, b'0'..=b'7'))
        {
            return Err(Error::Invalid(
                "create_options mode must be four octal digits from 0000 to 0777".into(),
            ));
        }
        u32::from_str_radix(&self.mode, 8)
            .map_err(|error| Error::Invalid(format!("invalid create_options mode: {error}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum MountSource {
    Inline(StorageSource),
    Volume(crate::volumes::VolumeRef),
}

// The wire object has one source, plus optional metadata. An untagged
// fallback could silently reinterpret malformed inline storage as a volume.
impl<'de> Deserialize<'de> for MountSource {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> std::result::Result<Self, D::Error> {
        fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
            d: D,
        ) -> std::result::Result<Option<T>, D::Error> {
            T::deserialize(d).map(Some)
        }
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct Source {
            #[serde(rename = "Image", deserialize_with = "present")]
            image: Option<String>,
            #[serde(rename = "S3", deserialize_with = "present")]
            s3: Option<S3Source>,
            #[serde(rename = "Local", deserialize_with = "present")]
            local: Option<String>,
            #[serde(deserialize_with = "present")]
            volume_id: Option<String>,
            #[serde(deserialize_with = "present")]
            volume_uid: Option<Option<String>>,
        }
        let s: Source = crate::compat::object(input)?;
        match (s.image, s.s3, s.local, s.volume_id, s.volume_uid) {
            (Some(image), None, None, None, None) => Ok(StorageSource::Image(image).into()),
            (None, Some(s3), None, None, None) => Ok(StorageSource::S3(s3).into()),
            (None, None, Some(local), None, None) => Ok(StorageSource::Local(local).into()),
            (None, None, None, Some(id), uid) => Ok(Self::Volume(crate::volumes::VolumeRef {
                id,
                uid: uid.flatten(),
            })),
            _ => Err(serde::de::Error::custom(
                "exactly one mount source is required",
            )),
        }
    }
}

impl TryFrom<MountSource> for StorageSource {
    type Error = &'static str;
    fn try_from(source: MountSource) -> std::result::Result<Self, Self::Error> {
        match source {
            MountSource::Inline(inline) => Ok(inline),
            MountSource::Volume(_) => Err("inline storage source required"),
        }
    }
}

impl MountSource {
    /// Runtime adapters only accept a concrete source resolved by authorized node execution.
    pub fn inline(&self) -> Result<&StorageSource> {
        match self {
            Self::Inline(source) => Ok(source),
            Self::Volume(_) => Err(Error::Invalid(
                "VolumeRef requires Coordinator-authorized resolution".into(),
            )),
        }
    }

    fn validate(&self) -> Result<()> {
        match self {
            Self::Inline(source) => source.validate(),
            Self::Volume(reference) => reference.validate(),
        }
    }
}

impl From<StorageSource> for MountSource {
    fn from(source: StorageSource) -> Self {
        Self::Inline(source)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mount {
    pub kind: String,
    pub target: String,
    #[serde(default)]
    pub options: Vec<String>,
    pub source: MountSource,
    #[serde(default)]
    pub create_if_missing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create_options: Option<CreateOptions>,
}

impl Mount {
    pub fn validate(&self) -> Result<()> {
        if matches!(self.source, MountSource::Volume(_))
            && (self.kind != "bind" || self.create_if_missing || self.create_options.is_some())
        {
            return Err(Error::Invalid(
                "VolumeRef requires a bind mount without inline initialization".into(),
            ));
        }
        if let Some(options) = &self.create_options {
            if !self.create_if_missing {
                return Err(Error::Invalid(
                    "create_options requires create_if_missing".into(),
                ));
            }
            options.mode_bits()?;
        }
        if self.create_if_missing
            && (self.kind != "bind"
                || !matches!(self.source, MountSource::Inline(StorageSource::Local(_))))
        {
            return Err(Error::Invalid(
                "create_if_missing requires a Local bind mount".into(),
            ));
        }
        if self.create_if_missing {
            if let MountSource::Inline(StorageSource::Local(path)) = &self.source {
                if !path.starts_with('/')
                    || path.len() <= 1
                    || path[1..]
                        .split('/')
                        .any(|part| matches!(part, "" | "." | ".."))
                    || path.chars().any(char::is_control)
                {
                    return Err(Error::Invalid(
                        "Local directory creation requires a concrete absolute source path".into(),
                    ));
                }
            }
        }
        if !matches!(self.kind.as_str(), "bind" | "erofs" | "tmpfs")
            || !self.target.starts_with('/')
            || self.target.contains("/../")
            || self.target.ends_with("/..")
            || self.options.iter().any(|value| value.trim().is_empty())
        {
            return Err(Error::Invalid("invalid environment mount".into()));
        }
        self.source.validate()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NetworkAction {
    #[default]
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NetworkDirection {
    Ingress,
    Egress,
    #[default]
    Both,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NetworkProtocol {
    #[default]
    Any,
    Tcp,
    Udp,
    Icmp,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrafficMode {
    Stateless,
    #[default]
    Stateful,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortRange {
    pub first: u32,
    pub last: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkPeer {
    pub address: String,
    pub port: u32,
    pub cidr: String,
    pub domain: String,
    pub port_range: Option<PortRange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkRule {
    pub action: NetworkAction,
    pub direction: NetworkDirection,
    pub protocol: NetworkProtocol,
    #[serde(default)]
    pub peer: NetworkPeer,
    pub environment_port: u32,
    pub environment_port_range: Option<PortRange>,
    pub priority: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficPolicy {
    pub ingress_default_action: NetworkAction,
    pub egress_default_action: NetworkAction,
    #[serde(default)]
    pub rules: Vec<NetworkRule>,
    pub mode: TrafficMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DnsRule {
    pub action: NetworkAction,
    pub pattern: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DnsPolicy {
    pub default_action: NetworkAction,
    #[serde(default)]
    pub rules: Vec<DnsRule>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkPolicy {
    pub traffic: Option<TrafficPolicy>,
    pub dns: Option<DnsPolicy>,
}

impl NetworkPolicy {
    pub fn validate(&self) -> Result<()> {
        let port = |value: u32| value <= u16::MAX as u32;
        if let Some(traffic) = &self.traffic {
            for rule in &traffic.rules {
                if rule.priority == 0
                    || rule.priority == u32::MAX
                    || !port(rule.peer.port)
                    || !port(rule.environment_port)
                    || rule.peer.port_range.as_ref().is_some_and(|range| {
                        range.first == 0 || range.first > range.last || !port(range.last)
                    })
                    || rule.environment_port_range.as_ref().is_some_and(|range| {
                        range.first == 0 || range.first > range.last || !port(range.last)
                    })
                {
                    return Err(Error::Invalid(
                        "invalid network policy rule priority or port".into(),
                    ));
                }
            }
        }
        if self
            .dns
            .as_ref()
            .is_some_and(|dns| dns.rules.iter().any(|rule| rule.pattern.trim().is_empty()))
        {
            return Err(Error::Invalid("invalid DNS policy pattern".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy_with_priority(priority: u32) -> NetworkPolicy {
        NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Deny,
                egress_default_action: NetworkAction::Allow,
                rules: vec![NetworkRule {
                    action: NetworkAction::Allow,
                    direction: NetworkDirection::Ingress,
                    protocol: NetworkProtocol::Tcp,
                    peer: NetworkPeer::default(),
                    environment_port: 8080,
                    environment_port_range: None,
                    priority,
                }],
                mode: TrafficMode::Stateful,
            }),
            dns: None,
        }
    }

    #[test]
    fn protected_ingress_requires_the_exact_persisted_inbound_rules() {
        let mut policy = policy_with_priority(10);
        let protected = policy.traffic.as_ref().unwrap().rules.clone();
        let options = ExecutionOptions {
            protected_ingress: protected,
            ..Default::default()
        };
        assert!(options.validate_protected_ingress(Some(&policy)).is_ok());
        assert!(options.validate_protected_ingress(None).is_err());
        policy.traffic.as_mut().unwrap().rules[0].peer.cidr = "10.0.0.0/8".into();
        assert!(options.validate_protected_ingress(Some(&policy)).is_err());
        let mut policy = policy_with_priority(10);
        let mut added = policy.traffic.as_ref().unwrap().rules[0].clone();
        added.priority = 20;
        policy.traffic.as_mut().unwrap().rules.push(added);
        assert!(options.validate_protected_ingress(Some(&policy)).is_err());
        policy.traffic.as_mut().unwrap().rules[1].direction = NetworkDirection::Egress;
        assert!(options.validate_protected_ingress(Some(&policy)).is_ok());
        policy.traffic.as_mut().unwrap().rules[1].direction = NetworkDirection::Both;
        assert!(options.validate_protected_ingress(Some(&policy)).is_err());
        assert!(ExecutionOptions::default()
            .validate_protected_ingress(None)
            .is_ok());
    }

    #[test]
    fn private_services_cannot_become_published_or_tunnel_listeners() {
        let mut options = ExecutionOptions {
            private_service_ports: vec![8080],
            ..Default::default()
        };
        assert!(options.validate_private_service_ports().is_ok());
        options.ports.push(8080);
        assert!(options.validate_private_service_ports().is_err());
        options.ports.clear();
        options.tunnel_http_port = Some(8080);
        assert!(options.validate_private_service_ports().is_err());
        options.tunnel_http_port = Some(8081);
        assert!(options.validate_private_service_ports().is_err());
    }

    #[test]
    fn network_policy_reserves_zero_and_maximum_rule_priorities() {
        assert!(policy_with_priority(1).validate().is_ok());
        assert!(policy_with_priority(u32::MAX - 1).validate().is_ok());
        assert!(policy_with_priority(0).validate().is_err());
        assert!(policy_with_priority(u32::MAX).validate().is_err());
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataPlaneSecurityMode {
    #[default]
    Inherit,
    Tls,
    TlsToken,
}
impl DataPlaneSecurityMode {
    /// Resolve the deployment's default before publishing routing or wake policy.
    pub fn effective(self) -> Self {
        match self {
            Self::Inherit => Self::TlsToken,
            mode => mode,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataPlanePolicy {
    pub tunnel: DataPlaneSecurityMode,
    pub port_forward: DataPlaneSecurityMode,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLimits {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
}

pub const WORKLOAD_PROCESS_ENV: &str = "ADX_WORKLOAD_PROCESS";

/// Workload commands and identity; image inheritance may supply unspecified fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadProcess {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commands: Option<Vec<Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}
impl WorkloadProcess {
    pub fn validate(&self) -> Result<()> {
        if let Some(commands) = &self.commands {
            if commands.is_empty()
                || commands.len() > 32
                || commands.iter().any(|args| {
                    args.is_empty()
                        || args.len() > 256
                        || args[0].trim().is_empty()
                        || args.iter().any(|arg| arg.contains('\0'))
                })
                || commands.iter().flatten().map(String::len).sum::<usize>() > 65536
            {
                return Err(Error::Invalid("invalid workload commands".into()));
            }
        }
        if self.user.as_ref().is_some_and(|user| {
            user.trim().is_empty()
                || user.len() > 256
                || user.chars().any(char::is_control)
                || user.split(':').count() > 2
        }) {
            return Err(Error::Invalid("invalid workload user".into()));
        }
        if let Some(cwd) = &self.cwd {
            validate_cwd(cwd)?;
            if cwd.split('/').any(|part| matches!(part, "." | "..")) {
                return Err(Error::Invalid("workload cwd must be canonical".into()));
            }
        }
        Ok(())
    }
}

/// Numeric identity configured in sandboxd's target OCI bundle.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessUser {
    pub uid: u32,
    pub gid: u32,
}

impl ProcessUser {
    pub fn validate(&self) -> Result<()> {
        if self.uid == u32::MAX || self.gid == u32::MAX {
            return Err(Error::Invalid(
                "process_user uid/gid must be below 4294967295".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionOptions {
    /// Omitted preserves request PATH precedence on fresh starts and inherits on restore.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefer_image_path: Option<bool>,
    /// Omitted preserves the base OCI user; Some(0:0) explicitly selects root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_user: Option<ProcessUser>,
    /// Identity for the runtime daemon and its tool operations. Backend support is required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process: Option<WorkloadProcess>,
    pub readiness_probe: Option<crate::probes::ProbeSpec>,
    pub healthcheck_probe: Option<crate::probes::ProbeSpec>,
    #[serde(default = "crate::probes::default_init_timeout")]
    pub init_timeout_seconds: u64,
    /// Constructor directory initialized by Execd before runtime readiness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    pub rootfs: Option<Rootfs>,
    #[serde(default)]
    pub mounts: Vec<Mount>,
    pub network: Option<NetworkPolicy>,
    /// Immutable deployment-owned inbound rules. Live network replacement may
    /// replace egress and DNS only while preserving these exact inbound rules.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub protected_ingress: Vec<NetworkRule>,
    /// Guest service listeners available only through an approved HTTP service
    /// policy, never native port forwarding or opaque tunnels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub private_service_ports: Vec<u16>,
    #[serde(default)]
    pub data_plane: DataPlanePolicy,
    #[serde(default)]
    pub ports: Vec<u16>,
    /// Server-owned reverse-tunnel HTTP listener; the WS listener is one port lower.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel_http_port: Option<u16>,
    /// Explicit per-environment timeout. Omitted leaves the deployment default in effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel_http_timeout_seconds: Option<u32>,
    /// Per-environment reverse-tunnel concurrency, fixed at creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel_max_inflight: Option<u32>,
    pub failover: bool,
    pub inherit_entrypoint: bool,
    #[serde(default)]
    pub limits: ResourceLimits,
    #[serde(default)]
    pub extra_config: String,
}

impl ExecutionOptions {
    pub const DEFAULT_TUNNEL_MAX_INFLIGHT: u32 = 32;
    pub const MAX_TUNNEL_MAX_INFLIGHT: u32 = 64;

    const MAX_TUNNEL_HTTP_TIMEOUT_SECONDS: u32 = 86_400;

    /// Resolve the validated initial-process identity for a numeric-only backend.
    pub fn numeric_process_user(&self) -> Result<Option<ProcessUser>> {
        if let Some(user) = self.process_user {
            return Ok(Some(user));
        }
        match (self.user.as_deref(), self.group.as_deref()) {
            (None, None) => Ok(None),
            (Some(uid), Some(gid)) => {
                let parse = |id: &str| {
                    id.parse::<u32>().map_err(|_| {
                        Error::Invalid("sandboxd user/group require decimal UID/GID".into())
                    })
                };
                let user = ProcessUser {
                    uid: parse(uid)?,
                    gid: parse(gid)?,
                };
                user.validate()?;
                Ok(Some(user))
            }
            _ => Err(Error::Invalid(
                "user and group must both be configured".into(),
            )),
        }
    }

    /// Reject removal or replacement of persisted inbound policy. Ordinary
    /// executions without protected ingress retain their native policy behavior.
    pub fn validate_protected_ingress(&self, policy: Option<&NetworkPolicy>) -> Result<()> {
        if self.protected_ingress.is_empty() {
            return Ok(());
        }
        let traffic = policy
            .and_then(|policy| policy.traffic.as_ref())
            .ok_or_else(|| {
                Error::Invalid("protected ingress requires an active traffic policy".into())
            })?;
        if self
            .protected_ingress
            .iter()
            .any(|rule| rule.direction == NetworkDirection::Egress)
            || !traffic
                .rules
                .iter()
                .filter(|rule| rule.direction != NetworkDirection::Egress)
                .eq(self.protected_ingress.iter())
        {
            return Err(Error::Invalid(
                "protected ingress policy cannot be replaced".into(),
            ));
        }
        // Backend-owned public and tunnel exceptions outrank caller policy.
        // They must not reopen a port denied by the persisted protection.
        let listener_ports = self
            .ports
            .iter()
            .copied()
            .chain(self.tunnel_http_port)
            .chain(self.tunnel_http_port.and_then(|port| port.checked_sub(1)));
        for port in listener_ports {
            if self.protected_ingress.iter().any(|rule| {
                rule.action == NetworkAction::Deny
                    && matches!(rule.protocol, NetworkProtocol::Tcp | NetworkProtocol::Any)
                    && match &rule.environment_port_range {
                        Some(range) => {
                            range.first <= u32::from(port) && u32::from(port) <= range.last
                        }
                        None => {
                            rule.environment_port == 0 || rule.environment_port == u32::from(port)
                        }
                    }
            }) {
                return Err(Error::Invalid(
                    "published listener conflicts with protected ingress".into(),
                ));
            }
        }
        Ok(())
    }

    /// Private service listeners cannot receive backend-owned public exceptions.
    pub fn validate_private_service_ports(&self) -> Result<()> {
        if self.private_service_ports.iter().any(|port| {
            *port == 0
                || self.ports.contains(port)
                || self.tunnel_http_port == Some(*port)
                || self.tunnel_http_port.and_then(|value| value.checked_sub(1)) == Some(*port)
        }) {
            return Err(Error::Invalid(
                "private service port conflicts with a published listener".into(),
            ));
        }
        Ok(())
    }

    pub fn validate_tunnel_network(&self, network: Option<&NetworkPolicy>) -> Result<()> {
        if let Some(port) = self.tunnel_http_port {
            if port < 2
                || [port, port - 1]
                    .iter()
                    .any(|p| *p == 50090 || self.ports.contains(p))
            {
                return Err(Error::Invalid(
                    "tunnel listeners must be distinct from control and published ports".into(),
                ));
            }
            if network
                .and_then(|policy| policy.traffic.as_ref())
                .is_some_and(|traffic| traffic.mode == TrafficMode::Stateless)
            {
                return Err(Error::Invalid(
                    "reverse tunnels require a stateful traffic policy".into(),
                ));
            }
        }
        Ok(())
    }
    pub fn probe_config(&self) -> crate::probes::ProbeConfig {
        crate::probes::ProbeConfig {
            readiness: self.readiness_probe.clone(),
            healthcheck: self.healthcheck_probe.clone(),
            init_timeout_seconds: self.effective_init_timeout(),
        }
    }
    pub fn effective_init_timeout(&self) -> u64 {
        if self.init_timeout_seconds == 0 {
            crate::probes::default_init_timeout()
        } else {
            self.init_timeout_seconds
        }
    }
    pub fn validate(&self, requests: &crate::Resources) -> Result<()> {
        if let Some(user) = &self.process_user {
            user.validate()?;
            if self.user.is_some() || self.group.is_some() {
                return Err(Error::Invalid(
                    "process_user cannot be combined with user/group".into(),
                ));
            }
        }
        validate_process_identity(self.user.as_deref(), self.group.as_deref())?;
        if self.user.is_some() && self.inherit_entrypoint {
            return Err(Error::Invalid(
                "tool identity cannot override an inherited image process".into(),
            ));
        }
        if let Some(process) = &self.process {
            process.validate()?;
            if !self.inherit_entrypoint && process.commands.is_none() {
                return Err(Error::Invalid(
                    "explicit workload process requires commands".into(),
                ));
            }
        }
        self.probe_config().validate()?;
        if self.readiness_probe.is_some() || self.healthcheck_probe.is_some() {
            if !self.inherit_entrypoint && self.process.is_none() {
                return Err(Error::Invalid(
                    "workload probes require a workload process or inherited entrypoint".into(),
                ));
            }
            self.probe_config().validate()?;
        }
        if let Some(cwd) = &self.cwd {
            validate_cwd(cwd)?;
        }
        if let Some(rootfs) = &self.rootfs {
            rootfs.validate()?;
        }
        for mount in &self.mounts {
            mount.validate()?;
        }
        if let Some(network) = &self.network {
            network.validate()?;
        }
        self.validate_protected_ingress(self.network.as_ref())?;
        self.validate_private_service_ports()?;
        if self
            .tunnel_http_timeout_seconds
            .is_some_and(|seconds| !(1..=Self::MAX_TUNNEL_HTTP_TIMEOUT_SECONDS).contains(&seconds))
        {
            return Err(Error::Invalid(format!(
                "tunnel.httpTimeoutSeconds must be between 1 and {}",
                Self::MAX_TUNNEL_HTTP_TIMEOUT_SECONDS
            )));
        }
        if self
            .tunnel_max_inflight
            .is_some_and(|limit| !(1..=Self::MAX_TUNNEL_MAX_INFLIGHT).contains(&limit))
        {
            return Err(Error::Invalid(format!(
                "tunnel.maxInflight must be between 1 and {}",
                Self::MAX_TUNNEL_MAX_INFLIGHT
            )));
        }
        self.validate_tunnel_network(self.network.as_ref())?;
        if self.ports.contains(&0) {
            return Err(Error::Invalid("published port must be positive".into()));
        }
        let limits = &self.limits;
        if (limits.cpu_millis != 0 && limits.cpu_millis < requests.cpu_millis)
            || (limits.memory_bytes != 0 && limits.memory_bytes < requests.memory_bytes)
            || (limits.disk_bytes != 0 && limits.disk_bytes < requests.disk_bytes)
        {
            return Err(Error::Invalid(
                "execution limits cannot be lower than resource requests".into(),
            ));
        }
        if self.inherit_entrypoint
            && !matches!(
                self.rootfs.as_ref().map(|rootfs| &rootfs.source),
                Some(StorageSource::Image(_))
            )
        {
            return Err(Error::Invalid(
                "inherited entrypoint requires an image rootfs".into(),
            ));
        }
        Ok(())
    }
}

/// Validate a constructor cwd without accessing the coordinator host filesystem.
pub fn validate_cwd(cwd: &str) -> Result<()> {
    if !cwd.starts_with('/') || cwd.chars().any(char::is_control) {
        return Err(Error::Invalid(
            "environment cwd must be an absolute path without control characters".into(),
        ));
    }
    Ok(())
}

/// Validate a paired POSIX user/group selector without resolving node-local accounts.
pub fn validate_process_identity(user: Option<&str>, group: Option<&str>) -> Result<()> {
    match (user, group) {
        (None, None) => return Ok(()),
        (Some(user), Some(group)) => {
            for value in [user, group] {
                if value.is_empty()
                    || value.len() > 256
                    || !value
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
                    || (value.bytes().all(|c| c.is_ascii_digit())
                        && value.parse::<u32>().ok().is_none_or(|id| id == u32::MAX))
                {
                    return Err(Error::Invalid(
                        "user/group require a valid POSIX name or numeric ID below 4294967295"
                            .into(),
                    ));
                }
            }
        }
        _ => {
            return Err(Error::Invalid(
                "user and group must both be configured".into(),
            ))
        }
    }
    Ok(())
}
