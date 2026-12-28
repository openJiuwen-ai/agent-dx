//! Public JSON contract converted directly to typed Environment RPC payloads.
use adx_protocol::control as pb;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use tonic::Status;

#[derive(Default, Deserialize)]
#[serde(default)]
struct Create {
    #[serde(rename = "preferImagePath")]
    prefer_image_path: Option<bool>,
    #[serde(rename = "processUser")]
    process_user: Option<adx_core::execution::ProcessUser>,
    process: Option<adx_core::execution::WorkloadProcess>,
    name: String,
    namespace: String,
    image: String,
    runtime: String,
    user: Option<String>,
    group: Option<String>,
    cwd: Option<String>,
    rootfs: Value,
    cpu: i64,
    memory: i64,
    cpu_limit: i64,
    mem_limit: i64,
    #[serde(rename = "storageMb")]
    storage: Option<i64>,
    storage_limit_mb: i64,
    env: HashMap<String, String>,
    labels: HashMap<String, String>,
    #[serde(rename = "snapshotId")]
    snapshot_id: String,
    #[serde(rename = "idleTimeoutSeconds")]
    idle: i64,
    #[serde(rename = "idleAction")]
    idle_action: adx_core::lifecycle::IdleAction,
    #[serde(rename = "pauseOptions")]
    pause: Option<Pause>,
    #[serde(rename = "restartPolicy")]
    restart: Option<Restart>,
    #[serde(rename = "scheduleAffinities")]
    affinities: Vec<Affinity>,
    #[serde(rename = "createTimeoutSeconds")]
    create_timeout: i64,
    #[serde(rename = "scheduleTimeoutSeconds")]
    schedule_timeout: i64,
    #[serde(rename = "initCallTimeoutSeconds")]
    init_timeout: i64,
    #[serde(rename = "inheritEntrypoint")]
    inherit: bool,
    #[serde(rename = "readinessProbe")]
    readiness: Option<RawProbe>,
    #[serde(rename = "healthcheckProbe")]
    healthcheck: Option<RawProbe>,
    failover: bool,
    xpu: String,
    ports: Vec<String>,
    mounts: Vec<Value>,
    extra_config: HashMap<String, Value>,
    network: Value,
    #[serde(rename = "dataPlane")]
    data_plane: Value,
    tunnel: Tunnel,
    /// Optional HTTP constraints over an existing network policy.
    access: Option<adx_core::inline_access::EnvironmentAccessConfig>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawProbe {
    http_get: Option<HttpProbe>,
    tcp_socket: Option<TcpProbe>,
    exec: Option<ExecProbe>,
    #[serde(default)]
    initial_delay_seconds: u64,
    period_seconds: Option<u64>,
    timeout_seconds: Option<u64>,
    failure_threshold: Option<u32>,
}
#[derive(Deserialize)]
struct HttpProbe {
    port: u16,
    #[serde(default = "probe_path")]
    path: String,
}
fn probe_path() -> String {
    "/".into()
}
#[derive(Deserialize)]
struct TcpProbe {
    port: u16,
}
#[derive(Deserialize)]
struct ExecProbe {
    command: Vec<String>,
}
impl RawProbe {
    fn encode(self, readiness: bool) -> Result<adx_core::probes::ProbeSpec, Status> {
        use adx_core::probes::{ProbeAction, ProbeSpec};
        let mut actions = Vec::new();
        if let Some(p) = self.http_get {
            actions.push(ProbeAction::HttpGet {
                port: p.port,
                path: p.path,
            });
        }
        if let Some(p) = self.tcp_socket {
            actions.push(ProbeAction::TcpSocket { port: p.port });
        }
        if let Some(p) = self.exec {
            actions.push(ProbeAction::Exec { command: p.command });
        }
        if actions.len() != 1 || (readiness && self.failure_threshold.is_some()) {
            return Err(invalid(
                "probe requires exactly one action; readiness uses the initialization deadline",
            ));
        }
        let value = ProbeSpec {
            action: actions.remove(0),
            initial_delay_seconds: self.initial_delay_seconds,
            period_seconds: self
                .period_seconds
                .unwrap_or(if readiness { 2 } else { 10 }),
            timeout_seconds: self
                .timeout_seconds
                .unwrap_or(if readiness { 1 } else { 2 }),
            failure_threshold: if readiness {
                1
            } else {
                self.failure_threshold.unwrap_or(3)
            },
        };
        value.validate().map_err(|e| invalid(&e.to_string()))?;
        Ok(value)
    }
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Tunnel {
    enabled: bool,
    proxy_port: i64,
    http_timeout_seconds: Option<u32>,
    max_inflight: Option<u32>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Restart {
    max_attempts: u32,
    initial_backoff_seconds: u64,
    max_backoff_seconds: u64,
}
#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Pause {
    retention: Retention,
    timeout_seconds: u64,
    storage: adx_core::lifecycle::CheckpointStorage,
}
impl Default for Pause {
    fn default() -> Self {
        let p = adx_core::lifecycle::PausePolicy::default();
        Self {
            retention: p.retention.into(),
            timeout_seconds: p.timeout_seconds,
            storage: p.storage,
        }
    }
}

#[derive(Clone, Copy)]
enum Retention {
    Ttl { ttl_seconds: u64 },
    Forever,
}

// Decode the fields before matching the tag. A buffered enum hides ignored
// fields and would accept a contradictory TTL on a forever policy.
impl<'de> Deserialize<'de> for Retention {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Fields {
            kind: String,
            #[serde(default, deserialize_with = "seconds")]
            ttl_seconds: Option<u64>,
        }
        fn seconds<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
            u64::deserialize(input).map(Some)
        }
        let fields: Fields = adx_core::compat::object(input)?;
        match (fields.kind.as_str(), fields.ttl_seconds) {
            ("ttl", Some(ttl_seconds)) => Ok(Self::Ttl { ttl_seconds }),
            ("ttl", None) => Err(D::Error::missing_field("ttlSeconds")),
            ("forever", None) => Ok(Self::Forever),
            ("forever", Some(_)) => Err(D::Error::custom("forever cannot specify ttlSeconds")),
            (kind, _) => Err(D::Error::unknown_variant(kind, &["ttl", "forever"])),
        }
    }
}
impl From<adx_core::lifecycle::RetentionPolicy> for Retention {
    fn from(value: adx_core::lifecycle::RetentionPolicy) -> Self {
        match value {
            adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds } => Self::Ttl { ttl_seconds },
            adx_core::lifecycle::RetentionPolicy::Forever => Self::Forever,
        }
    }
}
impl From<Retention> for adx_core::lifecycle::RetentionPolicy {
    fn from(value: Retention) -> Self {
        match value {
            Retention::Ttl { ttl_seconds } => Self::Ttl { ttl_seconds },
            Retention::Forever => Self::Forever,
        }
    }
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct PauseRequest {
    retention: Option<Retention>,
    timeout_seconds: Option<u64>,
}
pub fn pause_retention(
    body: &Value,
    default: adx_core::lifecycle::RetentionPolicy,
) -> Result<adx_core::lifecycle::RetentionPolicy, Status> {
    let request: PauseRequest =
        adx_core::compat::from_value(body.clone()).map_err(|_| invalid("invalid pause request"))?;
    if request
        .timeout_seconds
        .is_some_and(|seconds| seconds == 0 || seconds > 3600)
    {
        return Err(invalid("pause timeout must be from 1 through 3600 seconds"));
    }
    let retention = request.retention.map_or(default, Into::into);
    retention.validate().map_err(|e| invalid(&e.to_string()))?;
    Ok(retention)
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Rootfs {
    runtime: String,
    r#type: String,
    imageurl: String,
    readonly: Option<bool>,
    path: String,
    storage_info: Option<S3>,
}
#[derive(Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct S3 {
    endpoint: String,
    bucket: String,
    object: String,
    access_key: String,
    secret_key: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct Mount {
    r#type: String,
    target: String,
    options: Vec<String>,
    #[serde(alias = "imageUrl")]
    image_url: String,
    #[serde(alias = "s3Config")]
    s3_config: Option<S3>,
    #[serde(alias = "hostPath")]
    host_path: String,
    volume_id: Option<String>,
    volume_uid: Option<String>,
    create_if_missing: bool,
    create_options: Option<adx_core::execution::CreateOptions>,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct PortRange {
    first: u32,
    last: u32,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Peer {
    address: String,
    port: u32,
    cidr: String,
    domain: String,
    port_range: Option<PortRange>,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Rule {
    action: String,
    direction: String,
    protocol: String,
    peer: Peer,
    environment_port: u32,
    environment_port_range: Option<PortRange>,
    priority: u32,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Traffic {
    ingress_default_action: String,
    egress_default_action: String,
    rules: Vec<Rule>,
    mode: String,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct DnsRule {
    action: String,
    pattern: String,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Dns {
    default_action: String,
    rules: Vec<DnsRule>,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Network {
    block_network: bool,
    dns_blacklist: Vec<String>,
    schema_version: u32,
    traffic: Option<Traffic>,
    dns: Option<Dns>,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct DataPlane {
    tunnel_security_mode: String,
    port_forward_security_mode: String,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Affinity {
    kind: i32,
    affinity: i32,
    weight: i64,
    preferred_priority: bool,
    preferred_anti_other_labels: bool,
    label_ops: Vec<LabelOp>,
}
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct LabelOp {
    r#type: i32,
    label_key: String,
    label_values: Vec<String>,
}
fn invalid(message: &str) -> Status {
    Status::invalid_argument(message)
}
fn active(v: &Value) -> bool {
    !v.is_null() && v.as_object().is_none_or(|o| !o.is_empty())
}
fn positive(value: i64, scale: u64) -> Result<u64, Status> {
    u64::try_from(value)
        .ok()
        .and_then(|v| v.checked_mul(scale))
        .filter(|v| *v <= (1u64 << 53))
        .ok_or_else(|| invalid("invalid resource amount"))
}
fn s3(value: S3) -> Result<adx_core::execution::S3Source, Status> {
    let source = adx_core::execution::S3Source {
        endpoint: value.endpoint,
        bucket: value.bucket,
        object: value.object,
        access_key_id: value.access_key,
        access_key_secret: value.secret_key,
    };
    source
        .validate()
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(source)
}

pub(crate) fn canonical_local_path(path: &str) -> bool {
    path.starts_with('/')
        && !path.chars().any(char::is_control)
        && !path.split('/').any(|part| matches!(part, "." | ".."))
}

const TERMINATION_FIELDS: [&str; 3] = ["reason", "message", "quota"];
const QUOTA_FIELDS: [&str; 4] = [
    "host_path",
    "quota_bytes",
    "usage_bytes",
    "sampled_at_unix_millis",
];
const MAX_TERMINATION_MESSAGE_BYTES: usize = 256;
const MAX_DENIAL_CODE_BYTES: usize = 256;
const MAX_DENIAL_MESSAGE_BYTES: usize = 1024;

/// A quota termination body is administrator-only: it carries quota evidence
/// the caller read from the workspace, retained verbatim in the failure
/// record. An empty body keeps the plain delete semantics untouched.
pub fn delete_termination(
    body: &Value,
    caller: &pb::CallerContext,
) -> Result<Option<pb::Termination>, Status> {
    let Some(reason) = body.get("reason") else {
        if body.get("quota").is_some() || body.get("message").is_some() {
            return Err(Status::invalid_argument("termination requires reason"));
        }
        return Ok(None);
    };
    if reason.as_str() != Some("WorkspaceQuotaExceeded") {
        return Err(Status::invalid_argument("unsupported termination reason"));
    }
    if !caller.administrator {
        return Err(Status::permission_denied(
            "administrator required for quota termination",
        ));
    }
    let Some(object) = body.as_object() else {
        return Err(Status::invalid_argument("invalid termination body"));
    };
    if object.contains_key("timeoutSeconds") {
        return Err(Status::invalid_argument(
            "termination does not accept timeoutSeconds",
        ));
    }
    adx_core::compat::warn_unknown("QuotaTermination", object.keys(), &TERMINATION_FIELDS);
    let message = match body.get("message") {
        None | Some(Value::Null) => String::new(),
        Some(message) => {
            let message = message
                .as_str()
                .ok_or_else(|| Status::invalid_argument("invalid termination message"))?;
            if message.len() > MAX_TERMINATION_MESSAGE_BYTES {
                return Err(Status::invalid_argument(
                    "termination message exceeds 256 bytes",
                ));
            }
            message.to_string()
        }
    };
    let quota = body
        .get("quota")
        .ok_or_else(|| Status::invalid_argument("quota evidence required"))?;
    let quota_object = quota
        .as_object()
        .ok_or_else(|| Status::invalid_argument("invalid quota evidence"))?;
    adx_core::compat::warn_unknown("QuotaEvidence", quota_object.keys(), &QUOTA_FIELDS);
    let host_path = quota_object
        .get("host_path")
        .and_then(Value::as_str)
        .ok_or_else(|| Status::invalid_argument("invalid quota host_path"))?;
    if !canonical_local_path(host_path) {
        return Err(Status::invalid_argument(
            "quota host_path must be a canonical absolute path",
        ));
    }
    let quota_bytes = quota_object
        .get("quota_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| Status::invalid_argument("invalid quota_bytes"))?;
    let usage_bytes = quota_object
        .get("usage_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| Status::invalid_argument("invalid usage_bytes"))?;
    if quota_bytes >= 1 << 63 || usage_bytes >= 1 << 63 {
        return Err(Status::invalid_argument(
            "quota byte counts exceed the protocol bound",
        ));
    }
    let sampled_at = quota_object
        .get("sampled_at_unix_millis")
        .and_then(Value::as_u64)
        .ok_or_else(|| Status::invalid_argument("invalid sampled_at_unix_millis"))?;
    if sampled_at == 0 {
        return Err(Status::invalid_argument(
            "sampled_at_unix_millis must be positive",
        ));
    }
    Ok(Some(pb::Termination {
        reason: pb::termination::TerminationReason::WorkspaceQuotaExceeded as i32,
        message,
        quota: Some(pb::WorkspaceQuota {
            host_path: host_path.to_string(),
            quota_bytes,
            usage_bytes,
            sampled_at_unix_millis: sampled_at,
        }),
    }))
}

/// A denied host path names one concrete directory. Wildcards, `/`, traversal,
/// control bytes and empty components are rejected so an entry can only ever
/// match a canonical Local mount source and cannot widen itself into a rule.
pub(crate) fn validate_denied_host_path(path: &str) -> Result<(), Status> {
    if canonical_local_path(path)
        && path != "/"
        && !path.contains('*')
        && !path[1..].split('/').any(str::is_empty)
    {
        Ok(())
    } else {
        Err(invalid(
            "denied host path must be a canonical absolute directory",
        ))
    }
}

/// Caller-supplied denial details are opaque text to ADX. Validate only the
/// generic shape and transport bounds; the caller owns the wording and code.
pub(crate) fn validate_denial(code: &str, message: &str) -> Result<(), Status> {
    if code.is_empty() || code.len() > MAX_DENIAL_CODE_BYTES {
        return Err(invalid(
            "denial code must be non-empty and at most 256 bytes",
        ));
    }
    if code.chars().any(char::is_control) {
        return Err(invalid("denial code contains a control character"));
    }
    if message.is_empty() || message.len() > MAX_DENIAL_MESSAGE_BYTES {
        return Err(invalid(
            "denial message must be non-empty and at most 1024 bytes",
        ));
    }
    if message.chars().any(char::is_control) {
        return Err(invalid("denial message contains a control character"));
    }
    Ok(())
}

fn validate_rootfs_object(
    fields: &serde_json::Map<String, Value>,
    top_level_image: &str,
) -> Result<(), Status> {
    if let Some(runtime) = fields.get("runtime") {
        if runtime.as_str().is_none_or(|value| value.trim().is_empty()) {
            return Err(invalid("rootfs runtime must be a non-empty string"));
        }
    }
    if fields
        .get("readonly")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err(invalid("rootfs readonly must be a boolean"));
    }

    let source_fields = ["imageurl", "path", "storageInfo"];
    let has_source = source_fields.iter().any(|key| fields.contains_key(*key));
    let Some(kind) = fields.get("type") else {
        if has_source {
            return Err(invalid("rootfs source fields require type"));
        }
        return Ok(());
    };
    let kind = kind
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| invalid("rootfs type must be a non-empty string"))?;
    if !top_level_image.trim().is_empty() {
        return Err(invalid("image and rootfs source are mutually exclusive"));
    }
    let non_empty_string = |key: &str| {
        fields
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    };
    match kind {
        "image" => {
            if fields.contains_key("path") || fields.contains_key("storageInfo") {
                return Err(invalid("image rootfs cannot contain path or storageInfo"));
            }
            if !non_empty_string("imageurl") {
                return Err(invalid("image rootfs requires non-empty imageurl"));
            }
        }
        "s3" => {
            if fields.contains_key("path") || fields.contains_key("imageurl") {
                return Err(invalid("S3 rootfs cannot contain path or imageurl"));
            }
            if !fields.get("storageInfo").is_some_and(Value::is_object) {
                return Err(invalid("S3 rootfs requires an object storageInfo"));
            }
        }
        "local" => {
            if fields.contains_key("imageurl") || fields.contains_key("storageInfo") {
                return Err(invalid(
                    "local rootfs cannot contain imageurl or storageInfo",
                ));
            }
            if !non_empty_string("path") {
                return Err(invalid("local rootfs requires non-empty path"));
            }
            if !fields["path"].as_str().is_some_and(canonical_local_path) {
                return Err(invalid(
                    "local rootfs path must be absolute without traversal or control characters",
                ));
            }
        }
        _ => return Err(invalid("unsupported rootfs type")),
    }
    Ok(())
}

fn embedded_rootfs(value: &str) -> Option<serde_json::Result<Value>> {
    value
        .trim_start()
        .starts_with('{')
        .then(|| serde_json::from_str(value))
}

fn rootfs(value: Value, top_level_image: &str) -> Result<Rootfs, Status> {
    let value = match value {
        Value::Null => return Ok(Rootfs::default()),
        Value::String(value) => match embedded_rootfs(&value) {
            Some(parsed) => parsed.map_err(|_| invalid("invalid rootfs"))?,
            None if value.trim().is_empty() || !top_level_image.trim().is_empty() => {
                return Err(invalid("invalid or conflicting rootfs image"));
            }
            None => {
                return Ok(Rootfs {
                    r#type: "image".into(),
                    imageurl: value,
                    ..Default::default()
                })
            }
        },
        value => value,
    };
    let fields = value
        .as_object()
        .ok_or_else(|| invalid("rootfs overlay must be an object"))?;
    validate_rootfs_object(fields, top_level_image)?;
    adx_core::compat::from_value(value).map_err(|_| invalid("invalid rootfs"))
}

fn storage_source(root: &Rootfs) -> Result<Option<adx_core::execution::StorageSource>, Status> {
    use adx_core::execution::StorageSource;
    match root.r#type.as_str() {
        "" => Ok(None),
        "image" => Ok(Some(StorageSource::Image(root.imageurl.clone()))),
        "s3" => Ok(Some(StorageSource::S3(s3(root
            .storage_info
            .clone()
            .ok_or_else(|| invalid("S3 rootfs storageInfo is required"))?)?))),
        "local" => Ok(Some(StorageSource::Local(root.path.clone()))),
        _ => Err(invalid("unsupported rootfs type")),
    }
}
fn mount(value: Value) -> Result<adx_core::execution::Mount, Status> {
    use adx_core::execution::{MountSource, StorageSource};
    let value: Mount = adx_core::compat::from_value(value).map_err(|_| invalid("invalid mount"))?;
    if value.volume_id.is_none() && value.volume_uid.is_some() {
        return Err(invalid("volume_uid requires volume_id"));
    }
    let source = match (
        value.volume_id,
        value.image_url.is_empty(),
        value.s3_config,
        value.host_path.is_empty(),
    ) {
        (Some(id), true, None, true) => MountSource::Volume(adx_core::volumes::VolumeRef {
            id,
            uid: value.volume_uid,
        }),
        (None, false, None, true) => StorageSource::Image(value.image_url).into(),
        (None, true, Some(source), true) => StorageSource::S3(s3(source)?).into(),
        (None, true, None, false) => {
            if !canonical_local_path(&value.host_path) {
                return Err(invalid(
                    "host_path must be an absolute path without traversal",
                ));
            }
            StorageSource::Local(value.host_path).into()
        }
        _ => return Err(invalid("mount requires exactly one source")),
    };
    let result = adx_core::execution::Mount {
        kind: value.r#type,
        create_if_missing: value.create_if_missing,
        create_options: value.create_options,
        target: value.target,
        options: value.options,
        source,
    };
    result
        .validate()
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(result)
}
fn network_action(value: &str) -> Result<adx_core::execution::NetworkAction, Status> {
    match value {
        "allow" => Ok(adx_core::execution::NetworkAction::Allow),
        "deny" => Ok(adx_core::execution::NetworkAction::Deny),
        _ => Err(invalid("invalid network action")),
    }
}
fn network_direction(value: &str) -> Result<adx_core::execution::NetworkDirection, Status> {
    match value {
        "ingress" => Ok(adx_core::execution::NetworkDirection::Ingress),
        "egress" => Ok(adx_core::execution::NetworkDirection::Egress),
        "both" => Ok(adx_core::execution::NetworkDirection::Both),
        _ => Err(invalid("invalid network direction")),
    }
}
fn network_protocol(value: &str) -> Result<adx_core::execution::NetworkProtocol, Status> {
    match value {
        "any" => Ok(adx_core::execution::NetworkProtocol::Any),
        "tcp" => Ok(adx_core::execution::NetworkProtocol::Tcp),
        "udp" => Ok(adx_core::execution::NetworkProtocol::Udp),
        "icmp" => Ok(adx_core::execution::NetworkProtocol::Icmp),
        _ => Err(invalid("invalid network protocol")),
    }
}
fn port_range(value: PortRange) -> adx_core::execution::PortRange {
    adx_core::execution::PortRange {
        first: value.first,
        last: value.last,
    }
}
pub(crate) fn network_policy(
    value: Value,
) -> Result<Option<adx_core::execution::NetworkPolicy>, Status> {
    use adx_core::execution as model;
    if !active(&value) {
        return Ok(None);
    }
    // An extension on an empty policy must not activate schema v2.
    let extension_only = value.as_object().is_some_and(|obj| {
        !obj.keys().any(|key| {
            matches!(
                key.as_str(),
                "blockNetwork" | "dnsBlacklist" | "schemaVersion" | "traffic" | "dns"
            )
        })
    });
    let value: Network =
        adx_core::compat::from_value(value).map_err(|_| invalid("invalid network policy"))?;
    if extension_only {
        return Ok(None);
    }
    if value.block_network && (!value.dns_blacklist.is_empty() || value.schema_version != 0) {
        return Err(invalid("legacy network policies cannot be combined"));
    }
    let mut policy = model::NetworkPolicy::default();
    if value.block_network {
        policy.traffic = Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode: model::TrafficMode::Stateful,
        });
    } else if !value.dns_blacklist.is_empty() {
        policy.dns = Some(model::DnsPolicy {
            default_action: model::NetworkAction::Allow,
            rules: value
                .dns_blacklist
                .into_iter()
                .map(|pattern| model::DnsRule {
                    action: model::NetworkAction::Deny,
                    pattern,
                })
                .collect(),
        });
    } else {
        if value.schema_version != 2 {
            return Err(invalid("network schemaVersion must be 2"));
        }
        policy.traffic = value
            .traffic
            .map(|traffic| {
                Ok(model::TrafficPolicy {
                    ingress_default_action: network_action(&traffic.ingress_default_action)?,
                    egress_default_action: network_action(&traffic.egress_default_action)?,
                    rules: traffic
                        .rules
                        .into_iter()
                        .map(|rule| {
                            Ok(model::NetworkRule {
                                action: network_action(&rule.action)?,
                                direction: network_direction(&rule.direction)?,
                                protocol: network_protocol(&rule.protocol)?,
                                peer: model::NetworkPeer {
                                    address: rule.peer.address,
                                    port: rule.peer.port,
                                    cidr: rule.peer.cidr,
                                    domain: rule.peer.domain,
                                    port_range: rule.peer.port_range.map(port_range),
                                },
                                environment_port: rule.environment_port,
                                environment_port_range: rule.environment_port_range.map(port_range),
                                priority: rule.priority,
                            })
                        })
                        .collect::<Result<_, Status>>()?,
                    mode: match traffic.mode.as_str() {
                        "stateless" => model::TrafficMode::Stateless,
                        "stateful" => model::TrafficMode::Stateful,
                        _ => return Err(invalid("invalid traffic policy mode")),
                    },
                })
            })
            .transpose()?;
        policy.dns = value
            .dns
            .map(|dns| -> Result<model::DnsPolicy, Status> {
                Ok(model::DnsPolicy {
                    default_action: network_action(&dns.default_action)?,
                    rules: dns
                        .rules
                        .into_iter()
                        .map(|rule| {
                            Ok(model::DnsRule {
                                action: network_action(&rule.action)?,
                                pattern: rule.pattern,
                            })
                        })
                        .collect::<Result<_, Status>>()?,
                })
            })
            .transpose()?;
    }
    policy
        .validate()
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(Some(policy))
}
fn security(value: &str) -> Result<adx_core::execution::DataPlaneSecurityMode, Status> {
    match value {
        "" => Ok(adx_core::execution::DataPlaneSecurityMode::Inherit),
        "tls" => Ok(adx_core::execution::DataPlaneSecurityMode::Tls),
        "tls-token" => Ok(adx_core::execution::DataPlaneSecurityMode::TlsToken),
        _ => Err(invalid("invalid data-plane security mode")),
    }
}
// Seed registration predates server-side defaults. Preserve the original
// representation of known fields, including the separately parsed subobjects.
pub(crate) fn retain_seed_fields(body: &mut Value) -> serde_json::Result<Option<(String, String)>> {
    use adx_core::compat::decode_known;
    decode_known::<Create>(body)?;
    if let Some(mounts) = body.get_mut("mounts").and_then(Value::as_array_mut) {
        for mount in mounts {
            decode_known::<Mount>(mount)?;
        }
    }
    if body["rootfs"].is_object() {
        decode_known::<Rootfs>(&mut body["rootfs"])?;
    }
    if body["network"].is_object() {
        decode_known::<Network>(&mut body["network"])?;
    }
    if body["dataPlane"].is_object() {
        decode_known::<DataPlane>(&mut body["dataPlane"])?;
    }
    if let Some(raw) = body["rootfs"].as_str() {
        if let Some(parsed) = embedded_rootfs(raw) {
            let mut root = parsed?;
            decode_known::<Rootfs>(&mut root)?;
            return Ok(Some((seed_rootfs(raw, &root)?, root.to_string())));
        }
    }
    Ok(None)
}

// Old servers hashed the JSON string verbatim. Copy retained members from
// the validated input, including spacing, order and escapes. Serde finds
// token boundaries even when a string or nested extension contains commas.
fn seed_rootfs(raw: &str, known: &Value) -> serde_json::Result<String> {
    use serde::de::Error as _;
    use serde_json::{value::RawValue, Deserializer};

    fn take<'a, T: Deserialize<'a>>(rest: &mut &'a str) -> serde_json::Result<T> {
        let mut tokens = Deserializer::from_str(rest).into_iter::<T>();
        let value = tokens
            .next()
            .ok_or_else(|| serde_json::Error::custom("missing rootfs member"))??;
        *rest = &rest[tokens.byte_offset()..];
        Ok(value)
    }

    let (prefix, mut rest) = raw
        .split_once('{')
        .ok_or_else(|| serde_json::Error::custom("invalid rootfs object"))?;
    if rest.trim_start().starts_with('}') {
        return Ok(raw.to_owned());
    }
    let mut out = format!("{prefix}{{");
    // Keep the whitespace on each side of a retained member. Across skipped
    // keys, the first nonempty indentation belongs to the next retained key.
    let mut indent = "";
    let mut trailing = None;
    while !rest.trim_start().starts_with('}') {
        rest = rest.trim_start().strip_prefix(',').unwrap_or(rest);
        let start = rest.trim_start();
        if indent.is_empty() {
            indent = &rest[..rest.len() - start.len()];
        }
        let key: String = take(&mut rest)?;
        rest = rest
            .trim_start()
            .strip_prefix(':')
            .ok_or_else(|| serde_json::Error::custom("invalid rootfs member"))?
            .trim_start();
        let header = &start[..start.len() - rest.len()];
        let value: &RawValue = take(&mut rest)?;
        if let Some(field) = known.get(&key) {
            if let Some(space) = trailing {
                out.push_str(space);
                out.push(',');
            }
            out.push_str(indent);
            indent = "";
            out.push_str(header);
            if field.is_object() {
                out.push_str(&seed_rootfs(value.get(), field)?);
            } else {
                out.push_str(value.get());
            }
            trailing = Some(&rest[..rest.len() - rest.trim_start().len()]);
        }
    }
    // A pretty serializer prints an empty object as {}. Drop indentation
    // from removed members, including the newline before the closing brace.
    if let Some(space) = trailing {
        if rest.starts_with('}') {
            out.push_str(space);
        }
    } else {
        rest = rest.trim_start();
    }
    out.push_str(rest);
    Ok(out)
}

pub fn create_spec(body: Value, caller: &pb::CallerContext) -> Result<pb::EnvironmentSpec, Status> {
    create_spec_with_environment(body, caller, None)
}
pub fn create_spec_with_environment(
    body: Value,
    caller: &pb::CallerContext,
    runtime_profile: Option<&adx_core::runtime_profile::RuntimeProfile>,
) -> Result<pb::EnvironmentSpec, Status> {
    create_spec_with_oversubscription(body, caller, runtime_profile, None)
}

/// Convert a public create using the deployment-owned resource ratios.
pub fn create_spec_with_oversubscription(
    body: Value,
    caller: &pb::CallerContext,
    runtime_profile: Option<&adx_core::runtime_profile::RuntimeProfile>,
    oversubscription: Option<&crate::config::Oversubscription>,
) -> Result<pb::EnvironmentSpec, Status> {
    if let Some(oversubscription) = oversubscription {
        oversubscription.validate().map_err(invalid)?;
    }
    if let Some(e) = runtime_profile {
        e.validate().map_err(|e| invalid(&e.to_string()))?;
    }
    if body
        .as_object()
        .is_some_and(|object| object.get("access").is_some_and(Value::is_null))
    {
        return Err(invalid("access must be an object when present"));
    }
    let mut r: Create =
        adx_core::compat::from_value(body).map_err(|_| invalid("invalid create request"))?;
    if caller.tenant_id.is_empty() {
        return Err(Status::unauthenticated("verified identity required"));
    }
    if r.access.is_some() && !caller.administrator {
        return Err(Status::permission_denied(
            "administrator permission required to configure inline access rules",
        ));
    }
    let rootfs_value = std::mem::take(&mut r.rootfs);
    let mut root = rootfs(rootfs_value, &r.image)?;
    if !r.runtime.is_empty() && !root.runtime.is_empty() && r.runtime != root.runtime {
        return Err(invalid("conflicting runtime selections"));
    }
    if root.runtime.is_empty() {
        root.runtime = r.runtime;
    }
    if root.imageurl.is_empty() {
        root.imageurl = r.image;
    }
    if root.r#type.is_empty() && !root.imageurl.is_empty() {
        root.r#type = "image".into();
    }
    let snapshot = (!r.snapshot_id.trim().is_empty()).then(|| r.snapshot_id.trim().to_string());
    if r.tunnel.max_inflight.is_some() {
        if !r.tunnel.enabled {
            return Err(invalid("tunnel.maxInflight requires an enabled tunnel"));
        }
        if snapshot.is_some() {
            return Err(invalid(
                "tunnel.maxInflight cannot be combined with snapshotId",
            ));
        }
    }
    if r.tunnel.http_timeout_seconds.is_some() {
        if !r.tunnel.enabled {
            return Err(invalid(
                "tunnel.httpTimeoutSeconds requires an enabled tunnel",
            ));
        }
        if snapshot.is_some() {
            return Err(invalid(
                "tunnel.httpTimeoutSeconds cannot be combined with snapshotId",
            ));
        }
    }
    // Match the native SDK: this option starts a fresh image workload. Restore
    // resumes captured processes and inherits their metadata from the snapshot.
    if snapshot.is_some() && r.inherit {
        return Err(invalid(
            "inheritEntrypoint=true cannot be combined with snapshotId",
        ));
    }
    if root.r#type == "local" && r.inherit {
        return Err(invalid(
            "local rootfs has no inherited entrypoint; provide process.commands to start a workload",
        ));
    }
    if snapshot.is_none()
        && runtime_profile.is_none()
        && root.imageurl.trim().is_empty()
        && root.r#type != "s3"
        && root.r#type != "local"
    {
        return Err(invalid("image required"));
    }
    if snapshot.is_none() && root.runtime.is_empty() {
        root.runtime = runtime_profile
            .map(|e| e.rootfs.runtime_class.clone())
            .unwrap_or_else(|| "runsc".into());
    }
    let explicit_local_rootfs = root.r#type == "local";
    if explicit_local_rootfs && matches!(root.runtime.as_str(), "conch" | "supervisor") {
        return Err(invalid(&format!(
            "runtime {} requires an image binding (got rootfs.type=local)",
            root.runtime
        )));
    }
    resolve_create_timeout(r.create_timeout, r.schedule_timeout, r.init_timeout)?;
    if r.create_timeout < 0 || r.schedule_timeout < 0 || r.init_timeout < 0 || r.idle < 0 {
        return Err(invalid("timeouts cannot be negative"));
    }
    let lifecycle = adx_core::lifecycle::LifecyclePolicy {
        idle_timeout_seconds: r.idle as u64,
        idle_action: r.idle_action,
        pause: r.pause.as_ref().map(|p| adx_core::lifecycle::PausePolicy {
            retention: p.retention.into(),
            timeout_seconds: p.timeout_seconds,
            storage: p.storage,
        }),
        restart: None,
    };
    lifecycle.validate().map_err(|e| invalid(&e.to_string()))?;
    if r.storage.is_some_and(|v| v <= 0) || r.storage_limit_mb < 0 {
        return Err(invalid("storageMb must be positive"));
    }
    let cpu = positive(
        if oversubscription.is_some() && r.cpu_limit > 0 {
            r.cpu_limit
        } else if r.cpu == 0 && snapshot.is_none() {
            1000
        } else {
            r.cpu
        },
        1,
    )?;
    let memory = positive(
        if oversubscription.is_some() && r.mem_limit > 0 {
            r.mem_limit
        } else if r.memory == 0 && snapshot.is_none() {
            2048
        } else {
            r.memory
        },
        1048576,
    )?;
    let disk = positive(
        if oversubscription.is_some() && r.storage_limit_mb > 0 {
            r.storage_limit_mb
        } else {
            r.storage.unwrap_or(0)
        },
        1048576,
    )?;
    if r.cpu < 0 || r.memory < 0 || r.cpu_limit < 0 || r.mem_limit < 0 {
        return Err(invalid("resources cannot be negative"));
    }
    let policy = affinities(r.affinities, r.labels)?;
    if r.env
        .keys()
        .any(|key| adx_core::execution::is_reserved_env_key(key))
    {
        return Err(invalid("reserved environment key"));
    }
    let restart = r
        .restart
        .map(|v| {
            if v.max_attempts == 0
                || v.initial_backoff_seconds == 0
                || v.max_backoff_seconds < v.initial_backoff_seconds
            {
                return Err(invalid("invalid restart policy"));
            }
            Ok(pb::RestartPolicy {
                max_attempts: v.max_attempts,
                initial_backoff_seconds: v.initial_backoff_seconds,
                max_backoff_seconds: v.max_backoff_seconds,
            })
        })
        .transpose()?;
    // Forwarded ports do not allocate host ports: Ingress and Relay route
    // authenticated traffic directly to the Environment IP. Keep the public
    // declaration validated while the originating SDK handle uses it to guard
    // get_port_url().
    let ports = validate_ports(&r.ports)?;
    let cpu_limit = if r.cpu_limit == 0 && snapshot.is_none() {
        cpu
    } else {
        positive(r.cpu_limit, 1)?
    };
    let memory_limit = if r.mem_limit == 0 && snapshot.is_none() {
        memory
    } else {
        positive(r.mem_limit, 1048576)?
    };
    let disk_limit = if r.storage_limit_mb == 0 && snapshot.is_none() {
        disk
    } else {
        positive(r.storage_limit_mb, 1048576)?
    };
    if (cpu_limit != 0 && cpu_limit < cpu)
        || (memory_limit != 0 && memory_limit < memory)
        || (disk_limit != 0 && disk_limit < disk)
    {
        return Err(invalid("resource limits cannot be below requests"));
    }
    let (cpu, memory, disk) =
        if let Some(oversubscription) = oversubscription.filter(|_| snapshot.is_none()) {
            use crate::config::Oversubscription;
            (
                Oversubscription::request(cpu_limit, oversubscription.cpu),
                Oversubscription::request(memory_limit, oversubscription.memory),
                Oversubscription::request(disk_limit, oversubscription.disk),
            )
        } else {
            // Snapshot defaults are resolved by Coordinator before applying the policy.
            (cpu, memory, disk)
        };
    let readonly = if explicit_local_rootfs {
        let runsc = root.runtime == "runsc";
        let readonly = root.readonly.unwrap_or(!runsc);
        if !readonly && !runsc {
            return Err(invalid("writable explicit local rootfs requires runsc"));
        }
        if disk.max(disk_limit) != 0 {
            return Err(invalid(
                "explicit local rootfs cannot set a writable layer limit",
            ));
        }
        readonly
    } else {
        root.readonly
            .or_else(|| runtime_profile.map(|value| value.rootfs.readonly))
            .unwrap_or(false)
    };
    let rootfs =
        storage_source(&root)?.map(|source| adx_core::execution::Rootfs { readonly, source });
    let mounts = r
        .mounts
        .into_iter()
        .map(mount)
        .collect::<Result<Vec<_>, _>>()?;
    let network = network_policy(r.network)?;
    let data_plane: DataPlane = if active(&r.data_plane) {
        adx_core::compat::from_value(r.data_plane)
            .map_err(|_| invalid("invalid data-plane security policy"))?
    } else {
        DataPlane::default()
    };
    let data_plane = adx_core::execution::DataPlanePolicy {
        tunnel: security(&data_plane.tunnel_security_mode)?,
        port_forward: security(&data_plane.port_forward_security_mode)?,
    };
    let extra_config = if r.extra_config.is_empty() {
        String::new()
    } else {
        serde_json::to_string(&r.extra_config)
            .map_err(|_| invalid("invalid environment extra_config"))?
    };
    let environment = adx_core::execution::ExecutionOptions {
        prefer_image_path: r.prefer_image_path,
        process_user: r.process_user,
        protected_ingress: Vec::new(),
        private_service_ports: Vec::new(),
        user: r.user,
        group: r.group,
        process: r.process,
        cwd: r.cwd,
        tunnel_http_timeout_seconds: r.tunnel.http_timeout_seconds,
        tunnel_max_inflight: if r.tunnel.enabled && snapshot.is_none() {
            Some(
                r.tunnel
                    .max_inflight
                    .unwrap_or(adx_core::execution::ExecutionOptions::DEFAULT_TUNNEL_MAX_INFLIGHT),
            )
        } else {
            None
        },
        tunnel_http_port: if r.tunnel.enabled {
            Some(
                u16::try_from(if r.tunnel.proxy_port > 1 {
                    r.tunnel.proxy_port
                } else {
                    8766
                })
                .map_err(|_| invalid("invalid tunnel port"))?,
            )
        } else {
            None
        },
        rootfs,
        mounts,
        network,
        data_plane,
        ports,
        failover: r.failover,
        inherit_entrypoint: r.inherit,
        readiness_probe: r.readiness.map(|p| p.encode(true)).transpose()?,
        healthcheck_probe: r.healthcheck.map(|p| p.encode(false)).transpose()?,
        init_timeout_seconds: if r.init_timeout == 0 {
            30
        } else {
            r.init_timeout as u64
        },
        limits: adx_core::execution::ResourceLimits {
            cpu_millis: cpu_limit,
            memory_bytes: memory_limit,
            disk_bytes: disk_limit,
        },
        extra_config,
    };
    environment
        .validate(&adx_core::Resources {
            cpu_millis: cpu,
            memory_bytes: memory,
            disk_bytes: disk,
        })
        .map_err(|error| invalid(&error.to_string()))?;
    if matches!(root.runtime.as_str(), "supervisor" | "conch")
        && !environment.extra_config.is_empty()
    {
        return Err(invalid(
            "extra_config is not supported by Jiuwenbox Supervisor or Conch",
        ));
    }
    if matches!(root.runtime.as_str(), "supervisor" | "conch")
        && (environment.prefer_image_path == Some(true) || environment.process_user.is_some())
    {
        return Err(invalid("preferImagePath and processUser require sandboxd"));
    }
    if environment.user.is_some() && root.runtime == "supervisor" {
        return Err(invalid(
            "Supervisor does not support a tool identity override",
        ));
    }
    if !matches!(root.runtime.as_str(), "conch" | "supervisor") {
        environment
            .numeric_process_user()
            .map_err(|error| invalid(&error.to_string()))?;
    }
    let mut policy = policy;
    if r.pause
        .as_ref()
        .is_some_and(|p| p.storage == adx_core::lifecycle::CheckpointStorage::Shared)
    {
        if policy.required_node.is_empty() {
            policy.required_node.push(pb::LabelSelector::default());
        }
        for selector in &mut policy.required_node {
            selector.expressions.push(pb::LabelRequirement {
                key: "ADX_CHECKPOINT_STORAGE".into(),
                op: pb::SelectorOp::Exists as i32,
                values: vec![],
            });
            selector.expressions.push(pb::LabelRequirement {
                key: "ADX_CHECKPOINT_STORAGE".into(),
                op: pb::SelectorOp::NotIn as i32,
                values: vec!["local".into()],
            });
        }
    }
    if !r.xpu.is_empty() {
        let parts: Vec<_> = r.xpu.split(':').collect();
        if parts.len() != 3 {
            return Err(invalid("xpu must be kind:model:count"));
        }
        let kind = match parts[0].to_ascii_lowercase().as_str() {
            "gpu" => pb::DeviceKind::Gpu,
            "npu" => pb::DeviceKind::Npu,
            _ => return Err(invalid("unknown device kind")),
        };
        if explicit_local_rootfs && root.runtime == "runsc" && kind == pb::DeviceKind::Gpu {
            return Err(invalid(
                "runsc GPU allocation is not supported with an explicit local rootfs",
            ));
        }
        let count = parts[2]
            .parse::<u32>()
            .ok()
            .filter(|c| *c > 0)
            .ok_or_else(|| invalid("whole-card count required"))?;
        policy.devices.push(pb::DeviceRequest {
            kind: kind as i32,
            model: (!parts[1].is_empty()).then(|| parts[1].into()),
            count,
        });
    }
    if r.name.is_empty() {
        r.name = format!("environment-{}", uuid::Uuid::new_v4());
    }
    if r.namespace.is_empty() {
        r.namespace = "default".into();
    }
    if [&r.name, &r.namespace]
        .iter()
        .any(|v| v.len() > 256 || v.chars().any(|c| c.is_control() || c == '/' || c == '\\'))
    {
        return Err(invalid("invalid instance name or namespace"));
    }
    r.env.insert("EXECD_HTTP_PORT".into(), "50090".into());
    for (key, default) in [
        ("EXECD_COMMAND_RESULT_TTL_SECS", "3600"),
        ("EXECD_COMMAND_STDOUT_LIMIT_BYTES", "4194304"),
        ("EXECD_COMMAND_STDERR_LIMIT_BYTES", "4194304"),
        ("EXECD_COMMAND_REGISTRY_MAX_RECORDS", "4096"),
        ("EXECD_COMMAND_REGISTRY_MAX_BYTES", "268435456"),
        (
            "EXECD_COMMAND_REGISTRY_MEMORY_HIGH_WATERMARK_BYTES",
            "201326592",
        ),
        ("EXECD_COMMAND_ACTIVITY_HEARTBEAT_SECS", "10"),
        ("EXECD_COMMAND_WATCH_MAX_SUBSCRIPTIONS", "4096"),
        ("EXECD_COMMAND_WATCH_MAX_FRAME_BYTES", "1048576"),
    ] {
        let name = match key {
            "EXECD_COMMAND_WATCH_MAX_SUBSCRIPTIONS" => {
                "ADX_COMMAND_WATCH_MAX_SUBSCRIPTIONS_PER_CONNECTION".into()
            }
            "EXECD_COMMAND_WATCH_MAX_FRAME_BYTES" => "ADX_COMMAND_WATCH_MAX_FRAME_BYTES".into(),
            _ => format!("ADX_{key}"),
        };
        r.env.insert(
            key.into(),
            std::env::var(name)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(default.into()),
        );
    }
    let runtime_profile = if snapshot.is_none() {
        runtime_profile.cloned().map(|mut value| {
            value.select_runtime(&root.runtime);
            if let Some(readonly) = root.readonly {
                value.rootfs.readonly = readonly;
            }
            value.into()
        })
    } else {
        None
    };
    let access = r
        .access
        .map(|config| -> Result<pb::EnvironmentAccessConfig, Status> {
            if config.rules().is_empty() {
                return Err(invalid("access requires 1..=100 HTTP rules"));
            }
            config
                .validate()
                .map_err(|error| invalid(&error.to_string()))?;
            Ok(config.into())
        })
        .transpose()?;
    Ok(pb::EnvironmentSpec {
        snapshot_oversubscription: oversubscription
            .filter(|_| snapshot.is_some())
            .copied()
            .map(Into::into),
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile,
        access,
        id: format!("{}-{}", r.namespace, r.name),
        tenant_id: caller.tenant_id.clone(),
        image: root.imageurl.trim().into(),
        runtime_class: root.runtime,
        resources: Some(pb::Resources {
            cpu_millis: cpu,
            memory_bytes: memory,
            disk_bytes: disk,
        }),
        priority: 0,
        scheduling: Some(policy),
        env: r.env,
        lifecycle: Some(pb::LifecyclePolicy {
            idle_timeout_seconds: r.idle as u64,
            restart,
            idle_action: match r.idle_action {
                adx_core::lifecycle::IdleAction::Delete => 0,
                adx_core::lifecycle::IdleAction::Pause => 1,
            },
            pause: r.pause.map(|p| pb::PausePolicy {
                retention: Some(adx_core::lifecycle::RetentionPolicy::from(p.retention).into()),
                timeout_seconds: p.timeout_seconds,
                storage: match p.storage {
                    adx_core::lifecycle::CheckpointStorage::Configured => 0,
                    adx_core::lifecycle::CheckpointStorage::Local => 1,
                    adx_core::lifecycle::CheckpointStorage::Shared => 2,
                },
            }),
        }),
        snapshot_id: snapshot,
        execution: Some(environment.into()),
    })
}

fn validate_ports(ports: &[String]) -> Result<Vec<u16>, Status> {
    let mut unique = std::collections::BTreeSet::new();
    for value in ports {
        let port = value
            .parse::<u16>()
            .ok()
            .filter(|port| *port > 0)
            .ok_or_else(|| invalid("invalid forwarded port"))?;
        if !unique.insert(port) {
            return Err(invalid("duplicate forwarded port"));
        }
    }
    Ok(unique.into_iter().collect())
}
fn affinities(
    input: Vec<Affinity>,
    labels: HashMap<String, String>,
) -> Result<pb::SchedulingPolicy, Status> {
    let mut p = pb::SchedulingPolicy {
        labels,
        ..Default::default()
    };
    if input.len() > 256 {
        return Err(invalid("too many affinity alternatives"));
    }
    for a in input {
        if !(0..=1).contains(&a.kind)
            || !(0..=3).contains(&a.affinity)
            || !(0..=1000).contains(&a.weight)
            || a.label_ops.is_empty()
            || a.label_ops.len() > 64
        {
            return Err(invalid("invalid affinity"));
        }
        if a.preferred_anti_other_labels {
            return Err(Status::unimplemented(
                "preferredAntiOtherLabels is not supported",
            ));
        }
        let mut requirements = Vec::new();
        for op in a.label_ops {
            if op.label_key.trim().is_empty()
                || !(0..=3).contains(&op.r#type)
                || (op.r#type < 2 && op.label_values.is_empty())
            {
                return Err(invalid("invalid affinity expression"));
            }
            let kind = match op.r#type {
                0 => pb::SelectorOp::In,
                1 => pb::SelectorOp::NotIn,
                2 => pb::SelectorOp::Exists,
                _ => pb::SelectorOp::DoesNotExist,
            };
            if op.r#type == 1 {
                requirements.push(pb::LabelRequirement {
                    key: op.label_key.clone(),
                    op: pb::SelectorOp::Exists as i32,
                    values: vec![],
                });
            }
            requirements.push(pb::LabelRequirement {
                key: op.label_key,
                op: kind as i32,
                values: op.label_values,
            });
        }
        let target = if a.kind == 0 {
            pb::PlacementTarget::Node
        } else {
            pb::PlacementTarget::Environment
        } as i32;
        let required = a.affinity >= 2;
        let anti = a.affinity % 2 == 1;
        let index = p
            .placement_groups
            .iter()
            .position(|g| g.target == target && g.required == required && g.anti == anti);
        let index = if let Some(i) = index {
            i
        } else {
            p.placement_groups.push(pb::PlacementGroup {
                target,
                required,
                anti,
                ordered: a.preferred_priority,
                terms: vec![],
            });
            p.placement_groups.len() - 1
        };
        let group = &mut p.placement_groups[index];
        if group.ordered != a.preferred_priority {
            return Err(invalid("inconsistent preference ordering"));
        }
        group.terms.push(pb::WeightedSelector {
            weight: a.weight.max(1) as u32,
            selector: Some(pb::LabelSelector {
                expressions: requirements,
                ..Default::default()
            }),
        });
    }
    Ok(p)
}

/// Compatibility budget validation. Scheduling itself remains memory-only.
pub fn resolve_create_timeout(create: i64, schedule: i64, init: i64) -> Result<u64, Status> {
    if create < 0 || schedule < 0 || init < 0 {
        return Err(invalid("timeouts cannot be negative"));
    }
    let reserve = (if init == 0 { 30 } else { init })
        .checked_add(30)
        .ok_or_else(|| invalid("timeout overflow"))?;
    let add = |s: i64| {
        s.checked_add(reserve)
            .ok_or_else(|| invalid("timeout overflow"))
    };
    let result = match (create, schedule) {
        (0, 0) => std::env::var("ADX_ENVIRONMENT_CREATE_TIMEOUT")
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(90)
            .max(add(30)?),
        (0, s) => add(s)?,
        (c, 0) if c > 30 => add(c - 30)?,
        (c, s) if s > 0 && c >= s && c - s >= 30 => c.max(add(s)?),
        _ => {
            return Err(invalid(
                "create budget must reserve at least 30 seconds beyond scheduling",
            ));
        }
    };
    Ok(result as u64)
}
pub fn create_timeout(body: &Value) -> Result<u64, Status> {
    Ok(create_timeouts(body)?.create_seconds)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreateTimeouts {
    pub create_seconds: u64,
    pub schedule_seconds: u64,
}

pub fn create_timeouts(body: &Value) -> Result<CreateTimeouts, Status> {
    // The public spec conversion reports extensions. Budget checks only need the values.
    let r: Create =
        serde_json::from_value(body.clone()).map_err(|_| invalid("invalid create request"))?;
    let create_seconds =
        resolve_create_timeout(r.create_timeout, r.schedule_timeout, r.init_timeout)?;
    let schedule_seconds = if r.schedule_timeout == 0 {
        30
    } else {
        u64::try_from(r.schedule_timeout).map_err(|_| invalid("invalid schedule timeout"))?
    };
    Ok(CreateTimeouts {
        create_seconds,
        schedule_seconds,
    })
}
