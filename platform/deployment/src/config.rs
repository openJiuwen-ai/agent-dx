use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    Redis,
    Coordinator,
    Relay,
    Adxlet,
    #[serde(rename = "apiserver")]
    ApiServer,
    Ingress,
    #[serde(rename = "afs-meta")]
    AfsMeta,
    #[serde(rename = "afs-node")]
    AfsNode,
}
impl Role {
    pub fn name(self) -> &'static str {
        match self {
            Self::Redis => "redis",
            Self::Coordinator => "coordinator",
            Self::Relay => "relay",
            Self::Adxlet => "adxlet",
            Self::ApiServer => "apiserver",
            Self::Ingress => "ingress",
            Self::AfsMeta => "afs-meta",
            Self::AfsNode => "afs-node",
        }
    }

    pub fn binary(self) -> &'static str {
        match self {
            Self::Redis => "redis-server",
            Self::Coordinator => "adx-coordinator",
            Self::Adxlet => "adxlet",
            Self::Relay => "adx-relay",
            Self::ApiServer => "adx-apiserver",
            Self::Ingress => "adx-ingress",
            Self::AfsMeta => "afs-meta",
            Self::AfsNode => "afs-node",
        }
    }
}

/// Whether stopping the deployment first deletes its locally owned Environments.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum ShutdownMode {
    #[default]
    Preserve,
    Drain,
}

impl std::fmt::Display for ShutdownMode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Preserve => "preserve",
            Self::Drain => "drain",
        })
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Service {
    pub id: String,
    pub role: Role,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Tracing {
    /// OTLP/HTTP endpoints. Empty disables tracing. The first entry is used;
    /// the remaining entries are deployment-level reserves.
    pub endpoints: Vec<String>,
}

impl Tracing {
    fn is_empty(&self) -> bool {
        self.endpoints.is_empty()
    }

    fn enabled(&self) -> bool {
        !self.endpoints.is_empty()
    }

    fn endpoint_url(&self) -> Option<String> {
        self.endpoints.first().map(|endpoint| {
            let endpoint = endpoint.trim();
            let rest = endpoint.strip_prefix("http://").unwrap_or(endpoint);
            let authority = rest.split('/').next().unwrap_or(rest);
            format!("http://{authority}/v1/traces")
        })
    }

    fn validate(&self) -> Result<()> {
        if self.endpoints.len() > 8 {
            return Err("tracing.endpoints accepts at most 8 entries".into());
        }
        for endpoint in &self.endpoints {
            validate_trace_endpoint(endpoint)?;
        }
        Ok(())
    }
}

fn validate_trace_endpoint(endpoint: &str) -> Result<()> {
    let endpoint = endpoint.trim();
    if endpoint.is_empty()
        || endpoint.len() > 512
        || endpoint
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err("invalid tracing endpoint".into());
    }
    if endpoint.starts_with("https://") {
        return Err(
            "tracing endpoints use OTLP/HTTP without TLS; https:// is not supported".into(),
        );
    }
    let rest = if let Some(rest) = endpoint.strip_prefix("http://") {
        rest
    } else if endpoint.contains("://") {
        return Err("tracing endpoints must use http:// or host:port".into());
    } else {
        endpoint
    };
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if !path.is_empty() && path != "v1/traces" {
        return Err("tracing endpoint path must be empty or /v1/traces".into());
    }
    let (host, port) = authority
        .rsplit_once(':')
        .ok_or("tracing endpoint must be host:port")?;
    if host.is_empty() || host.contains(':') {
        return Err("tracing endpoint host must be a hostname or IPv4 address".into());
    }
    let port: u16 = port
        .parse()
        .map_err(|_| "tracing endpoint port must be 1..65535")?;
    if port == 0 {
        return Err("tracing endpoint port must be 1..65535".into());
    }
    Ok(())
}

const REDIS_TLS_ENV: [&str; 3] = [
    "ADX_REDIS_TLS_CA",
    "ADX_REDIS_TLS_CERT",
    "ADX_REDIS_TLS_KEY",
];

fn service_redis_tls_material(service: &Service) -> Result<Option<(PathBuf, PathBuf, PathBuf)>> {
    let values = REDIS_TLS_ENV
        .iter()
        .map(|name| service.env.get(*name).filter(|value| !value.is_empty()))
        .collect::<Vec<_>>();
    let present = values.iter().filter(|value| value.is_some()).count();
    if present == 0 {
        return Ok(None);
    }
    if present != values.len() {
        return Err(format!(
            "service {} must set all of ADX_REDIS_TLS_CA/CERT/KEY or none",
            service.id
        )
        .into());
    }
    Ok(Some((
        PathBuf::from(values[0].expect("checked above")),
        PathBuf::from(values[1].expect("checked above")),
        PathBuf::from(values[2].expect("checked above")),
    )))
}

fn redis_url_uses_tls(url: &str) -> bool {
    url.get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("rediss:"))
}

#[derive(Deserialize, Serialize)]
pub struct Deployment {
    #[serde(default)]
    pub runtime_profile: Option<adx_core::runtime_profile::RuntimeProfile>,
    #[serde(default)]
    pub logging: crate::logging::Policy,
    #[serde(default, skip_serializing_if = "Tracing::is_empty")]
    pub tracing: Tracing,
    pub schema_version: u32,
    #[serde(default)]
    pub with_afs: bool,
    pub package_dir: PathBuf,
    pub state_dir: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts_file: Option<PathBuf>,
    pub redis_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redis_password_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redis_tls_ca: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redis_tls_cert: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redis_tls_key: Option<PathBuf>,
    pub namespace: String,
    pub restart_delay_ms: u64,
    pub stop_timeout_seconds: u64,
    #[serde(default)]
    pub shutdown_mode: ShutdownMode,
    pub services: Vec<Service>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    /// Single host with ADX-managed local Redis.
    #[default]
    Standalone,
    /// Single host connected to an external Redis.
    StandaloneExternalRedis,
    /// Coordinator-only control host.
    Coordinator,
    /// Adxlet and Relay worker host.
    Node,
    /// API Server ingress host with embedded Ingress by default.
    IngressApi,
}

impl Profile {
    pub fn name(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::StandaloneExternalRedis => "standalone-external-redis",
            Self::Coordinator => "coordinator",
            Self::Node => "node",
            Self::IngressApi => "ingress-api",
        }
    }

    pub fn template(self) -> &'static str {
        match self {
            Self::Standalone => include_str!(
                "../../../build/config/examples/deployment-standalone-managed-redis.yaml"
            ),
            Self::StandaloneExternalRedis => {
                include_str!("../../../build/config/examples/deployment.yaml")
            }
            Self::Coordinator => {
                include_str!("../../../build/config/examples/deployment-coordinator.yaml")
            }
            Self::Node => include_str!("../../../build/config/examples/deployment-node.yaml"),
            Self::IngressApi => {
                include_str!("../../../build/config/examples/deployment-ingress-api.yaml")
            }
        }
    }

    pub fn compact_template(self) -> &'static str {
        match self {
            Self::Standalone => "schema_version: 1\nprofile: standalone\n",
            Self::StandaloneExternalRedis => {
                "schema_version: 1\nprofile: standalone-external-redis\n"
            }
            Self::Coordinator => "schema_version: 1\nprofile: coordinator\n",
            Self::Node => concat!(
                "schema_version: 1\n",
                "profile: node\n",
                "service_overrides:\n",
                "  adxlet:\n",
                "    config:\n",
                "      node_id: \"${ADX_NODE_ID}\"\n",
            ),
            Self::IngressApi => "schema_version: 1\nprofile: ingress-api\n",
        }
    }
}

#[derive(Deserialize)]
struct ProfileDeployment {
    schema_version: u32,
    profile: Profile,
    #[serde(default)]
    with_afs: bool,
    #[serde(default)]
    internal_security: Option<adx_protocol::auth::SecurityMode>,
    #[serde(default)]
    ingress_http_listen: Option<std::net::SocketAddr>,
    #[serde(default)]
    unauthenticated_tenant: Option<String>,
    #[serde(default)]
    package_dir: Option<PathBuf>,
    #[serde(default)]
    state_dir: Option<PathBuf>,
    #[serde(default)]
    artifacts_file: Option<PathBuf>,
    #[serde(default)]
    redis_url: Option<String>,
    #[serde(default)]
    redis_password_env: Option<String>,
    #[serde(default)]
    redis_tls_ca: Option<PathBuf>,
    #[serde(default)]
    redis_tls_cert: Option<PathBuf>,
    #[serde(default)]
    redis_tls_key: Option<PathBuf>,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    restart_delay_ms: Option<u64>,
    #[serde(default)]
    stop_timeout_seconds: Option<u64>,
    #[serde(default)]
    shutdown_mode: Option<ShutdownMode>,
    #[serde(default)]
    logging: Option<Value>,
    #[serde(default)]
    tracing: Option<Value>,
    #[serde(default)]
    runtime_profile: Option<Value>,
    #[serde(default)]
    service_overrides: BTreeMap<Role, ServiceOverride>,
}

#[derive(Deserialize)]
struct ServiceOverride {
    #[serde(default)]
    config: Option<Value>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}
#[derive(Deserialize)]
pub(crate) struct RedisConfig {
    pub bind: std::net::IpAddr,
    pub port: u16,
    pub data_dir: PathBuf,
    pub appendfsync: Fsync,
    #[serde(default)]
    pub password_file: Option<PathBuf>,
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Fsync {
    Always,
    Everysec,
    No,
}
impl RedisConfig {
    pub(crate) fn parse(value: &Value) -> Result<Self> {
        let config: Self = adx_core::compat::from_value(value.clone())
            .map_err(|_| "invalid managed Redis config")?;
        if config.port == 0
            || !config.data_dir.is_absolute()
            || config
                .data_dir
                .to_str()
                .is_none_or(|path| path.contains(['\n', '\r', '"', '\\']))
        {
            return Err("invalid Redis port or data directory".into());
        }
        if !config.bind.is_loopback() && config.password_file.is_none() {
            return Err("non-loopback Redis requires password_file".into());
        }
        if config
            .password_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err("absolute Redis password_file required".into());
        }
        Ok(config)
    }
    fn text(&self) -> Result<String> {
        let auth = if let Some(path) = &self.password_file {
            let password =
                fs::read_to_string(path).map_err(|_| "cannot read Redis password file")?;
            let password = password.trim_end_matches(['\r', '\n']);
            if password.len() < 32
                || password.len() > 512
                || !password.bytes().all(|byte| byte.is_ascii_graphic())
            {
                return Err(
                    "Redis password must be 32..512 printable non-space ASCII bytes".into(),
                );
            }
            format!(
                "requirepass \"{}\"\n",
                password.replace('\\', "\\\\").replace('"', "\\\"")
            )
        } else {
            String::new()
        };
        let append_fsync = match self.appendfsync {
            Fsync::Always => "always",
            Fsync::Everysec => "everysec",
            Fsync::No => "no",
        };
        Ok(format!(
            "{auth}bind {}\nport {}\ndir \"{}\"\nprotected-mode yes\nappendonly yes\nappendfsync {append_fsync}\nsave \"\"\n",
            self.bind,
            self.port,
            self.data_dir.display(),
        ))
    }
}
#[derive(Clone)]
pub struct Process {
    pub id: String,
    pub role: Role,
    pub binary: PathBuf,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub admin_socket: Option<PathBuf>,
    pub health_url: Option<String>,
}

#[derive(Deserialize)]
struct AfsServiceConfig {
    config_file: PathBuf,
    #[serde(default)]
    health_url: Option<String>,
}

#[cfg(test)]
#[test]
fn afs_service_extension_does_not_change_the_selected_config() {
    let parsed = AfsServiceConfig::parse(
        &serde_json::json!({"config_file":"/tmp/meta.toml","unknown":true}),
    )
    .unwrap();
    assert_eq!(parsed.config_file, PathBuf::from("/tmp/meta.toml"));
    assert!(parsed.health_url.is_none());
}

impl AfsServiceConfig {
    fn parse(value: &Value) -> Result<Self> {
        let config: Self = adx_core::compat::from_value(value.clone())
            .map_err(|error| format!("invalid AFS config: {error}"))?;
        if !config.config_file.is_absolute() {
            return Err("AFS config_file must be absolute".into());
        }
        if let Some(url) = &config.health_url {
            if !url.starts_with("http://")
                || !url.ends_with("/health")
                || url.contains(['\n', '\r'])
            {
                return Err("AFS health_url must be an http://.../health endpoint".into());
            }
        }
        Ok(config)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IngressProcessMode {
    Embedded,
    Standalone,
}

fn ingress_process_mode(service: &Service, ingress_declared: bool) -> Result<IngressProcessMode> {
    match service.config.get("ingress_mode") {
        None if ingress_declared => Ok(IngressProcessMode::Embedded),
        None => Ok(IngressProcessMode::Standalone),
        Some(Value::String(mode)) if mode == "embedded" => Ok(IngressProcessMode::Embedded),
        Some(Value::String(mode)) if mode == "standalone" => Ok(IngressProcessMode::Standalone),
        _ => Err("ingress_mode must be standalone or embedded".into()),
    }
}

// install.sh links <prefix>/current to a release. Container images use the
// prefix directly. Keep the configured path so upgrades cannot move the cache.
fn runtime_dir(package: &Path) -> PathBuf {
    package
        .parent()
        .filter(|_| package.ends_with("current"))
        .unwrap_or(package)
        .join("runtime")
}

fn local_bootstrap(package: &Path, class: &str) -> Result<adx_core::runtime_profile::Bootstrap> {
    use adx_core::runtime_profile::{bind_entry, uses_vm_bootstrap, EXECD_ENTRY};
    let (kind, root, entry) = if uses_vm_bootstrap(class) {
        (
            "erofs",
            runtime_dir(package).join("execd/bootstrap"),
            EXECD_ENTRY,
        )
    } else {
        let entry = bind_entry(class).ok_or("unsupported runtime class for local bootstrap")?;
        ("bind", runtime_dir(package).join("execd"), entry)
    };
    Ok(adx_core::runtime_profile::Bootstrap {
        r#type: kind.into(),
        root: root.display().to_string(),
        image: String::new(),
        target: "/__adx".into(),
        entrypoint: vec![entry.into()],
        image_process_config: adx_core::runtime_profile::DEFAULT_IMAGE_PROCESS_CONFIG.into(),
    })
}

impl Deployment {
    pub fn load(path: &Path) -> Result<Self> {
        if !matches!(
            path.extension().and_then(|extension| extension.to_str()),
            Some("yaml" | "yml")
        ) {
            return Err("deployment configuration must use a .yaml or .yml extension".into());
        }
        let bytes = fs::read(path)?;
        let value: Value = serde_saphyr::from_slice(&bytes)
            .map_err(|error| format!("invalid deployment YAML: {error}"))?;
        if value.get("profile").is_none() {
            for key in [
                "service_overrides",
                "internal_security",
                "ingress_http_listen",
                "unauthenticated_tenant",
            ] {
                if value.get(key).is_some() {
                    return Err(format!("{key} requires a profile").into());
                }
            }
        }
        if value.get("profile").is_some() && value.get("services").is_some() {
            return Err("profile and services are mutually exclusive".into());
        }
        // Preserve the distinction between an inherited profile default and an explicit bind.
        let root_only = value.get("profile").is_some()
            && value
                .pointer("/runtime_profile/bootstrap")
                .and_then(Value::as_object)
                .is_some_and(|fields| {
                    fields.contains_key("root")
                        && ![
                            "type",
                            "image",
                            "target",
                            "entrypoint",
                            "image_process_config",
                        ]
                        .iter()
                        .any(|key| fields.contains_key(*key))
                });
        let mut deployment = resolve_config(value)?;
        if let Some(env_var) = deployment.redis_password_env.take() {
            deployment.redis_url =
                adx_core::redis_url::resolve(&deployment.redis_url, Some(&env_var))?;
        }
        // Some profile/YAML users can only provide Redis TLS material through
        // service env. Fold one consistent trio into the deployment so
        // validation and render injection use the same source.
        let mut service_material = None;
        for service in &deployment.services {
            if let Some(trio) = service_redis_tls_material(service)? {
                if let Some(existing) = &service_material {
                    if existing != &trio {
                        return Err("services disagree on ADX_REDIS_TLS_CA/CERT/KEY".into());
                    }
                }
                service_material = Some(trio);
            }
        }
        if let Some((ca, cert, key)) = service_material {
            if deployment.redis_tls_ca.is_none() {
                deployment.redis_tls_ca = Some(ca);
            }
            if deployment.redis_tls_cert.is_none() {
                deployment.redis_tls_cert = Some(cert);
            }
            if deployment.redis_tls_key.is_none() {
                deployment.redis_tls_key = Some(key);
            }
        }
        // Profile templates do not carry a TLS CA field. The deployment wrapper
        // exports ADX_REDIS_TLS_CA; fold it into the deployment so validation and
        // per-service env injection have one authoritative value.
        if redis_url_uses_tls(&deployment.redis_url) {
            for (field, name) in [
                (&mut deployment.redis_tls_ca, "ADX_REDIS_TLS_CA"),
                (&mut deployment.redis_tls_cert, "ADX_REDIS_TLS_CERT"),
                (&mut deployment.redis_tls_key, "ADX_REDIS_TLS_KEY"),
            ] {
                if field.is_none() {
                    if let Some(value) = std::env::var_os(name) {
                        if !value.is_empty() {
                            *field = Some(PathBuf::from(value));
                        }
                    }
                }
            }
        }
        deployment.upgrade_packaged_bootstrap(root_only)?;
        deployment.validate()?;
        Ok(deployment)
    }

    // Old deployments mounted the same EROFS twice. Only a split package can
    // supply the replacement launcher. Leave independent boot images alone.
    fn upgrade_packaged_bootstrap(&mut self, root_only: bool) -> Result<()> {
        use adx_core::runtime_profile::{bind_entry, DEFAULT_IMAGE_PROCESS_CONFIG, EXECD_ENTRY};
        let Some(runtime) = &mut self.runtime_profile else {
            return Ok(());
        };
        let class = &runtime.rootfs.runtime_class;
        let boot = &mut runtime.bootstrap;
        let image = &runtime.rootfs.path;
        let packaged = boot.r#type == "erofs"
            && Path::new(image) == self.package_dir.join("runtime/adx-runtime-rootfs.img")
            && boot.entrypoint == [EXECD_ENTRY];
        if runtime.rootfs.r#type != "local"
            || boot.root != *image
            || boot.target != "/__adx"
            || boot.image_process_config != DEFAULT_IMAGE_PROCESS_CONFIG
            || !(packaged || (root_only && image.ends_with(".img")))
        {
            return Ok(());
        }
        let metadata = self.package_dir.join("runtime/adx-runtime-rootfs.json");
        let root = match fs::read(metadata) {
            Ok(bytes) if serde_json::from_slice::<Value>(&bytes)?["layout"] == "split-v1" => {
                if adx_core::runtime_profile::uses_vm_bootstrap(class) {
                    *boot = local_bootstrap(&self.package_dir, class)?;
                    return Ok(());
                }
                runtime_dir(&self.package_dir).join("execd")
            }
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Some node images copy only bin/ and the manifest from the installation.
                let bundled = self.package_dir.join("bin/runtime");
                if !root_only || !bundled.join("init/adx-init").is_file() {
                    return Ok(());
                }
                bundled.join("execd")
            }
            Err(error) => return Err(error.into()),
        };
        let Some(entry) = bind_entry(class) else {
            return Ok(());
        };
        boot.r#type = "bind".into();
        boot.root = root.display().to_string();
        boot.entrypoint = vec![entry.into()];

        // Jiuwenbox now inherits the same bootstrap. The old checksum belongs
        // to the previous RootFS, so it cannot identify the new Execd.
        for node in self.services.iter_mut().filter(|s| s.role == Role::Adxlet) {
            let Some(config) = node
                .config
                .get_mut("jiuwenbox")
                .and_then(Value::as_object_mut)
            else {
                continue;
            };
            let Some(old) = config.get("bootstrap") else {
                continue;
            };
            if old["image"] == *image
                && old["target"] == "/__adx"
                && old["command"] == serde_json::json!([EXECD_ENTRY])
                && old["sha256"]
                    .as_str()
                    .is_some_and(adx_core::checkpoint::is_sha256)
                && old.as_object().is_some_and(|fields| fields.len() == 4)
            {
                config.remove("bootstrap");
            }
        }
        Ok(())
    }

    /// Serialize resolved configuration with literal dollar signs preserved on reload.
    pub fn effective_yaml(&self) -> Result<String> {
        let mut value = serde_json::to_value(self)?;
        map_string_values(&mut value, &mut |text| Ok(text.replace('$', "$$")))?;
        serde_saphyr::to_string(&value)
            .map_err(|error| format!("cannot serialize effective deployment: {error}").into())
    }

    /// Filesystem-dependent half of Redis TLS validation.
    ///
    /// Deliberately kept out of [`Self::validate`]: `adxctl status`/`stop` load
    /// the deployment through `validate`, and those must keep working while the
    /// CA file is temporarily unavailable (certificate rotation, unmounted
    /// secret, mistyped path). Only commands that start or render services call
    /// this.
    pub fn validate_redis_tls_material(&self) -> Result<()> {
        let material_configured = [
            &self.redis_tls_ca,
            &self.redis_tls_cert,
            &self.redis_tls_key,
        ]
        .iter()
        .any(|path| path.as_ref().is_some_and(|p| !p.as_os_str().is_empty()));
        let process_material = REDIS_TLS_ENV
            .iter()
            .any(|name| std::env::var_os(name).is_some_and(|value| !value.as_os_str().is_empty()));
        let mut service_material_configured = false;
        for service in &self.services {
            if service_redis_tls_material(service)?.is_some() {
                service_material_configured = true;
            }
        }
        if !redis_url_uses_tls(&self.redis_url) {
            if material_configured || process_material || service_material_configured {
                return Err(
                    "Redis TLS material is configured but redis_url is not rediss://".into(),
                );
            }
            return Ok(());
        }
        // Service-level env is the only YAML channel in profiles; ensure it
        // agrees with the resolved deployment material used for injection.
        for service in &self.services {
            if let Some((ca, cert, key)) = service_redis_tls_material(service)? {
                let expected = (
                    self.redis_tls_ca.clone(),
                    self.redis_tls_cert.clone(),
                    self.redis_tls_key.clone(),
                );
                if expected != (Some(ca), Some(cert), Some(key)) {
                    return Err(format!(
                        "service {} Redis TLS paths differ from deployment configuration",
                        service.id
                    )
                    .into());
                }
            }
        }
        for (field, name) in [
            (&self.redis_tls_ca, "redis_tls_ca"),
            (&self.redis_tls_cert, "redis_tls_cert"),
            (&self.redis_tls_key, "redis_tls_key"),
        ] {
            let path = field
                .as_ref()
                .filter(|path| !path.as_os_str().is_empty())
                .ok_or_else(|| format!("rediss:// requires {name}"))?;
            std::fs::File::open(path)
                .map_err(|error| format!("{name} is not readable: {}: {error}", path.display()))?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        self.logging.validate()?;
        self.tracing.validate()?;
        if let Some(environment) = &self.runtime_profile {
            environment.validate_deployment()?;
        }
        if self.schema_version != 1
            || !self.package_dir.is_absolute()
            || !self.state_dir.is_absolute()
            || self
                .artifacts_file
                .as_ref()
                .is_some_and(|path| !path.is_absolute())
            || self.namespace.is_empty()
            || self.namespace.len() > 128
            || !self
                .namespace
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
            || self.state_dir.join("supervisor.sock").as_os_str().len() > 100
            || self.services.is_empty()
            || self.services.len() > 256
            || self.restart_delay_ms == 0
            || self.restart_delay_ms > 60_000
            || self.stop_timeout_seconds == 0
            || self.stop_timeout_seconds > 86_400
            || !(self.redis_url.starts_with("redis://") || redis_url_uses_tls(&self.redis_url))
        {
            return Err("invalid deployment version, paths, Redis URL or limits".into());
        }
        if redis_url_uses_tls(&self.redis_url) {
            // CA 是否存在/可读属于运行期材料检查，放在
            // validate_redis_tls_material()；这里只保留与外部状态无关的结构约束。
            if self
                .services
                .iter()
                .any(|service| service.role == Role::Redis)
            {
                return Err(
                    "rediss:// cannot be used with the managed Redis service; configure an external TLS Redis or use redis://"
                        .into(),
                );
            }
        }
        let mut ids = BTreeSet::new();
        let mut sockets = BTreeSet::new();
        let mut proxy_owners = BTreeSet::new();
        let mut has_embedded_proxy = false;
        let mut has_standalone_proxy_service = false;
        let ingress_count = self
            .services
            .iter()
            .filter(|service| service.role == Role::Ingress)
            .count();
        let api_count = self
            .services
            .iter()
            .filter(|service| service.role == Role::ApiServer)
            .count();
        if ingress_count > 1 || api_count > 1 {
            return Err("at most one API Server and Ingress per deployment".into());
        }
        let ingress = self
            .services
            .iter()
            .find(|service| service.role == Role::Ingress);
        for service in &self.services {
            if service.id.is_empty()
                || !service
                    .id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
                || !ids.insert(&service.id)
            {
                return Err("unique safe service IDs required".into());
            }
            if !service.config.is_object() && !service.config.is_null() {
                return Err("service config must be an object".into());
            }
            if service
                .config
                .get("discovery")
                .is_some_and(|discovery| !discovery.is_null() && !discovery.is_object())
            {
                return Err("discovery config must be an object".into());
            }
            if service.role == Role::ApiServer
                && service
                    .config
                    .get("discovery")
                    .and_then(|discovery| discovery.get("poll_seconds"))
                    .is_some_and(|value| {
                        !value
                            .as_u64()
                            .is_some_and(|seconds| seconds > 0 && seconds <= 86_400)
                    })
            {
                return Err(
                    "Environment API discovery poll_seconds must be between 1 and 86400".into(),
                );
            }
            if service.role == Role::ApiServer {
                if service
                    .config
                    .get("internal_security")
                    .and_then(Value::as_str)
                    == Some("network")
                    && service
                        .config
                        .get("workspace_affinity")
                        .is_some_and(workspace_uses_https)
                {
                    return Err(
                        "network mode does not support HTTPS workspace_affinity endpoints".into(),
                    );
                }
                let mode = ingress_process_mode(service, ingress.is_some())?;
                if mode == IngressProcessMode::Embedded {
                    let ingress = ingress
                        .ok_or("embedded Ingress requires an ingress service declaration")?;
                    if service.env.iter().any(|(key, value)| {
                        ingress
                            .env
                            .get(key)
                            .is_some_and(|ingress_value| ingress_value != value)
                    }) {
                        return Err(
                            "embedded Ingress and API Server environment values conflict".into(),
                        );
                    }
                }
            }
            if service.env.iter().any(|(key, value)| {
                key.is_empty() || key.contains(['=', '\0']) || value.contains('\0')
            }) {
                return Err("invalid environment entry".into());
            }
            let proxy_is_embedded = if service.role == Role::Adxlet {
                if let Some(value) = service
                    .config
                    .get("execd_cache_bytes")
                    .filter(|v| !v.is_null())
                {
                    adx_core::checkpoint::validate_execd_cache_bytes(
                        value
                            .as_u64()
                            .ok_or("execd_cache_bytes must be an unsigned integer")?,
                    )?;
                }
                match service.config.get("proxy_mode") {
                    None => true,
                    Some(Value::String(mode)) if mode == "standalone" => false,
                    Some(Value::String(mode)) if mode == "embedded" => true,
                    _ => return Err("proxy_mode must be standalone or embedded".into()),
                }
            } else {
                false
            };
            has_embedded_proxy |= proxy_is_embedded;
            has_standalone_proxy_service |= service.role == Role::Relay;
            if service.role == Role::Relay || proxy_is_embedded {
                let control_directory = service
                    .env
                    .get("ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR")
                    .filter(|directory| !directory.is_empty())
                    .ok_or("Relay control directory required")?;
                let socket = Path::new(control_directory).join("route.sock");
                if !socket.is_absolute()
                    || socket.as_os_str().len() > 100
                    || !proxy_owners.insert(socket.clone())
                {
                    return Err("unique absolute Relay control socket required".into());
                }
                if proxy_is_embedded
                    && service
                        .config
                        .get("proxy_socket")
                        .and_then(Value::as_str)
                        .map(Path::new)
                        != Some(socket.as_path())
                {
                    return Err("embedded proxy_socket must match its control directory".into());
                }
            }
            if service.role == Role::Redis {
                RedisConfig::parse(&service.config)?;
            }
            if matches!(service.role, Role::AfsMeta | Role::AfsNode) {
                if !self.with_afs {
                    return Err("AFS roles require with_afs: true".into());
                }
                AfsServiceConfig::parse(&service.config)?;
            }
            if service.role == Role::Adxlet {
                let admin_socket = self.admin_path(service);
                if admin_socket.as_os_str().len() > 100 || !sockets.insert(admin_socket) {
                    return Err("unique short node admin socket paths required".into());
                }
            }
        }
        if self
            .services
            .iter()
            .filter(|service| service.role == Role::Redis)
            .count()
            > 1
        {
            return Err("at most one managed Redis per deployment".into());
        }
        if has_embedded_proxy && has_standalone_proxy_service {
            return Err("embedded Relay cannot be combined with a standalone relay service".into());
        }
        Ok(())
    }
    fn admin_path(&self, service: &Service) -> PathBuf {
        self.state_dir.join(format!("{}-admin.sock", service.id))
    }

    pub fn supervisor_request_timeout(&self) -> std::time::Duration {
        let service_count = u64::try_from(self.services.len()).unwrap_or(u64::MAX);
        let operation_count = service_count.saturating_mul(2).saturating_add(1);
        std::time::Duration::from_secs(self.stop_timeout_seconds.saturating_mul(operation_count))
    }

    fn apply_tracing(
        &self,
        role: Role,
        environment: &mut BTreeMap<String, String>,
        config: &mut Value,
    ) -> Result<()> {
        if self.tracing.is_empty() || matches!(role, Role::Redis | Role::AfsMeta | Role::AfsNode) {
            return Ok(());
        }
        let enabled = self.tracing.enabled();
        let endpoint = self.tracing.endpoint_url();
        environment.insert("ADX_TRACE_ENABLED".into(), enabled.to_string());
        if let Some(endpoint) = endpoint.as_ref() {
            environment.insert(
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT".into(),
                endpoint.clone(),
            );
        }
        if role == Role::Adxlet {
            let node_id = config
                .get("node_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let environment_name = environment.get("ADX_ENV").cloned();
            if let Some(fields) = config.as_object_mut() {
                let execd = fields
                    .entry("execd_env".to_owned())
                    .or_insert_with(|| Value::Object(Map::new()));
                if execd.is_null() {
                    *execd = Value::Object(Map::new());
                }
                if let Some(execd) = execd.as_object_mut() {
                    execd.insert(
                        "ADX_TRACE_ENABLED".into(),
                        Value::String(enabled.to_string()),
                    );
                    if let Some(endpoint) = endpoint {
                        execd.insert(
                            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT".into(),
                            Value::String(endpoint),
                        );
                    }
                    if let Some(node_id) = node_id {
                        execd.insert("ADX_NODE_ID".into(), Value::String(node_id));
                    }
                    if let Some(environment_name) = environment_name {
                        execd.insert("ADX_ENV".into(), Value::String(environment_name));
                    }
                }
            }
        }
        Ok(())
    }

    pub fn render(&self, output_directory: &Path) -> Result<Vec<Process>> {
        self.validate()?;
        self.validate_redis_tls_material()?;
        let mut runtime = self.runtime_profile.clone().filter(|_| {
            self.services
                .iter()
                .any(|service| matches!(service.role, Role::Adxlet | Role::ApiServer))
        });
        if let Some(profile) = &mut runtime {
            let boot = &mut profile.bootstrap;
            let installed = runtime_dir(&self.package_dir);
            let drives = installed.join("execd/bootstrap");
            // Like a bind parent, the default VM directory is resolved only at render time.
            // Explicit EROFS files (including managed runtime paths) stay untouched.
            let packaged_vm = boot.r#type == "erofs" && Path::new(&boot.root) == drives;
            let bind = boot.r#type == "bind" && boot.root.ends_with("/execd");
            if bind || packaged_vm {
                let manifest: Value =
                    serde_json::from_slice(&fs::read(self.package_dir.join("manifest.json"))?)?;
                let digest = |key: &str| {
                    manifest["files"][key]
                        .as_str()
                        .filter(|s| adx_core::checkpoint::is_sha256(s))
                        .ok_or("missing runtime artifact SHA256 in package manifest")
                };
                if Path::new(&profile.rootfs.path)
                    == self.package_dir.join("runtime/adx-runtime-rootfs.img")
                {
                    profile.rootfs.path = installed
                        .join(format!(
                            "{}.erofs",
                            digest("runtime/adx-runtime-rootfs.img")?
                        ))
                        .display()
                        .to_string();
                }
                let drive = || -> Result<String> {
                    Ok(drives
                        .join(format!("{}.erofs", digest("runtime/adx-bootstrap.img")?))
                        .display()
                        .to_string())
                };
                if packaged_vm {
                    boot.root = drive()?;
                } else {
                    // Custom bind trees and older packages retain their own configuration.
                    if profile.vm_bootstrap.is_none()
                        && Path::new(&boot.root) == installed.join("execd")
                        && manifest["files"].get("runtime/adx-bootstrap.img").is_some()
                    {
                        profile.vm_bootstrap = Some(drive()?);
                    }
                    boot.root.push('/');
                    boot.root.push_str(digest("runtime/adx-execd")?);
                }
                profile.validate()?;
            }
        }
        fs::create_dir(output_directory)?;
        fs::set_permissions(output_directory, fs::Permissions::from_mode(0o700))?;
        let mut processes = Vec::new();
        let ingress = self
            .services
            .iter()
            .find(|service| service.role == Role::Ingress);
        let embedded_ingress = self
            .services
            .iter()
            .find(|service| service.role == Role::ApiServer)
            .map(|api| ingress_process_mode(api, ingress.is_some()))
            .transpose()?
            == Some(IngressProcessMode::Embedded);
        for service in &self.services {
            if embedded_ingress && service.role == Role::Ingress {
                continue;
            }
            let mut config = if service.config.is_null() {
                Value::Object(Map::new())
            } else {
                service.config.clone()
            };
            let mut environment = service.env.clone();
            if redis_url_uses_tls(&self.redis_url) {
                for (field, name) in [
                    (&self.redis_tls_ca, "ADX_REDIS_TLS_CA"),
                    (&self.redis_tls_cert, "ADX_REDIS_TLS_CERT"),
                    (&self.redis_tls_key, "ADX_REDIS_TLS_KEY"),
                ] {
                    if let Some(path) = field.as_ref().filter(|path| !path.as_os_str().is_empty()) {
                        environment
                            .entry(name.into())
                            .or_insert_with(|| path.display().to_string());
                    }
                }
            }
            let mut admin_socket = None;
            let mut health_url = None;
            let config_path = output_directory.join(format!(
                "{}.{}",
                service.id,
                if service.role == Role::Redis {
                    "conf"
                } else {
                    "json"
                }
            ));
            let mut redis_config_text = None;
            let arguments = match service.role {
                Role::Coordinator => {
                    let fields = config_object_mut(&mut config)?;
                    fields.insert(
                        "redis_url".to_owned(),
                        Value::String(self.redis_url.clone()),
                    );
                    fields.insert(
                        "namespace".to_owned(),
                        Value::String(self.namespace.clone()),
                    );
                    vec!["--config".into(), config_path.display().to_string()]
                }
                Role::Adxlet | Role::ApiServer => {
                    let fields = config_object_mut(&mut config)?;
                    if let Some(environment) = &runtime {
                        fields.insert(
                            "runtime_profile".to_owned(),
                            serde_json::to_value(environment)?,
                        );
                    }
                    fields.remove("coordinator_address");
                    let discovery = fields
                        .entry("discovery".to_owned())
                        .or_insert_with(|| Value::Object(Map::new()))
                        .as_object_mut()
                        .ok_or("discovery config must be an object")?;
                    discovery.insert(
                        "redis_url".to_owned(),
                        Value::String(self.redis_url.clone()),
                    );
                    discovery.insert(
                        "namespace".to_owned(),
                        Value::String(self.namespace.clone()),
                    );
                    if service.role == Role::ApiServer {
                        discovery
                            .entry("poll_seconds".to_owned())
                            .or_insert(Value::from(5));
                        if embedded_ingress {
                            let ingress =
                                ingress.ok_or("embedded Ingress configuration missing")?;
                            let mut control = if ingress.config.is_null() {
                                Value::Object(Map::new())
                            } else {
                                ingress.config.clone()
                            };
                            let control_fields = config_object_mut(&mut control)?;
                            control_fields.insert(
                                "redis_url".to_owned(),
                                Value::String(self.redis_url.clone()),
                            );
                            control_fields.insert(
                                "namespace".to_owned(),
                                Value::String(self.namespace.clone()),
                            );
                            fields.insert(
                                "ingress_mode".to_owned(),
                                Value::String("embedded".into()),
                            );
                            fields.insert("ingress_control".to_owned(), control);
                            environment.extend(ingress.env.clone());
                        } else {
                            fields.insert(
                                "ingress_mode".to_owned(),
                                Value::String("standalone".into()),
                            );
                            fields.remove("ingress_control");
                        }
                    }
                    if service.role == Role::Adxlet {
                        let socket = self.admin_path(service);
                        fields.insert("admin_socket".to_owned(), serde_json::to_value(&socket)?);
                        admin_socket = Some(socket);
                    }
                    vec!["--config".into(), config_path.display().to_string()]
                }
                Role::Ingress => {
                    let fields = config_object_mut(&mut config)?;
                    fields.insert(
                        "redis_url".to_owned(),
                        Value::String(self.redis_url.clone()),
                    );
                    fields.insert(
                        "namespace".to_owned(),
                        Value::String(self.namespace.clone()),
                    );
                    environment.insert(
                        "ADX_INGRESS_CONTROL_CONFIG".into(),
                        config_path.display().to_string(),
                    );
                    vec![]
                }
                Role::Relay => {
                    if !environment.contains_key("ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR") {
                        return Err("Relay requires its control socket directory".into());
                    }
                    vec![]
                }
                Role::Redis => {
                    redis_config_text = Some(RedisConfig::parse(&service.config)?.text()?);
                    vec![config_path.display().to_string()]
                }
                Role::AfsMeta | Role::AfsNode => {
                    let config = AfsServiceConfig::parse(&service.config)?;
                    health_url = config.health_url;
                    vec!["--config".into(), config.config_file.display().to_string()]
                }
            };
            self.apply_tracing(service.role, &mut environment, &mut config)?;
            if matches!(service.role, Role::AfsMeta | Role::AfsNode) {
                // AFS owns its TOML schema. Deployment only wires the chosen file into lifecycle.
            } else if let Some(text) = redis_config_text {
                private_write(&config_path, text.as_bytes())?;
            } else {
                private_write(&config_path, &serde_json::to_vec_pretty(&config)?)?;
            }
            let binary = self.package_dir.join("bin").join(service.role.binary());
            processes.push(Process {
                id: service.id.clone(),
                role: service.role,
                binary,
                args: arguments,
                env: environment,
                admin_socket,
                health_url,
            });
        }
        processes.sort_by_key(|process| process.role);
        Ok(processes)
    }
}

fn workspace_uses_https(affinity: &Value) -> bool {
    affinity.get("enabled") != Some(&Value::Bool(false))
        && affinity
            .get("endpoints")
            .and_then(Value::as_array)
            .is_some_and(|endpoints| {
                endpoints.iter().filter_map(Value::as_str).any(|endpoint| {
                    reqwest::Url::parse(endpoint).is_ok_and(|url| url.scheme() == "https")
                })
            })
}

fn resolve_profile(input: ProfileDeployment) -> Result<Deployment> {
    if input.profile == Profile::Node
        && input
            .service_overrides
            .get(&Role::Adxlet)
            .and_then(|patch| patch.config.as_ref())
            .and_then(|config| config.get("node_id"))
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err("node profile requires config.node_id in the local adxlet override".into());
    }
    let mut deployment: Deployment = serde_saphyr::from_str(input.profile.template())
        .map_err(|error| format!("invalid built-in deployment profile: {error}"))?;
    deployment.schema_version = input.schema_version;
    deployment.with_afs = input.with_afs;
    deployment.artifacts_file = input.artifacts_file;
    if let Some(value) = input.package_dir {
        if let Some(runtime) = &mut deployment.runtime_profile {
            runtime.bootstrap.root = runtime_dir(&value).join("execd").display().to_string();
            runtime.rootfs.path = value
                .join("runtime/adx-runtime-rootfs.img")
                .display()
                .to_string();
        }
        deployment.package_dir = value;
    }
    if let Some(value) = input.state_dir {
        deployment.state_dir = value;
    }
    if let Some(value) = input.redis_url {
        deployment.redis_url = value;
    }
    if let Some(value) = input.redis_password_env {
        deployment.redis_password_env = Some(value);
    }
    if let Some(value) = input.redis_tls_ca {
        deployment.redis_tls_ca = Some(value);
    }
    if let Some(value) = input.redis_tls_cert {
        deployment.redis_tls_cert = Some(value);
    }
    if let Some(value) = input.redis_tls_key {
        deployment.redis_tls_key = Some(value);
    }
    if let Some(value) = input.namespace {
        deployment.namespace = value;
    }
    if let Some(value) = input.restart_delay_ms {
        deployment.restart_delay_ms = value;
    }
    if let Some(value) = input.stop_timeout_seconds {
        deployment.stop_timeout_seconds = value;
    }
    if let Some(value) = input.shutdown_mode {
        deployment.shutdown_mode = value;
    }
    if let Some(patch) = input.logging {
        let mut logging = serde_json::to_value(&deployment.logging)?;
        merge_value(&mut logging, patch);
        deployment.logging = adx_core::compat::from_value(logging)
            .map_err(|error| format!("invalid logging override: {error}"))?;
    }
    if let Some(patch) = input.tracing {
        let mut tracing = serde_json::to_value(&deployment.tracing)?;
        merge_value(&mut tracing, patch);
        deployment.tracing = adx_core::compat::from_value(tracing)
            .map_err(|error| format!("invalid tracing override: {error}"))?;
    }
    if let Some(patch) = input.runtime_profile {
        if let (Some(runtime), Some(class)) = (
            &mut deployment.runtime_profile,
            patch["rootfs"]["runtime_class"].as_str(),
        ) {
            if adx_core::runtime_profile::uses_vm_bootstrap(class) {
                runtime.bootstrap = local_bootstrap(&deployment.package_dir, class)?;
            }
            runtime.select_runtime(class);
        }
        let mut environment = serde_json::to_value(&deployment.runtime_profile)?;
        merge_value(&mut environment, patch);
        deployment.runtime_profile = adx_core::compat::from_value(environment)
            .map_err(|error| format!("invalid environment override: {error}"))?;
    }
    #[derive(Deserialize, Serialize, PartialEq)]
    struct Listener {
        listen: std::net::SocketAddr,
        #[serde(default)]
        tls: bool,
        #[serde(default)]
        allow_http_credentials: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        allowed_routes: Option<Vec<Value>>,
    }
    let http_listeners = input.ingress_http_listen.map(|listen| {
        [Listener {
            listen,
            tls: false,
            allow_http_credentials: true,
            allowed_routes: None,
        }]
    });
    for (role, patch) in input.service_overrides {
        if role == Role::Ingress {
            if let (Some(expected), Some(listeners)) = (
                &http_listeners,
                patch.env.get("ADX_DATA_PLANE_INGRESS_LISTENERS"),
            ) {
                let actual: Vec<Listener> = adx_core::compat::from_str(listeners)?;
                if actual.as_slice() != expected {
                    return Err("ingress_http_listen conflicts with service_overrides.ingress.env.ADX_DATA_PLANE_INGRESS_LISTENERS".into());
                }
            }
        }
        if let (Some(tenant), Some(config)) = (&input.unauthenticated_tenant, &patch.config) {
            if matches!(role, Role::ApiServer | Role::Ingress | Role::Coordinator)
                && config
                    .get("unauthenticated_tenant")
                    .is_some_and(|value| value.as_str() != Some(tenant))
            {
                return Err(format!("unauthenticated_tenant conflicts with service_overrides.{}.config.unauthenticated_tenant", role.name()).into());
            }
            if role == Role::Coordinator
                && config
                    .get("bootstrap_credentials")
                    .is_some_and(|value| value.as_array().is_none_or(|values| !values.is_empty()))
            {
                return Err("unauthenticated_tenant conflicts with service_overrides.coordinator.config.bootstrap_credentials".into());
            }
        }
        let service = deployment
            .services
            .iter_mut()
            .find(|service| service.role == role)
            .ok_or_else(|| format!("profile does not contain role: {}", role.name()))?;
        if let Some(config) = patch.config {
            if !config.is_object() {
                return Err(
                    format!("service override config must be an object: {}", role.name()).into(),
                );
            }
            merge_value(&mut service.config, config);
        }
        service.env.extend(patch.env);
    }
    if input.internal_security == Some(adx_protocol::auth::SecurityMode::Network) {
        for service in &mut deployment.services {
            let Some(config) = service.config.as_object_mut() else {
                continue;
            };
            if matches!(
                service.role,
                Role::Coordinator | Role::Adxlet | Role::Ingress
            ) {
                config.insert("tls".into(), serde_json::json!({"mode": "network"}));
            }
            if service.role == Role::ApiServer {
                config.insert("internal_security".into(), serde_json::json!("network"));
                // Certificate/key can still serve a separately configured public API listener.
                if config.get("loopback_http").and_then(Value::as_bool) == Some(true)
                    || config
                        .get("allow_http_credentials")
                        .and_then(Value::as_bool)
                        == Some(true)
                {
                    for key in ["ca", "certificate", "private_key", "server_name"] {
                        config.remove(key);
                    }
                }
            }
            if service.role == Role::Coordinator {
                if let Some(Value::String(address)) = config.get_mut("advertised_address") {
                    *address = address.replacen("https://", "http://", 1);
                }
            }
            if matches!(service.role, Role::Ingress | Role::Adxlet | Role::Relay) {
                service.env.insert(
                    "ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE".into(),
                    "network".into(),
                );
                service.env.retain(|key, _| {
                    !key.starts_with("ADX_DATA_PLANE_INGRESS_NODE_TLS_")
                        && !key.starts_with("ADX_DATA_PLANE_RELAY_TLS_")
                        && key != "ADX_DATA_PLANE_RELAY_MTLS_CLIENT_CA"
                });
            }
        }
    }
    if let Some(listeners) = http_listeners {
        let ingress = deployment
            .services
            .iter_mut()
            .find(|service| service.role == Role::Ingress)
            .ok_or("ingress_http_listen requires an Ingress role")?;
        ingress.env.insert(
            "ADX_DATA_PLANE_INGRESS_LISTENERS".into(),
            serde_json::to_string(&listeners)?,
        );
        for key in [
            "ADX_DATA_PLANE_INGRESS_TLS_CERT",
            "ADX_DATA_PLANE_INGRESS_TLS_KEY",
            "ADX_DATA_PLANE_INGRESS_TLS_BIND",
        ] {
            ingress.env.remove(key);
        }
    }
    if let Some(tenant) = input.unauthenticated_tenant {
        if tenant.is_empty() || tenant != tenant.trim() {
            return Err(
                "unauthenticated_tenant must be nonempty without surrounding whitespace".into(),
            );
        }
        for service in &mut deployment.services {
            let Some(config) = service.config.as_object_mut() else {
                continue;
            };
            if matches!(
                service.role,
                Role::ApiServer | Role::Ingress | Role::Coordinator
            ) {
                config.insert("unauthenticated_tenant".into(), serde_json::json!(tenant));
            }
            if service.role == Role::Coordinator {
                config.insert("bootstrap_credentials".into(), serde_json::json!([]));
            }
        }
    }
    Ok(deployment)
}

fn merge_value(target: &mut Value, patch: Value) {
    match (target, patch) {
        (Value::Object(target), Value::Object(patch)) => {
            for (key, value) in patch {
                if let Some(target) = target.get_mut(&key) {
                    merge_value(target, value);
                } else {
                    target.insert(key, value);
                }
            }
        }
        (target, patch) => *target = patch,
    }
}

fn default_local_bootstrap(value: &mut Value) -> Result<()> {
    let runtime = &value["runtime_profile"];
    if runtime.get("bootstrap").is_none() && runtime["rootfs"]["type"] == "local" {
        let package = value["package_dir"].as_str().ok_or("missing package_dir")?;
        let class = runtime["rootfs"]["runtime_class"]
            .as_str()
            .unwrap_or_default();
        value["runtime_profile"]["bootstrap"] =
            serde_json::to_value(local_bootstrap(Path::new(package), class)?)?;
    }
    Ok(())
}

// Resolve the profile once. A missing variable is an error only if the
// corresponding input survives decoding, including partial profile overrides.
fn resolve_config(mut source: Value) -> Result<Deployment> {
    use adx_core::compat::decode_known;

    let mut expanded = source.clone();
    let mut failed = false;
    map_string_values(&mut expanded, &mut |text| {
        expand_environment_string(text).or_else(|_| {
            failed = true;
            Ok(text.to_owned())
        })
    })?;
    let profile = expanded.get("profile").is_some();
    let mut deployment = if profile {
        let input = decode_known::<ProfileDeployment>(&mut expanded)
            .map_err(|error| format!("invalid profile configuration: {error}"))?;
        resolve_profile(input)?
    } else {
        default_local_bootstrap(&mut expanded)?;
        decode_known::<Deployment>(&mut expanded)
            .map_err(|error| format!("invalid deployment configuration: {error}"))?
    };

    // Only these service configs are consumed by deployment itself. Others
    // belong to the target binary and must not be projected onto a local schema.
    for (index, service) in deployment.services.iter_mut().enumerate() {
        match service.role {
            Role::Redis => {
                decode_known::<RedisConfig>(&mut service.config)
                    .map_err(|_| "invalid managed Redis config")?;
            }
            Role::AfsMeta | Role::AfsNode => {
                decode_known::<AfsServiceConfig>(&mut service.config)
                    .map_err(|error| format!("invalid AFS config: {error}"))?;
            }
            _ => continue,
        }
        if failed {
            let entry = if profile {
                expanded["service_overrides"].get_mut(service.role.name())
            } else {
                expanded["services"].get_mut(index)
            };
            if let Some(config) = entry.and_then(|entry| entry.get_mut("config")) {
                retain_fields(config, &service.config);
            }
        }
    }
    if failed {
        // Profile overrides are untyped until merged with their defaults.
        if profile {
            expanded["logging"] = serde_json::to_value(&deployment.logging)?;
            expanded["tracing"] = serde_json::to_value(&deployment.tracing)?;
            expanded["runtime_profile"] = serde_json::to_value(&deployment.runtime_profile)?;
        }
        retain_fields(&mut source, &expanded);
        map_string_values(&mut source, &mut expand_environment_string)?;
    }
    Ok(deployment)
}

fn retain_fields(input: &mut Value, shape: &Value) {
    match (input, shape) {
        (Value::Object(fields), Value::Object(known)) => fields.retain(|key, value| {
            if let Some(child) = known.get(key) {
                retain_fields(value, child);
                true
            } else {
                false
            }
        }),
        (Value::Array(items), Value::Array(known)) => {
            for (item, child) in items.iter_mut().zip(known) {
                retain_fields(item, child);
            }
        }
        _ => {}
    }
}

fn map_string_values(
    value: &mut Value,
    transform: &mut impl FnMut(&str) -> Result<String>,
) -> Result<()> {
    match value {
        Value::String(text) => *text = transform(text)?,
        Value::Array(values) => {
            for value in values {
                map_string_values(value, transform)?;
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                map_string_values(value, transform)?;
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
    Ok(())
}

fn expand_environment_string(input: &str) -> Result<String> {
    let mut output = String::with_capacity(input.len());
    let mut cursor = 0;
    while let Some(relative) = input[cursor..].find('$') {
        let start = cursor + relative;
        output.push_str(&input[cursor..start]);
        match input.as_bytes().get(start + 1) {
            Some(b'$') => {
                output.push('$');
                cursor = start + 2;
            }
            Some(b'{') => {
                let expression_start = start + 2;
                let Some(relative_end) = input[expression_start..].find('}') else {
                    return Err("unterminated environment variable reference".into());
                };
                let end = expression_start + relative_end;
                let expression = &input[expression_start..end];
                let (name, default) = expression
                    .split_once(":-")
                    .map_or((expression, None), |(name, default)| (name, Some(default)));
                if !valid_environment_name(name) {
                    return Err(format!("invalid environment variable reference: {name}").into());
                }
                match std::env::var(name) {
                    Ok(value) if !value.is_empty() => output.push_str(&value),
                    Ok(_) | Err(std::env::VarError::NotPresent) => {
                        output.push_str(
                            default.ok_or_else(|| {
                                format!("environment variable is not set: {name}")
                            })?,
                        );
                    }
                    Err(std::env::VarError::NotUnicode(_)) => {
                        return Err(format!("environment variable is not UTF-8: {name}").into());
                    }
                }
                cursor = end + 1;
            }
            _ => {
                output.push('$');
                cursor = start + 1;
            }
        }
    }
    output.push_str(&input[cursor..]);
    Ok(output)
}

fn valid_environment_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte == b'_' || byte.is_ascii_alphabetic())
        && bytes.all(|byte| byte == b'_' || byte.is_ascii_alphanumeric())
}

fn config_object_mut(config: &mut Value) -> Result<&mut Map<String, Value>> {
    config
        .as_object_mut()
        .ok_or_else(|| "service config must be an object".into())
}

pub fn private_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    Ok(())
}
