//! Deployment-owned tenant directory and upstream credential references.
use serde::Deserialize;
use std::{collections::BTreeSet, path::Path};

#[derive(Clone, Deserialize)]
pub struct Endpoint {
    pub base_url: String,
    pub timeout_ms: u64,
}
#[derive(Clone, Deserialize)]
pub struct Ingress {
    pub base_url: String,
    pub connect_timeout_ms: u64,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admin {
    pub admin_id: String,
    pub display_name: String,
    pub token_sha256: String,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tenant {
    pub tenant_id: String,
    pub display_name: String,
    pub admin_token_sha256: String,
    pub upstream_token_file: String,
}
#[derive(Clone, Deserialize)]
pub struct SharedFiles {
    pub mappings_file: String,
    pub directory_entries_limit: usize,
}
#[derive(Clone, Deserialize)]
pub struct ConsoleConfig {
    pub upstream_ca_file: Option<String>,
    pub listen: String,
    pub public_origin: String,
    pub agent_api: Endpoint,
    pub apiserver: Endpoint,
    #[serde(default = "default_upstream_qps")]
    pub upstream_qps: u32,
    pub ingress: Ingress,
    pub shared_files: Option<SharedFiles>,
    pub cookie_secret_file: String,
    #[serde(default = "ttl")]
    pub session_ttl_seconds: u64,
    #[serde(default = "idle")]
    pub terminal_idle_timeout_seconds: u64,
    #[serde(default = "lost")]
    pub terminal_lost_timeout_seconds: u64,
    pub terminal_profiles_file: Option<String>,
    #[serde(default = "preview")]
    pub file_preview_bytes_limit: usize,
    pub platform_admins: Vec<Admin>,
    pub tenants: Vec<Tenant>,
}
pub(crate) fn default_upstream_qps() -> u32 {
    20
}
fn ttl() -> u64 {
    28800
}
fn idle() -> u64 {
    600
}
fn lost() -> u64 {
    30
}
fn preview() -> usize {
    262144
}
fn digest(value: &str) -> bool {
    value.len() == 64 && hex::decode(value).is_ok()
}
impl ConsoleConfig {
    pub fn from_path(path: &str) -> Result<Self, String> {
        let raw = std::fs::read(path).map_err(|_| "console configuration unreadable")?;
        let config: Self = adx_agent_core::compat::from_slice(&raw)
            .map_err(|_| "invalid console configuration")?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<(), String> {
        self.listen
            .parse::<std::net::SocketAddr>()
            .map_err(|_| "invalid listen address")?;
        for endpoint in [
            &self.public_origin,
            &self.agent_api.base_url,
            &self.apiserver.base_url,
            &self.ingress.base_url,
        ] {
            let url = url::Url::parse(endpoint).map_err(|_| "invalid upstream URL")?;
            if url.scheme() != "https"
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err("invalid upstream URL".into());
            }
        }
        let origin = url::Url::parse(&self.public_origin).map_err(|_| "invalid public origin")?;
        if origin.path() != "/" {
            return Err("public origin must not include a path".into());
        }
        if self.terminal_idle_timeout_seconds == 0
            || self.terminal_lost_timeout_seconds == 0
            || self.file_preview_bytes_limit == 0
        {
            return Err("positive terminal and preview limits required".into());
        }
        if self.upstream_qps == 0 {
            return Err("upstream_qps must be positive".into());
        }
        if self.session_ttl_seconds == 0
            || self.ingress.connect_timeout_ms == 0
            || self.agent_api.timeout_ms == 0
            || self.apiserver.timeout_ms == 0
        {
            return Err("positive timeouts required".into());
        }
        if !Path::new(&self.cookie_secret_file).is_absolute() {
            return Err("session secret path must be absolute".into());
        }
        if self.shared_files.as_ref().is_some_and(|f| {
            f.directory_entries_limit == 0 || !Path::new(&f.mappings_file).is_absolute()
        }) {
            return Err("invalid shared files settings".into());
        }
        if self.platform_admins.is_empty() && self.tenants.is_empty() {
            return Err("at least one login identity required".into());
        }
        let mut ids = BTreeSet::new();
        for admin in &self.platform_admins {
            adx_agent_core::identifier(&admin.admin_id, "administrator")?;
            if !ids.insert(&admin.admin_id) || !digest(&admin.token_sha256) {
                return Err("invalid admin directory".into());
            }
        }
        let mut ids = BTreeSet::new();
        for tenant in &self.tenants {
            adx_agent_core::identifier(&tenant.tenant_id, "tenant")?;
            if !ids.insert(&tenant.tenant_id)
                || !digest(&tenant.admin_token_sha256)
                || !Path::new(&tenant.upstream_token_file).is_absolute()
            {
                return Err("invalid tenant directory".into());
            }
        }
        Ok(())
    }
}

#[test]
fn shared_file_hints_do_not_replace_the_mapping_or_limit() {
    let mut input = serde_json::json!({
        "mappings_file":"/data/mappings.json", "directory_entries_limit":100, "future_hint":1
    });
    let settings: SharedFiles = adx_agent_core::compat::from_value(input.clone()).unwrap();
    assert_eq!(settings.directory_entries_limit, 100);
    assert_eq!(settings.mappings_file, "/data/mappings.json");
    input["directory_entries_limit"] = "bad".into();
    assert!(adx_agent_core::compat::from_value::<SharedFiles>(input).is_err());
}
