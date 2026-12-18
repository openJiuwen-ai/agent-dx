//! Authenticated Gateway/Activator contracts. No platform runtime state is persisted here.
use crate::{
    environment::{EnvironmentObservation, EnvironmentPhase},
    AgentBinding, Scope, Service,
};
use serde::{Deserialize, Serialize};

pub const DEADLINE_HEADER: &str = "x-adx-deadline-ms";
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeRequest {
    pub scope: Scope,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivationRequest {
    pub scope: Scope,
    /// Internal retry stays within the AgentBinding selected by this incoming request.
    #[serde(default)]
    pub expected_generation: Option<String>,
    /// Force a Environment observation even if this Activator already activated this generation.
    #[serde(default, rename = "bypasscache")]
    pub bypass_cache: bool,
    /// Raw form-encoded initialization. Parsed only when this Binding is absent.
    #[serde(default)]
    pub parameters: Option<Vec<u8>>,
    /// From a trusted business gateway, never from the public Binding resolve body.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reuse_subject_binding: bool,
    /// Keep the request open while the current Environment is creating, until the deadline.
    #[serde(default)]
    pub wait_ready: bool,
}
/// Explicit pause of the current Environment of one Binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PauseRequest {
    pub scope: Scope,
    /// Checkpoint capture budget in seconds. `None` uses the template policy, then 300 seconds.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
}

/// One authoritative Binding snapshot with the Platform-owned state of its current Environment.
/// Runtime state is read from Platform for every response and never stored by the Agent layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingStatus {
    pub binding: AgentBinding,
    /// `None` when Platform currently has no record for the current Environment.
    pub runtime_phase: Option<EnvironmentPhase>,
    pub ready: bool,
    /// Platform's recorded failure reason for the current Environment, if any.
    pub failure: Option<adx_core::RuntimeFailure>,
}
impl BindingStatus {
    /// Build a snapshot from the authoritative Binding and one Platform observation.
    pub fn new(binding: AgentBinding, observed: Option<EnvironmentObservation>) -> Self {
        Self {
            binding,
            runtime_phase: observed.as_ref().map(|observation| observation.phase),
            ready: observed
                .as_ref()
                .is_some_and(|observation| observation.ready),
            failure: observed.and_then(|observation| observation.failure),
        }
    }
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceSelector {
    pub protocol: crate::Protocol,
    pub port: Option<u16>,
}
impl ServiceSelector {
    /// Returns an error unless the selector identifies exactly one declared service.
    pub fn select(&self, services: &[Service]) -> Result<u16, String> {
        let mut ports = services
            .iter()
            .filter(|service| {
                service.protocol == self.protocol
                    && self.port.is_none_or(|port| port == service.port)
            })
            .map(|service| service.port);
        match (ports.next(), ports.next()) {
            (Some(port), None) => Ok(port),
            _ => Err("service must identify exactly one declared protocol/port".into()),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveRequest {
    pub activation: ActivationRequest,
    pub service: ServiceSelector,
}
/// 启动模式判定（Activator 在 resolve 响应回传；§7 M2-4 接口扩展）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivationKind {
    /// 命中绑定缓存（未做任何 I/O）。
    BindingReuse,
    /// 新建绑定 → 环境冷启动。
    Cold,
    /// 既有绑定，环境从暂停恢复。
    Resumed,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedTarget {
    pub target: Target,
    pub port: u16,
    /// 启动模式；缺省（旧响应）按 `unknown` 处理。
    #[serde(default)]
    pub activation: ActivationKind,
}
/// One read-only Binding snapshot and the immutable template for its actual version.
/// Before first activation, binding is None and template is selected from the desired state.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingView {
    pub binding: Option<AgentBinding>,
    pub template: crate::TemplateVersion,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateRequest {
    pub tenant: String,
    pub name: String,
    pub version: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishRequest {
    pub tenant: String,
    pub template: crate::TemplateDraft,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_id: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasRequest {
    pub tenant: String,
    pub template: String,
    pub alias: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasUpdate {
    pub rules_omitted: bool,
    pub config: crate::alias::AliasConfig,
    pub expected_revision: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasSnapshot {
    pub config: crate::alias::AliasConfig,
    pub revision: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub binding: AgentBinding,
    pub service: Vec<Service>,
}

/// A bounded page of AgentBinding metadata within one tenant/template version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingList {
    pub tenant: String,
    pub template: String,
    pub template_ref: crate::TemplateRef,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub page_token: Option<String>,
}

pub const fn default_page_size() -> usize {
    50
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingPage {
    pub bindings: Vec<AgentBinding>,
    pub next_page_token: Option<String>,
}

impl BindingList {
    pub fn validate(&self) -> crate::ValidationResult {
        for (label, value) in [
            ("tenant", self.tenant.as_str()),
            ("template", self.template.as_str()),
            ("template reference", self.template_ref.name()),
        ] {
            crate::identifier(value, label)?;
        }
        self.template_ref.validate()?;
        validate_page(self.page_size, self.page_token.as_deref())
    }
}

/// Shared bounds of the Agent list endpoints: `page_size` defaults to 50 and is at most 100.
fn validate_page(page_size: usize, page_token: Option<&str>) -> crate::ValidationResult {
    if !(1..=crate::limits::BINDING_PAGE_SIZE).contains(&page_size)
        || page_token.is_some_and(|v| v.len() > 16384)
    {
        return Err("invalid page size or token".into());
    }
    Ok(())
}

/// A bounded page of template names within one tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateList {
    pub tenant: String,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub page_token: Option<String>,
}
/// One template and the latest version published for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplateSummary {
    pub name: String,
    pub latest_version: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TemplatePage {
    pub templates: Vec<TemplateSummary>,
    pub next_page_token: Option<String>,
}

/// A bounded page of the published version numbers of one template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VersionList {
    pub tenant: String,
    pub template: String,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub page_token: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VersionPage {
    pub versions: Vec<String>,
    pub next_page_token: Option<String>,
}

/// A bounded page of the aliases of one template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasList {
    pub tenant: String,
    pub template: String,
    #[serde(default = "default_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub page_token: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasPage {
    pub aliases: Vec<AliasSnapshot>,
    pub next_page_token: Option<String>,
}

impl TemplateList {
    pub fn validate(&self) -> crate::ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        validate_page(self.page_size, self.page_token.as_deref())
    }
}
impl VersionList {
    pub fn validate(&self) -> crate::ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        crate::identifier(&self.template, "template")?;
        validate_page(self.page_size, self.page_token.as_deref())
    }
}
impl AliasList {
    pub fn validate(&self) -> crate::ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        crate::identifier(&self.template, "template")?;
        validate_page(self.page_size, self.page_token.as_deref())
    }
}
