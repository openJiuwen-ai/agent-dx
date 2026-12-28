use crate::{
    audit::{audit, AuditEvent, AuditTarget, Outcome},
    clients::UpstreamError,
};
use adx_agent_core::{alias::Rule as AliasRule, AgentBinding, Scope};
use reqwest::{Method, StatusCode};
use serde_json::Value;

pub struct OperationContext<'a> {
    pub target: &'a crate::authorization::AuthorizedTenant,
    pub actor: &'a crate::session::SessionRecord,
}

impl OperationContext<'_> {
    fn finish_write(
        &self,
        action: &'static str,
        resource: AuditTarget,
        result: Result<Value, UpstreamError>,
        confirmed: impl FnOnce(&Value) -> bool,
    ) -> Result<Value, UpstreamError> {
        let result = match result {
            Ok(value) if !confirmed(&value) => Err(UpstreamError {
                status: StatusCode::BAD_GATEWAY,
                kind: "upstream_outcome_unknown",
            }),
            other => other,
        };
        let outcome = match &result {
            Ok(_) => Outcome::Success,
            Err(error) if error.kind == "upstream_outcome_unknown" => Outcome::Unknown,
            Err(_) => Outcome::Failure,
        };
        audit(AuditEvent::new(
            self.actor,
            &self.target.tenant_id,
            action,
            resource,
            outcome,
        ));
        result
    }
}

pub fn resume_result(wire: Value, expected_id: &str) -> Result<Value, &'static str> {
    use base64::Engine;
    let encoded = wire
        .get("data")
        .and_then(Value::as_str)
        .ok_or("upstream_response_invalid")?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| "upstream_response_invalid")?;
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| "upstream_response_invalid")?;
    if value["environmentId"].as_str() != Some(expected_id) {
        return Err("environment_context_conflict");
    }
    let status = value
        .get("state")
        .and_then(Value::as_str)
        .ok_or("upstream_response_invalid")?;
    Ok(serde_json::json!({"environment_id":expected_id,"status":status}))
}

pub fn resume_rejection(wire: Value, id: &str) -> Value {
    let (kind, message) = match wire["error"]["code"].as_str() {
        Some("INVALID_ARGUMENT") => ("invalid_argument", "恢复参数无效"),
        Some("UNAUTHENTICATED") => ("unauthenticated", "上游认证失败"),
        Some("PERMISSION_DENIED") => ("permission_denied", "平台拒绝访问目标环境"),
        Some("NOT_FOUND") => ("not_found", "目标环境不存在"),
        Some("CONFLICT") => ("conflict", "平台条件不满足，当前环境无法恢复"),
        Some("OUTCOME_UNKNOWN") => ("outcome_unknown", "恢复结果未知，请重新查询原环境"),
        Some("DEADLINE_EXCEEDED") => ("deadline_exceeded", "平台恢复请求超时，请重新查询原环境"),
        Some("RESOURCE_EXHAUSTED") => ("resource_exhausted", "平台资源不足"),
        Some("UNSUPPORTED") => ("unsupported", "平台不支持恢复操作"),
        Some("UNAVAILABLE") => ("unavailable", "平台暂不可用"),
        Some("DATA_LOSS") => ("data_loss", "平台记录不完整"),
        _ => ("wake_rejected", "平台拒绝恢复，请刷新原环境核实"),
    };
    let outcome = match wire["error"]["outcome"].as_str() {
        Some("not_started") => "not_started",
        Some("terminal") => "terminal",
        _ => "unknown",
    };
    serde_json::json!({"environment_id":id,"error":{"kind":kind,"message":message,"outcome":outcome}})
}

pub fn check_active_context(
    binding: &AgentBinding,
    scope: &Scope,
    generation: &str,
    environment: (&str, &str),
) -> Result<(), &'static str> {
    check_context(binding, scope, generation, environment)?;
    if binding.phase != adx_agent_core::BindingPhase::Active {
        return Err("binding_deleting");
    }
    Ok(())
}

pub fn check_context(
    binding: &AgentBinding,
    scope: &Scope,
    generation: &str,
    (slot, expected): (&str, &str),
) -> Result<(), &'static str> {
    if &binding.scope != scope {
        return Err("binding_scope_mismatch");
    }
    if binding.generation != generation {
        return Err("generation_conflict");
    }
    let actual = match slot {
        "current" => Some(&binding.current.environment_id),
        "secondary" => binding
            .secondary
            .as_ref()
            .map(|value| &value.environment.environment_id),
        _ => None,
    };
    if actual.map(String::as_str) != Some(expected) {
        return Err("environment_context_conflict");
    }
    Ok(())
}
/// Publish through the existing API; the Agent allocates the immutable version.
pub async fn publish_version(
    clients: &crate::clients::Clients,
    endpoint: &crate::config::Endpoint,
    tenant: &crate::config::Tenant,
    context: OperationContext<'_>,
    name: &str,
    draft: Value,
    source_version: Option<&str>,
) -> Result<Value, UpstreamError> {
    let target = context.target;
    let result = async {
        if tenant.tenant_id != target.tenant_id {
            return Err(UpstreamError {
                status: StatusCode::FORBIDDEN,
                kind: "tenant_forbidden",
            });
        }
        adx_agent_core::identifier(name, "template").map_err(|_| UpstreamError {
            status: StatusCode::BAD_REQUEST,
            kind: "invalid_template",
        })?;
        if let Some(version) = source_version {
            adx_agent_core::version_number(version).map_err(|_| UpstreamError {
                status: StatusCode::BAD_REQUEST,
                kind: "invalid_version",
            })?;
        }
        let draft: adx_agent_core::TemplateDraft = adx_agent_core::compat::from_value(draft)
            .map_err(|_| UpstreamError {
                status: StatusCode::BAD_REQUEST,
                kind: "invalid_template",
            })?;
        if draft.name != name {
            return Err(UpstreamError {
                status: StatusCode::BAD_REQUEST,
                kind: "template_name_mismatch",
            });
        }
        draft.validate().map_err(|_| UpstreamError {
            status: StatusCode::BAD_REQUEST,
            kind: "invalid_template",
        })?;
        let body = serde_json::to_value(draft).map_err(|_| UpstreamError {
            status: StatusCode::BAD_REQUEST,
            kind: "invalid_template",
        })?;
        let url = crate::clients::Clients::url(&endpoint.base_url, &["templates"])?;
        clients
            .agent_json(tenant, Method::POST, url, Some(&body), endpoint.timeout_ms)
            .await
    }
    .await;
    context.finish_write(
        "console.template.publish",
        AuditTarget {
            template: Some(name.into()),
            ..Default::default()
        },
        result,
        |value| {
            value["template"]["version"]
                .as_str()
                .is_some_and(|v| !v.is_empty())
        },
    )
}

#[derive(serde::Deserialize)]
pub struct AliasInput {
    pub seed: String,
    pub versions: Vec<adx_agent_core::alias::VersionWeight>,
    pub expected_revision: Option<String>,
    #[serde(default, deserialize_with = "alias_rules")]
    pub rules: Option<Vec<AliasRule>>,
}

// Omission preserves the current policy. Only an explicit [] may clear it.
fn alias_rules<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<AliasRule>>, D::Error> {
    serde::Deserialize::deserialize(d).map(Some)
}

/// Validate the page revision and seed, then use the existing upstream revision CAS.
pub async fn update_alias(
    clients: &crate::clients::Clients,
    endpoint: &crate::config::Endpoint,
    tenant: &crate::config::Tenant,
    context: OperationContext<'_>,
    template: &str,
    alias: &str,
    input: &AliasInput,
) -> Result<Value, UpstreamError> {
    let target = context.target;
    let result = async {
        if tenant.tenant_id != target.tenant_id {
            return Err(UpstreamError {
                status: StatusCode::FORBIDDEN,
                kind: "tenant_forbidden",
            });
        }
        let mut config = adx_agent_core::alias::AliasConfig {
            rules: Vec::new(),
            tenant: target.tenant_id.clone(),
            template: template.into(),
            alias: alias.into(),
            seed: input.seed.clone(),
            versions: input.versions.clone(),
        };
        config.validate().map_err(|_| UpstreamError {
            status: StatusCode::BAD_REQUEST,
            kind: "invalid_alias",
        })?;
        let url = crate::clients::Clients::url(
            &endpoint.base_url,
            &["templates", template, "aliases", alias],
        )?;
        let (previous_rules, service_alias) = match clients
            .agent_json(tenant, Method::GET, url.clone(), None, endpoint.timeout_ms)
            .await
        {
            Ok(value) => {
                let snapshot: adx_agent_core::activator::AliasSnapshot =
                    adx_agent_core::compat::from_value(
                        value.get("alias").cloned().unwrap_or(Value::Null),
                    )
                    .map_err(|_| UpstreamError {
                        status: StatusCode::BAD_GATEWAY,
                        kind: "upstream_response_invalid",
                    })?;
                if snapshot.config.tenant != target.tenant_id
                    || snapshot.config.template != template
                    || snapshot.config.alias != alias
                {
                    return Err(UpstreamError {
                        status: StatusCode::BAD_GATEWAY,
                        kind: "upstream_response_invalid",
                    });
                }
                if input.expected_revision.as_deref() != Some(snapshot.revision.as_str()) {
                    return Err(UpstreamError {
                        status: StatusCode::CONFLICT,
                        kind: "revision_conflict",
                    });
                }
                if input.seed != snapshot.config.seed {
                    return Err(UpstreamError {
                        status: StatusCode::CONFLICT,
                        kind: "seed_immutable",
                    });
                }
                (snapshot.config.rules, snapshot.service_pool.is_some())
            }
            Err(error)
                if error.status == StatusCode::NOT_FOUND && input.expected_revision.is_none() =>
            {
                (Vec::new(), false)
            }
            Err(error) => return Err(error),
        };
        let rules = input.rules.as_deref().unwrap_or(&previous_rules);
        if rules
            .iter()
            .any(|rule| !input.versions.iter().any(|v| v.version == rule.version))
        {
            return Err(UpstreamError {
                status: StatusCode::BAD_REQUEST,
                kind: "alias_rule_version_required",
            });
        }
        config.rules = rules.to_vec();
        config.validate().map_err(|_| UpstreamError {
            status: StatusCode::BAD_REQUEST,
            kind: "invalid_alias_rules",
        })?;
        let mut body = serde_json::json!({
            "seed": config.seed,
            "expected_revision": input.expected_revision,
            "versions": config.versions,
            "rules": config.rules,
        });
        if service_alias {
            // Retry the same revision and intent with the same operation id.
            use sha2::{Digest, Sha256};
            let intent = serde_json::json!([target.tenant_id, template, alias, body]);
            body["operation_id"] = Value::String(hex::encode(Sha256::digest(intent.to_string())));
        }
        clients
            .agent_json(tenant, Method::PUT, url, Some(&body), endpoint.timeout_ms)
            .await
    }
    .await;
    context.finish_write(
        "console.alias.update",
        AuditTarget {
            template: Some(template.into()),
            ref_kind: Some("alias".into()),
            reference: Some(alias.into()),
            ..Default::default()
        },
        result,
        |value| {
            value["alias"]["revision"]
                .as_str()
                .is_some_and(|v| !v.is_empty())
        },
    )
}

#[derive(serde::Deserialize)]
struct InstancePage {
    items: Vec<InstanceState>,
    #[serde(rename = "nextPageToken")]
    next_page_token: String,
}

#[derive(serde::Deserialize)]
struct InstanceState {
    id: String,
    tenant_id: String,
    status: String,
}

/// Match only the current environments from the authorized Binding page.
/// Report absence only after exhausting the tenant directory successfully.
pub(crate) async fn batch_environment_statuses(
    clients: &crate::clients::Clients,
    endpoint: &crate::config::Endpoint,
    tenant: &crate::config::Tenant,
    catalog: Value,
) -> Result<Value, UpstreamError> {
    use crate::clients::Clients;
    use serde_json::json;
    use std::collections::{HashMap, HashSet};

    const MAX_PAGES: usize = 4;
    const PAGE_SIZE: usize = 250;
    let invalid = || UpstreamError {
        status: reqwest::StatusCode::BAD_GATEWAY,
        kind: "upstream_response_invalid",
    };
    let catalog: adx_agent_core::activator::BindingCatalogPage =
        adx_agent_core::compat::from_value(catalog).map_err(|_| invalid())?;
    if catalog.bindings.len() > adx_agent_core::limits::BINDING_PAGE_SIZE
        || catalog.bindings.iter().any(|b| {
            b.scope.tenant != tenant.tenant_id
                || b.scope.validate().is_err()
                || b.generation.is_empty()
        })
    {
        return Err(invalid());
    }
    let mut pending: HashSet<_> = catalog
        .bindings
        .iter()
        .map(|b| b.current.environment_id.as_str())
        .filter(|id| !id.is_empty())
        .collect();
    let mut statuses = HashMap::new();
    let mut cursor = String::new();
    let mut seen = HashSet::new();
    for _ in 0..MAX_PAGES {
        if pending.is_empty() {
            break;
        }
        let mut url = Clients::url(&endpoint.base_url, &["api", "instances"])?;
        url.query_pairs_mut()
            .append_pair("pageSize", &PAGE_SIZE.to_string());
        if !cursor.is_empty() {
            url.query_pairs_mut().append_pair("pageToken", &cursor);
        }
        let value = clients
            .json(tenant, reqwest::Method::GET, url, None, endpoint.timeout_ms)
            .await?;
        let page: InstancePage =
            adx_agent_core::compat::from_value(value).map_err(|_| invalid())?;
        if page.items.len() > PAGE_SIZE
            || (!page.next_page_token.is_empty() && !seen.insert(page.next_page_token.clone()))
        {
            return Err(invalid());
        }
        for item in page.items {
            if item.tenant_id != tenant.tenant_id || item.id.is_empty() {
                return Err(invalid());
            }
            if pending.remove(item.id.as_str()) {
                let status = match item.status.as_str() {
                    "pending" | "starting" | "running" | "pausing" | "paused" | "resuming"
                    | "deleting" | "failed" => item.status,
                    _ => "unknown".into(),
                };
                statuses.insert(item.id, status);
            }
        }
        cursor = page.next_page_token;
        if cursor.is_empty() {
            break;
        }
    }
    let partial = !cursor.is_empty() && !pending.is_empty();
    let missing = if partial { "unknown" } else { "absent" };
    let items: Vec<_> = catalog
        .bindings
        .iter()
        .map(|b| {
            let id = &b.current.environment_id;
            json!({"template":b.scope.template,"template_ref":b.scope.template_ref,"binding_id":b.scope.binding_id, "generation":b.generation, "environment_id":id,
            "status":if id.is_empty() {"unknown"} else {statuses.get(id).map_or(missing,String::as_str)}})
        })
        .collect();
    Ok(json!({"items":items,"partial":partial}))
}

/// Query only the public instance view; upstream failures never prove absence.
pub async fn environment_status(
    clients: &crate::clients::Clients,
    endpoint: &crate::config::Endpoint,
    tenant: &crate::config::Tenant,
    id: &str,
    version: &str,
) -> Value {
    let unknown = || serde_json::json!({"environment_id":id,"version":version,"status":"unknown","error":"实例状态查询失败，请重新查询"});
    let Ok(mut url) = crate::clients::Clients::url(&endpoint.base_url, &["api", "instances"])
    else {
        return unknown();
    };
    url.query_pairs_mut().append_pair("instance_id", id);
    match clients
        .json(tenant, reqwest::Method::GET, url, None, endpoint.timeout_ms)
        .await
    {
        Err(error) if error.status == reqwest::StatusCode::NOT_FOUND => {
            serde_json::json!({"environment_id":id,"version":version,"status":"absent"})
        }
        Err(_) => unknown(),
        Ok(value) => {
            let Some(detail) = value
                .as_array()
                .filter(|items| items.len() == 1)
                .and_then(|items| items.first())
            else {
                return unknown();
            };
            if detail.get("id").and_then(Value::as_str) != Some(id)
                || detail.get("tenant_id").and_then(Value::as_str)
                    != Some(tenant.tenant_id.as_str())
            {
                return unknown();
            }
            let Some(status) = detail.get("status").and_then(Value::as_str) else {
                return unknown();
            };
            serde_json::json!({"environment_id":id,"version":version,"status":status})
        }
    }
}

/// Pin deletion to the page's generation in the Activator transaction.
pub async fn delete_binding(
    clients: &crate::clients::Clients,
    endpoint: &crate::config::Endpoint,
    tenant: &crate::config::Tenant,
    target: &crate::authorization::AuthorizedTenant,
    actor: &crate::session::SessionRecord,
    scope: &Scope,
    generation: &str,
) -> Result<Value, UpstreamError> {
    let result = async {
        if scope.tenant != target.tenant_id || tenant.tenant_id != target.tenant_id {
            return Err(UpstreamError {
                status: StatusCode::FORBIDDEN,
                kind: "tenant_forbidden",
            });
        }
        scope.validate().map_err(|_| UpstreamError {
            status: StatusCode::BAD_REQUEST,
            kind: "invalid_scope",
        })?;
        let kind = match scope.template_ref {
            adx_agent_core::TemplateRef::Version(_) => "versions",
            adx_agent_core::TemplateRef::Alias(_) => "aliases",
        };
        let mut url = crate::clients::Clients::url(
            &endpoint.base_url,
            &[
                "templates",
                &scope.template,
                kind,
                scope.template_ref.name(),
                "bindings",
                &scope.binding_id,
            ],
        )?;
        url.query_pairs_mut()
            .append_pair("expected_generation", generation);
        clients
            .agent_json(tenant, Method::DELETE, url, None, endpoint.timeout_ms)
            .await
            .map_err(|mut error| {
                if error.status == StatusCode::CONFLICT {
                    error.kind = "binding_delete_conflict";
                }
                error
            })
    }
    .await;
    let result = OperationContext { target, actor }.finish_write(
        "console.binding.delete",
        AuditTarget {
            template: Some(scope.template.clone()),
            ref_kind: Some(scope.template_ref.kind().into()),
            reference: Some(scope.template_ref.name().into()),
            binding_id: Some(scope.binding_id.clone()),
            generation: Some(generation.into()),
            ..Default::default()
        },
        result,
        |value| value["status"] == "deleted",
    );
    match result {
        Err(error) if error.kind == "upstream_outcome_unknown" => Ok(serde_json::json!({
            "status":"unknown", "message":"删除结果未知，请按 Binding ID 重新查询"
        })),
        result => result,
    }
}
