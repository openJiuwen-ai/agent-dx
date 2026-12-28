use crate::audit::{AuditTarget, OperationAudit, Outcome};
use crate::{
    config::{ConsoleConfig, Tenant},
    session::{LoginInput, Role, SessionRecord, SessionRegistry},
};
use adx_core::compat::Input;
use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde_json::{json, Value};
use std::sync::Arc;

const COOKIE: &str = "adx_console_session";
struct App {
    config: ConsoleConfig,
    sessions: SessionRegistry,
    clients: crate::clients::Clients,
    profiles: Vec<crate::terminal::Profile>,
}
type Shared = Arc<App>;
struct Failure(StatusCode, &'static str, &'static str);
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        if self.1 == "upstream_unauthorized" {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error":{"kind":self.1,"message":"上游认证失败，请检查租户凭据"}})),
            )
                .into_response();
        }
        if self.1 == "console_rate_limited" {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "1")],
                Json(json!({"error":{"kind":self.1,"message":"管理台请求较多，请 1 秒后重试"}})),
            )
                .into_response();
        }
        (
            self.0,
            Json(json!({"error":{"kind":self.1,"message":self.2}})),
        )
            .into_response()
    }
}
fn authenticated(app: &App, headers: &HeaderMap) -> Result<SessionRecord, Failure> {
    let mut cookies = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .filter_map(|(key, value)| (key == COOKIE).then_some(value));
    let cookie = cookies.next().filter(|_| cookies.next().is_none());
    cookie
        .and_then(|value| app.sessions.verify(value))
        .ok_or(Failure(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "未登录或会话已过期",
        ))
}
fn target<'a>(app: &'a App, session: &SessionRecord, id: &str) -> Result<&'a Tenant, Failure> {
    authorized_target(app, session, id).map(|(tenant, _)| tenant)
}

fn authorized_target<'a>(
    app: &'a App,
    session: &SessionRecord,
    id: &str,
) -> Result<(&'a Tenant, crate::authorization::AuthorizedTenant), Failure> {
    let target = crate::authorization::authorize_tenant(session, id)
        .map_err(|kind| Failure(StatusCode::FORBIDDEN, kind, "无权访问该租户"))?;
    let tenant = app
        .config
        .tenants
        .iter()
        .find(|tenant| tenant.tenant_id == id)
        .ok_or(Failure(
            StatusCode::NOT_FOUND,
            "tenant_not_found",
            "租户不存在",
        ))?;
    Ok((tenant, target))
}
fn view(tenant: &Tenant) -> Value {
    json!({"tenant_id":tenant.tenant_id,"display_name":tenant.display_name,
        "modules":{"agent":true}})
}
fn session_view(app: &App, session: &SessionRecord) -> Value {
    let tenant_display_name = session
        .tenant_id
        .as_deref()
        .and_then(|id| app.config.tenants.iter().find(|t| t.tenant_id == id))
        .map(|t| t.display_name.as_str());
    let landing = session.tenant_id.as_ref().map_or_else(
        || "#/tenants".into(),
        |tenant| {
            let encoded: String = url::form_urlencoded::byte_serialize(tenant.as_bytes()).collect();
            format!("#/tenants/{}/templates", encoded.replace('+', "%20"))
        },
    );
    json!({"subject_id":session.subject_id,"role":session.role,"tenant_id":session.tenant_id,
        "tenant_display_name":tenant_display_name,"expires_at":session.expires_at,"landing_path":landing,"shared_files_enabled":app.config.shared_files.is_some()})
}
fn check_origin(app: &App, headers: &HeaderMap) -> Result<(), Failure> {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    if origins.next().and_then(|value| value.to_str().ok())
        != Some(app.config.public_origin.as_str())
        || origins.next().is_some()
    {
        return Err(Failure(
            StatusCode::FORBIDDEN,
            "origin_forbidden",
            "请求来源无效",
        ));
    }
    Ok(())
}
async fn login(
    State(app): State<Shared>,
    headers: HeaderMap,
    input: Result<Json<LoginInput>, axum::extract::rejection::JsonRejection>,
) -> Result<Response, Failure> {
    check_origin(&app, &headers)?;
    if let Err(seconds) = app
        .sessions
        .admit_login(input.as_ref().ok().map(|v| &v.0), std::time::Instant::now())
    {
        let mut response = Failure(
            StatusCode::TOO_MANY_REQUESTS,
            "login_rate_limited",
            "登录请求过多，请稍后再试",
        )
        .into_response();
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from(seconds));
        return Ok(response);
    }
    let invalid = || {
        Failure(
            StatusCode::UNAUTHORIZED,
            "invalid_credentials",
            "身份或管理凭据无效",
        )
    };
    let Json(input) = input.map_err(|_| invalid())?;
    let (session, cookie) = app.sessions.login(&input).map_err(|err| match err {
        crate::session::LoginError::InvalidCredentials => invalid(),
        crate::session::LoginError::Capacity => Failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "session_capacity",
            "当前会话数已达上限，请稍后再试",
        ),
    })?;
    let cookie = HeaderValue::from_str(&format!(
        "{COOKIE}={cookie}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age={}",
        app.config.session_ttl_seconds
    ))
    .map_err(|_| invalid())?;
    Ok((
        [(header::SET_COOKIE, cookie)],
        Json(session_view(&app, &session)),
    )
        .into_response())
}
async fn get_session(
    State(app): State<Shared>,
    headers: HeaderMap,
) -> Result<Json<Value>, Failure> {
    Ok(Json(session_view(&app, &authenticated(&app, &headers)?)))
}
async fn logout(State(app): State<Shared>, headers: HeaderMap) -> Result<Response, Failure> {
    check_origin(&app, &headers)?;
    app.sessions
        .logout(&authenticated(&app, &headers)?.session_id);
    Ok((
        StatusCode::NO_CONTENT,
        [(
            header::SET_COOKIE,
            "adx_console_session=; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=0",
        )],
    )
        .into_response())
}
async fn tenants(
    State(app): State<Shared>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let mut filters = std::collections::BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        if !matches!(
            key.as_ref(),
            "name" | "tenant_id" | "page_size" | "page_token"
        ) || filters
            .insert(key.into_owned(), value.into_owned())
            .is_some()
        {
            return Err(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_query",
                "租户查询无效",
            ));
        }
    }
    let size = filters
        .get("page_size")
        .map_or(Ok(50), |v| v.parse::<usize>())
        .ok()
        .filter(|v| *v > 0 && *v <= 200)
        .ok_or(Failure(
            StatusCode::BAD_REQUEST,
            "invalid_query",
            "分页大小无效",
        ))?;
    let mut items: Vec<_> = app
        .config
        .tenants
        .iter()
        .filter(|tenant| {
            session.role == Role::PlatformAdmin
                || session.tenant_id.as_ref() == Some(&tenant.tenant_id)
        })
        .map(view)
        .filter(|tenant| {
            filters.iter().all(|(key, value)| match key.as_str() {
                "tenant_id" => tenant[key] == *value,
                "name" => tenant["display_name"]
                    .as_str()
                    .is_some_and(|name| name.contains(value)),
                _ => true,
            })
        })
        .collect();
    items.sort_by(|a, b| a["tenant_id"].as_str().cmp(&b["tenant_id"].as_str()));
    let total = items.len();
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use sha2::{Digest, Sha256};
    let context = hex::encode(Sha256::digest(
        serde_json::to_vec(&(
            &session.subject_id,
            session.role,
            &session.tenant_id,
            filters
                .iter()
                .filter(|(key, _)| key.as_str() != "page_token")
                .collect::<Vec<_>>(),
        ))
        .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_query", "查询无效"))?,
    ));
    if let Some(token) = filters.get("page_token") {
        let value: Value = URL_SAFE_NO_PAD
            .decode(token)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .ok_or(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_page_token",
                "游标无效",
            ))?;
        if value["context"] != context {
            return Err(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_page_token",
                "游标无效",
            ));
        }
        let after = value["after"].as_str().ok_or(Failure(
            StatusCode::BAD_REQUEST,
            "invalid_page_token",
            "游标无效",
        ))?;
        items.retain(|item| item["tenant_id"].as_str().is_some_and(|id| id > after));
    }
    let more = items.len() > size;
    items.truncate(size);
    let next = if more {
        items.last().map(|last| {
            URL_SAFE_NO_PAD.encode(json!({"context":context,"after":last["tenant_id"]}).to_string())
        })
    } else {
        None
    };
    Ok(Json(
        json!({"total":total,"tenants":items,"next_page_token":next}),
    ))
}
async fn tenant(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    Ok(Json(view(target(&app, &session, &id)?)))
}
async fn templates(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let value = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["templates"],
            query.as_deref().unwrap_or_default(),
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "上游资源查询失败"))?;
    Ok(Json(value))
}
async fn template_latest(
    State(app): State<Shared>,
    Path((id, name)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let query = {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query
            .append_pair("name", &name)
            .append_pair("page_size", "1");
        query.finish()
    };
    let value = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["templates"],
            &query,
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "模板列表查询失败"))?;
    let summary = value["templates"]
        .as_array()
        .and_then(|items| {
            items
                .iter()
                .find(|item| item["name"].as_str() == Some(name.as_str()))
        })
        .ok_or(Failure(
            StatusCode::NOT_FOUND,
            "template_not_found",
            "模板不存在",
        ))?;
    let version = summary["latest_version"].as_str().ok_or(Failure(
        StatusCode::BAD_GATEWAY,
        "upstream_response_invalid",
        "模板响应无效",
    ))?;
    let value = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["templates", &name, "versions", version],
            "",
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "模板详情查询失败"))?;
    Ok(Json(value))
}
async fn version_bindings(
    State(app): State<Shared>,
    Path((id, name, version)): Path<(String, String, String)>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    adx_agent_core::version_number(&version)
        .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_version", "版本无效"))?;
    let mut params = std::collections::BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        if !matches!(key.as_ref(), "page_size" | "page_token" | "binding_id")
            || params
                .insert(key.into_owned(), value.into_owned())
                .is_some()
        {
            return Err(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_query",
                "查询参数无效或重复",
            ));
        }
    }
    let query = {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in params {
            query.append_pair(&key, &value);
        }
        query.append_pair("template", &name);
        if uri.path().ends_with("/alias-usage") {
            query
                .append_pair("actual_version", &version)
                .append_pair("ref_kind", "aliases");
        } else {
            query
                .append_pair("ref_kind", "versions")
                .append_pair("ref", &version);
        }
        query.finish()
    };
    let value = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["bindings"],
            &query,
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "Binding 查询失败"))?;
    Ok(Json(value))
}
async fn catalog(
    State(app): State<Shared>,
    Path((id, name)): Path<(String, String)>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let collection = if uri.path().ends_with("/versions") {
        "versions"
    } else {
        "aliases"
    };
    adx_agent_core::identifier(&name, "template")
        .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_template", "模板标识无效"))?;
    let value = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["templates", &name, collection],
            query.as_deref().unwrap_or_default(),
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "上游资源查询失败"))?;
    Ok(Json(value))
}
async fn reference(
    State(app): State<Shared>,
    Path((id, name, reference)): Path<(String, String, String)>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let collection = if uri.path().rsplit('/').nth(1) == Some("versions") {
        "versions"
    } else {
        "aliases"
    };
    let template_ref = if collection == "versions" {
        adx_agent_core::TemplateRef::Version(reference.clone())
    } else {
        adx_agent_core::TemplateRef::Alias(reference.clone())
    };
    template_ref
        .validate()
        .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_reference", "引用无效"))?;
    let value = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["templates", &name, collection, &reference],
            "",
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "上游资源查询失败"))?;
    Ok(Json(value))
}
async fn bindings(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let value = binding_page(&app, tenant, query.as_deref()).await?;
    Ok(Json(value))
}
async fn binding_environment_statuses(
    State(app): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let page = binding_page(&app, tenant, query.as_deref()).await?;
    crate::agent_view::batch_environment_statuses(&app.clients, &app.config.apiserver, tenant, page)
        .await
        .map(Json)
        .map_err(|error| Failure(error.status, error.kind, "环境状态获取失败，请重试"))
}
async fn binding_page(app: &App, tenant: &Tenant, query: Option<&str>) -> Result<Value, Failure> {
    app.clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["bindings"],
            query.unwrap_or_default(),
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "Binding 查询失败"))
}
fn binding_scope(
    tenant: &str,
    template: &str,
    kind: &str,
    reference: &str,
    binding_id: &str,
) -> Result<adx_agent_core::Scope, Failure> {
    let template_ref = match kind {
        "versions" => adx_agent_core::TemplateRef::Version(reference.into()),
        "aliases" => adx_agent_core::TemplateRef::Alias(reference.into()),
        _ => {
            return Err(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_reference",
                "引用类型无效",
            ))
        }
    };
    let scope = adx_agent_core::Scope {
        tenant: tenant.into(),
        template: template.into(),
        template_ref,
        binding_id: binding_id.into(),
    };
    scope
        .validate()
        .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_scope", "资源标识无效"))?;
    Ok(scope)
}

async fn binding_response(
    app: &App,
    tenant: &Tenant,
    scope: &adx_agent_core::Scope,
) -> Result<Value, Failure> {
    let kind = match scope.template_ref {
        adx_agent_core::TemplateRef::Version(_) => "versions",
        adx_agent_core::TemplateRef::Alias(_) => "aliases",
    };
    app.clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &[
                "templates",
                &scope.template,
                kind,
                scope.template_ref.name(),
                "bindings",
                &scope.binding_id,
            ],
            "",
            None,
        )
        .await
        .map_err(|error| Failure(error.status, error.kind, "Binding 查询失败"))
}

async fn read_binding(
    app: &App,
    tenant: &Tenant,
    scope: &adx_agent_core::Scope,
) -> Result<adx_agent_core::AgentBinding, Failure> {
    let mut value = binding_response(app, tenant, scope).await?;
    adx_agent_core::compat::from_value(
        value
            .get_mut("binding")
            .map(Value::take)
            .unwrap_or(Value::Null),
    )
    .map_err(|_| {
        Failure(
            StatusCode::BAD_GATEWAY,
            "upstream_response_invalid",
            "Binding 响应无效",
        )
    })
}

async fn binding(
    State(app): State<Shared>,
    Path((id, template, kind, reference, binding)): Path<(String, String, String, String, String)>,
    headers: HeaderMap,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let scope = binding_scope(&id, &template, &kind, &reference, &binding)?;
    let value = binding_response(&app, tenant, &scope).await?;
    Ok(Json(value))
}
#[derive(serde::Deserialize)]
struct DeleteInput {
    expected_generation: String,
}
#[derive(serde::Deserialize)]
struct EnvironmentInput {
    expected_generation: String,
    environment_id: String,
}
#[derive(Clone, Copy)]
enum EnvironmentAction {
    Wake,
    Pause,
    Delete,
}
async fn environment_action(
    action: EnvironmentAction,
    State(app): State<Shared>,
    Path((id, template, kind, reference, binding_id, slot)): Path<(
        String,
        String,
        String,
        String,
        String,
        String,
    )>,
    headers: HeaderMap,
    Json(Input(input)): Json<Input<EnvironmentInput>>,
) -> Result<Response, Failure> {
    let session = authenticated(&app, &headers)?;
    let name = match action {
        EnvironmentAction::Wake => "console.environment.wake",
        EnvironmentAction::Pause => "console.environment.pause",
        EnvironmentAction::Delete => "console.environment.delete",
    };
    let mut operation = OperationAudit::new(
        &session,
        &id,
        name,
        AuditTarget {
            generation: Some(input.expected_generation.clone()),
            environment_id: Some(input.environment_id.clone()),
            slot: Some(slot.clone()),
            ..AuditTarget::binding(&template, &kind, &reference, &binding_id)
        },
    );
    let tenant = target(&app, &session, &id)?;
    check_origin(&app, &headers)?;
    if input.expected_generation.is_empty()
        || adx_agent_core::identifier(&input.environment_id, "environment_id").is_err()
        || matches!(input.environment_id.as_str(), "." | "..")
        || input.environment_id.contains(['/', '\\'])
        || !matches!(slot.as_str(), "current" | "secondary")
    {
        return Err(Failure(
            StatusCode::BAD_REQUEST,
            "invalid_context",
            "缺少或非法目标上下文",
        ));
    }
    let scope = binding_scope(&id, &template, &kind, &reference, &binding_id)?;
    let binding = read_binding(&app, tenant, &scope).await?;
    crate::agent_view::check_active_context(
        &binding,
        &scope,
        &input.expected_generation,
        (&slot, &input.environment_id),
    )
    .map_err(|kind| Failure(StatusCode::CONFLICT, kind, "目标已变化，请刷新"))?;
    let version = if slot == "current" {
        &binding.current.version
    } else {
        &binding
            .secondary
            .as_ref()
            .ok_or(Failure(
                StatusCode::CONFLICT,
                "environment_context_conflict",
                "目标已变化，请刷新",
            ))?
            .environment
            .version
    };
    let status = crate::agent_view::environment_status(
        &app.clients,
        &app.config.apiserver,
        tenant,
        &input.environment_id,
        version,
    )
    .await;
    let state = status["status"].as_str().unwrap_or("unknown");
    match (action, state) {
        (_, "absent") => {
            return Err(Failure(
                StatusCode::NOT_FOUND,
                "environment_absent",
                "环境不存在",
            ))
        }
        (_, "unknown") => {
            return Err(Failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "environment_status_unknown",
                "环境状态未知，请重新查询",
            ))
        }
        (EnvironmentAction::Wake, "paused")
        | (EnvironmentAction::Pause, "running")
        | (EnvironmentAction::Delete, "running" | "paused" | "failed") => (),
        _ => {
            return Err(Failure(
                StatusCode::CONFLICT,
                "environment_state_conflict",
                "当前环境状态不支持该操作，请重新查询",
            ))
        }
    }
    operation.outcome = Outcome::Unknown;
    let result = if matches!(action, EnvironmentAction::Wake) {
        wake_instance(&app, tenant, &input.environment_id).await
    } else {
        change_instance(
            &app,
            tenant,
            &input.environment_id,
            matches!(action, EnvironmentAction::Pause),
        )
        .await
        .map(|v| (StatusCode::OK, v))
    };
    let outcome = match &result {
        Ok((code, _)) if code.is_success() => Outcome::Success,
        Ok((_, body)) if body["error"]["outcome"] == "unknown" => Outcome::Unknown,
        Err(Failure(
            _,
            "wake_outcome_unknown"
            | "environment_outcome_unknown"
            | "upstream_response_invalid"
            | "environment_context_conflict",
            _,
        )) => Outcome::Unknown,
        _ => Outcome::Failure,
    };
    operation.outcome = outcome;
    result.map(|(code, body)| (code, Json(body)).into_response())
}
async fn wake_instance(
    app: &App,
    tenant: &Tenant,
    environment_id: &str,
) -> Result<(StatusCode, Value), Failure> {
    let url = crate::clients::Clients::url(
        &app.config.apiserver.base_url,
        &[
            "api",
            "environment",
            "v1",
            "environments",
            environment_id,
            "resume",
        ],
    )
    .map_err(|error| Failure(error.status, error.kind, "恢复地址配置无效"))?;
    let token = crate::clients::Clients::token(tenant)
        .await
        .map_err(|error| Failure(error.status, error.kind, "上游凭据不可用"))?;
    let response = app
        .clients
        .upstream()
        .await
        .map_err(|error| Failure(error.status, error.kind, "管理台请求较多，请稍后重试"))?
        .post(url)
        .bearer_auth(token)
        .header(
            "x-adx-request-id",
            format!("resume-{}", uuid::Uuid::new_v4()),
        )
        .timeout(std::time::Duration::from_millis(
            app.config.apiserver.timeout_ms,
        ))
        .send()
        .await
        .map_err(|error| {
            Failure(
                if error.is_timeout() {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::BAD_GATEWAY
                },
                "wake_outcome_unknown",
                "恢复结果未知，请重新查询原环境",
            )
        })?;
    let code = response.status();
    if code == StatusCode::UNAUTHORIZED {
        return Err(Failure(
            StatusCode::BAD_GATEWAY,
            "upstream_unauthorized",
            "上游认证失败，请检查租户凭据",
        ));
    }
    if !code.is_success() {
        let wire = response.json().await.unwrap_or(Value::Null);
        let body = crate::agent_view::resume_rejection(wire, environment_id);
        return Ok((code, body));
    }
    let wire = response.json().await.map_err(|_| {
        Failure(
            StatusCode::BAD_GATEWAY,
            "upstream_response_invalid",
            "恢复响应无效，请重新查询原环境",
        )
    })?;
    let result = crate::agent_view::resume_result(wire, environment_id).map_err(|kind| {
        Failure(
            StatusCode::BAD_GATEWAY,
            kind,
            "恢复响应无效，请重新查询原环境",
        )
    })?;
    Ok((StatusCode::OK, result))
}
// The API Server pause budget excludes checkpoint publication. Allow another 30 s
// for publication within the local proxy's 180 s response timeout.
const PAUSE_SECONDS: u64 = 120;
async fn change_instance(
    app: &App,
    tenant: &Tenant,
    id: &str,
    pause: bool,
) -> Result<Value, Failure> {
    use crate::clients::Clients;
    use std::time::Duration;
    let mut segments = vec!["api", "environment", "v1", "environments", id];
    if pause {
        segments.push("pause");
    }
    let url = Clients::url(&app.config.apiserver.base_url, &segments)
        .map_err(|error| Failure(error.status, error.kind, "环境地址配置无效"))?;
    let token = Clients::token(tenant)
        .await
        .map_err(|error| Failure(error.status, error.kind, "上游凭据不可用"))?;
    let request_id = format!(
        "{}-console-{}",
        if pause { "pause" } else { "delete" },
        uuid::Uuid::new_v4()
    );
    let http = app
        .clients
        .upstream()
        .await
        .map_err(|error| Failure(error.status, error.kind, "管理台请求较多，请稍后重试"))?;
    let request = if pause {
        http.post(url)
            .header("x-adx-request-id", &request_id)
            .timeout(Duration::from_secs(PAUSE_SECONDS + 30))
            .json(&json!({"timeoutSeconds":PAUSE_SECONDS}))
    } else {
        http.delete(url)
            .header("x-request-id", &request_id)
            .timeout(Duration::from_millis(app.config.apiserver.timeout_ms))
            .json(&json!({}))
    };
    let unknown = || {
        Failure(
            StatusCode::BAD_GATEWAY,
            "environment_outcome_unknown",
            "操作结果未知，请重新查询原环境后再决定是否重试",
        )
    };
    let response = request
        .bearer_auth(token)
        .send()
        .await
        .map_err(|_| unknown())?;
    let code = response.status();
    if code == StatusCode::UNAUTHORIZED {
        return Err(Failure(
            StatusCode::BAD_GATEWAY,
            "upstream_unauthorized",
            "上游认证失败，请检查租户凭据",
        ));
    }
    let wire = response.json::<Value>().await.map_err(|_| unknown())?;
    if !code.is_success() {
        if code.is_server_error()
            || code == StatusCode::REQUEST_TIMEOUT
            || wire["error"]["code"] == "OUTCOME_UNKNOWN"
        {
            return Err(unknown());
        }
        return Err(Failure(
            code,
            "environment_rejected",
            "平台拒绝了环境操作，请重新查询状态",
        ));
    }
    if !valid_instance_receipt(&wire, id, pause.then_some(request_id.as_str())) {
        return Err(unknown());
    }
    Ok(json!({"environment_id":id,"status":if pause{"paused"}else{"deleted"}}))
}

pub(crate) fn valid_instance_receipt(wire: &Value, id: &str, pause_request: Option<&str>) -> bool {
    use base64::Engine;
    if wire["code"] != 200 {
        return false;
    }
    let Some(request) = pause_request else {
        return wire.get("data") == Some(&Value::Null);
    };
    let Some(receipt) = wire["data"]
        .as_str()
        .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
    else {
        return false;
    };
    receipt["environmentId"] == id
        && receipt["state"] == "paused"
        && receipt["snapshotId"] == request
}

#[derive(serde::Deserialize)]
struct PublishInput {
    template: Value,
    source_version: Option<String>,
}
async fn publish(
    State(app): State<Shared>,
    Path((id, name)): Path<(String, String)>,
    headers: HeaderMap,
    Json(Input(input)): Json<Input<PublishInput>>,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let (tenant, target) = authorized_target(&app, &session, &id)?;
    check_origin(&app, &headers)?;
    if input.source_version.is_none() {
        // The upstream publish API allocates another version for an existing name.
        // Guard the create form without assuming the template directory is complete.
        adx_agent_core::identifier(&name, "template")
            .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_template", "模板名无效"))?;
        let catalog = app
            .clients
            .agent(
                &app.config,
                tenant,
                reqwest::Method::GET,
                &["templates", &name, "versions"],
                "page_size=1",
                None,
            )
            .await
            .map_err(|e| Failure(e.status, e.kind, "查询模板名失败，请稍后重试"))?;
        let versions = catalog["versions"].as_array().ok_or(Failure(
            StatusCode::BAD_GATEWAY,
            "invalid_catalog",
            "无法确定模板名是否可用",
        ))?;
        if !versions.is_empty() || catalog["total"].as_u64().is_some_and(|count| count > 0) {
            return Err(Failure(
                StatusCode::CONFLICT,
                "template_exists",
                "模板名已存在，请更换名称或进入已有模板创建新版本",
            ));
        }
    }
    let value = crate::agent_view::publish_version(
        &app.clients,
        &app.config.agent_api,
        tenant,
        crate::agent_view::OperationContext {
            target: &target,
            actor: &session,
        },
        &name,
        input.template,
        input.source_version.as_deref(),
    )
    .await
    .map_err(|error| {
        Failure(
            error.status,
            error.kind,
            match error.kind {
                "invalid_template" => "模板配置无效，请检查镜像、资源、挂载和生命周期设置",
                "invalid_version" => "来源版本号无效",
                "upstream_outcome_unknown" => "版本发布结果未知，请刷新版本列表核实后再操作",
                _ => "版本发布失败，请刷新核实",
            },
        )
    })?;
    Ok(Json(value))
}
async fn put_alias(
    State(app): State<Shared>,
    Path((id, name, alias)): Path<(String, String, String)>,
    headers: HeaderMap,
    Json(Input(input)): Json<Input<crate::agent_view::AliasInput>>,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let (tenant, target) = authorized_target(&app, &session, &id)?;
    check_origin(&app, &headers)?;
    let value = crate::agent_view::update_alias(
        &app.clients,
        &app.config.agent_api,
        tenant,
        crate::agent_view::OperationContext {
            target: &target,
            actor: &session,
        },
        &name,
        &alias,
        &input,
    )
    .await
    .map_err(|error| {
        let message = match (error.kind, error.status) {
            ("alias_rule_version_required", _) => "请为每条规则选择版本列表中的目标版本",
            ("invalid_alias_rules", _) => {
                "请检查规则格式。最多 100 条，每条匹配表达式不超过 4096 字节"
            }
            ("invalid_alias", _) => "请检查别名与版本号，版本不能重复，权重总和必须大于 0",
            ("upstream_outcome_unknown", _) => "保存结果未知，请刷新核实后再操作",
            (_, StatusCode::CONFLICT) => "别名已变化，请刷新后重新编辑",
            (_, StatusCode::BAD_REQUEST) => "请检查版本是否已发布，以及权重和规则是否有效",
            (_, StatusCode::FORBIDDEN) => "Agent 接口鉴权失败，请检查租户授权",
            _ => "别名保存失败，请刷新核实",
        };
        Failure(error.status, error.kind, message)
    })?;
    Ok(Json(value))
}
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EnvironmentQuery {
    expected_generation: Option<String>,
    environment_id: Option<String>,
}
impl EnvironmentQuery {
    pub(crate) fn context(&self) -> Result<Option<(&str, &str)>, &'static str> {
        match (&self.expected_generation, &self.environment_id) {
            (None, None) => Ok(None),
            (Some(generation), Some(environment))
                if !generation.is_empty() && !environment.is_empty() =>
            {
                Ok(Some((generation, environment)))
            }
            _ => Err("invalid_context"),
        }
    }
}
async fn environment(
    State(app): State<Shared>,
    Path((id, template, kind, reference, binding_id, slot)): Path<(
        String,
        String,
        String,
        String,
        String,
        String,
    )>,
    headers: HeaderMap,
    axum::extract::Query(input): axum::extract::Query<EnvironmentQuery>,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let tenant = target(&app, &session, &id)?;
    let scope = binding_scope(&id, &template, &kind, &reference, &binding_id)?;
    let binding = read_binding(&app, tenant, &scope).await?;
    if binding.scope != scope {
        return Err(Failure(
            StatusCode::BAD_GATEWAY,
            "binding_scope_mismatch",
            "Binding 身份不匹配",
        ));
    }
    if let Some((generation, environment)) = input
        .context()
        .map_err(|kind| Failure(StatusCode::BAD_REQUEST, kind, "查询上下文无效"))?
    {
        crate::agent_view::check_context(&binding, &scope, generation, (&slot, environment))
            .map_err(|kind| Failure(StatusCode::CONFLICT, kind, "绑定已变化，请刷新"))?;
    }
    let environment = match slot.as_str() {
        "current" => &binding.current,
        "secondary" => {
            &binding
                .secondary
                .as_ref()
                .ok_or(Failure(
                    StatusCode::NOT_FOUND,
                    "environment_absent",
                    "次要实例不存在",
                ))?
                .environment
        }
        _ => {
            return Err(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_slot",
                "实例槽位无效",
            ));
        }
    };
    let status = crate::agent_view::environment_status(
        &app.clients,
        &app.config.apiserver,
        tenant,
        &environment.environment_id,
        &environment.version,
    )
    .await;
    Ok(Json(json!({"environment":status})))
}
async fn delete_binding(
    State(app): State<Shared>,
    Path((id, template, kind, reference, binding_id)): Path<(
        String,
        String,
        String,
        String,
        String,
    )>,
    headers: HeaderMap,
    Json(Input(input)): Json<Input<DeleteInput>>,
) -> Result<Json<Value>, Failure> {
    let session = authenticated(&app, &headers)?;
    let (tenant, target) = authorized_target(&app, &session, &id)?;
    check_origin(&app, &headers)?;
    if input.expected_generation.is_empty() {
        return Err(Failure(
            StatusCode::BAD_REQUEST,
            "invalid_generation",
            "缺少页面代次",
        ));
    }
    let scope = binding_scope(&id, &template, &kind, &reference, &binding_id)?;
    let value = crate::agent_view::delete_binding(
        &app.clients,
        &app.config.agent_api,
        tenant,
        &target,
        &session,
        &scope,
        &input.expected_generation,
    )
    .await
    .map_err(|error| {
        Failure(
            error.status,
            error.kind,
            if error.kind == "binding_delete_conflict" {
                "Binding 删除冲突，请刷新并核实绑定及关联环境后再操作"
            } else {
                "Binding 删除失败，请刷新后核实"
            },
        )
    })?;
    Ok(Json(value))
}
async fn no_store(request: axum::extract::Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'self'; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::STRICT_TRANSPORT_SECURITY,
        HeaderValue::from_static("max-age=31536000"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
        .headers_mut()
        .insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}
pub(crate) fn download_disposition(path: &str) -> String {
    let name = path
        .rsplit('/')
        .next()
        .filter(|v| !v.is_empty())
        .unwrap_or("download");
    // Keep simple ASCII names intact. Other names use a safe extension-only fallback.
    let fallback = if name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_ .".contains(&b))
    {
        name.to_owned()
    } else if let Some(ext) = name.rsplit_once('.').map(|(_, ext)| ext).filter(|ext| {
        (1..=16).contains(&ext.len()) && ext.bytes().all(|b| b.is_ascii_alphanumeric())
    }) {
        format!("download.{ext}")
    } else {
        "download".into()
    };
    let encoded: String = url::form_urlencoded::byte_serialize(name.as_bytes()).collect();
    format!(
        "attachment; filename=\"{fallback}\"; filename*=UTF-8''{}",
        encoded.replace('+', "%20").replace('*', "%2A")
    )
}

async fn file_route(
    State(app): State<Shared>,
    Path((id, template, kind, reference, binding_id)): Path<(
        String,
        String,
        String,
        String,
        String,
    )>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
) -> Result<Response, Failure> {
    let session = authenticated(&app, &headers)?;
    let action = if uri.path().ends_with("/download") {
        "console.file.download"
    } else if uri.path().ends_with("/mounts") {
        "console.file.mounts"
    } else {
        "console.file.read"
    };
    let mut operation = OperationAudit::new(
        &session,
        &id,
        action,
        AuditTarget::binding(&template, &kind, &reference, &binding_id),
    );
    let tenant = target(&app, &session, &id)?;
    let fail = |kind| {
        Failure(
            match kind {
                "file_not_found" => StatusCode::NOT_FOUND,
                "file_access_denied" => StatusCode::FORBIDDEN,
                "path_escape" | "invalid_query" => StatusCode::BAD_REQUEST,
                "symlink_not_allowed" | "mount_boundary_crossed" => StatusCode::FORBIDDEN,
                "preview_too_large" | "directory_too_large" => StatusCode::PAYLOAD_TOO_LARGE,
                "binary_file" => StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "binding_deleting"
                | "generation_conflict"
                | "environment_context_conflict"
                | "mount_context_conflict"
                | "volume_identity_conflict"
                | "shared_mount_unsupported" => StatusCode::CONFLICT,
                _ => StatusCode::SERVICE_UNAVAILABLE,
            },
            kind,
            "文件读取不可用或上下文已变化，请刷新",
        )
    };
    let mut params = std::collections::BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        if !matches!(
            key.as_ref(),
            "slot" | "expected_generation" | "environment_id" | "mount_id" | "path" | "mode"
        ) || params
            .insert(key.into_owned(), value.into_owned())
            .is_some()
        {
            return Err(fail("invalid_query"));
        }
    }
    let required = |key| {
        params
            .get(key)
            .filter(|v| !v.is_empty())
            .map(String::as_str)
            .ok_or_else(|| fail("invalid_query"))
    };
    if operation.action == "console.file.read" && params.get("mode").is_some_and(|v| v == "list") {
        operation.action = "console.file.list";
    }
    operation.target.slot = params.get("slot").cloned();
    operation.target.generation = params.get("expected_generation").cloned();
    operation.target.environment_id = params.get("environment_id").cloned();
    operation.target.mount_id = params.get("mount_id").cloned();
    operation.target.path = params.get("path").cloned();
    let slot = required("slot")?;
    let generation = required("expected_generation")?;
    let environment = required("environment_id")?;
    let scope = binding_scope(&id, &template, &kind, &reference, &binding_id)
        .map_err(|_| fail("invalid_query"))?;
    let ctx = crate::storage_http::context(
        &app.clients,
        &app.config,
        tenant,
        &scope,
        generation,
        slot,
        environment,
    )
    .await
    .map_err(fail)?;
    if uri.path().ends_with("/mounts") {
        let mut mounts = Vec::new();
        for (index, mount) in ctx.mounts.iter().enumerate() {
            let value = match crate::storage_http::resolve(
                &app.clients,
                &app.config,
                tenant,
                &ctx,
                index,
                slot,
            )
            .await
            {
                Ok(resolved) => {
                    json!({"mount_id":resolved.id,"slot":slot,"source_kind":"volume","target":mount.target,"volume_id":mount.volume_id,"volume_uid":ctx.binding.volumes.get(mount.volume_id.as_deref().unwrap_or_default()),"read_only":true,"availability":"available","error":null})
                }
                Err(kind) => {
                    json!({"mount_id":null,"slot":slot,"target":mount.target,"read_only":true,"availability":if kind=="shared_mount_unsupported" {"unsupported"} else {"unavailable"},"error":{"kind":kind}})
                }
            };
            mounts.push(value);
        }
        operation.outcome = Outcome::Success;
        return Ok(Json(json!({"access_mode":"shared_storage","mounts":mounts})).into_response());
    }
    let mount_id = required("mount_id")?;
    // The index only selects a candidate. Verify its complete identity before opening.
    let index = mount_id
        .split_once(':')
        .and_then(|(index, _)| index.parse::<usize>().ok())
        .ok_or_else(|| fail("mount_context_conflict"))?;
    let resolved =
        crate::storage_http::resolve(&app.clients, &app.config, tenant, &ctx, index, slot)
            .await
            .map_err(fail)?;
    if resolved.id != mount_id {
        return Err(fail("mount_context_conflict"));
    }
    let path = params.get("path").map_or("", String::as_str);
    let excluded = crate::files::excluded_subtrees(&resolved.target, &ctx.mounts);
    crate::files::check_excluded(path, &excluded).map_err(fail)?;
    let relative = path.to_owned();
    let (file, identity) = tokio::task::spawn_blocking(move || {
        let file = crate::storage_http::open(&resolved, &relative)?;
        Ok((file, resolved.identity))
    })
    .await
    .map_err(|_| fail("shared_storage_unavailable"))?
    .map_err(fail)?;
    let fresh = crate::storage_http::context(
        &app.clients,
        &app.config,
        tenant,
        &scope,
        generation,
        slot,
        environment,
    )
    .await
    .map_err(fail)?;
    let fresh =
        crate::storage_http::resolve(&app.clients, &app.config, tenant, &fresh, index, slot)
            .await
            .map_err(fail)?;
    if fresh.identity != identity {
        return Err(fail("mount_context_conflict"));
    }
    let mut response = if uri.path().ends_with("/download") {
        let file = tokio::fs::File::from_std(file);
        if !file
            .metadata()
            .await
            .map_err(|_| fail("shared_storage_unavailable"))?
            .is_file()
        {
            return Err(fail("not_regular_file"));
        }
        operation.outcome = Outcome::Unknown;
        let audit = operation;
        let stream =
            futures_util::stream::try_unfold((file, audit), |(mut file, mut audit)| async move {
                use tokio::io::AsyncReadExt;
                let mut bytes = vec![0u8; 65536];
                let length = match file.read(&mut bytes).await {
                    Ok(length) => length,
                    Err(error) => {
                        audit.finish(Outcome::Failure);
                        return Err(error);
                    }
                };
                bytes.truncate(length);
                if length == 0 {
                    audit.outcome = Outcome::Success;
                }
                Ok::<_, std::io::Error>(if length == 0 {
                    None
                } else {
                    Some((bytes, (file, audit)))
                })
            });
        let disposition = download_disposition(path);
        (
            [
                (header::CONTENT_TYPE, "application/octet-stream"),
                (header::CONTENT_DISPOSITION, disposition.as_str()),
            ],
            axum::body::Body::from_stream(stream),
        )
            .into_response()
    } else if params.get("mode").map(String::as_str) == Some("list") {
        let limit = app
            .config
            .shared_files
            .as_ref()
            .map_or(1000, |c| c.directory_entries_limit);
        let path = path.to_owned();
        let entries = tokio::task::spawn_blocking(move || {
            crate::files::list_directory(file, limit, &path, &excluded)
        })
        .await
        .map_err(|_| fail("shared_storage_unavailable"))?
        .map_err(fail)?;
        operation.outcome = Outcome::Success;
        Json(json!({"entries":entries})).into_response()
    } else if params.get("mode").map(String::as_str) == Some("read") {
        let limit = app.config.file_preview_bytes_limit;
        let text = tokio::task::spawn_blocking(move || crate::files::preview(file, limit))
            .await
            .map_err(|_| fail("shared_storage_unavailable"))?
            .map_err(fail)?;
        operation.outcome = Outcome::Success;
        Json(json!({"text":text})).into_response()
    } else {
        return Err(fail("invalid_query"));
    };
    response.headers_mut().insert(
        "x-adx-console-file-source",
        HeaderValue::from_static("shared-storage"),
    );
    Ok(response)
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TerminalQuery {
    expected_generation: String,
    environment_id: String,
}
async fn terminal(
    State(app): State<Shared>,
    Path((id, template, kind, reference, binding_id, slot)): Path<(
        String,
        String,
        String,
        String,
        String,
        String,
    )>,
    headers: HeaderMap,
    axum::extract::RawQuery(raw): axum::extract::RawQuery,
    ws: Result<
        axum::extract::WebSocketUpgrade,
        axum::extract::ws::rejection::WebSocketUpgradeRejection,
    >,
) -> Result<Response, Failure> {
    let session = authenticated(&app, &headers)?;
    let mut operation = OperationAudit::new(
        &session,
        &id,
        "terminal_open_failed",
        AuditTarget {
            slot: Some(slot.clone()),
            ..AuditTarget::binding(&template, &kind, &reference, &binding_id)
        },
    );
    let tenant = target(&app, &session, &id)?;
    check_origin(&app, &headers)?;
    let mut query = serde_json::Map::new();
    for (key, value) in url::form_urlencoded::parse(raw.as_deref().unwrap_or_default().as_bytes()) {
        if query
            .insert(key.into_owned(), Value::String(value.into_owned()))
            .is_some()
        {
            return Err(Failure(
                StatusCode::BAD_REQUEST,
                "invalid_query",
                "查询参数重复",
            ));
        }
    }
    let input: TerminalQuery = adx_agent_core::compat::from_value(Value::Object(query))
        .map_err(|_| Failure(StatusCode::BAD_REQUEST, "invalid_context", "终端上下文无效"))?;
    operation.target.generation = Some(input.expected_generation.clone());
    operation.target.environment_id = Some(input.environment_id.clone());
    if input.expected_generation.is_empty()
        || input.environment_id.is_empty()
        || !matches!(slot.as_str(), "current" | "secondary")
    {
        return Err(Failure(
            StatusCode::BAD_REQUEST,
            "invalid_context",
            "终端上下文无效",
        ));
    }
    let scope = binding_scope(&id, &template, &kind, &reference, &binding_id)?;
    let binding = read_binding(&app, tenant, &scope).await?;
    crate::agent_view::check_active_context(
        &binding,
        &scope,
        &input.expected_generation,
        (&slot, &input.environment_id),
    )
    .map_err(|k| Failure(StatusCode::CONFLICT, k, "目标已变化，请刷新"))?;
    let environment = if slot == "current" {
        &binding.current
    } else {
        &binding
            .secondary
            .as_ref()
            .ok_or(Failure(
                StatusCode::CONFLICT,
                "environment_context_conflict",
                "实例已变化",
            ))?
            .environment
    };
    let status = crate::agent_view::environment_status(
        &app.clients,
        &app.config.apiserver,
        tenant,
        &input.environment_id,
        &environment.version,
    )
    .await;
    if status["status"] != "running" {
        return Err(Failure(
            StatusCode::CONFLICT,
            "terminal_environment_not_running",
            "环境未运行，请先查询状态或显式恢复",
        ));
    }
    let snapshot = app
        .clients
        .agent(
            &app.config,
            tenant,
            reqwest::Method::GET,
            &["templates", &template, "versions", &environment.version],
            "",
            None,
        )
        .await
        .map_err(|e| Failure(e.status, e.kind, "模板查询失败"))?;
    let snapshot: adx_agent_core::TemplateVersion =
        adx_agent_core::compat::from_value(snapshot.get("template").cloned().unwrap_or(snapshot))
            .map_err(|_| {
            Failure(
                StatusCode::BAD_GATEWAY,
                "upstream_response_invalid",
                "模板响应无效",
            )
        })?;
    let profile = app
        .profiles
        .iter()
        .find(|p| p.tenant == id && p.template == template && p.version == environment.version)
        .ok_or(Failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "terminal_profile_unavailable",
            "终端配置不可用",
        ))?
        .clone();
    let cwd = crate::terminal::terminal_cwd(&profile, &id, &snapshot, &binding.parameters)
        .map_err(|k| Failure(StatusCode::CONFLICT, k, "终端工作目录不可用"))?;
    let protocol = crate::terminal::PtyProtocol::new(&profile, &cwd, 80, 24)
        .map_err(|k| Failure(StatusCode::SERVICE_UNAVAILABLE, k, "终端配置无效"))?;
    let url = crate::terminal::pty_url(
        &app.config.ingress,
        &input.environment_id,
        &profile.adapter,
        80,
        24,
    )
    .map_err(|k| Failure(StatusCode::SERVICE_UNAVAILABLE, k, "终端地址无效"))?;
    let token = crate::clients::Clients::token(tenant)
        .await
        .map_err(|e| Failure(e.status, e.kind, "上游凭据不可用"))?;
    let upgrade = ws.map_err(|_| {
        Failure(
            StatusCode::BAD_REQUEST,
            "websocket_required",
            "需要 WebSocket 升级",
        )
    })?;
    let fresh = read_binding(&app, tenant, &scope).await?;
    crate::agent_view::check_active_context(
        &fresh,
        &scope,
        &input.expected_generation,
        (&slot, &input.environment_id),
    )
    .map_err(|k| Failure(StatusCode::CONFLICT, k, "目标已变化，请刷新"))?;
    let meta = json!({"type":"meta","tenant":id,"scope":scope,"slot":slot,"environment_id":input.environment_id,"profile_revision":profile.revision,"backend":"pty_adapter","method":"execd_pty"});
    Ok(upgrade
        .max_message_size(262144)
        .on_upgrade(move |socket| async move {
            let headers = headers;
            let active = || authenticated(&app, &headers).is_ok();
            let hooks = crate::terminal::BridgeHooks {
                active,
                opened: || {
                    operation.record("terminal_opened", Outcome::Success);
                    operation.action = "terminal_closed";
                    operation.outcome = Outcome::Unknown;
                },
            };
            let result = crate::terminal::bridge(
                socket,
                url,
                token,
                protocol,
                meta,
                crate::terminal::BridgeLimits {
                    connect_ms: app.config.ingress.connect_timeout_ms,
                    idle_seconds: app.config.terminal_idle_timeout_seconds,
                    lost_seconds: app.config.terminal_lost_timeout_seconds,
                    tls: Some(app.clients.trust.websocket.clone()),
                },
                hooks,
            )
            .await;
            let outcome = if operation.action == "terminal_closed" && result.is_ok() {
                Outcome::Success
            } else {
                Outcome::Failure
            };
            operation.finish(outcome);
        })
        .into_response())
}
pub fn router(config: ConsoleConfig, secret: Vec<u8>) -> Result<Router, String> {
    config.validate()?;
    build_router(config, secret)
}
pub(crate) fn build_router(config: ConsoleConfig, secret: Vec<u8>) -> Result<Router, String> {
    let clients =
        crate::clients::Clients::with_ca(config.upstream_ca_file.as_deref(), config.upstream_qps)?;
    let profiles: Vec<crate::terminal::Profile> = match &config.terminal_profiles_file {
        Some(path) => serde_json::from_slice(
            &std::fs::read(path).map_err(|_| "terminal profiles unreadable")?,
        )
        .map_err(|_| "terminal profiles invalid")?,
        None => Vec::new(),
    };
    let mut identities = std::collections::BTreeSet::new();
    for profile in &profiles {
        profile.validate()?;
        if !identities.insert((&profile.tenant, &profile.template, &profile.version)) {
            return Err("duplicate terminal profile".into());
        }
    }
    let sessions = SessionRegistry::new(
        secret,
        config.session_ttl_seconds,
        config
            .platform_admins
            .iter()
            .map(|admin| (admin.admin_id.clone(), admin.token_sha256.clone()))
            .collect(),
        config
            .tenants
            .iter()
            .map(|tenant| (tenant.tenant_id.clone(), tenant.admin_token_sha256.clone()))
            .collect(),
    )?;
    let change = |action| {
        move |state, path, headers, input| environment_action(action, state, path, headers, input)
    };
    Ok(Router::new()
        .route("/", get(|| async { axum::response::Redirect::temporary("/console/") }))
        .route("/console/", get(|| async { axum::response::Html(include_str!("../frontend/dist/index.html")) }))
        .route("/console/console.js", get(|| async { ([(header::CONTENT_TYPE,"text/javascript; charset=utf-8")],include_str!("../frontend/dist/console.js")) }))
        .route("/console/console.css", get(|| async { ([(header::CONTENT_TYPE,"text/css; charset=utf-8")],include_str!("../frontend/dist/console.css")) }))
        .route("/api/console/v1/session", get(get_session).post(login).delete(logout))
        .route("/api/console/v1/tenants", get(tenants))
        .route("/api/console/v1/tenants/{id}", get(tenant))
        .route("/api/console/v1/tenants/{id}/templates", get(templates))
        .route("/api/console/v1/tenants/{id}/templates/{name}", get(template_latest))
        .route("/api/console/v1/tenants/{id}/templates/{name}/versions", get(catalog).post(publish))
        .route("/api/console/v1/tenants/{id}/templates/{name}/aliases", get(catalog))
        .route("/api/console/v1/tenants/{id}/templates/{name}/versions/{reference}", get(reference))
        .route("/api/console/v1/tenants/{id}/templates/{name}/versions/{reference}/bindings", get(version_bindings))
        .route("/api/console/v1/tenants/{id}/templates/{name}/versions/{reference}/alias-usage", get(version_bindings))
        .route("/api/console/v1/tenants/{id}/templates/{name}/aliases/{reference}", get(reference).put(put_alias))
        .route("/api/console/v1/tenants/{id}/bindings", get(bindings))
        .route("/api/console/v1/tenants/{id}/bindings/environment-statuses", get(binding_environment_statuses))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}", get(binding).delete(delete_binding))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/environment/{slot}", get(environment).delete(change(EnvironmentAction::Delete)))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/environment/{slot}/wake", axum::routing::post(change(EnvironmentAction::Wake)))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/environment/{slot}/pause", axum::routing::post(change(EnvironmentAction::Pause)))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/terminal/{slot}", get(terminal))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/files/mounts",get(file_route))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/files",get(file_route))
        .route("/api/console/v1/tenants/{id}/bindings/{template}/{kind}/{reference}/{binding}/files/download",get(file_route))
        .layer(middleware::from_fn(no_store)).with_state(Arc::new(App { config, sessions, clients,profiles })))
}
