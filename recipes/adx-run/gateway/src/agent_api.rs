//! Agent transport composition. Management JSON is separate from unchanged data forwarding.
use adx_agent_api::request::RequestContext;
use adx_agent_api::{activator::ActivatorClient, managed::ManagedService, Error};
use adx_agent_core::limits;
use adx_agent_core::{Protocol, Scope};
use bytes::Bytes;
use http::{Request, Response};
use http_body_util::BodyExt;
use serde::Deserialize;
use std::{sync::Arc, time::Duration};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivatorClientConfig {
    #[serde(default)]
    pub urls: Vec<String>,
    pub discovery: Option<adx_agent_api::discovery::DiscoveryConfig>,
    pub token_env: String,
    pub ca_path: Option<String>,
    #[serde(default)]
    pub allow_plaintext: bool,
}

fn default_timeout_seconds() -> u64 {
    limits::AGENT_REQUEST_TIMEOUT.as_secs()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,
    pub activator: Option<ActivatorClientConfig>,
    pub pool_operator_token_env: Option<String>,
}
pub struct AgentApi {
    pub managed: Arc<ManagedService>,
    pub request_timeout: Duration,
}
impl AgentApi {
    /// Configure the independent Activator client. Invalid credentials, TLS or deadlines
    /// fail startup; service availability is reported by individual requests.
    pub fn new(config: AgentConfig) -> Result<Self, Box<dyn std::error::Error>> {
        let request_timeout = Duration::from_secs(config.timeout_seconds);
        if request_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(request_timeout)
                .is_none()
        {
            return Err(
                Error::Invalid("Agent timeout must be positive and representable".into()).into(),
            );
        }
        let settings = config
            .activator
            .ok_or_else(|| Error::Invalid("independent Activator configuration required".into()))?;
        let token = std::env::var(&settings.token_env)
            .map_err(|_| Error::Invalid("Activator token environment variable missing".into()))?;
        let ca = settings.ca_path.map(std::fs::read).transpose()?;
        let control = Arc::new(match settings.discovery {
            Some(discovery) => {
                if !settings.urls.is_empty() {
                    return Err(Error::Invalid(
                        "configure either activator.urls or discovery".into(),
                    )
                    .into());
                }
                ActivatorClient::with_discovery(
                    discovery,
                    token,
                    request_timeout,
                    ca.as_deref(),
                    settings.allow_plaintext,
                )?
            }
            None => ActivatorClient::new(
                settings.urls,
                token,
                request_timeout,
                ca.as_deref(),
                settings.allow_plaintext,
            )?,
        });
        Ok(Self {
            managed: Arc::new(
                ManagedService::new(control).with_pool_operator(
                    config
                        .pool_operator_token_env
                        .as_ref()
                        .map(|name| {
                            std::env::var(name)
                                .map_err(|_| Error::Invalid("pool operator token missing".into()))
                        })
                        .transpose()?
                        .as_deref(),
                )?,
            ),
            request_timeout,
        })
    }
    pub fn matches(path: &str) -> bool {
        path == "/api/agent/v2" || path.starts_with("/api/agent/v2/")
    }
    /// Initialization readiness for the `/api/agent/v2` entry path: the
    /// Activator client has completed its initial endpoint setup / discovery.
    /// Runtime dependency failures after initialization never flip this
    /// back — callers retry instead of the replica being pulled from
    /// load balancing.
    pub fn ready(&self) -> bool {
        self.managed.ready()
    }
    pub async fn management(
        &self,
        request: Request<hyper::body::Incoming>,
        tenant: &str,
    ) -> Response<data_plane_gateway::ingress::ProxyBody> {
        crate::agent_response::management(
            request,
            self.request_timeout,
            |request, ctx| async move { self.managed_management(request, tenant, &ctx).await },
        )
        .await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveInput {
    protocol: Protocol,
    port: Option<u16>,
    #[serde(default, rename = "bypasscache")]
    bypass_cache: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AliasInput {
    seed: String,
    versions: Vec<adx_agent_core::alias::VersionWeight>,
    expected_revision: Option<String>,
}
fn segment(value: &str) -> Result<String, Error> {
    let value = percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map_err(|_| Error::Invalid("invalid UTF-8 path identifier".into()))?
        .into_owned();
    if value.is_empty()
        || value.len() > limits::IDENTIFIER_BYTES
        || value.chars().any(char::is_control)
    {
        return Err(Error::Invalid("invalid path identifier".into()));
    }
    Ok(value)
}
impl AgentApi {
    async fn managed_management(
        &self,
        request: Request<hyper::body::Incoming>,
        tenant: &str,
        ctx: &RequestContext,
    ) -> Result<serde_json::Value, Error> {
        let (parts, body) = request.into_parts();
        let path: Vec<_> = parts
            .uri
            .path()
            .strip_prefix("/api/agent/v2/")
            .ok_or(Error::NotFound)?
            .split('/')
            .collect();
        let listing = parts.method == http::Method::GET
            && matches!(
                path.as_slice(),
                ["templates", _, "versions" | "aliases", _, "bindings"]
                    | ["templates", _, "aliases", _, "service-pool", "members"]
            );
        if !listing && parts.uri.query().is_some() {
            return Err(Error::Invalid(
                "this managed API does not accept query parameters".into(),
            ));
        }
        let managed = &self.managed;
        if let ["prewarm-artifacts", snapshot] = path.as_slice() {
            if parts.method != http::Method::DELETE {
                return Err(Error::NotFound);
            }
            let request = adx_agent_core::prewarm::GoldenRetirement {
                tenant: tenant.into(),
                snapshot_id: segment(snapshot)?,
            };
            managed.retire_golden(ctx, &request).await?;
            return Ok(serde_json::json!({}));
        }
        if path == ["templates"] && parts.method == http::Method::POST {
            let input: adx_agent_core::TemplateDraft = decode_body(body).await?;

            let published = managed.publish(ctx, tenant, &input).await?;
            return Ok(serde_json::json!({"template":published}));
        }
        let ["templates", name, kind, reference, rest @ ..] = path.as_slice() else {
            return Err(Error::NotFound);
        };
        let name = segment(name)?;
        let reference = segment(reference)?;
        let template_ref = match *kind {
            "versions" => adx_agent_core::TemplateRef::Version(reference),
            "aliases" => adx_agent_core::TemplateRef::Alias(reference),
            _ => return Err(Error::NotFound),
        };
        template_ref.validate().map_err(Error::Invalid)?;
        if let ["service-pool", suffix @ ..] = rest {
            if matches!(suffix, [] | ["members"] | ["retire"] | ["scale"])
                && !managed.pool_operator_authorized(
                    parts
                        .headers
                        .get("x-adx-pool-operator")
                        .and_then(|v| v.to_str().ok()),
                )
            {
                return Err(Error::Forbidden("pool operator credential required".into()));
            }
            if !suffix.is_empty() {
                use adx_agent_core::service_pool::*;
                if matches!(template_ref, adx_agent_core::TemplateRef::Version(_))
                    && !matches!(suffix, ["sessions", ..])
                {
                    return Err(Error::NotFound);
                }
                let action = match (&parts.method, suffix) {
                    (&http::Method::GET, ["members"]) => {
                        let mut after = None;
                        let mut limit = None;
                        for (k, v) in url::form_urlencoded::parse(
                            parts.uri.query().unwrap_or_default().as_bytes(),
                        ) {
                            match k.as_ref() {
                                "page_size" if limit.is_none() => {
                                    limit =
                                        Some(v.parse().map_err(|_| {
                                            Error::Invalid("invalid page size".into())
                                        })?)
                                }
                                "page_token" if after.is_none() => after = Some(v.into_owned()),
                                _ => {
                                    return Err(Error::Invalid(
                                        "unexpected pagination parameter".into(),
                                    ))
                                }
                            }
                        }
                        PoolAction::Members {
                            after,
                            limit: limit.unwrap_or(50),
                        }
                    }
                    (&http::Method::GET, ["sessions", sid]) => PoolAction::Session {
                        session_id: segment(sid)?,
                    },
                    (&http::Method::GET, ["operations", id]) => PoolAction::Operation {
                        operation_id: segment(id)?,
                    },
                    (&http::Method::GET, ["sessions", sid, "requests", id]) => {
                        PoolAction::Request {
                            template_ref: template_ref.clone(),
                            session_id: segment(sid)?,
                            request_id: segment(id)?,
                        }
                    }
                    (&http::Method::PUT, ["scale"]) => PoolAction::Scale {
                        command: decode_body(body).await?,
                    },
                    (&http::Method::POST, ["retire"]) => {
                        #[derive(Deserialize)]
                        #[serde(deny_unknown_fields)]
                        struct Retire {
                            operation_id: String,
                            expected_revision: String,
                        }
                        let cmd: Retire = decode_body(body).await?;
                        PoolAction::Scale {
                            command: ScaleCommand {
                                mode: PoolMode::Retiring,
                                desired: None,
                                expected_revision: cmd.expected_revision,
                                operation_id: cmd.operation_id,
                            },
                        }
                    }
                    (&http::Method::POST, ["sessions", sid, operation]) => {
                        let kind = match *operation {
                            "close" => SessionChange::Close,
                            "recover" => SessionChange::Recover,
                            "rebuild" => SessionChange::Rebuild,
                            _ => return Err(Error::NotFound),
                        };
                        PoolAction::SessionChange {
                            session_id: segment(sid)?,
                            kind,
                            command: decode_body(body).await?,
                        }
                    }
                    _ => return Err(Error::NotFound),
                };
                return managed
                    .manage_pool(
                        ctx,
                        &PoolManagement {
                            tenant: tenant.into(),
                            template: name,
                            target: template_ref,
                            action,
                        },
                    )
                    .await;
            }
        }
        if rest == ["service-pool"] {
            use adx_agent_core::service_pool::{PoolScope, PoolUpdate};
            let adx_agent_core::TemplateRef::Alias(alias) = template_ref else {
                return Err(Error::NotFound);
            };
            let scope = PoolScope {
                tenant: tenant.into(),
                template: name,
                alias,
            };
            let view = match parts.method {
                http::Method::GET => {
                    let request = adx_agent_core::service_pool::PoolManagement {
                        tenant: scope.tenant,
                        template: scope.template,
                        target: adx_agent_core::TemplateRef::Alias(scope.alias),
                        action: adx_agent_core::service_pool::PoolAction::Summary,
                    };
                    return Ok(
                        serde_json::json!({"service_pool":managed.manage_pool(ctx,&request).await?}),
                    );
                }
                http::Method::PUT => {
                    managed
                        .configure_pool(
                            ctx,
                            &PoolUpdate {
                                scope,
                                spec: decode_body(body).await?,
                            },
                        )
                        .await?
                }
                _ => return Err(Error::NotFound),
            };
            return Ok(serde_json::json!({"service_pool":view}));
        }
        if rest == ["bindings"] && parts.method == http::Method::GET {
            let mut query = adx_agent_core::activator::BindingList {
                tenant: tenant.into(),
                template: name,
                template_ref: template_ref.clone(),
                page_size: adx_agent_core::activator::default_page_size(),
                page_token: None,
            };
            let mut seen = std::collections::BTreeSet::new();
            for (key, value) in
                url::form_urlencoded::parse(parts.uri.query().unwrap_or("").as_bytes())
            {
                if !seen.insert(key.to_string()) {
                    return Err(Error::Invalid("duplicate pagination parameter".into()));
                }
                match key.as_ref() {
                    "page_size" => {
                        query.page_size = value
                            .parse()
                            .map_err(|_| Error::Invalid("invalid page_size".into()))?
                    }
                    "page_token" => query.page_token = Some(value.into_owned()),
                    _ => return Err(Error::Invalid("unknown pagination parameter".into())),
                }
            }
            return serde_json::to_value(managed.list_bindings(ctx, &query).await?)
                .map_err(|_| Error::Unavailable("AgentBinding page serialization failed".into()));
        }
        if rest.is_empty() && parts.method == http::Method::PUT {
            let adx_agent_core::TemplateRef::Alias(alias) = &template_ref else {
                return Err(Error::NotFound);
            };
            let pool_scope = adx_agent_core::service_pool::PoolScope {
                tenant: tenant.into(),
                template: name.clone(),
                alias: alias.clone(),
            };
            let pool_operator_authorized = managed.pool_operator_authorized(
                parts
                    .headers
                    .get("x-adx-pool-operator")
                    .and_then(|v| v.to_str().ok()),
            );
            if !pool_operator_authorized && managed.service_pool(ctx, &pool_scope).await?.is_some()
            {
                return Err(Error::Forbidden(
                    "pool operator credential required to change shared weights".into(),
                ));
            }
            let input: AliasInput = decode_body(body).await?;
            let request = adx_agent_core::activator::AliasUpdate {
                config: adx_agent_core::alias::AliasConfig {
                    tenant: tenant.into(),
                    template: name,
                    alias: alias.clone(),
                    seed: input.seed,
                    versions: input.versions,
                },
                expected_revision: input.expected_revision,
                pool_operator_authorized,
            };
            return Ok(serde_json::json!({"alias":managed.update_alias(ctx, &request).await?}));
        }
        if rest.is_empty() && parts.method == http::Method::GET {
            return match &template_ref {
                adx_agent_core::TemplateRef::Version(version) => Ok(
                    serde_json::json!({"template":managed.template_view(ctx, tenant,&name,version).await?}),
                ),
                adx_agent_core::TemplateRef::Alias(alias) => Ok(
                    serde_json::json!({"alias":managed.alias_config(ctx,tenant,&name,alias).await?}),
                ),
            };
        }
        let ["bindings", binding, action @ ..] = rest else {
            return Err(Error::NotFound);
        };
        let scope = Scope {
            tenant: tenant.into(),
            template: name,
            template_ref: template_ref.clone(),
            binding_id: segment(binding)?,
        };
        scope.validate().map_err(Error::Invalid)?;
        match (parts.method, action) {
            (http::Method::GET, []) => {
                Ok(serde_json::json!({"binding":managed.binding(ctx, &scope).await?}))
            }
            (http::Method::DELETE, []) => {
                managed.delete_binding(ctx, &scope).await?;
                Ok(serde_json::json!({"status":"deleted"}))
            }
            (http::Method::POST, ["resolve"]) => {
                let input: ResolveInput = decode_body(body).await?;

                let (target, port) = managed
                    .resolve_with_cache(ctx, &scope, input.protocol, input.port, input.bypass_cache)
                    .await?;
                Ok(
                    serde_json::json!({"environment_id":target.binding.current.environment_id,"port":port,"protocol":input.protocol}),
                )
            }
            _ => Err(Error::NotFound),
        }
    }
    pub fn service_access(&self) -> crate::agent_service::AgentV2Access {
        crate::agent_service::AgentV2Access::new(self.managed.clone())
    }

    pub(crate) fn take_service_selection<B>(
        &self,
        request: &mut Request<B>,
    ) -> Option<(crate::agent_service::ServiceSelection, http::Uri)> {
        request
            .extensions_mut()
            .remove::<SelectionRetry>()
            .map(|retry| (retry.selection, retry.backend_uri))
    }

    /// Rewrite a managed HTTP/WS request into the existing fixed Environment forwarding path.
    /// SSH clients use the resolve endpoint then the existing Environment-ID CONNECT/tunnel interface.
    pub fn can_retry_data<B>(&self, request: &Request<B>) -> bool {
        request.extensions().get::<SelectionRetry>().is_some()
    }
    /// Consume retry metadata: each incoming business request can repeat activation once before sending.
    pub async fn retry_data<B>(&self, request: &mut Request<B>) -> Result<bool, Error> {
        let Some(retry) = request.extensions_mut().remove::<SelectionRetry>() else {
            return Ok(false);
        };
        let mut selection = retry.selection;
        if !self.service_access().retry(&mut selection).await? {
            return Ok(false);
        }
        *request.uri_mut() = selection.forwarding_uri(&retry.backend_uri)?;
        Ok(true)
    }
    pub(crate) async fn prepare_data<B>(
        &self,
        request: &mut Request<B>,
        tenant: &str,
        access: crate::agent_access::AccessRequest,
    ) -> Result<(), Error> {
        // Keep bytes opaque until the authoritative Activator confirms a missing Binding.
        let mut parameters = Vec::new();
        let mut present = false;
        for value in request
            .headers()
            .get_all(adx_agent_core::parameters::HEADER)
        {
            if present {
                parameters.push(b'&');
            }
            parameters.extend_from_slice(value.as_bytes());
            present = true;
        }
        request
            .headers_mut()
            .remove(adx_agent_core::parameters::HEADER);
        request
            .headers_mut()
            .remove(adx_agent_core::target::BINDING_ID_HEADER);
        let scope =
            ManagedService::binding_scope(tenant, &access.target, access.binding_id.as_deref())?;
        let context = Arc::new(RequestContext::new(self.request_timeout));
        let query = access.backend_uri.query().unwrap_or_default();
        let mut business = Vec::new();
        let mut session = None;
        let mut duplicate_session = false;
        for field in query.split('&') {
            let (key, value) = field.split_once('=').unwrap_or((field, ""));
            if percent_encoding::percent_decode_str(key)
                .decode_utf8()
                .ok()
                .as_deref()
                == Some("sessionId")
            {
                duplicate_session |= session.is_some();
                let form = value.replace('+', " ");
                // An invalid escape is rejected only when the Activator selects shared admission.
                let bytes = form.as_bytes();
                let valid = !bytes.iter().enumerate().any(|(i, b)| {
                    *b == b'%'
                        && !bytes
                            .get(i + 1..i + 3)
                            .is_some_and(|v| v.iter().all(u8::is_ascii_hexdigit))
                });
                session = Some(if valid {
                    percent_encoding::percent_decode_str(&form)
                        .decode_utf8()
                        .map(|s| s.into_owned())
                        .unwrap_or_default()
                } else {
                    String::new()
                });
            } else {
                business.push(field);
            }
        }
        if session.is_some()
            || access.binding_id.is_some()
            || matches!(&scope.template_ref, adx_agent_core::TemplateRef::Alias(_))
        {
            let mut ttl = request
                .headers()
                .get_all("x-adx-session-idle-timeout-seconds")
                .iter();
            let ttl_header = ttl
                .next()
                .map(|v| v.to_str().unwrap_or_default().to_owned());
            let mut request_ids = request.headers().get_all("x-request-id").iter();
            let request_id = match (request_ids.next(), request_ids.next()) {
                (None, _) => uuid::Uuid::new_v4().to_string(),
                (Some(value), None) => value.to_str().unwrap_or_default().to_owned(),
                _ => String::new(),
            };
            let route = adx_agent_core::service_pool::PoolRoute {
                scope: scope.clone(),
                has_explicit_binding: access.binding_id.is_some(),
                duplicate_session,
                session_parameter: session,
                ttl_header,
                duplicate_ttl: ttl.next().is_some(),
                request_id: Some(request_id.clone()),
                service: adx_agent_core::activator::ServiceSelector {
                    protocol: access.protocol,
                    port: access.port,
                },
            };
            let entered = self.managed.pool_route(&context, &route).await;
            if !matches!(entered, Ok(None)) && !request_id.is_empty() {
                if let Ok(value) = http::HeaderValue::from_str(&request_id) {
                    request
                        .extensions_mut()
                        .insert(crate::agent_access::PoolRequestId(value.clone()));
                    request.headers_mut().insert("x-request-id", value);
                }
            }
            if let Some(target) = entered? {
                let g = target.grant;
                request
                    .headers_mut()
                    .remove("x-adx-session-idle-timeout-seconds");
                for (key, value) in [
                    ("x-adx-tenant", &g.scope.tenant),
                    ("x-adx-template", &g.scope.template),
                    ("x-adx-pool", &g.scope.alias),
                    ("x-adx-session-id", &g.session_id),
                    ("x-adx-runtime-id", &g.runtime_id),
                    ("x-adx-admission-id", &g.admission_id),
                    ("x-adx-version", &g.version),
                    ("x-adx-admission-capability", &target.capability),
                ] {
                    let encoded =
                        adx_agent_core::target::encode_binding_id(value).map_err(Error::Invalid)?;
                    request.headers_mut().insert(
                        key,
                        encoded
                            .parse()
                            .map_err(|_| Error::Invalid("invalid internal metadata".into()))?,
                    );
                }
                let managed = self.managed.clone();
                let mut lease = adx_agent_core::service_pool::ForwardLease {
                    scope: g.scope.clone(),
                    runtime_id: g.runtime_id.clone(),
                    admission_id: g.admission_id.clone(),
                    closed: false,
                };
                let (keep_alive, mut released) = tokio::sync::oneshot::channel::<()>();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _=&mut released=>lease.closed=true,
                            _=tokio::time::sleep(Duration::from_secs(8))=>{},
                        }
                        let ctx = RequestContext::new(Duration::from_secs(3));
                        let result = managed.forward_lease(&ctx, &lease).await;
                        if lease.closed || matches!(result, Err(Error::Conflict(_))) {
                            break;
                        }
                    }
                });
                request
                    .extensions_mut()
                    .insert(data_plane_gateway::ingress::ForwardLifetime::new(
                        keep_alive,
                    ));
                let selected = Scope {
                    binding_id: g.binding_id,
                    ..scope
                };
                request
                    .extensions_mut()
                    .insert(crate::agent_access::BindingNotice::new(&selected)?);
                let suffix = if business.is_empty() {
                    String::new()
                } else {
                    format!("?{}", business.join("&"))
                };
                *request.uri_mut() = format!(
                    "/{}/{}{}{}",
                    g.environment_id,
                    target.port,
                    access.backend_uri.path(),
                    suffix
                )
                .parse()
                .map_err(|_| Error::Unavailable("invalid pool forwarding path".into()))?;
                return Ok(());
            }
        }
        let notice = crate::agent_access::BindingNotice::new(&scope)?;
        request.extensions_mut().insert(notice);
        let selection = self
            .service_access()
            .select_with_parameters(
                context,
                scope,
                crate::agent_service::ServiceSelector {
                    protocol: access.protocol,
                    port: access.port,
                },
                if present {
                    Some(parameters.as_slice())
                } else {
                    None
                },
            )
            .await?;
        *request.uri_mut() = selection.forwarding_uri(&access.backend_uri)?;
        request.extensions_mut().insert(SelectionRetry {
            selection,
            backend_uri: access.backend_uri,
        });
        Ok(())
    }
}

async fn decode_body<T: serde::de::DeserializeOwned>(
    body: hyper::body::Incoming,
) -> Result<T, Error> {
    let bytes = read_body(body).await?;
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::Invalid("invalid managed request JSON".into()))
}
async fn read_body(body: hyper::body::Incoming) -> Result<Bytes, Error> {
    let bytes = http_body_util::Limited::new(body, limits::HTTP_JSON_BYTES)
        .collect()
        .await
        .map_err(|_| Error::Invalid("invalid or oversized managed request".into()))?
        .to_bytes();
    Ok(bytes)
}

#[derive(Clone)]
struct SelectionRetry {
    selection: crate::agent_service::ServiceSelection,
    backend_uri: http::Uri,
}
