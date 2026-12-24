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
pub struct SessionStoreConfig {
    pub redis_url: String,
    pub redis_password_env: Option<String>,
    pub namespace: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    pub session_store: Option<SessionStoreConfig>,
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,
    pub activator: Option<ActivatorClientConfig>,
}
impl AgentConfig {
    pub fn activator_token(&self) -> Result<String, Error> {
        let settings = self
            .activator
            .as_ref()
            .ok_or_else(|| Error::Invalid("independent Activator configuration required".into()))?;
        std::env::var(&settings.token_env)
            .map_err(|_| Error::Invalid("Activator token environment variable missing".into()))
    }
}

pub struct AgentApi {
    pub managed: Arc<ManagedService>,
    pub request_timeout: Duration,
}
impl AgentApi {
    /// Configure the independent Activator client. Invalid credentials, TLS or deadlines
    /// fail startup; service availability is reported by individual requests.
    pub async fn new(config: AgentConfig) -> Result<Self, Box<dyn std::error::Error>> {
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
        let token = config.activator_token()?;
        let settings = config
            .activator
            .ok_or_else(|| Error::Invalid("independent Activator configuration required".into()))?;
        let ca = settings.ca_path.map(std::fs::read).transpose()?;
        let sessions = config.session_store;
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
        let mut managed = ManagedService::new(control);
        if let Some(config) = sessions {
            let url = adx_agent_core::redis_url::resolve(
                &config.redis_url,
                config.redis_password_env.as_deref(),
            )
            .map_err(Error::Invalid)?;
            let store = adx_agent_store::RedisRepository::connect(
                &url,
                &config.namespace,
                Duration::from_secs(3),
            )
            .await?;
            managed = managed.with_sessions(adx_agent_store::AgentState::ingress(Arc::new(store))?);
        }
        Ok(Self {
            managed: Arc::new(managed),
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
    #[serde(default, deserialize_with = "present_rules")]
    rules: Option<Vec<adx_agent_core::alias::Rule>>,
    seed: String,
    versions: Vec<adx_agent_core::alias::VersionWeight>,
    expected_revision: Option<String>,
    service_pool: Option<adx_agent_core::service_pool::ServicePoolPolicy>,
    operation_id: Option<String>,
}
fn present_rules<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Vec<adx_agent_core::alias::Rule>>, D::Error> {
    Vec::deserialize(d).map(Some)
}

fn alias_response(
    snapshot: adx_agent_core::activator::AliasSnapshot,
) -> Result<serde_json::Value, Error> {
    let compiled = snapshot.config.compile().map_err(Error::Invalid)?;
    let mut buckets: std::collections::BTreeMap<_, usize> = snapshot
        .config
        .versions
        .iter()
        .map(|entry| (entry.version.as_str(), 0))
        .collect();
    for i in 0..adx_agent_core::alias::BUCKETS {
        if let Some(version) = compiled.bucket_version(i) {
            *buckets.entry(version).or_default() += 1;
        }
    }
    Ok(serde_json::json!({"alias":snapshot,"effective_buckets":buckets}))
}

fn rollout(policy: &adx_agent_core::alias::CompiledAlias, id: &str) -> serde_json::Value {
    let (target, rule) = policy.selection(id);
    serde_json::json!({"binding_id":id,"target_version":target,"matched_rule":rule})
}

pub(crate) fn segment(value: &str) -> Result<String, Error> {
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

fn catalog_params(
    raw: Option<&str>,
    allowed: &[&str],
) -> Result<std::collections::BTreeMap<String, String>, Error> {
    let mut result = std::collections::BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes()) {
        if (!matches!(key.as_ref(), "page_size" | "page_token") && !allowed.contains(&key.as_ref()))
            || result
                .insert(key.into_owned(), value.into_owned())
                .is_some()
        {
            return Err(Error::Invalid(
                "unknown or duplicate catalog parameter".into(),
            ));
        }
    }
    result.retain(|key, value| !matches!(key.as_str(), "name" | "version") || !value.is_empty());
    Ok(result)
}

fn catalog_page(
    params: &std::collections::BTreeMap<String, String>,
    filter: &str,
) -> Result<adx_agent_core::activator::ListPage, Error> {
    let page = adx_agent_core::activator::ListPage {
        page_size: params
            .get("page_size")
            .map(|size| {
                size.parse()
                    .map_err(|_| Error::Invalid("invalid page_size".into()))
            })
            .transpose()?
            .unwrap_or_else(adx_agent_core::activator::default_page_size),
        page_token: params.get("page_token").cloned(),
        name: params.get(filter).cloned(),
    };
    page.validate().map_err(Error::Invalid)?;
    Ok(page)
}
impl AgentApi {
    async fn managed_management(
        &self,
        request: Request<hyper::body::Incoming>,
        tenant: &str,
        ctx: &RequestContext,
    ) -> Result<serde_json::Value, Error> {
        let (parts, body) = request.into_parts();
        let uri = parts.uri.clone();
        let path: Vec<_> = uri
            .path()
            .strip_prefix("/api/agent/v2/")
            .ok_or(Error::NotFound)?
            .split('/')
            .collect();
        if parts.method == http::Method::GET {
            use adx_agent_core::{
                activator::{BindingCatalog, CatalogRequest},
                TemplateRef,
            };
            let raw = parts.uri.query();
            let result = match path.as_slice() {
                ["templates"] => {
                    let params = catalog_params(raw, &["name"])?;
                    serde_json::to_value(
                        self.managed
                            .list_templates(
                                ctx,
                                &CatalogRequest {
                                    tenant: tenant.into(),
                                    template: None,
                                    page: catalog_page(&params, "name")?,
                                },
                            )
                            .await?,
                    )
                }
                ["templates", template, collection @ ("versions" | "aliases")] => {
                    let filter = if *collection == "versions" {
                        "version"
                    } else {
                        "name"
                    };
                    let params = catalog_params(raw, &[filter])?;
                    let query = CatalogRequest {
                        tenant: tenant.into(),
                        template: Some(segment(template)?),
                        page: catalog_page(&params, filter)?,
                    };
                    if *collection == "versions" {
                        serde_json::to_value(self.managed.list_versions(ctx, &query).await?)
                    } else {
                        serde_json::to_value(self.managed.list_aliases(ctx, &query).await?)
                    }
                }
                ["bindings"] => {
                    let params = catalog_params(
                        raw,
                        &[
                            "template",
                            "ref_kind",
                            "ref",
                            "binding_id",
                            "actual_version",
                        ],
                    )?;
                    let template_ref = match (
                        params.get("ref_kind").map(String::as_str),
                        params.get("ref"),
                    ) {
                        (None, None) => None,
                        (Some("aliases" | "versions"), None) => None,
                        (Some("versions"), Some(value)) => {
                            Some(TemplateRef::Version(value.clone()))
                        }
                        (Some("aliases"), Some(value)) => Some(TemplateRef::Alias(value.clone())),
                        _ => return Err(Error::Invalid("invalid reference filter".into())),
                    };
                    let ref_kind = params.get("ref_kind").map(|kind| {
                        if kind == "aliases" {
                            "alias".into()
                        } else {
                            "version".into()
                        }
                    });
                    let query = BindingCatalog {
                        tenant: tenant.into(),
                        template: params.get("template").cloned(),
                        template_ref,
                        ref_kind,
                        binding_id: params.get("binding_id").cloned(),
                        actual_version: params.get("actual_version").cloned(),
                        page: catalog_page(&params, "")?,
                    };
                    serde_json::to_value(self.managed.list_bindings_tenant(ctx, &query).await?)
                }
                _ => return self.managed_scoped(parts, body, &path, tenant, ctx).await,
            };
            return result.map_err(|error| {
                tracing::error!(%error, "Failed to serialize catalog response");
                Error::Unavailable("catalog serialization failed".into())
            });
        }
        self.managed_scoped(parts, body, &path, tenant, ctx).await
    }

    async fn managed_scoped(
        &self,
        parts: http::request::Parts,
        body: hyper::body::Incoming,
        path: &[&str],
        tenant: &str,
        ctx: &RequestContext,
    ) -> Result<serde_json::Value, Error> {
        let listing = parts.method == http::Method::GET
            && matches!(
                path,
                ["templates", _, "versions" | "aliases", _, "bindings"]
            );
        let deleting = parts.method == http::Method::DELETE
            && matches!(
                path,
                ["templates", _, "versions" | "aliases", _, "bindings", _]
            );
        if !listing && !deleting && parts.uri.query().is_some() {
            return Err(Error::Invalid(
                "this managed API does not accept query parameters".into(),
            ));
        }
        let managed = &self.managed;
        if let ["prewarm-artifacts", snapshot] = path {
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
        let ["templates", name, kind, reference, rest @ ..] = path else {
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
            let page = managed.list_bindings(ctx, &query).await?;
            let mut response = serde_json::to_value(&page)
                .map_err(|_| Error::Unavailable("AgentBinding page serialization failed".into()))?;
            if let adx_agent_core::TemplateRef::Alias(alias) = &query.template_ref {
                let policy = managed
                    .alias_config(ctx, tenant, &query.template, alias)
                    .await?
                    .config
                    .compile()
                    .map_err(Error::Invalid)?;
                response["rollouts"] = serde_json::Value::Array(
                    page.bindings
                        .iter()
                        .map(|b| rollout(&policy, &b.scope.binding_id))
                        .collect(),
                );
            }
            return Ok(response);
        }
        if rest.is_empty() && parts.method == http::Method::PUT {
            let adx_agent_core::TemplateRef::Alias(alias) = &template_ref else {
                return Err(Error::NotFound);
            };
            let bytes = read_body(body).await?;
            let input: AliasInput = serde_json::from_slice(&bytes)
                .map_err(|e| Error::Invalid(format!("invalid alias or service_pool: {e}")))?;
            let request = adx_agent_core::activator::AliasUpdate {
                rules_omitted: input.rules.is_none(),
                config: adx_agent_core::alias::AliasConfig {
                    rules: input.rules.unwrap_or_default(),
                    tenant: tenant.into(),
                    template: name,
                    alias: alias.clone(),
                    seed: input.seed,
                    versions: input.versions,
                },
                expected_revision: input.expected_revision,
                service_pool: input.service_pool,
                operation_id: input.operation_id,
                actor: Some(tenant.to_owned()),
            };
            return alias_response(managed.update_alias(ctx, &request).await?);
        }
        if rest.is_empty() && parts.method == http::Method::GET {
            return match &template_ref {
                adx_agent_core::TemplateRef::Version(version) => Ok(
                    serde_json::json!({"template":managed.template_view(ctx, tenant,&name,version).await?}),
                ),
                adx_agent_core::TemplateRef::Alias(alias) => {
                    alias_response(managed.alias_config(ctx, tenant, &name, alias).await?)
                }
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
                let binding = managed.binding(ctx, &scope).await?;
                let mut response = serde_json::json!({"binding":binding});
                if let adx_agent_core::TemplateRef::Alias(alias) = &scope.template_ref {
                    let policy = managed
                        .alias_config(ctx, tenant, &scope.template, alias)
                        .await?
                        .config
                        .compile()
                        .map_err(Error::Invalid)?;
                    response["rollout"] = rollout(&policy, &scope.binding_id);
                }
                Ok(response)
            }
            (http::Method::DELETE, []) => {
                let generation = parts
                    .uri
                    .query()
                    .map(|raw| {
                        let mut params = url::form_urlencoded::parse(raw.as_bytes());
                        let Some((key, value)) = params.next() else {
                            return Err(Error::Invalid("missing expected_generation".into()));
                        };
                        if key != "expected_generation" || params.next().is_some() {
                            return Err(Error::Invalid("expected only expected_generation".into()));
                        }
                        adx_agent_core::identifier(&value, "expected_generation")
                            .map_err(Error::Invalid)?;
                        Ok(value.into_owned())
                    })
                    .transpose()?;
                managed
                    .delete_binding_if_generation(ctx, &scope, generation.as_deref())
                    .await?;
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
        let notice = crate::agent_access::BindingNotice::new(&scope)?;
        request.extensions_mut().insert(notice);
        let context = Arc::new(RequestContext::new(self.request_timeout));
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

pub(crate) async fn decode_body<T: serde::de::DeserializeOwned>(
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

#[cfg(test)]
mod alias_input_tests {
    use super::*;
    #[test]
    fn distinguishes_omitted_clear_and_invalid_null() {
        let mut value =
            serde_json::json!({"seed":"stable","versions":[{"version":"1","weight":1}]});
        assert!(serde_json::from_value::<AliasInput>(value.clone())
            .unwrap()
            .rules
            .is_none());
        value["rules"] = serde_json::json!([]);
        assert_eq!(
            serde_json::from_value::<AliasInput>(value.clone())
                .unwrap()
                .rules,
            Some(vec![])
        );
        value["rules"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<AliasInput>(value).is_err());
    }
}
