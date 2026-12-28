//! HTTP client for the independent Activator service.
use crate::discovery::{validate_members, DiscoveryConfig};
use crate::request::RequestContext;
use crate::{Error, Result};
use adx_agent_core::discovery::{ranked_endpoints, ActivatorEndpoint};
use adx_agent_core::prewarm::GoldenRetirement;
use adx_agent_core::{activator::*, transport, AgentBinding, Scope, TemplateVersion};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, RwLock,
    },
    time::Duration,
};

pub struct ActivatorClient {
    endpoints: Arc<RwLock<Vec<ActivatorEndpoint>>>,
    discovery_task: Option<tokio::task::JoinHandle<()>>,
    /// Set once the first membership snapshot has been read (or immediately
    /// when a static endpoint list is configured). Readiness is therefore
    /// "discovery works", not "members currently exist" — an empty-but-
    /// successful read still admits the Gateway, and later refresh failures
    /// retain the last membership instead of un-readying it.
    discovery_synced: Arc<AtomicBool>,
    token: String,
    client: reqwest::Client,
    timeout: Duration,
    next: AtomicUsize,
}
impl Drop for ActivatorClient {
    fn drop(&mut self) {
        if let Some(task) = &self.discovery_task {
            task.abort();
        }
    }
}
impl ActivatorClient {
    pub fn new(
        urls: Vec<String>,
        token: String,
        timeout: Duration,
        ca: Option<&[u8]>,
        allow_plaintext: bool,
    ) -> Result<Self> {
        Self::build(urls, token, timeout, ca, allow_plaintext, None)
    }
    /// Start asynchronous discovery; requests return Unavailable until a nonempty snapshot exists.
    pub fn with_discovery(
        config: DiscoveryConfig,
        token: String,
        timeout: Duration,
        ca: Option<&[u8]>,
        allow_plaintext: bool,
    ) -> Result<Self> {
        Self::build(
            Vec::new(),
            token,
            timeout,
            ca,
            allow_plaintext,
            Some(config),
        )
    }
    fn build(
        urls: Vec<String>,
        token: String,
        timeout: Duration,
        ca: Option<&[u8]>,
        allow_plaintext: bool,
        discovery: Option<DiscoveryConfig>,
    ) -> Result<Self> {
        transport::validate_service_token(&token).map_err(Error::Invalid)?;
        if (urls.is_empty() && discovery.is_none()) || timeout.is_zero() {
            return Err(Error::Invalid(
                "Activator addresses and positive timeout required".into(),
            ));
        }
        let urls = urls
            .iter()
            .map(|url| {
                transport::service_origin(url, allow_plaintext)
                    .map(|url| url.as_str().trim_end_matches('/').to_owned())
                    .map_err(Error::Invalid)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(adx_agent_core::limits::CONNECT_TIMEOUT);
        if let Some(ca) = ca {
            builder = builder.add_root_certificate(
                reqwest::Certificate::from_pem(ca).map_err(|e| Error::Invalid(e.to_string()))?,
            );
        }
        let client = builder.build().map_err(|e| Error::Invalid(e.to_string()))?;
        let endpoints = Arc::new(RwLock::new(validate_members(
            urls.into_iter()
                .map(|url| ActivatorEndpoint {
                    id: url.clone(),
                    url,
                })
                .collect(),
            allow_plaintext,
        )?));
        let discovery_synced = Arc::new(AtomicBool::new(discovery.is_none()));
        let discovery_task = discovery
            .map(|config| {
                crate::discovery::start(
                    config,
                    endpoints.clone(),
                    discovery_synced.clone(),
                    allow_plaintext,
                )
            })
            .transpose()?;
        Ok(Self {
            endpoints,
            discovery_task,
            discovery_synced,
            token,
            client,
            timeout,
            next: AtomicUsize::new(0),
        })
    }
    pub(crate) async fn request<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        ctx: &RequestContext,
        path: &str,
        body: &T,
        writes: bool,
        scope: Option<&Scope>,
    ) -> Result<R> {
        let endpoints = self
            .endpoints
            .read()
            .map_err(|_| Error::Unavailable("Activator membership lock unavailable".into()))?
            .clone();
        let endpoints = if let Some(scope) = scope {
            scope.validate().map_err(Error::Invalid)?;
            ranked_endpoints(scope, &endpoints)
        } else {
            let mut endpoints = endpoints;
            if !endpoints.is_empty() {
                let offset = self.next.fetch_add(1, Ordering::Relaxed) % endpoints.len();
                endpoints.rotate_left(offset);
            }
            endpoints
        };
        let deadline = ctx
            .deadline()
            .min(tokio::time::Instant::now() + self.timeout);
        let wall_deadline = adx_agent_core::unix_time_millis().saturating_add(
            deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis()
                .min(u64::MAX as u128) as u64,
        );
        // Only a connection failure proves the write was not sent. All attempts share one budget.
        for (offset, endpoint) in endpoints.iter().take(2).enumerate() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(Error::Unavailable(
                    "Activator connection deadline expired".into(),
                ));
            }
            let url = &endpoint.url;
            if writes {
                ctx.start_write();
            }
            let response = self
                .client
                .post(format!("{url}/internal/adx/v1/{path}"))
                .bearer_auth(&self.token)
                .header(DEADLINE_HEADER, wall_deadline.to_string())
                .timeout(remaining)
                .json(body)
                .send()
                .await;
            let mut response = match response {
                Ok(response) => response,
                Err(e) if e.is_connect() => {
                    if offset + 1 < endpoints.len().min(2) {
                        continue;
                    }
                    return Err(Error::Unavailable("Activator connection failed".into()));
                }
                Err(_) => return Err(uncertain(writes, "Activator response unavailable")),
            };
            let status = response.status();
            // A structured not-accepted rejection is guaranteed not applied:
            // the same request may be retried against the next member.
            if status.as_u16() == 503
                && response.headers().get("adx-not-accepted").is_some()
                && offset + 1 < endpoints.len().min(2)
            {
                continue;
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| uncertain(writes, "Activator response interrupted"))?
            {
                if bytes.len() + chunk.len() > adx_agent_core::limits::HTTP_JSON_BYTES {
                    return Err(uncertain(writes, "Activator response exceeds size limit"));
                }
                bytes.extend_from_slice(&chunk);
            }
            if !status.is_success() {
                return Err(
                    adx_agent_core::compat::from_slice(&bytes).unwrap_or_else(|_| {
                        // An Activator without this route answers with an empty 404 before any
                        // handler runs. The request was not executed, which is a definite result
                        // for a write as well.
                        if status.as_u16() == 404 && bytes.is_empty() {
                            return Error::Unavailable(
                                "Activator does not support this operation".into(),
                            );
                        }
                        uncertain(writes, "invalid Activator error response")
                    }),
                );
            }
            return adx_agent_core::compat::from_slice(&bytes)
                .map_err(|_| uncertain(writes, "invalid Activator response"));
        }
        Err(Error::Unavailable("Activator unavailable".into()))
    }
}

impl ActivatorClient {
    pub async fn list_templates(
        &self,
        ctx: &RequestContext,
        query: &CatalogRequest,
    ) -> Result<TemplateSummaryPage> {
        self.request(ctx, "templates/list", query, false, None)
            .await
    }
    pub async fn list_versions(
        &self,
        ctx: &RequestContext,
        query: &CatalogRequest,
    ) -> Result<VersionSummaryPage> {
        self.request(ctx, "versions/list", query, false, None).await
    }
    pub async fn list_aliases(
        &self,
        ctx: &RequestContext,
        query: &CatalogRequest,
    ) -> Result<AliasPage> {
        self.request(ctx, "aliases/list", query, false, None).await
    }
    pub async fn list_bindings_tenant(
        &self,
        ctx: &RequestContext,
        query: &BindingCatalog,
    ) -> Result<BindingCatalogPage> {
        self.request(ctx, "bindings/catalog", query, false, None)
            .await
    }
    pub async fn retire_golden(
        &self,
        ctx: &RequestContext,
        request: &GoldenRetirement,
    ) -> Result<()> {
        self.request(ctx, "prewarm/retire", request, true, None)
            .await
    }
    pub async fn resolve(
        &self,
        ctx: &RequestContext,
        request: &ResolveRequest,
    ) -> Result<ResolvedTarget> {
        self.request(
            ctx,
            "bindings/resolve",
            request,
            true,
            Some(&request.activation.scope),
        )
        .await
    }
    pub async fn binding_view(&self, ctx: &RequestContext, scope: &Scope) -> Result<BindingView> {
        self.request(
            ctx,
            "bindings/view",
            &ScopeRequest {
                scope: scope.clone(),
            },
            false,
            Some(scope),
        )
        .await
    }
    pub async fn update_alias(
        &self,
        ctx: &RequestContext,
        request: &AliasUpdate,
    ) -> Result<AliasSnapshot> {
        self.request(ctx, "aliases/put", request, true, None).await
    }
    pub async fn alias_config(
        &self,
        ctx: &RequestContext,
        request: &AliasRequest,
    ) -> Result<AliasSnapshot> {
        self.request(ctx, "aliases/get", request, false, None).await
    }
    /// Whether the first membership snapshot has been read.
    pub fn ready(&self) -> bool {
        self.discovery_synced.load(Ordering::Acquire)
    }
}
pub(crate) fn uncertain(writes: bool, message: &str) -> Error {
    if writes {
        Error::OutcomeUnknown(message.into())
    } else {
        Error::Unavailable(message.into())
    }
}
impl ActivatorClient {
    pub async fn publish(
        &self,
        ctx: &RequestContext,
        tenant: &str,
        template: &adx_agent_core::TemplateDraft,
    ) -> Result<TemplateVersion> {
        self.request(
            ctx,
            "templates/publish",
            &PublishRequest {
                tenant: tenant.into(),
                template: template.clone(),
                publication_id: ctx.publication_id().map(str::to_owned),
            },
            true,
            None,
        )
        .await
    }
    pub async fn template(
        &self,
        ctx: &RequestContext,
        tenant: &str,
        name: &str,
        version: &str,
    ) -> Result<TemplateVersion> {
        self.request(
            ctx,
            "templates/get",
            &TemplateRequest {
                tenant: tenant.into(),
                name: name.into(),
                version: version.into(),
            },
            false,
            None,
        )
        .await
    }
    pub async fn binding(&self, ctx: &RequestContext, scope: &Scope) -> Result<AgentBinding> {
        self.request(
            ctx,
            "bindings/get",
            &ScopeRequest {
                scope: scope.clone(),
            },
            false,
            Some(scope),
        )
        .await
    }
    pub async fn list_bindings(
        &self,
        ctx: &RequestContext,
        query: &BindingList,
    ) -> Result<BindingPage> {
        self.request(ctx, "bindings/list", query, false, None).await
    }
    pub async fn delete_binding(&self, ctx: &RequestContext, scope: &Scope) -> Result<()> {
        self.delete_binding_if_generation(ctx, scope, None).await
    }
    pub async fn delete_binding_if_generation(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        expected_generation: Option<&str>,
    ) -> Result<()> {
        self.request(
            ctx,
            "bindings/delete",
            &DeleteBindingRequest {
                expected_generation: expected_generation.map(str::to_owned),
                scope: scope.clone(),
            },
            true,
            Some(scope),
        )
        .await
    }
    pub async fn activate(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        expected_generation: Option<&str>,
    ) -> Result<Target> {
        self.activate_with_cache(ctx, scope, expected_generation, false)
            .await
    }
    /// Bypass successful activation bindings while retaining immutable template reuse.
    pub async fn activate_with_cache(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        expected_generation: Option<&str>,
        bypass_cache: bool,
    ) -> Result<Target> {
        self.activate_with_parameters(ctx, scope, expected_generation, bypass_cache, None)
            .await
    }
    pub async fn activate_with_parameters(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        expected_generation: Option<&str>,
        bypass_cache: bool,
        parameters: Option<&[u8]>,
    ) -> Result<Target> {
        self.request(
            ctx,
            "bindings/activate",
            &ActivationRequest {
                scope: scope.clone(),
                expected_generation: expected_generation.map(str::to_owned),
                bypass_cache,
                parameters: parameters.map(<[u8]>::to_vec),
                reuse_subject_binding: false,
                wait_ready: false,
            },
            true,
            Some(scope),
        )
        .await
    }
}

impl ActivatorClient {
    /// Explicit activation with the Platform state of the Environment that was selected.
    /// An existing Binding is returned unchanged and ignores the raw input. With
    /// `wait_ready`, the Activator keeps the request open until that Environment is ready.
    pub async fn activate_binding(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        parameters: Option<&[u8]>,
        wait_ready: bool,
    ) -> Result<BindingStatus> {
        self.request(
            ctx,
            "bindings/activate-status",
            &ActivationRequest {
                scope: scope.clone(),
                expected_generation: None,
                bypass_cache: false,
                parameters: parameters.map(<[u8]>::to_vec),
                reuse_subject_binding: false,
                wait_ready,
            },
            true,
            Some(scope),
        )
        .await
    }
    /// Binding together with the Platform state of its current Environment; no side effects.
    pub async fn binding_status(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
    ) -> Result<BindingStatus> {
        self.status_request(ctx, "bindings/status", scope, false)
            .await
    }
    /// Pause the current Environment of the Binding; the Binding identity is unchanged.
    pub async fn pause(
        &self,
        ctx: &RequestContext,
        request: &PauseRequest,
    ) -> Result<BindingStatus> {
        self.request(ctx, "bindings/pause", request, true, Some(&request.scope))
            .await
    }
    /// Resume the current Environment of the Binding.
    pub async fn resume(&self, ctx: &RequestContext, scope: &Scope) -> Result<BindingStatus> {
        self.status_request(ctx, "bindings/resume", scope, true)
            .await
    }
    /// One endpoint that addresses a Binding by scope and returns its status.
    /// `writes` marks lifecycle requests, whose interruption is an unknown outcome.
    async fn status_request(
        &self,
        ctx: &RequestContext,
        path: &str,
        scope: &Scope,
        writes: bool,
    ) -> Result<BindingStatus> {
        self.request(
            ctx,
            path,
            &ScopeRequest {
                scope: scope.clone(),
            },
            writes,
            Some(scope),
        )
        .await
    }
}
