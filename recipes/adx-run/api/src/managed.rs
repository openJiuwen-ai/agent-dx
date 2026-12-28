//! Gateway product facade. Affinity traffic uses shared state directly. Lifecycle stays behind the Activator.
use crate::request::RequestContext;
use crate::{activator::ActivatorClient, Error, Result};
use adx_agent_core::cache::BoundedCache;
use adx_agent_core::{activator::Target, target::Target as AccessTarget, *};
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell};
type TemplateKey = (String, String, String);

#[derive(Default)]
struct ActivationInput<'a> {
    generation: Option<&'a str>,
    bypass_cache: bool,
    parameters: Option<&'a [u8]>,
    reuse_subject_binding: bool,
}

pub struct ManagedService {
    control: Arc<ActivatorClient>,
    affinities: Option<adx_agent_store::AgentState>,
    templates: Mutex<BoundedCache<TemplateKey, Arc<OnceCell<TemplateVersion>>>>,
}
impl ManagedService {
    pub fn new(control: Arc<ActivatorClient>) -> Self {
        Self {
            control,
            affinities: None,
            templates: Mutex::new(BoundedCache::new(1024)),
        }
    }
    pub async fn query_service_pool(
        &self,
        ctx: &RequestContext,
        request: &service_pool::PoolQuery,
    ) -> Result<serde_json::Value> {
        self.control
            .request(ctx, "pools/query", request, false, None)
            .await
    }

    pub fn with_affinities(mut self, state: adx_agent_store::AgentState) -> Self {
        self.affinities = Some(state);
        self
    }

    fn affinity_state(&self) -> Result<&adx_agent_store::AgentState> {
        self.affinities
            .as_ref()
            .ok_or_else(|| Error::Unavailable("Affinity Redis is not configured".into()))
    }

    pub async fn admit_service(
        &self,
        ctx: &RequestContext,
        request: &affinity::AdmissionRequest,
    ) -> Result<affinity::Receipt> {
        ctx.run(self.affinity_state()?.admit_service(
            request,
            ctx.deadline_unix_ms(),
            &ctx.progress,
        ))
        .await
    }

    pub async fn update_receipt(
        &self,
        ctx: &RequestContext,
        receipt: &affinity::Receipt,
        kind: affinity::ReceiptUpdateKind,
    ) -> Result<()> {
        let state = self.affinity_state()?;
        ctx.run(async {
            ctx.start_write();
            state
                .transition_receipt(receipt, kind, ctx.deadline_unix_ms())
                .await?;
            Ok(())
        })
        .await
    }

    /// Confirm and settle an attempt that failed before Forwarding because its
    /// runtime generation was fenced. Any ambiguous write remains an error so
    /// the caller cannot turn it into a retry.
    pub async fn settle_fenced_unforwarded_attempt(
        &self,
        ctx: &RequestContext,
        receipt: &affinity::Receipt,
    ) -> Result<bool> {
        let state = self.affinity_state()?;
        ctx.run(async {
            ctx.start_write();
            let allowed = state
                .settle_fenced_unforwarded_attempt(receipt, ctx.deadline_unix_ms())
                .await?;
            Ok(allowed)
        })
        .await
    }

    pub async fn retire_golden(
        &self,
        ctx: &RequestContext,
        request: &prewarm::GoldenRetirement,
    ) -> Result<()> {
        self.control.retire_golden(ctx, request).await
    }

    /// Initialization readiness of the underlying control plane (see
    /// [`ActivatorClient::ready`]). Startup latch only; never flips back on
    /// runtime failures.
    pub fn ready(&self) -> bool {
        self.control.ready()
    }
    /// Select an AgentBinding identity without creating product or Environment state.
    /// Returns Invalid for a direct instance target or invalid scope components.
    pub fn binding_scope(
        tenant: &str,
        target: &AccessTarget,
        binding_id: Option<&str>,
    ) -> Result<Scope> {
        let AccessTarget::Template { name, template_ref } = target else {
            return Err(Error::Invalid(
                "managed access requires a template target".into(),
            ));
        };
        let scope = Scope {
            tenant: tenant.into(),
            template: name.clone(),
            template_ref: template_ref.clone(),
            binding_id: binding_id
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        };
        scope.validate().map_err(Error::Invalid)?;
        Ok(scope)
    }
    pub async fn publish(
        &self,
        ctx: &RequestContext,
        tenant: &str,
        template: &adx_agent_core::TemplateDraft,
    ) -> Result<TemplateVersion> {
        self.control.publish(ctx, tenant, template).await
    }
    pub async fn template(
        &self,
        ctx: &RequestContext,
        tenant: &str,
        name: &str,
        version: &str,
    ) -> Result<TemplateVersion> {
        for value in [tenant, name, version] {
            identifier(value, "template scope").map_err(Error::Invalid)?;
        }
        ctx.run(async {
            let key = (tenant.to_owned(), name.to_owned(), version.to_owned());
            let cell = {
                let mut templates = self.templates.lock().await;
                if let Some(cell) = templates.get(&key) {
                    cell.clone()
                } else {
                    let cell = Arc::new(OnceCell::new());
                    templates.insert(key, cell.clone());
                    cell
                }
            };
            cell.get_or_try_init(|| async {
                let value = self.control.template(ctx, tenant, name, version).await?;
                if value.name != name || value.version != version {
                    return Err(Error::Unavailable("template identity mismatch".into()));
                }
                value.validate_metadata().map_err(Error::Invalid)?;
                Ok(value)
            })
            .await
            .cloned()
        })
        .await
    }

    /// Management reads include the mutable preparation projection and never use a cached pending result.
    pub async fn template_view(
        &self,
        ctx: &RequestContext,
        tenant: &str,
        name: &str,
        version: &str,
    ) -> Result<TemplateVersion> {
        for value in [tenant, name, version] {
            identifier(value, "template scope").map_err(Error::Invalid)?;
        }
        ctx.run(async {
            let value = self.control.template(ctx, tenant, name, version).await?;
            if value.name != name || value.version != version {
                return Err(Error::Unavailable("template identity mismatch".into()));
            }
            value.validate_metadata().map_err(Error::Invalid)?;
            Ok(value)
        })
        .await
    }

    pub async fn binding_template(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
    ) -> Result<TemplateVersion> {
        match &scope.template_ref {
            TemplateRef::Version(version) => {
                self.template(ctx, &scope.tenant, &scope.template, version)
                    .await
            }
            TemplateRef::Alias(_) => Ok(self.binding_view(ctx, scope).await?.template),
        }
    }
    /// Return metadata selected by Activator, with no activation side effects.
    pub async fn binding_view(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
    ) -> Result<activator::BindingView> {
        scope.validate().map_err(Error::Invalid)?;
        let view = ctx.run(self.control.binding_view(ctx, scope)).await?;
        if view.template.name != scope.template
            || matches!(&scope.template_ref, TemplateRef::Version(version) if version != &view.template.version)
            || view.binding.as_ref().is_some_and(|binding| {
                binding.scope != *scope || binding.current.version != view.template.version
            })
        {
            return Err(Error::Unavailable(
                "Binding/template identity mismatch".into(),
            ));
        }
        view.template.validate_metadata().map_err(Error::Invalid)?;
        Ok(view)
    }
    pub async fn update_alias(
        &self,
        ctx: &RequestContext,
        request: &activator::AliasUpdate,
    ) -> Result<activator::AliasSnapshot> {
        request.config.validate().map_err(Error::Invalid)?;
        self.control.update_alias(ctx, request).await
    }

    pub async fn alias_config(
        &self,
        ctx: &RequestContext,
        tenant: &str,
        template: &str,
        alias: &str,
    ) -> Result<activator::AliasSnapshot> {
        for value in [tenant, template, alias] {
            identifier(value, "alias scope").map_err(Error::Invalid)?;
        }
        let snapshot = self
            .control
            .alias_config(
                ctx,
                &activator::AliasRequest {
                    tenant: tenant.into(),
                    template: template.into(),
                    alias: alias.into(),
                },
            )
            .await?;
        if snapshot.config.tenant != tenant
            || snapshot.config.template != template
            || snapshot.config.alias != alias
        {
            return Err(Error::Unavailable("alias identity mismatch".into()));
        }
        snapshot.config.validate().map_err(Error::Unavailable)?;
        Ok(snapshot)
    }

    pub async fn binding(&self, ctx: &RequestContext, scope: &Scope) -> Result<AgentBinding> {
        self.control.binding(ctx, scope).await
    }
    pub async fn list_templates(
        &self,
        ctx: &RequestContext,
        query: &activator::CatalogRequest,
    ) -> Result<activator::TemplateSummaryPage> {
        self.control.list_templates(ctx, query).await
    }
    pub async fn list_versions(
        &self,
        ctx: &RequestContext,
        query: &activator::CatalogRequest,
    ) -> Result<activator::VersionSummaryPage> {
        self.control.list_versions(ctx, query).await
    }
    pub async fn list_aliases(
        &self,
        ctx: &RequestContext,
        query: &activator::CatalogRequest,
    ) -> Result<activator::AliasPage> {
        self.control.list_aliases(ctx, query).await
    }
    pub async fn list_bindings_tenant(
        &self,
        ctx: &RequestContext,
        query: &activator::BindingCatalog,
    ) -> Result<activator::BindingCatalogPage> {
        self.control.list_bindings_tenant(ctx, query).await
    }
    pub async fn list_bindings(
        &self,
        ctx: &RequestContext,
        query: &activator::BindingList,
    ) -> Result<activator::BindingPage> {
        query.validate().map_err(Error::Invalid)?;
        self.control.list_bindings(ctx, query).await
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
        self.control
            .delete_binding_if_generation(ctx, scope, expected_generation)
            .await
    }

    /// Explicit activation of one Binding with the Platform state of the Environment it
    /// selected. A missing Binding is created with the raw initialization input; an
    /// existing Binding is returned unchanged and ignores it. With `wait_ready`, the
    /// Activator keeps the request open until that Environment is ready.
    pub async fn activate(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        parameters: Option<&mounts::Parameters>,
        wait_ready: bool,
    ) -> Result<activator::BindingStatus> {
        scope.validate().map_err(Error::Invalid)?;
        let parameters = parameters.map(adx_agent_core::parameters::encode);
        let status = ctx
            .run(
                self.control
                    .activate_binding(ctx, scope, parameters.as_deref(), wait_ready),
            )
            .await?;
        Self::check_status_scope(scope, &status)?;
        if status.binding.phase != BindingPhase::Active
            || status.binding.generation.is_empty()
            || status.binding.current.environment_id.is_empty()
        {
            return Err(Error::Unavailable(
                "Activator target identity mismatch".into(),
            ));
        }
        Ok(status)
    }

    /// Binding together with the Platform state of its current Environment.
    pub async fn binding_status(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
    ) -> Result<activator::BindingStatus> {
        scope.validate().map_err(Error::Invalid)?;
        let status = ctx.run(self.control.binding_status(ctx, scope)).await?;
        Self::check_status_scope(scope, &status)?;
        Ok(status)
    }

    /// Pause the current Environment; the Binding identity is unchanged.
    pub async fn pause(
        &self,
        ctx: &RequestContext,
        request: &activator::PauseRequest,
    ) -> Result<activator::BindingStatus> {
        request.scope.validate().map_err(Error::Invalid)?;
        let status = ctx.run(self.control.pause(ctx, request)).await?;
        Self::check_status_scope(&request.scope, &status)?;
        Ok(status)
    }

    /// Resume the current Environment; returns after Platform reports it Running.
    pub async fn resume(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
    ) -> Result<activator::BindingStatus> {
        scope.validate().map_err(Error::Invalid)?;
        let status = ctx.run(self.control.resume(ctx, scope)).await?;
        Self::check_status_scope(scope, &status)?;
        Ok(status)
    }

    fn check_status_scope(scope: &Scope, status: &activator::BindingStatus) -> Result<()> {
        if status.binding.scope != *scope {
            return Err(Error::Unavailable(
                "Activator returned another AgentBinding".into(),
            ));
        }
        Ok(())
    }

    /// Each request validates the service; the Activator may reuse a cached AgentBinding binding.
    pub async fn resolve(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        protocol: Protocol,
        port: Option<u16>,
    ) -> Result<(Target, u16)> {
        self.resolve_with_cache(ctx, scope, protocol, port, false)
            .await
    }
    /// Resolve with an explicit successful-binding cache bypass; immutable templates stay cached.
    pub async fn resolve_with_cache(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        protocol: Protocol,
        port: Option<u16>,
        bypass_cache: bool,
    ) -> Result<(Target, u16)> {
        self.resolve_generation(
            ctx,
            scope,
            protocol,
            port,
            ActivationInput {
                bypass_cache,
                ..Default::default()
            },
        )
        .await
        .map(|(target, port, _activation)| (target, port))
    }
    /// A retry of the same incoming request must not start a new lifecycle after deletion.
    pub async fn retry_resolve(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        protocol: Protocol,
        port: Option<u16>,
        generation: &str,
    ) -> Result<(Target, u16, activator::ActivationKind)> {
        self.resolve_generation(
            ctx,
            scope,
            protocol,
            port,
            ActivationInput {
                generation: Some(generation),
                bypass_cache: true,
                parameters: None,
                reuse_subject_binding: false,
            },
        )
        .await
    }
    /// Resolve returning the Activator's start-mode classification (M2-4).
    pub async fn resolve_with_parameters(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        protocol: Protocol,
        port: Option<u16>,
        parameters: Option<&[u8]>,
        bypass_cache: bool,
    ) -> Result<(Target, u16, activator::ActivationKind)> {
        self.resolve_generation(
            ctx,
            scope,
            protocol,
            port,
            ActivationInput {
                parameters,
                bypass_cache,
                ..Default::default()
            },
        )
        .await
    }
    /// Internal business ingress: the authenticated product subject remains stable across aliases.
    pub async fn resolve_product(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        service: activator::ServiceSelector,
        parameters: Option<&[u8]>,
    ) -> Result<(Target, u16, activator::ActivationKind)> {
        self.resolve_generation(
            ctx,
            scope,
            service.protocol,
            service.port,
            ActivationInput {
                parameters,
                reuse_subject_binding: true,
                ..Default::default()
            },
        )
        .await
    }
    async fn resolve_generation(
        &self,
        ctx: &RequestContext,
        scope: &Scope,
        protocol: Protocol,
        port: Option<u16>,
        input: ActivationInput<'_>,
    ) -> Result<(Target, u16, activator::ActivationKind)> {
        scope.validate().map_err(Error::Invalid)?;
        let request = activator::ResolveRequest {
            activation: activator::ActivationRequest {
                scope: scope.clone(),
                expected_generation: input.generation.map(str::to_owned),
                bypass_cache: input.bypass_cache,
                parameters: input.parameters.map(<[u8]>::to_vec),
                reuse_subject_binding: input.reuse_subject_binding,
                wait_ready: false,
            },
            service: activator::ServiceSelector { protocol, port },
        };
        let resolved = ctx.run(self.control.resolve(ctx, &request)).await?;
        let target = resolved.target;
        let selected_port = resolved.port;
        if !input.reuse_subject_binding
            && matches!(&scope.template_ref, TemplateRef::Version(version) if version != &target.binding.current.version)
        {
            return Err(Error::Unavailable(
                "Activator returned another template version".into(),
            ));
        }
        let same_subject = target.binding.scope == *scope
            || (input.reuse_subject_binding
                && target.binding.scope.tenant == scope.tenant
                && target.binding.scope.binding_id == scope.binding_id);
        if !same_subject
            || target.binding.phase != BindingPhase::Active
            || target.binding.generation.is_empty()
            || target.binding.current.environment_id.is_empty()
            || port.is_some_and(|port| port != selected_port)
            || !target
                .service
                .iter()
                .any(|service| service.protocol == protocol && service.port == selected_port)
        {
            return Err(Error::Unavailable(
                "Activator target identity or service mismatch".into(),
            ));
        }
        Ok((target, selected_port, resolved.activation))
    }
}
