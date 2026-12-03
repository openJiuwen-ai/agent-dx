//! Shared managed target selection and authorized, unsent service connection.
use super::resolver::AccessKind;
use super::server::{Ingress, IngressOpenError, IngressStream};
use adx_agent_api::{managed::ManagedService, request::RequestContext, Error};
use adx_agent_core::{BindingPhase, Protocol, Scope};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub struct ServiceSelector {
    pub protocol: Protocol,
    pub port: Option<u16>,
}

#[derive(Debug, thiserror::Error)]
pub enum ServiceAccessError {
    #[error(transparent)]
    Agent(#[from] Error),
    #[error(transparent)]
    Ingress(#[from] IngressOpenError),
}

/// Selected logical Binding plus the original request's one pre-write retry budget.
/// Constructed only after ManagedService validates the scope and declared service.
#[derive(Clone)]
pub struct ServiceSelection {
    context: Arc<RequestContext>,
    scope: Scope,
    protocol: Protocol,
    port: u16,
    requested_port: Option<u16>,
    environment_id: String,
    generation: String,
    /// 最终选中的模板版本（激活后落定的 `binding.current.version`）。
    template_version: String,
    /// 启动模式判定（Activator 回传；M2-4）。
    start_mode: adx_agent_core::activator::ActivationKind,
    retried: bool,
    parameters: Option<Vec<u8>>,
    product_selected: bool,
    workspace: Option<String>,
}
impl ServiceSelection {
    pub(crate) fn binding_scope(&self) -> &Scope {
        &self.scope
    }
    pub(crate) fn binding_generation(&self) -> &str {
        &self.generation
    }
    pub(crate) fn workspace(&self) -> Option<&str> {
        self.workspace.as_deref()
    }
    pub(crate) fn deadline(&self) -> tokio::time::Instant {
        self.context.deadline()
    }

    pub(crate) fn websocket_port(&self) -> Result<u16, Error> {
        if self.protocol != Protocol::Ws {
            return Err(Error::Invalid("selected service is not WebSocket".into()));
        }
        Ok(self.port)
    }

    /// 启动模式判定（Activator 回传；M2-4 体验族标签）。
    pub(crate) fn start_mode(&self) -> adx_agent_core::activator::ActivationKind {
        self.start_mode
    }

    /// 最终选中的模板版本，供体验族 `template_release` 标签使用。
    pub(crate) fn template_version(&self) -> &str {
        &self.template_version
    }

    pub(crate) fn forwarding_uri(&self, backend_uri: &http::Uri) -> Result<http::Uri, Error> {
        format!("/{}/{}{}", self.environment_id, self.port, backend_uri)
            .parse()
            .map_err(|_| Error::Unavailable("invalid resolved forwarding path".into()))
    }
}

/// Preserve a business initializer's authentication errors without coupling shared activation to it.
pub enum InitializationError<E> {
    Agent(Error),
    Source(E),
}

#[derive(Clone)]
pub struct AgentV2Access {
    managed: Arc<ManagedService>,
}
impl AgentV2Access {
    pub fn new(managed: Arc<ManagedService>) -> Self {
        Self { managed }
    }

    /// `scope.tenant` must be the caller's authenticated tenant. Selection validates
    /// the binding and declared service, then activates within the caller's deadline.
    /// Product validation, lifecycle and deadline errors are returned unchanged.
    pub async fn select(
        &self,
        context: Arc<RequestContext>,
        scope: Scope,
        selector: ServiceSelector,
    ) -> Result<ServiceSelection, Error> {
        self.select_with_parameters(context, scope, selector, None)
            .await
    }
    pub async fn select_with_parameters(
        &self,
        context: Arc<RequestContext>,
        scope: Scope,
        selector: ServiceSelector,
        parameters: Option<&[u8]>,
    ) -> Result<ServiceSelection, Error> {
        let (target, port, start_mode) = context
            .run(self.managed.resolve_with_parameters(
                &context,
                &scope,
                selector.protocol,
                selector.port,
                parameters,
                false,
            ))
            .await?;
        Ok(ServiceSelection {
            context,
            scope,
            protocol: selector.protocol,
            port,
            requested_port: selector.port,
            environment_id: target.binding.current.environment_id,
            generation: target.binding.generation,
            template_version: target.binding.current.version,
            start_mode,
            retried: false,
            parameters: parameters.map(<[u8]>::to_vec),
            product_selected: false,
            workspace: target.binding.parameters.get("workspace").cloned(),
        })
    }

    /// Business adapters provide parameters lazily; Binding decisions stay in the shared flow.
    pub async fn select_with_initializer<F, E>(
        &self,
        context: Arc<RequestContext>,
        scope: Scope,
        selector: ServiceSelector,
        initializer: F,
    ) -> Result<ServiceSelection, InitializationError<E>>
    where
        F: std::future::Future<Output = Result<adx_agent_core::mounts::Parameters, E>>,
    {
        self.select_initialized(context, scope, selector, false, initializer)
            .await
    }

    pub(crate) async fn select_initialized<F, E>(
        &self,
        context: Arc<RequestContext>,
        scope: Scope,
        selector: ServiceSelector,
        reuse_subject_binding: bool,
        initializer: F,
    ) -> Result<ServiceSelection, InitializationError<E>>
    where
        F: std::future::Future<Output = Result<adx_agent_core::mounts::Parameters, E>>,
    {
        let parameters = match context.run(self.managed.binding(&context, &scope)).await {
            Ok(_) => None,
            Err(Error::NotFound) => {
                let values = tokio::time::timeout_at(context.deadline(), initializer)
                    .await
                    .map_err(|_| {
                        InitializationError::Agent(Error::Unavailable(
                            "initialization deadline exceeded".into(),
                        ))
                    })?
                    .map_err(InitializationError::Source)?;
                Some(adx_agent_core::parameters::encode(&values))
            }
            Err(error) => return Err(InitializationError::Agent(error)),
        };
        if reuse_subject_binding {
            let (target, port, start_mode) = context
                .run(self.managed.resolve_product(
                    &context,
                    &scope,
                    adx_agent_core::activator::ServiceSelector {
                        protocol: selector.protocol,
                        port: selector.port,
                    },
                    parameters.as_deref(),
                ))
                .await
                .map_err(InitializationError::Agent)?;
            return Ok(ServiceSelection {
                context,
                scope: target.binding.scope,
                protocol: selector.protocol,
                port,
                requested_port: selector.port,
                environment_id: target.binding.current.environment_id,
                generation: target.binding.generation,
                template_version: target.binding.current.version,
                start_mode,
                retried: false,
                parameters,
                product_selected: true,
                workspace: target.binding.parameters.get("workspace").cloned(),
            });
        }
        self.select_with_parameters(context, scope, selector, parameters.as_deref())
            .await
            .map_err(InitializationError::Agent)
    }

    /// Refresh once before writes. WS admission may reselect a deleted/rebuilt Binding;
    /// HTTP/SSH retain the original generation. All paths retain the original deadline.
    pub(crate) async fn retry(&self, selection: &mut ServiceSelection) -> Result<bool, Error> {
        if selection.retried {
            return Ok(false);
        }
        selection.retried = true;
        let resolved = selection
            .context
            .run(self.managed.retry_resolve(
                &selection.context,
                &selection.scope,
                selection.protocol,
                selection.requested_port,
                &selection.generation,
            ))
            .await;
        let (target, port, start_mode) = match resolved {
            Err(error @ Error::Conflict(_))
                if selection.protocol == Protocol::Ws && !selection.product_selected =>
            {
                let changed = match selection
                    .context
                    .run(self.managed.binding(&selection.context, &selection.scope))
                    .await
                {
                    Ok(binding) => {
                        binding.scope == selection.scope
                            && binding.phase == BindingPhase::Active
                            && binding.generation != selection.generation
                    }
                    Err(Error::NotFound) => true,
                    Err(error) => return Err(error),
                };
                if !changed {
                    return Err(error);
                }
                // No WS handshake or business bytes have been sent. Reuse this
                // admission's initialization input only if the Binding is missing.
                selection
                    .context
                    .run(self.managed.resolve_with_parameters(
                        &selection.context,
                        &selection.scope,
                        selection.protocol,
                        selection.requested_port,
                        selection.parameters.as_deref(),
                        true,
                    ))
                    .await?
            }
            result => result?,
        };
        // 重选可能换了 Environment，也可能换了激活方式；两者都要更新，
        // 否则体验归因会把 start_mode 记成旧选择。
        selection.start_mode = start_mode;
        selection.environment_id = target.binding.current.environment_id;
        selection.generation = target.binding.generation;
        selection.template_version = target.binding.current.version;
        selection.port = port;
        Ok(true)
    }

    /// Connect a selected service through the existing authorized Relay path.
    /// Only route/open failures may refresh selection once. No application bytes
    /// are written here, and the returned stream never replays or reconnects itself.
    /// Returns typed lifecycle/deadline or route/authorization/connection errors.
    /// HTTP callers can instead retain selection while using their connection pool.
    pub async fn connect_service(
        &self,
        ingress: &Ingress,
        selection: ServiceSelection,
    ) -> Result<(IngressStream, ServiceSelection), ServiceAccessError> {
        self.connect_service_inner(ingress, selection, false).await
    }

    /// Jiuwen cold starts can publish a runtime before its business port listens.
    /// Wait only for TCP refusal, before sending any application bytes, using the
    /// original admission deadline. Handshake failures are never replayed.
    pub(crate) async fn connect_service_when_ready(
        &self,
        ingress: &Ingress,
        selection: ServiceSelection,
    ) -> Result<(IngressStream, ServiceSelection), ServiceAccessError> {
        self.connect_service_inner(ingress, selection, true).await
    }

    async fn connect_service_inner(
        &self,
        ingress: &Ingress,
        mut selection: ServiceSelection,
        wait_for_listener: bool,
    ) -> Result<(IngressStream, ServiceSelection), ServiceAccessError> {
        loop {
            let (opened, needs_resume) = selection
                .context
                .run(async {
                    let route = match ingress
                        .resolve_route(
                            &selection.environment_id,
                            selection.port,
                            AccessKind::Direct,
                            String::new(),
                        )
                        .await
                    {
                        Ok(route) => route,
                        Err(error) => return Ok((Err(error), false)),
                    };
                    // The Activator's warm cache hit cannot know that the
                    // execution went dormant. The route is the authoritative
                    // wake signal; keep it for the final start-mode backfill.
                    let needs_resume = route.needs_resume;
                    let opened = loop {
                        let opened = ingress
                            .open_resolved_stream(route.clone(), &selection.scope.tenant)
                            .await;
                        if wait_for_listener
                            && matches!(&opened, Err(IngressOpenError::Connect(error))
                                if error.kind() == std::io::ErrorKind::ConnectionRefused)
                        {
                            // No route refresh or activation for a port that is merely
                            // starting. The surrounding context also bounds this sleep.
                            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                            continue;
                        }
                        break opened;
                    };
                    Ok((opened, needs_resume))
                })
                .await?;
            match opened {
                // 重选可能改变 environment/generation/start_mode；
                // 调用方必须拿到**最终**选择，体验不能归因到旧环境。
                Ok(stream) => {
                    if needs_resume
                        && matches!(
                            selection.start_mode,
                            adx_agent_core::activator::ActivationKind::BindingReuse
                                | adx_agent_core::activator::ActivationKind::Unknown
                        )
                    {
                        // The data path woke a dormant execution after a warm
                        // Activator cache hit; report the actual start mode.
                        selection.start_mode = adx_agent_core::activator::ActivationKind::Resumed;
                    }
                    return Ok((stream, selection));
                }
                Err(error) => {
                    let retryable = !matches!(
                        error,
                        IngressOpenError::Forbidden
                            | IngressOpenError::Auth(_)
                            | IngressOpenError::Draining
                    ) && !matches!(
                        &error,
                        IngressOpenError::Connect(error)
                            if error.kind() == std::io::ErrorKind::PermissionDenied
                                || super::pool::is_relay_unavailable(error)
                    );
                    if retryable && self.retry(&mut selection).await? {
                        continue;
                    }
                    return Err(error.into());
                }
            }
        }
    }
}
