//! Private service API. Authenticated Gateway supplies the verified tenant scope.
use crate::*;
use adx_agent_core::{
    activator::*,
    limits,
    transport::{RequestProgress, ServiceAuth},
};
use adx_core::compat::Input;
use axum::{
    extract::{DefaultBodyLimit, Request, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Extension, Json, Router,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

/// The Activator instance, set once initialization (store connection,
/// environment reachability, cache construction) completes. Its presence is
/// the readiness latch: `/health/ready` reports 204 only while it is set and
/// the process is not draining. Runtime dependency failures after
/// initialization never unset it — a shared-dependency outage must not pull
/// every replica out of selection at once; callers retry instead.
pub type SharedActivator = Arc<OnceLock<Arc<Activator>>>;

#[derive(Clone)]
struct Service {
    activator: SharedActivator,
    auth: ServiceAuth,
    timeout: Duration,
    /// Set when the process begins shutting down: new work is rejected with
    /// an explicit error so Gateway callers retry another member, while
    /// already-received requests finish within the shutdown budget.
    draining: Arc<AtomicBool>,
}
impl Service {
    fn ready(&self) -> bool {
        self.activator.get().is_some() && !self.draining.load(Ordering::Acquire)
    }
}
pub(crate) fn failure(error: Error) -> Response {
    let status = match error {
        Error::Invalid(_) => StatusCode::BAD_REQUEST,
        Error::NotFound => StatusCode::NOT_FOUND,
        Error::Conflict(_) => StatusCode::CONFLICT,
        Error::AdmissionWaitTimeout | Error::AdmissionQueueFull => StatusCode::TOO_MANY_REQUESTS,
        Error::Unsupported(_) => StatusCode::NOT_IMPLEMENTED,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    (status, Json(error)).into_response()
}
/// A rejection issued before any work was accepted: the response carries
/// the `adx-not-accepted` header so the client can safely retry another
/// member with the same request (mirroring the coordinator's gRPC trailer).
fn not_accepted(error: Error) -> Response {
    let mut response = failure(error);
    response.headers_mut().insert(
        axum::http::HeaderName::from_static("adx-not-accepted"),
        axum::http::HeaderValue::from_static("true"),
    );
    response
}
async fn authorize(State(s): State<Service>, request: Request, next: Next) -> Response {
    if !s.auth.accepts(
        request
            .headers()
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok()),
    ) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // Draining rejects new work before it is accepted: requests that slipped
    // in during endpoint-removal propagation get an explicit, retryable
    // error instead of being cut off by process exit. Already-accepted
    // requests (past this middleware) continue within the shutdown budget.
    if s.draining.load(Ordering::Acquire) {
        return not_accepted(Error::Unavailable(
            "Activator is draining; retry another member".into(),
        ));
    }
    let caller_deadline = match request.headers().get(DEADLINE_HEADER) {
        Some(value) => match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
            Some(deadline) => Some(deadline),
            None => return failure(Error::Invalid("invalid request deadline".into())),
        },
        None => None,
    };
    let deadline = adx_agent_core::transport::capped_deadline(caller_deadline, s.timeout);
    let remaining = adx_agent_core::transport::remaining_time(deadline);
    if remaining.is_zero() {
        return failure(Error::Unavailable("request deadline expired".into()));
    }
    let progress = Arc::new(RequestProgress::default());
    let mut request = request;
    let Some(activator) = s.activator.get() else {
        return failure(Error::Unavailable(
            "Activator initialization in progress".into(),
        ));
    };
    request.extensions_mut().insert(activator.clone());
    request.extensions_mut().insert(progress.clone());
    request.extensions_mut().insert(deadline);
    match tokio::time::timeout(remaining, next.run(request)).await {
        Ok(response) => response,
        Err(_) => failure(if progress.may_have_written() {
            Error::OutcomeUnknown(
                "operation response timed out; reuse the original identity".into(),
            )
        } else {
            Error::Unavailable("read timed out".into())
        }),
    }
}
pub fn router(activator: Arc<Activator>, token: &str, timeout: Duration) -> Result<Router> {
    // Convenience entry point for tests: the supplied Activator is treated as
    // initialized and not draining.
    let slot: SharedActivator = Arc::new(OnceLock::new());
    let _ = slot.set(activator);
    router_with_readiness(slot, Arc::new(AtomicBool::new(false)), token, timeout)
}

/// Build the service router around an initialization slot and a draining
/// flag, both owned by the process main. See [`SharedActivator`].
pub fn router_with_readiness(
    activator: SharedActivator,
    draining: Arc<AtomicBool>,
    token: &str,
    timeout: Duration,
) -> Result<Router> {
    if timeout.is_zero() {
        return Err(Error::Invalid("timeout must be positive".into()));
    }
    let s = Service {
        activator,
        auth: ServiceAuth::new(token).map_err(Error::Invalid)?,
        timeout,
        draining,
    };
    Ok(Router::new()
        .route("/internal/adx/v1/templates/publish", post(publish))
        .route("/internal/adx/v1/templates/get", post(template))
        .route("/internal/adx/v1/templates/list", post(templates_catalog))
        .route("/internal/adx/v1/versions/list", post(versions_catalog))
        .route("/internal/adx/v1/aliases/list", post(aliases_catalog))
        .route("/internal/adx/v1/bindings/catalog", post(bindings_catalog))
        .route("/internal/adx/v1/aliases/get", post(alias))
        .route("/internal/adx/v1/aliases/put", post(update_alias))
        .route("/internal/adx/v1/prewarm/retire", post(retire_golden))
        .route("/internal/adx/v1/pools/query", post(query_service_pool))
        .route("/internal/adx/v1/bindings/get", post(binding))
        .route("/internal/adx/v1/bindings/list", post(bindings))
        .route("/internal/adx/v1/bindings/delete", post(delete))
        .route("/internal/adx/v1/bindings/activate", post(activate))
        .route(
            "/internal/adx/v1/bindings/activate-status",
            post(activate_status),
        )
        .route("/internal/adx/v1/bindings/resolve", post(resolve))
        .route("/internal/adx/v1/bindings/view", post(binding_view))
        .route("/internal/adx/v1/bindings/status", post(binding_status))
        .route("/internal/adx/v1/bindings/pause", post(pause))
        .route("/internal/adx/v1/bindings/resume", post(resume))
        .layer(DefaultBodyLimit::max(limits::HTTP_JSON_BYTES))
        .route_layer(middleware::from_fn_with_state(s.clone(), authorize))
        .route("/health/live", get(|| async { StatusCode::NO_CONTENT }))
        .route("/health/ready", get(ready))
        .with_state(s))
}

async fn ready(State(s): State<Service>) -> StatusCode {
    if s.ready() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
fn reply<T: serde::Serialize>(result: Result<T>) -> Response {
    result.map(Json).map_err(failure).into_response()
}

async fn publish(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Json(Input(r)): Json<Input<PublishRequest>>,
) -> Response {
    p.start_write();
    reply(
        activator
            .publish_with_id(&r.tenant, &r.template, r.publication_id.as_deref())
            .await,
    )
}
async fn template(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<TemplateRequest>>,
) -> Response {
    reply(activator.template(&r.tenant, &r.name, &r.version).await)
}
async fn templates_catalog(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<CatalogRequest>>,
) -> Response {
    reply(activator.list_templates(&r).await)
}
async fn versions_catalog(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<CatalogRequest>>,
) -> Response {
    reply(activator.list_versions(&r).await)
}
async fn aliases_catalog(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<CatalogRequest>>,
) -> Response {
    reply(activator.list_aliases(&r).await)
}
async fn bindings_catalog(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<BindingCatalog>>,
) -> Response {
    reply(activator.list_bindings_tenant(&r).await)
}
async fn alias(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<AliasRequest>>,
) -> Response {
    reply(activator.alias_config(&r).await)
}
async fn update_alias(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Json(Input(r)): Json<Input<AliasUpdate>>,
) -> Response {
    p.start_write();
    reply(activator.update_alias(&r).await)
}
async fn query_service_pool(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(query)): Json<Input<adx_agent_core::service_pool::PoolQuery>>,
) -> Response {
    reply(
        activator
            .state
            .query_service_pool(&query)
            .await
            .map_err(Error::from)
            .and_then(|value| value.ok_or(Error::NotFound)),
    )
}

async fn binding(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<ScopeRequest>>,
) -> Response {
    reply(activator.binding(&r.scope).await)
}
async fn retire_golden(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Json(Input(request)): Json<Input<adx_agent_core::prewarm::GoldenRetirement>>,
) -> Response {
    p.start_write();
    reply(
        activator
            .retire_golden(&request.tenant, &request.snapshot_id)
            .await,
    )
}
async fn bindings(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<BindingList>>,
) -> Response {
    reply(activator.list_bindings(&r).await)
}
async fn delete(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Json(Input(r)): Json<Input<DeleteBindingRequest>>,
) -> Response {
    p.start_write();
    reply(
        activator
            .delete_binding_if_generation(&r.scope, r.expected_generation.as_deref())
            .await,
    )
}
/// Target of a Binding for the data path, which wakes the Environment itself.
async fn activate(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Extension(deadline): Extension<u64>,
    Json(Input(r)): Json<Input<ActivationRequest>>,
) -> Response {
    p.start_write();
    reply(
        activator
            .activate_with_parameters(
                &r.scope,
                r.expected_generation.as_deref(),
                deadline,
                r.bypass_cache,
                r.parameters.as_deref(),
            )
            .await,
    )
}
/// Explicit activation for the Gateway's `activate` endpoint: the Binding together with
/// the Platform state of its Environment. `wait_ready` keeps the request open until that
/// Environment is ready.
async fn activate_status(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Extension(deadline): Extension<u64>,
    Json(Input(r)): Json<Input<ActivationRequest>>,
) -> Response {
    p.start_write();
    reply(activator.activate_binding(&r, deadline).await)
}
async fn binding_status(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(r)): Json<Input<ScopeRequest>>,
) -> Response {
    reply(activator.binding_status(&r.scope).await)
}
async fn pause(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Extension(deadline): Extension<u64>,
    Json(Input(r)): Json<Input<PauseRequest>>,
) -> Response {
    p.start_write();
    reply(activator.pause_binding(&r, deadline).await)
}
async fn resume(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Extension(deadline): Extension<u64>,
    Json(Input(r)): Json<Input<ScopeRequest>>,
) -> Response {
    p.start_write();
    reply(activator.resume_binding(&r.scope, deadline).await)
}

async fn resolve(
    Extension(activator): Extension<Arc<Activator>>,
    Extension(p): Extension<Arc<RequestProgress>>,
    Extension(deadline): Extension<u64>,
    Json(Input(request)): Json<Input<ResolveRequest>>,
) -> Response {
    p.start_write();
    reply(activator.resolve(&request, deadline).await)
}
async fn binding_view(
    Extension(activator): Extension<Arc<Activator>>,
    Json(Input(request)): Json<Input<ScopeRequest>>,
) -> Response {
    reply(activator.binding_view(&request.scope).await)
}
