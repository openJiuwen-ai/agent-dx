use crate::{
    access_service::AccessService,
    clients::Clients,
    contract,
    environment_service::EnvironmentService,
    errors::ErrorDetail,
    host_path_lookup::Lookup,
    operations::{snapshot_value, Kind},
};
use adx_observability::trace;
use adx_protocol::control as pb;
use adx_transport::{deadline::Deadline, request::RequestContext};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use bytes::Bytes;
use futures_util::TryStreamExt;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, StreamBody};
use hyper::{
    body::{Frame, Incoming},
    Request, Response, StatusCode,
};
use serde::{
    de::{self, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer, Serialize,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    convert::Infallible,
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio::{sync::Mutex, task::JoinSet};
use tonic::{Code, Status};

type Error = Box<dyn std::error::Error + Send + Sync>;
const DEFAULT_INSTANCE_PAGE_SIZE: usize = 100;
const MAX_INSTANCE_PAGE_SIZE: usize = 1000;
pub type Body = UnsyncBoxBody<Bytes, Error>;
pub struct Api {
    pub clients: Arc<Clients>,
    pub environment_service: Arc<EnvironmentService>,
    access_service: Arc<AccessService>,
    proxy: reqwest::Client,
    /// Background tasks for SSE create streams (and other detached work) so
    /// shutdown can drain them within the shutdown budget instead of leaving
    /// them to be killed at runtime exit. Aborting a create task surfaces as
    /// an unknown outcome, handled by `CreateReplays` retention.
    pub background: Arc<Mutex<JoinSet<()>>>,
    /// Set when the process begins shutting down: new management operations
    /// are rejected before acceptance with the structured not-started
    /// contract ("交接中，未接收"); already-accepted requests continue
    /// within the shutdown budget. `/readyz` follows this flag.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Admission readiness contributed by optional embedded core Ingress.
    /// Set once by the host after construction; initialization-only —
    /// runtime failures after initialization are per-request errors and must
    /// not un-ready the replica.
    embedded_readiness: std::sync::OnceLock<Box<dyn Fn() -> bool + Send + Sync>>,
}
impl Api {
    pub fn new(clients: Arc<Clients>) -> Result<Arc<Self>, Error> {
        let environment_service = EnvironmentService::new(clients.clone());
        let access_service = Arc::new(AccessService::new(clients.clone()));
        Ok(Arc::new(Self {
            environment_service,
            access_service,
            clients,
            proxy: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .build()?,
            background: Arc::new(Mutex::new(JoinSet::new())),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            embedded_readiness: std::sync::OnceLock::new(),
        }))
    }

    /// Fold an embedded component's admission readiness into `/readyz`.
    /// Call once, after the embedded component has started. Initialization
    /// criteria only; see [`Api::ready`].
    pub fn set_embedded_readiness(&self, probe: Box<dyn Fn() -> bool + Send + Sync>) {
        let _ = self.embedded_readiness.set(probe);
    }

    /// Admission readiness for `/readyz`: the directory watches have
    /// delivered their first frame, every embedded component reports ready,
    /// and the process is not draining. Each criterion is a one-way startup
    /// latch — a transient watch reconnect or a runtime dependency failure
    /// never flips readiness back, so a shared-dependency outage cannot pull
    /// every replica out of load balancing at once.
    pub fn ready(&self) -> bool {
        self.clients.ready()
            && self.embedded_readiness.get().is_none_or(|probe| probe())
            && !self.draining.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Begin rejecting new management operations ("交接中，未接收") and
    /// reporting not-ready on `/readyz`. Already-accepted requests continue
    /// within the shutdown budget.
    pub fn begin_draining(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub async fn serve(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Infallible> {
        // Hyper polls this public service future directly on its connection
        // worker. Keep the full request tracing and dispatch state off that
        // default worker frame.
        Box::pin(self.serve_inner(request)).await
    }

    async fn serve_inner(
        self: Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Infallible> {
        // Unauthenticated readiness/liveness probes, served before tracing or
        // authentication so a slow dependency or auth path never masks the
        // probe. Mirrors the Ingress health-listener convention.
        if request.method().as_str() == "GET" {
            match request.uri().path() {
                "/healthz" => return Ok(plain(200, json!({"status": "ok"}))),
                "/readyz" => {
                    return Ok(if self.ready() {
                        plain(200, json!({"status": "ready"}))
                    } else {
                        plain(503, json!({"status": "not ready"}))
                    });
                }
                _ => {}
            }
        }
        if request.method() == hyper::Method::POST
            && percent_encoding::percent_decode_str(request.uri().path())
                .decode_utf8()
                .is_ok_and(|path| {
                    matches!(
                        path.trim_end_matches('/'),
                        "/api/environment/v1/environments" | "/api/environment/create"
                    )
                })
        {
            self.environment_service.creation_metrics.http_request();
        }
        let correlation = trace::correlation_id(
            header(&request, "x-trace-id"),
            header(&request, "x-request-id"),
        );
        let trace = trace::Trace::http_with_correlation(
            request.method().as_str(),
            trace::http_route(request.uri().path()),
            trace::traceparent_header(request.headers().get("traceparent")),
            header(&request, "tracestate"),
            correlation,
        );
        let trace_id_header = if trace.is_recording() {
            trace.trace_id()
        } else {
            None
        };
        let started = Instant::now();
        let method = request.method().to_string();
        let route = route_name(request.uri().path());
        // Request identity is independent from the trace id. Deriving it from
        // the trace id would make idempotent replay keyed by tracing context.
        let request_id = header(&request, "x-request-id")
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let mut request = request;
        let request_context = RequestContext {
            request_id,
            operation_id: None,
        };
        let _ = request_context.inject(request.headers_mut());
        let request_id = request_context.request_id;
        let context = trace.scope(trace::traceparent).unwrap_or_default();
        let mut response = trace
            .run(async {
                let mut response = Box::pin(self.handle(request, started)).await;
                trace::attribute(
                    "http.response.status_code",
                    response.status().as_u16().to_string(),
                );
                if response.status().is_server_error() {
                    trace::error();
                }
                if let Some(trace_id) = trace_id_header.as_deref() {
                    if let Ok(value) = trace_id.parse() {
                        response.headers_mut().insert("x-trace-id", value);
                    }
                }
                response
            })
            .await;
        if let Ok(value) = request_id.parse() {
            response.headers_mut().insert("x-request-id", value);
        }
        let (trace_id, span_id) = trace_identifiers(&context);
        adx_observability::info!(
            event = "http_request",
            trace_id,
            span_id,
            method = %method,
            route,
            status = response.status().as_u16(),
            duration_ms = started.elapsed().as_millis() as u64,
            "API request completed"
        );
        Ok(response)
    }
    async fn handle(
        self: Arc<Self>,
        request: Request<Incoming>,
        started: Instant,
    ) -> Response<Body> {
        let create_route = request.method() == hyper::Method::POST
            && percent_encoding::percent_decode_str(request.uri().path())
                .decode_utf8()
                .is_ok_and(|path| {
                    matches!(
                        path.trim_end_matches('/'),
                        "/api/environment/v1/environments" | "/api/environment/create"
                    )
                });
        let mut rejection = self
            .environment_service
            .creation_metrics
            .rejection_guard(create_route);
        let request_id = RequestContext::from_headers(request.headers()).request_id;
        // Draining: reject the operation BEFORE acceptance with the
        // structured not-started contract (UNAVAILABLE / after_backoff /
        // not_started) so callers retry the same identity against the new
        // replica instead of being cut off mid-flight. Requests already past
        // this point continue within the shutdown budget.
        if self.draining.load(std::sync::atomic::Ordering::Acquire) {
            let status = Status::unavailable("API Server is draining; operation not accepted");
            rejection.status(&status);
            let mut response = error_response(status, &request_id, None, None, false);
            // The replica is going away: close the connection so callers
            // move to a live replica instead of reusing a socket that dies
            // with the process.
            response.headers_mut().insert(
                hyper::header::CONNECTION,
                hyper::header::HeaderValue::from_static("close"),
            );
            return response;
        }
        let e2b_route = crate::e2b::http::route(request.uri().path());
        let api_key = if self.clients.config.unauthenticated_tenant.is_some() {
            ""
        } else if crate::e2b::keys::route(request.uri().path()) {
            match crate::e2b::keys::token(request.headers()) {
                Ok(key) => key,
                Err(error) => return crate::e2b::http::authentication_error(error),
            }
        } else if e2b_route {
            header(&request, "x-api-key").unwrap_or("").trim()
        } else {
            header(&request, "authorization")
                .and_then(|s| s.strip_prefix("Bearer "))
                .or_else(|| header(&request, "x-auth-token"))
                .or_else(|| header(&request, "x-auth"))
                .unwrap_or("")
                .trim()
        };
        let caller = if let Some(caller) = if self.clients.config.unauthenticated_tenant.is_none()
            && !e2b_route
            && !crate::e2b::keys::route(request.uri().path())
            && api_key.is_empty()
        {
            match authenticate_delegated_service(
                request.uri().path(),
                header(&request, "x-adx-agent-authorization"),
                single_header_bytes(&request, "x-adx-tenant"),
            ) {
                Ok(caller) => caller,
                Err(status) => {
                    rejection.status(&status);
                    return error_response(status, &request_id, None, None, false);
                }
            }
        } else {
            None
        } {
            caller
        } else {
            let authentication = async {
                if e2b_route {
                    self.clients.authenticate_fresh(api_key).await
                } else {
                    self.clients.authenticate(api_key).await
                }
            };
            match Box::pin(authentication).await {
                Ok(caller) => caller,
                Err(error) => {
                    if e2b_route {
                        return crate::e2b::http::authentication_error(error);
                    }
                    rejection.status(&error);
                    let status =
                        if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) {
                            Status::unavailable("authentication service unavailable")
                        } else {
                            Status::unauthenticated("authentication failed")
                        };
                    return error_response(status, &request_id, None, None, false);
                }
            }
        };
        if e2b_route {
            // Keep the opt-in adapter's RPC futures off the native request
            // frame; both protocols share this listener on default stacks.
            return Box::pin(crate::e2b::http::handle(self.clone(), request, caller)).await;
        }
        Box::pin(self.handle_native(request, caller, request_id, rejection, started)).await
    }

    async fn handle_native(
        self: &Arc<Self>,
        request: Request<Incoming>,
        caller: pb::CallerContext,
        request_id: String,
        mut rejection: crate::metrics::Rejection<'_>,
        started: Instant,
    ) -> Response<Body> {
        let path = match percent_encoding::percent_decode_str(request.uri().path()).decode_utf8() {
            Ok(path) => path.trim_end_matches('/').to_string(),
            Err(_) => {
                return error_response(
                    Status::invalid_argument("invalid path encoding"),
                    &request_id,
                    None,
                    None,
                    false,
                );
            }
        };
        let method = request.method().as_str().to_string();
        if agent_route(&method, &path) {
            return Box::pin(self.agent(request, &caller)).await;
        }
        let query: HashMap<String, String> =
            url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
                .into_owned()
                .collect();
        let stream = header(&request, "accept").is_some_and(|v| {
            v.split(',')
                .any(|v| v.trim().starts_with("text/event-stream"))
        });
        let lifecycle_id = header(&request, "x-adx-request-id")
            .unwrap_or("")
            .trim()
            .to_string();
        if path == "/api/admin/v1/host-path-denylist" {
            if !caller.administrator {
                return error_response(
                    Status::permission_denied("administrator required"),
                    &request_id,
                    None,
                    None,
                    false,
                );
            }
            let body = match body(request.into_body(), 8192).await {
                Ok(v) => v,
                Err(error) => return error_response(error, &request_id, None, None, false),
            };
            return match Box::pin(self.host_path_denylist(&method, &query, body, &caller)).await {
                Ok((status, data)) => {
                    let mut response = plain(status, data);
                    response.headers_mut().insert(
                        "cache-control",
                        hyper::header::HeaderValue::from_static("no-store"),
                    );
                    response
                }
                Err(error) => error_response(error, &request_id, None, None, method != "GET"),
            };
        }
        if path.starts_with("/api/admin/v1/keys") {
            if !caller.administrator {
                return error_response(
                    Status::permission_denied("administrator required"),
                    &request_id,
                    None,
                    None,
                    false,
                );
            }
            let body = match body(request.into_body(), 8192).await {
                Ok(v) => v,
                Err(error) => return error_response(error, &request_id, None, None, false),
            };
            return match Box::pin(self.keys(&method, &path, &query, body, &caller)).await {
                Ok((status, data)) => {
                    let mut response = plain(status, data);
                    response.headers_mut().insert(
                        "cache-control",
                        hyper::header::HeaderValue::from_static("no-store"),
                    );
                    response
                }
                Err(error) => error_response(error, &request_id, None, None, method != "GET"),
            };
        }
        if path == "/api/access/v1/credential-bindings" {
            return error_response(
                Status::unimplemented("credential bindings are not supported on this deployment"),
                &request_id,
                None,
                None,
                false,
            );
        }
        if path == "/api/access/v1/policies" {
            if method != "POST" {
                return error_response(
                    Status::unimplemented("unsupported access-control method"),
                    &request_id,
                    None,
                    None,
                    false,
                );
            }
            let value = match body(request.into_body(), 65_536).await {
                Ok(value) => value,
                Err(error) => return error_response(error, &request_id, None, None, false),
            };
            return match Box::pin(self.access_service.publish_policy(value, &caller)).await {
                Ok((status, data)) => no_store(status, data),
                // Publication is idempotent: a failed attempt never leaves a
                // partial artifact, so the outcome stays NotStarted.
                Err(error) => error_response(error, &request_id, None, None, false),
            };
        }
        if path == "/api/environment/v1/volumes" || path.starts_with("/api/environment/v1/volumes/")
        {
            let id = path.strip_prefix("/api/environment/v1/volumes/");
            let input = if method == "POST" {
                match body(request.into_body(), 1_048_576).await {
                    Ok(value) => value,
                    Err(error) => return error_response(error, &request_id, None, None, false),
                }
            } else {
                Value::Null
            };
            return response(
                Box::pin(
                    self.environment_service
                        .volume_request(&method, id, input, &query, &caller),
                )
                .await,
                &request_id,
                None,
                None,
                method != "GET",
            );
        }
        if let Some(id) = path.strip_prefix("/api/environment/v1/volume-owners/") {
            let result = if method == "DELETE" {
                self.environment_service
                    .release_volume_owner(id, &caller)
                    .await
                    .map(|()| Value::Null)
            } else {
                Err(Status::unimplemented("unsupported Volume owner method"))
            };
            return response(result, &request_id, None, None, method == "DELETE");
        }
        if let Some(id) = path.strip_prefix("/api/environment/v1/snapshot-references/") {
            let result = Box::pin(async {
                if method != "PUT" {
                    return Err(Status::unimplemented(
                        "unsupported snapshot reference method",
                    ));
                }
                let authorized = std::env::var("ADX_ACTIVATOR_SERVICE_TOKEN")
                    .ok()
                    .is_some_and(|token| {
                        accepts_service_bearer(
                            &token,
                            header(&request, "x-adx-agent-authorization"),
                        )
                    });
                if !authorized {
                    return Err(Status::permission_denied(
                        "Activator service identity required",
                    ));
                }
                let change = serde_json::from_value(body(request.into_body(), 4096).await?)
                    .map_err(|_| Status::invalid_argument("invalid snapshot reference change"))?;
                self.environment_service
                    .update_snapshot_reference(&caller, id, &change)
                    .await?;
                Ok(json!({}))
            })
            .await;
            let stale = result
                .as_ref()
                .is_err_and(crate::snapshot_preparation::snapshot_admission_stale);
            let mut response = response(result, &request_id, None, None, true);
            if stale {
                response.headers_mut().insert(
                    adx_core::snapshots::ADMISSION_STALE_HEADER,
                    hyper::header::HeaderValue::from_static("true"),
                );
            }
            return response;
        }
        if method == "PUT" {
            if let Some(id) = path.strip_prefix("/api/environment/v1/snapshot-preparations/") {
                let input = match body(request.into_body(), 1_048_576).await {
                    Ok(value) => value,
                    Err(error) => return error_response(error, &request_id, None, None, false),
                };
                return response(
                    Box::pin(
                        self.environment_service
                            .prepare_snapshot(id, input, &caller),
                    )
                    .await
                    .and_then(|result| {
                        serde_json::to_value(result).map_err(|_| {
                            Status::internal("snapshot preparation response encoding failed")
                        })
                    }),
                    &request_id,
                    None,
                    None,
                    true,
                );
            }
        }
        if method == "GET" && path == "/api/environment/v1/capabilities" {
            let capabilities = vec![
                "workload-probes-v1",
                "tunnel-http-timeout-v1",
                "tunnel-concurrency-v1",
                "host-path-denylist-v1",
                "host-path-lookup-v1",
                "workspace-quota-termination-v1",
                "inline-access-v1",
                "egress-policy-access-v1",
            ];
            return plain(200, json!({"capabilities": capabilities}));
        }
        if method == "GET" && path == "/api/environment/v1/resources" {
            return match self.clients.nodes().await {
                Ok(nodes) => plain(StatusCode::OK.as_u16(), resource_view(nodes)),
                Err(error) => error_response(error, &request_id, None, None, false),
            };
        }
        if method == "GET" && path == "/global-scheduler/resources" {
            return match self.clients.nodes().await {
                Ok(nodes) => plain(
                    StatusCode::OK.as_u16(),
                    legacy_resource_view(nodes, &request_id),
                ),
                Err(error) => error_response(error, &request_id, None, None, false),
            };
        }
        if method == "GET" && path == "/global-scheduler/scheduling_queue" {
            if !caller.administrator {
                return error_response(
                    Status::permission_denied("administrator required"),
                    &request_id,
                    None,
                    None,
                    false,
                );
            }
            return match self.clients.scheduling_queue().await {
                Ok(queue) => plain(StatusCode::OK.as_u16(), scheduling_queue_view(queue)),
                Err(error) => error_response(error, &request_id, None, None, false),
            };
        }
        if matches!(method.as_str(), "POST" | "DELETE")
            && path == "/global-scheduler/node/localschedulingstatus"
        {
            if !caller.administrator {
                return error_response(
                    Status::permission_denied("administrator required"),
                    &request_id,
                    None,
                    None,
                    true,
                );
            }
            let Some(node_id) = query
                .get("node_id")
                .filter(|node_id| !node_id.trim().is_empty())
                .cloned()
            else {
                return error_response(
                    Status::invalid_argument("node_id required"),
                    &request_id,
                    None,
                    None,
                    true,
                );
            };
            let accepting = method == "DELETE";
            return match self.clients.set_node_scheduling(node_id, accepting).await {
                Ok(_) => plain(
                    StatusCode::OK.as_u16(),
                    json!({
                        "status": if accepting { "normal" } else { "evicting" },
                        "message": "success",
                    }),
                ),
                Err(error) => error_response(error, &request_id, None, None, true),
            };
        }
        if method == "GET" && path == "/api/instances" {
            let lookup = match Lookup::from_query(
                query.get("host_path").map(String::as_str),
                query.get("match").map(String::as_str),
            ) {
                Ok(lookup) => lookup,
                Err(error) => return error_response(error, &request_id, None, None, false),
            };
            if let Some(instance_id) = query
                .get("instance_id")
                .filter(|value| !value.trim().is_empty())
            {
                if lookup.is_some() {
                    return error_response(
                        Status::invalid_argument("host_path cannot be combined with instance_id"),
                        &request_id,
                        None,
                        None,
                        false,
                    );
                }
                let owner = match Box::pin(self.clients.owner(instance_id, &caller, false)).await {
                    Err(error) if matches!(error.code(), Code::NotFound | Code::Unavailable) => {
                        Box::pin(self.clients.owner(instance_id, &caller, true)).await
                    }
                    result => result,
                };
                let mut reply = match owner {
                    Ok(owner) => match instance_view(owner, caller.administrator) {
                        Ok(view) => plain(200, json!([view])),
                        Err(error) => {
                            error_response(error, &request_id, None, Some(instance_id), false)
                        }
                    },
                    Err(error) => {
                        error_response(error, &request_id, None, Some(instance_id), false)
                    }
                };
                reply.headers_mut().insert(
                    hyper::header::CACHE_CONTROL,
                    hyper::header::HeaderValue::from_static("no-store"),
                );
                return reply;
            }
            let page_size = match instance_page_size(&query) {
                Ok(page_size) => page_size,
                Err(error) => {
                    return error_response(error, &request_id, None, None, false);
                }
            };
            let after = match instance_page_after(
                query.get("pageToken").map(String::as_str),
                &caller,
                lookup.as_ref(),
            ) {
                Ok(after) => after,
                Err(error) => {
                    return error_response(error, &request_id, None, None, false);
                }
            };
            return match self
                .clients
                .filtered_environments(&caller, after.as_deref(), page_size, |record| {
                    // Deleted records are dropped here instead of by the view:
                    // a page must never be filled by entries it then omits, or
                    // a filtered query would answer an empty page with a token.
                    Ok(record.state != pb::EnvironmentState::Deleted as i32
                        && lookup.as_ref().is_none_or(|lookup| lookup.matches(record)))
                })
                .await
            {
                Ok(page) => {
                    let mut views = Vec::new();
                    for owner in page.entries {
                        match instance_lookup_view(owner, lookup.as_ref(), caller.administrator) {
                            Ok(view) => views.push(view),
                            Err(error) if error.code() == Code::NotFound => (),
                            Err(error) => {
                                return error_response(error, &request_id, None, None, false);
                            }
                        }
                    }
                    let next_page_token = match page.next_after {
                        Some(after) => {
                            match instance_page_token(&after, &caller, lookup.as_ref()) {
                                Ok(token) => token,
                                Err(error) => {
                                    return error_response(error, &request_id, None, None, false);
                                }
                            }
                        }
                        None => String::new(),
                    };
                    plain(200, json!({"items":views,"nextPageToken":next_page_token}))
                }
                Err(error) => error_response(error, &request_id, None, None, false),
            };
        }
        let mut input = match body(request.into_body(), 1048576).await {
            Ok(v) => v,
            Err(error) => return error_response(error, &request_id, None, None, false),
        };
        if method == "POST"
            && (path == "/api/environment/v1/environments" || path == "/api/environment/create")
        {
            if path == "/api/environment/create"
                && input
                    .get("runtime")
                    .and_then(Value::as_str)
                    .is_some_and(|v| matches!(v, "rust" | "execd" | "adx-execd"))
            {
                if let Some(object) = input.as_object_mut() {
                    object.remove("runtime");
                }
            }
            let (spec, deadline) = match self
                .prepare_http_create(&input, &caller, &request_id, started)
                .await
            {
                Ok(prepared) => prepared,
                Err(error) => return error_response(error, &request_id, None, None, false),
            };
            rejection.accepted();
            if stream && path.ends_with("environments") {
                return self
                    .clone()
                    .create_stream(spec, input, request_id, caller, deadline)
                    .await;
            }
            let environment_id = spec.id.clone();
            let result = Box::pin(self.environment_service.create_with_deadline(
                spec,
                input,
                &request_id,
                &caller,
                Some(deadline),
            ))
            .await;
            return response(
                if path == "/api/environment/create" {
                    result.map(|v| json!({"instance_id":v["environmentId"]}))
                } else {
                    result
                },
                &request_id,
                None,
                Some(&environment_id),
                true,
            );
        }
        if let Some(id) = path.strip_prefix("/api/environment/v1/snapshots/") {
            if method == "DELETE" && lifecycle_id.is_empty() {
                return error_response(
                    Status::invalid_argument("snapshot request ID required"),
                    &request_id,
                    None,
                    None,
                    false,
                );
            }
            return response(
                Box::pin(self.snapshots(&method, Some(id), &query, &caller)).await,
                &request_id,
                (!lifecycle_id.is_empty()).then_some(lifecycle_id.as_str()),
                None,
                method != "GET",
            );
        }
        if path == "/api/environment/v1/snapshots" {
            return response(
                Box::pin(self.snapshots(&method, None, &query, &caller)).await,
                &request_id,
                None,
                None,
                method != "GET",
            );
        }
        let rest = path
            .strip_prefix("/api/environment/v1/environments/")
            .or_else(|| path.strip_prefix("/api/environment/"));
        if let Some(rest) = rest {
            let (id, action) = rest.split_once('/').unwrap_or((rest, ""));
            if matches!(
                (method.as_str(), action),
                ("POST", "access:grant") | ("POST", "access:revoke")
            ) {
                let grant = action == "access:grant";
                return match if grant {
                    self.access_service.grant_access(id, input, &caller).await
                } else {
                    self.access_service.revoke_access(id, input, &caller).await
                } {
                    Ok((status, data)) => no_store(status, data),
                    // The compare-and-set either happened or did not; no
                    // partial state, so the outcome stays NotStarted.
                    Err(error) => error_response(error, &request_id, None, Some(id), false),
                };
            }
            if action == "access" || action.starts_with("access/updates/") {
                if method != "GET" {
                    return error_response(
                        Status::unimplemented("unsupported access-control method"),
                        &request_id,
                        None,
                        Some(id),
                        false,
                    );
                }
                if action == "access" {
                    return match self.access_service.environment_access(id, &caller).await {
                        Ok((status, data)) => no_store(status, data),
                        Err(error) => error_response(error, &request_id, None, Some(id), false),
                    };
                }
                let Some(operation) = access_operation_id(action) else {
                    return error_response(
                        Status::invalid_argument("invalid operation id"),
                        &request_id,
                        None,
                        Some(id),
                        false,
                    );
                };
                let wait_seconds = match access_wait_seconds(&query) {
                    Ok(value) => value,
                    Err(error) => return error_response(error, &request_id, None, Some(id), false),
                };
                return match self
                    .access_service
                    .access_update(id, operation, wait_seconds, &caller)
                    .await
                {
                    Ok((status, data)) => no_store(status, data),
                    Err(error) => error_response(error, &request_id, None, Some(id), false),
                };
            }
            let kind = match (method.as_str(), action) {
                ("DELETE", "") => Some(Kind::Delete),
                ("POST", "stop") => Some(Kind::Stop),
                ("POST", "pause") => Some(Kind::Pause),
                ("POST", "resume") => Some(Kind::Resume),
                ("POST", "snapshots") => Some(Kind::Snapshot),
                ("PUT", "network") => Some(Kind::Network),
                ("POST", "reload") => Some(Kind::Reload),
                _ => None,
            };
            if let Some(kind) = kind {
                let op_id = if matches!(kind, Kind::Delete | Kind::Stop) {
                    &request_id
                } else {
                    &lifecycle_id
                };
                if !matches!(kind, Kind::Delete | Kind::Stop) {
                    let prefix = if kind == Kind::Snapshot {
                        "snapshot"
                    } else {
                        action
                    };
                    if !operation_id(op_id, prefix) {
                        return error_response(
                            Status::invalid_argument("invalid operation request ID"),
                            &request_id,
                            Some(op_id),
                            Some(id),
                            false,
                        );
                    }
                }
                return response(
                    Box::pin(
                        self.environment_service
                            .execute(kind, id, op_id, input, &caller),
                    )
                    .await,
                    &request_id,
                    Some(op_id),
                    Some(id),
                    true,
                );
            }
            if matches!((method.as_str(), action), ("POST", "invoke")) {
                if let Err(e) = Box::pin(self.clients.owner(id, &caller, false)).await {
                    return response(Err(e), &request_id, None, Some(id), false);
                }
                return error_response(
                    Status::unimplemented("operation is not supported by this API"),
                    &request_id,
                    None,
                    Some(id),
                    false,
                );
            }
        }
        error_response(
            Status::not_found("route not found"),
            &request_id,
            None,
            None,
            false,
        )
    }

    async fn prepare_http_create(
        &self,
        input: &Value,
        caller: &pb::CallerContext,
        request_id: &str,
        started: Instant,
    ) -> Result<(pb::EnvironmentSpec, Deadline), Status> {
        // Both Workspace lookups and downstream execution share the HTTP budget.
        let budget = Duration::from_secs(contract::create_timeout(input)?);
        let deadline = Deadline::after(budget.saturating_sub(started.elapsed()))?;
        let spec = tokio::time::timeout_at(
            deadline.instant(),
            self.environment_service
                .prepare_create_with_workspace_affinity(input.clone(), caller, request_id),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded("create deadline exceeded during Workspace lookup")
        })??;
        deadline.remaining()?;
        Ok((spec, deadline))
    }

    async fn create_stream(
        self: Arc<Self>,
        spec: pb::EnvironmentSpec,
        input: Value,
        request_id: String,
        caller: pb::CallerContext,
        deadline: Deadline,
    ) -> Response<Body> {
        let (sender, receiver) = mpsc::channel::<Result<Frame<Bytes>, Error>>(4);
        let response = Response::builder()
            .header("content-type", "text/event-stream")
            .header("cache-control", "no-cache")
            .header("x-accel-buffering", "no")
            .body(
                StreamBody::new(tokio_stream::wrappers::ReceiverStream::new(receiver))
                    .boxed_unsync(),
            )
            .expect("static event-stream response is valid");
        // The create total span is the create-duration metric boundary and
        // must be a direct child of the route span, so the stream wrapper
        // inherits the ambient route context instead of interposing its own.
        let started = Instant::now();
        let background = self.background.clone();
        let mut guard = background.lock().await;
        // Reap finished task handles so the JoinSet does not grow without
        // bound over the process lifetime; shutdown drains the remainder.
        while guard.try_join_next().is_some() {}
        guard
            .spawn(trace::with_current_context(async move {
            let accepted = json!({"status":"creating", "requestId":request_id});
            if sender.send(Ok(sse("accepted", accepted))).await.is_err() {
                return;
            }

            let instance_id = spec.id.clone();
            let create = self
                .environment_service
                .create_with_deadline(spec, input, &request_id, &caller, Some(deadline));
            tokio::pin!(create);
            let result = loop {
                tokio::select! {
                    result = &mut create => break result,
                    _ = tokio::time::sleep(Duration::from_secs(10)) => {
                        let heartbeat = Frame::data(Bytes::from_static(b": heartbeat\n\n"));
                        let _ = sender.try_send(Ok(heartbeat));
                    }
                }
            };
            adx_observability::info!(
                event = "environment_create_stream_completed",
                request_id,
                environment_id = %instance_id,
                duration_ms = started.elapsed().as_secs_f64() * 1_000.0,
                succeeded = result.is_ok(),
                status_code = result.as_ref().err().map_or("OK", |error| error.code().description()),
                "Environment create stream completed"
            );
            let final_event = match result {
                Ok(value) => value,
                Err(error) => create_error_event(&error, &request_id, &instance_id),
            };
            let _ = sender.send(Ok(sse("final", final_event))).await;
        }));
        response
    }

    async fn snapshots(
        &self,
        method: &str,
        id: Option<&str>,
        query: &HashMap<String, String>,
        caller: &pb::CallerContext,
    ) -> Result<Value, Status> {
        let mut client = pb::snapshot_service_client::SnapshotServiceClient::new(
            self.clients.coordinator().await?,
        );
        match (method, id) {
            ("GET", Some(id)) => {
                let v = self
                    .clients
                    .rpc(
                        "apiserver.get_snapshot",
                        client.get_snapshot(trace::inject(pb::GetSnapshotRequest {
                            id: id.into(),
                            caller: Some(caller.clone()),
                            node_session_id: String::new(),
                        })),
                    )
                    .await?;
                if v.id != id {
                    return Err(Status::data_loss("snapshot identity mismatch"));
                }
                snapshot_value(&v, caller)
            }
            ("DELETE", Some(id)) => {
                let value = self
                    .clients
                    .rpc(
                        "apiserver.delete_snapshot",
                        client.delete_snapshot(trace::inject(pb::DeleteSnapshotRequest {
                            id: id.into(),
                            caller: Some(caller.clone()),
                        })),
                    )
                    .await?;
                if value.id != id
                    || !matches!(
                        pb::SnapshotState::try_from(value.state),
                        Ok(pb::SnapshotState::Deleting | pb::SnapshotState::Deleted)
                    )
                {
                    return Err(Status::data_loss("snapshot deletion not confirmed"));
                }
                snapshot_value(&value, caller)?;
                Ok(json!({}))
            }
            ("GET", None) => {
                let page = self
                    .clients
                    .rpc(
                        "apiserver.list_snapshots",
                        client.list_snapshots(trace::inject(pb::ListSnapshotsRequest {
                            caller: Some(caller.clone()),
                            name: query.get("name").cloned().unwrap_or_default(),
                            page_token: query.get("pageToken").cloned().unwrap_or_default(),
                            page_size: page_size(query)?,
                            kind: snapshot_kind(query)?.map(|kind| kind as i32),
                            environment_id: query.get("environmentId").cloned().unwrap_or_default(),
                        })),
                    )
                    .await?;
                let items = page
                    .snapshots
                    .iter()
                    .map(|s| snapshot_value(s, caller))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(json!({"items":items,"nextPageToken":page.next_page_token}))
            }
            _ => Err(Status::unimplemented("unsupported snapshot method")),
        }
    }
    async fn keys(
        &self,
        method: &str,
        path: &str,
        query: &HashMap<String, String>,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let mut client = pb::credential_service_client::CredentialServiceClient::new(
            self.clients.coordinator().await?,
        );
        let value = match (method, path.strip_prefix("/api/admin/v1/keys/")) {
            ("POST", None) => {
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields, rename_all = "camelCase")]
                struct Input {
                    tenant_id: String,
                    #[serde(default)]
                    expires_at_unix_seconds: u64,
                }
                let input: Input = serde_json::from_value(body)
                    .map_err(|_| Status::invalid_argument("invalid key request"))?;
                let result = self
                    .clients
                    .rpc(
                        "apiserver.create_key",
                        client.create_tenant_key(trace::inject(pb::CreateTenantKeyRequest {
                            caller: Some(caller.clone()),
                            tenant_id: input.tenant_id.clone(),
                            expires_at_unix_seconds: input.expires_at_unix_seconds,
                            name: None,
                        })),
                    )
                    .await?;
                let key = result
                    .key
                    .filter(|k| !k.id.is_empty() && k.tenant_id == input.tenant_id)
                    .ok_or_else(|| Status::data_loss("invalid key response"))?;
                if result.api_key.len() < 32 {
                    return Err(Status::data_loss("invalid key response"));
                }
                return Ok((201, json!({"key":key_value(&key),"apiKey":result.api_key})));
            }
            ("GET", None) => {
                let tenant = query.get("tenantId").cloned().unwrap_or_default();
                let page = self
                    .clients
                    .rpc(
                        "apiserver.list_keys",
                        client.list_tenant_keys(trace::inject(pb::ListTenantKeysRequest {
                            caller: Some(caller.clone()),
                            tenant_id: tenant.clone(),
                            page_token: query.get("pageToken").cloned().unwrap_or_default(),
                            page_size: page_size(query)?,
                        })),
                    )
                    .await?;
                if page.keys.iter().any(|k| {
                    k.id.is_empty()
                        || k.tenant_id.is_empty()
                        || (!tenant.is_empty() && k.tenant_id != tenant)
                }) {
                    return Err(Status::data_loss("invalid key page"));
                }
                json!({"items":page.keys.iter().map(key_value).collect::<Vec<_>>(),"nextPageToken":page.next_page_token})
            }
            ("DELETE", Some(id)) => {
                self.clients
                    .rpc(
                        "apiserver.revoke_key",
                        client.revoke_tenant_key(trace::inject(pb::RevokeTenantKeyRequest {
                            caller: Some(caller.clone()),
                            id: id.into(),
                            public_id: String::new(),
                            tenant_id: String::new(),
                        })),
                    )
                    .await?;
                return Ok((204, Value::Null));
            }
            _ => return Err(Status::not_found("unknown key endpoint")),
        };
        Ok((200, value))
    }
    /// Administrator management of the Coordinator-owned denied host path set.
    /// `path` travels as a query parameter because it contains `/`, and the
    /// management API answers in the same plain shape as `/api/admin/v1/keys`.
    async fn host_path_denylist(
        &self,
        method: &str,
        query: &HashMap<String, String>,
        body: Value,
        caller: &pb::CallerContext,
    ) -> Result<(u16, Value), Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.clients.coordinator().await?,
        )
        .max_decoding_message_size(64 * 1024 * 1024);
        match method {
            "POST" => {
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields, rename_all = "camelCase")]
                struct Input {
                    path: String,
                    #[serde(default)]
                    reason: String,
                    #[serde(default)]
                    comment: String,
                    #[serde(default)]
                    denial: Option<DenialInput>,
                }
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields, rename_all = "camelCase")]
                struct DenialInput {
                    code: String,
                    message: String,
                }
                let input: Input = serde_json::from_value(body)
                    .map_err(|_| Status::invalid_argument("invalid denied host path request"))?;
                contract::validate_denied_host_path(&input.path)?;
                let denial = input
                    .denial
                    .map(|denial| {
                        contract::validate_denial(&denial.code, &denial.message).map(|_| {
                            pb::DenialDetail {
                                code: denial.code,
                                message: denial.message,
                            }
                        })
                    })
                    .transpose()?;
                let result = self
                    .clients
                    .rpc(
                        "apiserver.add_denied_host_path",
                        client.add_denied_host_path(trace::inject(pb::AddDeniedHostPathRequest {
                            caller: Some(caller.clone()),
                            path: input.path.clone(),
                            reason: input.reason.clone(),
                            comment: input.comment.clone(),
                            denial: denial.clone(),
                        })),
                    )
                    .await?;
                let entry = result
                    .entry
                    .filter(|entry| entry.path == input.path)
                    .ok_or_else(|| Status::data_loss("invalid denied host path response"))?;
                if denial.is_some() && entry.denial != denial {
                    return Err(Status::invalid_argument(
                        "Coordinator does not support denial detail",
                    ));
                }
                adx_observability::info!(
                    action = "add_denied_host_path",
                    host_path = %entry.path,
                    reason = %entry.reason,
                    comment = %entry.comment,
                    tenant_id = %caller.tenant_id,
                    revision = result.revision,
                    created = result.created,
                    "denied host path changed"
                );
                let status = if result.created { 201 } else { 200 };
                Ok((
                    status,
                    json!({"entry": denied_host_path_value(&entry), "revision": result.revision}),
                ))
            }
            "GET" => {
                let page = self
                    .clients
                    .rpc(
                        "apiserver.list_denied_host_paths",
                        client.list_denied_host_paths(trace::inject(
                            pb::ListDeniedHostPathsRequest {
                                caller: Some(caller.clone()),
                            },
                        )),
                    )
                    .await?;
                if page.entries.iter().any(|entry| entry.path.is_empty()) {
                    return Err(Status::data_loss("invalid denied host path listing"));
                }
                Ok((
                    200,
                    json!({
                        "items": page.entries.iter().map(denied_host_path_value).collect::<Vec<_>>(),
                        "revision": page.revision,
                    }),
                ))
            }
            "DELETE" => {
                let path = query
                    .get("path")
                    .filter(|path| !path.trim().is_empty())
                    .ok_or_else(|| Status::invalid_argument("path is required"))?;
                contract::validate_denied_host_path(path)?;
                let result = self
                    .clients
                    .rpc(
                        "apiserver.remove_denied_host_path",
                        client.remove_denied_host_path(trace::inject(
                            pb::RemoveDeniedHostPathRequest {
                                caller: Some(caller.clone()),
                                path: path.clone(),
                            },
                        )),
                    )
                    .await?;
                adx_observability::info!(
                    action = "remove_denied_host_path",
                    host_path = %path,
                    tenant_id = %caller.tenant_id,
                    revision = result.revision,
                    removed = result.removed,
                    "denied host path changed"
                );
                Ok((204, Value::Null))
            }
            _ => Err(Status::not_found("unknown host path denylist endpoint")),
        }
    }
    async fn agent(
        &self,
        request: Request<Incoming>,
        caller: &pb::CallerContext,
    ) -> Response<Body> {
        if self.clients.config.agent_address.is_empty() {
            return plain(503, json!({"error":"Agent service unavailable"}));
        }
        let (parts, body) = request.into_parts();
        let target = format!(
            "{}{}",
            self.clients.config.agent_address.trim_end_matches('/'),
            parts.uri.path_and_query().map_or("", |p| p.as_str())
        );
        let mut headers = parts.headers;
        strip_hop_headers(&mut headers);
        headers.remove("host");
        headers.remove("tenantid");
        headers.remove("x-tenant-id");
        headers.remove("x-adx-role");
        if let Ok(value) = caller.tenant_id.parse() {
            headers.insert("x-tenant-id", value);
        } else {
            return plain(502, json!({"error":"invalid identity"}));
        }
        trace::inject_headers(&mut headers);
        let response = self
            .proxy
            .request(parts.method, target)
            .headers(headers)
            .body(reqwest::Body::wrap_stream(body.into_data_stream()))
            .send()
            .await;
        match response {
            Err(_) => plain(502, json!({"error":"Agent service unavailable"})),
            Ok(response) => {
                let output = Response::builder().status(response.status());
                let mut headers = response.headers().clone();
                strip_hop_headers(&mut headers);
                let stream = response
                    .bytes_stream()
                    .map_ok(Frame::data)
                    .map_err(|e| -> Error { Box::new(e) });
                let mut output = output
                    .body(StreamBody::new(stream).boxed_unsync())
                    .expect("upstream status forms a valid HTTP response");
                *output.headers_mut() = headers;
                output
            }
        }
    }
}

fn trace_identifiers(context: &str) -> (&str, &str) {
    let mut fields = context.split('-');
    let _version = fields.next();
    let trace_id = fields.next().unwrap_or("");
    let span_id = fields.next().unwrap_or("");
    (trace_id, span_id)
}

fn strip_hop_headers(headers: &mut hyper::HeaderMap) {
    if let Some(connection) = headers
        .get("connection")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    {
        for name in connection.split(',') {
            headers.remove(name.trim());
        }
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}
fn key_value(key: &pb::TenantKey) -> Value {
    json!({
        "id": key.id,
        "tenantId": key.tenant_id,
        "expiresAtUnixSeconds": key.expires_at_unix_seconds,
    })
}
fn denied_host_path_value(entry: &pb::DeniedHostPath) -> Value {
    let mut value = json!({
        "path": entry.path,
        "reason": entry.reason,
        "comment": entry.comment,
        "createdAtUnixMillis": entry.created_at_unix_millis,
    });
    if let Some(denial) = &entry.denial {
        value["denial"] = json!({"code": denial.code, "message": denial.message});
    }
    value
}
fn snapshot_kind(query: &HashMap<String, String>) -> Result<Option<pb::SnapshotKind>, Status> {
    match query.get("kind").map(String::as_str) {
        None => Ok(None),
        Some("regular") => Ok(Some(pb::SnapshotKind::Regular)),
        Some("golden") => Ok(Some(pb::SnapshotKind::Golden)),
        Some(_) => Err(Status::invalid_argument("invalid snapshot kind")),
    }
}

/// Operation id of one access update read: one path segment of printable
/// ASCII, mirroring the change calls' request-id charset.
fn access_operation_id(action: &str) -> Option<&str> {
    let operation = &action["access/updates/".len()..];
    if operation.is_empty()
        || operation.len() > 256
        || operation.contains('/')
        || !operation.bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return None;
    }
    Some(operation)
}

/// Bounded wait of one access update read in seconds: an absent parameter
/// means the 30-second default; values outside 0..=120 are rejected at the
/// trust boundary before any RPC.
fn access_wait_seconds(query: &HashMap<String, String>) -> Result<u32, Status> {
    match query.get("waitSeconds").map(String::as_str) {
        None => Ok(30),
        Some(raw) => raw
            .parse::<u32>()
            .ok()
            .filter(|seconds| *seconds <= 120)
            .ok_or_else(|| {
                Status::invalid_argument("waitSeconds must be an integer between 0 and 120")
            }),
    }
}

fn page_size(query: &HashMap<String, String>) -> Result<u32, Status> {
    query
        .get("pageSize")
        .map(|value| {
            value
                .parse::<u32>()
                .ok()
                .filter(|size| *size <= 1000)
                .ok_or_else(|| Status::invalid_argument("invalid page size"))
        })
        .transpose()
        .map(|size| size.unwrap_or(0))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct InstancePageCursor {
    after: String,
    tenant_id: String,
    administrator: bool,
    // Absent in cursors minted before host path lookup existed; both sides
    // compare as `None` for an unfiltered list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    match_mode: Option<String>,
}

fn instance_page_size(query: &HashMap<String, String>) -> Result<NonZeroUsize, Status> {
    let value = query
        .get("pageSize")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| Status::invalid_argument("invalid instance page size"))?
        .unwrap_or(DEFAULT_INSTANCE_PAGE_SIZE);
    NonZeroUsize::new(value)
        .filter(|size| size.get() <= MAX_INSTANCE_PAGE_SIZE)
        .ok_or_else(|| Status::invalid_argument("invalid instance page size"))
}

fn instance_page_token(
    after: &str,
    caller: &pb::CallerContext,
    lookup: Option<&Lookup>,
) -> Result<String, Status> {
    let cursor = InstancePageCursor {
        after: after.to_owned(),
        tenant_id: caller.tenant_id.clone(),
        administrator: caller.administrator,
        host_path: lookup.map(|lookup| lookup.host_path.clone()),
        match_mode: lookup.map(|lookup| lookup.mode.as_str().to_owned()),
    };
    serde_json::to_vec(&cursor)
        .map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|_| Status::internal("instance page cursor serialization failed"))
}

fn instance_page_after(
    token: Option<&str>,
    caller: &pb::CallerContext,
    lookup: Option<&Lookup>,
) -> Result<Option<String>, Status> {
    let Some(token) = token else {
        return Ok(None);
    };
    if token.is_empty() || token.len() > 8192 {
        return Err(Status::invalid_argument("invalid instance page token"));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Status::invalid_argument("invalid instance page token"))?;
    let cursor: InstancePageCursor = serde_json::from_slice(&bytes)
        .map_err(|_| Status::invalid_argument("invalid instance page token"))?;
    // A cursor names a position inside one result set. Resuming it under a
    // different filter would skip matches without any sign to the caller.
    if cursor.after.is_empty()
        || cursor.tenant_id != caller.tenant_id
        || cursor.administrator != caller.administrator
        || cursor.host_path.as_deref() != lookup.map(|lookup| lookup.host_path.as_str())
        || cursor.match_mode.as_deref() != lookup.map(|lookup| lookup.mode.as_str())
    {
        return Err(Status::invalid_argument("invalid instance page token"));
    }
    Ok(Some(cursor.after))
}
fn header<'a>(request: &'a Request<Incoming>, key: &str) -> Option<&'a str> {
    request.headers().get(key).and_then(|v| v.to_str().ok())
}
fn single_header_bytes<'a>(request: &'a Request<Incoming>, key: &str) -> Option<&'a [u8]> {
    let mut values = request.headers().get_all(key).iter();
    let first = values.next()?;
    if values.next().is_some() {
        return None;
    }
    Some(first.as_bytes())
}
fn create_error_event(error: &Status, request_id: &str, environment_id: &str) -> Value {
    let detail = ErrorDetail::from_status(error, request_id, None, Some(environment_id), true);
    json!({
        "status": if error.code() == Code::DeadlineExceeded { "timeout" } else { "failed" },
        "requestId": request_id,
        "errorCode": status_code(error),
        "message": error.message(),
        "error": detail,
    })
}

fn sse(name: &str, data: Value) -> Frame<Bytes> {
    Frame::data(Bytes::from(format!("event: {name}\ndata: {data}\n\n")))
}
/// Reject duplicate object keys before converting to `serde_json::Value`,
/// which would otherwise silently keep only the last duplicate key.
struct UniqueValue(Value);

impl<'de> Deserialize<'de> for UniqueValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UniqueValueVisitor;
        impl<'de> Visitor<'de> for UniqueValueVisitor {
            type Value = UniqueValue;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON value without duplicate object keys")
            }
            fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Bool(value)))
            }
            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Number(value.into())))
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Number(value.into())))
            }
            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                let number = serde_json::Number::from_f64(value)
                    .ok_or_else(|| E::custom("non-finite JSON number"))?;
                Ok(UniqueValue(Value::Number(number)))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::String(value.to_owned())))
            }
            fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::String(value)))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Null))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some(value) = seq.next_element::<UniqueValue>()? {
                    values.push(value.0);
                }
                Ok(UniqueValue(Value::Array(values)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut object = serde_json::Map::new();
                while let Some((key, value)) = map.next_entry::<String, UniqueValue>()? {
                    if object.contains_key(&key) {
                        return Err(de::Error::custom("duplicate JSON object key"));
                    }
                    object.insert(key, value.0);
                }
                Ok(UniqueValue(Value::Object(object)))
            }
        }
        deserializer.deserialize_any(UniqueValueVisitor)
    }
}

pub(crate) fn parse_json_body(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice::<UniqueValue>(bytes).map(|value| value.0)
}

pub(crate) async fn body(body: Incoming, limit: usize) -> Result<Value, Status> {
    let bytes = tokio::time::timeout(
        Duration::from_secs(10),
        http_body_util::Limited::new(body, limit).collect(),
    )
    .await
    .map_err(|_| Status::deadline_exceeded("request body timeout"))?
    .map_err(|_| Status::out_of_range("request body too large"))?
    .to_bytes();
    if bytes.is_empty() {
        return Ok(json!({}));
    }
    parse_json_body(&bytes).map_err(|_| Status::invalid_argument("invalid JSON request"))
}
fn response(
    value: Result<Value, Status>,
    request_id: &str,
    operation_id: Option<&str>,
    instance_id: Option<&str>,
    execution_may_have_started: bool,
) -> Response<Body> {
    match value {
        Ok(value) => envelope(200, Some(value), None),
        Err(error) => error_response(
            error,
            request_id,
            operation_id,
            instance_id,
            execution_may_have_started,
        ),
    }
}

fn error_response(
    error: Status,
    request_id: &str,
    operation_id: Option<&str>,
    instance_id: Option<&str>,
    execution_may_have_started: bool,
) -> Response<Body> {
    let status = status_code(&error);
    let detail = ErrorDetail::from_status(
        &error,
        request_id,
        operation_id,
        instance_id,
        execution_may_have_started,
    );
    plain(
        status,
        json!({
            "code": status,
            "message": error.message(),
            "data": null,
            "error": detail,
        }),
    )
}
fn envelope(status: u16, value: Option<Value>, error: Option<&str>) -> Response<Body> {
    let data = value.filter(|value| !value.is_null()).map(|value| {
        let bytes =
            serde_json::to_vec(&value).expect("serde_json::Value serialization is infallible");
        STANDARD.encode(bytes)
    });
    plain(
        status,
        json!({
            "code": status,
            "message": error.unwrap_or(""),
            "data": data,
        }),
    )
}
/// Plain-HTTP readiness listener for kubelet probes: identical semantics
/// to the main listener's `/readyz` (200 while admitting, 503 while
/// draining or before the directory watches delivered their first
/// frame). For mtls deployments where the main port requires client
/// certificates an httpGet probe cannot present; mirrors the Ingress
/// health-listener convention.
pub async fn serve_readiness(
    listener: tokio::net::TcpListener,
    api: Arc<Api>,
) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let api = api.clone();
        tokio::spawn(async move {
            let handler = hyper::service::service_fn(move |request: Request<Incoming>| {
                let api = api.clone();
                async move {
                    let probe = if request.method() == hyper::Method::GET {
                        match request.uri().path() {
                            "/readyz" => Some(if api.ready() { "ready" } else { "not ready" }),
                            // Liveness on the probe port mirrors the main
                            // listener's /healthz: the process answers while
                            // it terminates, so a graceful drain is not
                            // mistaken for a dead replica.
                            "/healthz" => Some("ok"),
                            _ => None,
                        }
                    } else {
                        None
                    };
                    let mut response = hyper::Response::new(Full::new(Bytes::from(
                        json!({"status": probe.unwrap_or("not found")}).to_string(),
                    )));
                    *response.status_mut() = match probe {
                        Some("ready") | Some("ok") => StatusCode::OK,
                        Some(_) => StatusCode::SERVICE_UNAVAILABLE,
                        None => StatusCode::NOT_FOUND,
                    };
                    response.headers_mut().insert(
                        hyper::header::CONTENT_TYPE,
                        hyper::header::HeaderValue::from_static("application/json"),
                    );
                    Ok::<_, std::convert::Infallible>(response)
                }
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(hyper_util::rt::TokioIo::new(stream), handler);
            let _ = tokio::time::timeout(Duration::from_secs(10), connection).await;
        });
    }
}

/// Receipts, views and observations advance with the change: never cached.
fn no_store(status: u16, value: Value) -> Response<Body> {
    let mut response = plain(status, value);
    response.headers_mut().insert(
        "cache-control",
        hyper::header::HeaderValue::from_static("no-store"),
    );
    response
}
fn plain(status: u16, value: Value) -> Response<Body> {
    let data = if status == 204 {
        vec![]
    } else {
        serde_json::to_vec(&value).expect("serde_json::Value serialization is infallible")
    };
    Response::builder()
        .status(StatusCode::from_u16(status).expect("internal HTTP status is valid"))
        .header("content-type", "application/json")
        .body(
            Full::new(Bytes::from(data))
                .map_err(|e: Infallible| match e {})
                .boxed_unsync(),
        )
        .expect("static response headers are valid")
}
/// Receipts, views and observations advance with the change: never cached.
fn status_code(error: &Status) -> u16 {
    match error.code() {
        Code::InvalidArgument => 400,
        Code::Unauthenticated => 401,
        Code::PermissionDenied => 403,
        Code::NotFound => 404,
        Code::AlreadyExists | Code::FailedPrecondition | Code::Aborted => 409,
        Code::ResourceExhausted => 429,
        Code::OutOfRange => 413,
        Code::Unimplemented => 501,
        Code::Unavailable => 503,
        Code::DeadlineExceeded => 504,
        _ => 500,
    }
}
pub(crate) fn instance_view(
    owner: pb::GetEnvironmentResponse,
    include_configuration: bool,
) -> Result<Value, Status> {
    let record = owner
        .record
        .ok_or_else(|| Status::data_loss("environment directory returned no record"))?;
    if record.state == pb::EnvironmentState::Deleted as i32 {
        return Err(Status::not_found("instance not found"));
    }
    let spec = record
        .spec
        .ok_or_else(|| Status::data_loss("environment record returned no spec"))?;
    let resource = spec.resources.unwrap_or_default();
    let runtime = record.runtime.unwrap_or_default();
    let assignment = record.assignment.unwrap_or_default();
    let node_ip = owner
        .node_address
        .parse::<std::net::SocketAddr>()
        .ok()
        .map(|address| address.ip().to_string());
    let failure = record
        .failure
        .map(adx_core::RuntimeFailure::try_from)
        .transpose()
        .map_err(adx_protocol::status)?;
    // A quota termination holds the record and its name until an explicit
    // plain delete; the view derives the gate so callers need not duplicate
    // the reason match.
    let recovery_blocked = failure.as_ref().is_some_and(|failure| {
        record.state == pb::EnvironmentState::Failed as i32
            && failure.reason == adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded
    });
    let mut view = json!({
        "id": spec.id,
        "tenant_id": spec.tenant_id,
        "status": state(record.state),
        "failure": failure,
        "recovery_blocked": recovery_blocked,
        "required_cpu": resource.cpu_millis,
        "required_mem": resource.memory_bytes / 1048576,
        "image": spec.image,
        "runtime_class": spec.runtime_class,
        "revision": record.revision,
        "restart_attempts": record.restart_attempts,
        "restart_pending": record.restart_pending,
        "runtime_id": runtime.id,
        "sandbox_ip": runtime.ip,
        "node_id": assignment.node_id,
        "generation": assignment.generation,
        "creation_generation": (record.creation_generation != 0).then_some(record.creation_generation),
        "node_ip": node_ip,
    });
    if include_configuration {
        let execution = spec
            .execution
            .map(adx_core::execution::ExecutionOptions::try_from)
            .transpose()
            .map_err(adx_protocol::status)?
            .unwrap_or_default();
        view["execution"] = json!({
            "mounts": execution.mounts,
            "readiness_probe": execution.readiness_probe,
            "healthcheck_probe": execution.healthcheck_probe,
            "process": execution.process,
        });
        view["env_vars"] = json!(spec.env);
    }
    Ok(view)
}

/// One host path lookup result: the ordinary list view plus the mounts that
/// satisfied the query. `matching_mounts` names host-local directories, so it
/// follows the same boundary as the administrator-only `execution.mounts`: a
/// tenant learns which of its instances matched, not where they are mounted.
fn instance_lookup_view(
    owner: pb::GetEnvironmentResponse,
    lookup: Option<&Lookup>,
    administrator: bool,
) -> Result<Value, Status> {
    let matching = lookup
        .filter(|_| administrator)
        .and_then(|lookup| owner.record.as_ref().map(|record| lookup.view(record)));
    let mut view = instance_view(owner, false)?;
    if let Some(matching) = matching {
        view["matching_mounts"] = matching;
    }
    Ok(view)
}
fn state(value: i32) -> &'static str {
    match pb::EnvironmentState::try_from(value) {
        Ok(pb::EnvironmentState::Running) => "running",
        Ok(pb::EnvironmentState::Paused) => "paused",
        Ok(pb::EnvironmentState::Deleted) => "deleted",
        Ok(pb::EnvironmentState::Failed) => "failed",
        Ok(pb::EnvironmentState::Pending) => "pending",
        Ok(pb::EnvironmentState::Starting) => "starting",
        Ok(pb::EnvironmentState::Pausing) => "pausing",
        Ok(pb::EnvironmentState::Resuming) => "resuming",
        Ok(pb::EnvironmentState::Deleting) => "deleting",
        _ => "unknown",
    }
}
fn operation_id(value: &str, prefix: &str) -> bool {
    value
        .strip_prefix(&format!("{prefix}-"))
        .is_some_and(|identifier| {
            identifier.len() <= 128
                && identifier
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && identifier
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        })
}
fn agent_route(method: &str, path: &str) -> bool {
    if path == "/api/agent" {
        return matches!(method, "GET" | "POST");
    }
    let Some(rest) = path.strip_prefix("/api/agent/") else {
        return false;
    };
    let Some((id, action)) = rest.split_once('/') else {
        return !rest.is_empty() && matches!(method, "GET" | "DELETE");
    };
    !id.is_empty()
        && matches!(
            (method, action),
            ("POST", "invoke" | "files/upload" | "files/mkdir")
                | ("GET", "files/download" | "files/list")
        )
}
fn route_name(path: &str) -> &'static str {
    if path.starts_with("/global-scheduler/") {
        "/global-scheduler/*"
    } else if path.starts_with("/api/admin/") {
        "/api/admin/*"
    } else if path.starts_with("/api/access/") {
        "/api/access/*"
    } else if path.starts_with("/api/agent") {
        "/api/agent/*"
    } else if path.contains("/snapshots") {
        "/api/environment/v1/snapshots/*"
    } else if path.starts_with("/api/environment") {
        "/api/environment/*"
    } else {
        "other"
    }
}

fn scheduling_resource_node(mut node: pb::NodeEndpoint) -> pb::NodeEndpoint {
    if !node.accepting_allocations {
        node.capacity = Some(pb::Resources::default());
        node.allocatable = Some(pb::Resources::default());
        node.capacity_devices.clear();
        node.allocatable_devices.clear();
    }
    node
}

fn resource_view(nodes: Vec<pb::NodeEndpoint>) -> Value {
    fn resources(resources: Option<pb::Resources>, devices: &[pb::Device]) -> Value {
        let resources = resources.unwrap_or_default();
        let mut values = serde_json::Map::from_iter([
            ("CPU".into(), json!(resources.cpu_millis)),
            ("Memory".into(), json!(resources.memory_bytes / 1_048_576)),
            ("Disk".into(), json!(resources.disk_bytes / 1_048_576)),
        ]);
        for (name, count) in device_counts(devices) {
            values.insert(name, json!(count));
        }
        Value::Object(values)
    }
    json!({
        "items": nodes.into_iter().map(scheduling_resource_node).map(|node| json!({
            "id": node.node_id,
            "status": if node.accepting_allocations { 0 } else { 1 },
            "capacity": resources(node.capacity, &node.capacity_devices),
            "allocatable": resources(node.allocatable, &node.allocatable_devices),
            "labels": node.labels,
        })).collect::<Vec<_>>()
    })
}

fn legacy_resource_view(nodes: Vec<pb::NodeEndpoint>, request_id: &str) -> Value {
    fn resources(resources: Option<pb::Resources>, devices: &[pb::Device]) -> Value {
        let resources = resources.unwrap_or_default();
        let mut values = serde_json::Map::from_iter([
            (
                "CPU".into(),
                json!({"scalar": {"value": resources.cpu_millis}}),
            ),
            (
                "Memory".into(),
                json!({"scalar": {"value": resources.memory_bytes / 1_048_576}}),
            ),
            (
                "Disk".into(),
                json!({"scalar": {"value": resources.disk_bytes / 1_048_576}}),
            ),
        ]);
        for (name, count) in device_counts(devices) {
            values.insert(
                name,
                json!({"vectors": {"values": {"count": {"vectors": {
                    "cards": {"values": [count]}
                }}}}}),
            );
        }
        json!({"resources": values})
    }
    fn add(total: &mut pb::Resources, value: &Option<pb::Resources>) {
        if let Some(value) = value {
            total.cpu_millis = total.cpu_millis.saturating_add(value.cpu_millis);
            total.memory_bytes = total.memory_bytes.saturating_add(value.memory_bytes);
            total.disk_bytes = total.disk_bytes.saturating_add(value.disk_bytes);
        }
    }
    let mut capacity = pb::Resources::default();
    let mut allocatable = pb::Resources::default();
    let mut capacity_devices = Vec::new();
    let mut allocatable_devices = Vec::new();
    let fragments = nodes
        .into_iter()
        .map(scheduling_resource_node)
        .map(|node| {
            add(&mut capacity, &node.capacity);
            add(&mut allocatable, &node.allocatable);
            capacity_devices.extend(node.capacity_devices.clone());
            allocatable_devices.extend(node.allocatable_devices.clone());
            let labels = node
                .labels
                .into_iter()
                .map(|(name, value)| {
                    let items = serde_json::Map::from_iter([(value, json!(1))]);
                    (name, json!({"items": items}))
                })
                .collect::<serde_json::Map<_, _>>();
            let id = node.node_id;
            let unit = json!({
                "id": id.clone(),
                "capacity": resources(node.capacity, &node.capacity_devices),
                "allocatable": resources(node.allocatable, &node.allocatable_devices),
                "nodeLabels": labels,
                "status": if node.accepting_allocations { 0 } else { 1 },
            });
            (id, unit)
        })
        .collect::<serde_json::Map<_, _>>();
    json!({
        "requestID": request_id,
        "resource": {
            "id": "adx-cluster",
            "capacity": resources(Some(capacity), &capacity_devices),
            "allocatable": resources(Some(allocatable), &allocatable_devices),
            "fragment": fragments,
            "status": 0,
        }
    })
}

fn device_counts(devices: &[pb::Device]) -> std::collections::BTreeMap<String, u64> {
    let mut counts = std::collections::BTreeMap::new();
    for device in devices {
        let kind = match pb::DeviceKind::try_from(device.kind) {
            Ok(pb::DeviceKind::Gpu) => "GPU",
            Ok(pb::DeviceKind::Npu) => "NPU",
            _ => continue,
        };
        let name = if device.model.is_empty() {
            kind.to_string()
        } else {
            format!("{kind}/{}", device.model)
        };
        *counts.entry(name).or_default() += 1;
    }
    counts
}

fn scheduling_queue_view(queue: pb::GetSchedulingQueueResponse) -> Value {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    let instance_infos = queue
        .environments
        .into_iter()
        .filter_map(|pending| {
            let spec = pending.spec?;
            let resources = spec.resources.unwrap_or_default();
            let mut public_resources = serde_json::Map::from_iter([
                ("cpu".into(), json!(format!("{}m", resources.cpu_millis))),
                (
                    "memory".into(),
                    json!(format!("{}Mi", resources.memory_bytes / 1_048_576)),
                ),
                (
                    "Disk".into(),
                    json!(format!("{}Mi", resources.disk_bytes / 1_048_576)),
                ),
            ]);
            if let Some(scheduling) = spec.scheduling {
                let mut gpu = 0u64;
                let mut npu = 0u64;
                for device in scheduling.devices {
                    match pb::DeviceKind::try_from(device.kind).ok()? {
                        pb::DeviceKind::Gpu => gpu += u64::from(device.count),
                        pb::DeviceKind::Npu => npu += u64::from(device.count),
                        pb::DeviceKind::Unspecified => return None,
                    }
                }
                if gpu > 0 {
                    public_resources.insert("GPU".into(), json!(gpu.to_string()));
                }
                if npu > 0 {
                    public_resources.insert("NPU".into(), json!(npu.to_string()));
                }
            }
            Some(json!({
                "instanceID": spec.id,
                "requestID": spec.id,
                "resources": public_resources,
                "schedulingRequirements": {"runtimeClass": spec.runtime_class},
                "enqueueTimeMs": pending.enqueue_time_millis.to_string(),
                "waitDurationMs": now.saturating_sub(pending.enqueue_time_millis).to_string(),
            }))
        })
        .collect::<Vec<_>>();
    json!({"count": instance_infos.len(), "instanceInfos": instance_infos})
}

fn accepts_service_bearer(expected_token: &str, authorization: Option<&str>) -> bool {
    use sha2::{Digest, Sha256};
    if expected_token.len() < 32 || expected_token.contains(['\r', '\n']) {
        return false;
    }
    let Some(token) = authorization.and_then(|value| value.strip_prefix("Bearer ")) else {
        return false;
    };
    let expected: [u8; 32] = Sha256::digest(expected_token.as_bytes()).into();
    let actual: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    expected
        .iter()
        .zip(actual)
        .fold(0u8, |diff, (a, b)| diff | (*a ^ b))
        == 0
}

fn authenticate_delegated_service_with_secret(
    raw_path: &str,
    service_authorization: Option<&str>,
    delegated_tenant: Option<&[u8]>,
    expected_token: Option<&str>,
) -> std::result::Result<Option<pb::CallerContext>, Status> {
    let Some(service_authorization) = service_authorization else {
        return Ok(None);
    };
    let decoded_path = percent_encoding::percent_decode_str(raw_path)
        .decode_utf8()
        .ok();
    if decoded_path
        .as_deref()
        .is_none_or(|path| path == "/api/admin" || path.starts_with("/api/admin/"))
    {
        return Err(Status::unauthenticated(
            "service delegation rejected for administrative routes",
        ));
    }
    let authorized = expected_token
        .is_some_and(|token| accepts_service_bearer(token, Some(service_authorization)));
    if !authorized {
        return Err(Status::unauthenticated("authentication failed"));
    }
    let tenant = delegated_tenant
        .and_then(adx_core::decode_delegated_tenant_header)
        .ok_or_else(|| Status::unauthenticated("valid delegated tenant required"))?;
    Ok(Some(pb::CallerContext {
        tenant_id: tenant,
        administrator: false,
    }))
}

fn authenticate_delegated_service(
    raw_path: &str,
    service_authorization: Option<&str>,
    delegated_tenant: Option<&[u8]>,
) -> std::result::Result<Option<pb::CallerContext>, Status> {
    let expected = std::env::var("ADX_ACTIVATOR_SERVICE_TOKEN").ok();
    authenticate_delegated_service_with_secret(
        raw_path,
        service_authorization,
        delegated_tenant,
        expected.as_deref(),
    )
}

#[cfg(test)]
mod error_contract_tests {
    use super::*;

    async fn error_body(response: Response<Body>) -> Value {
        serde_json::from_slice(
            &response
                .into_body()
                .collect()
                .await
                .expect("static body")
                .to_bytes(),
        )
        .expect("JSON error body")
    }

    #[tokio::test]
    async fn denial_detail_is_exposed_in_message_and_error_denial() {
        let message =
            "Workspace quota exceeded for the requested host path (used 12.0 GiB, limit 10.0 GiB).";
        let status = crate::environment_service::denial_status(crate::errors::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: message.into(),
        });
        let response = error_response(status, "req-1", None, None, false);
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = error_body(response).await;
        assert_eq!(body["message"], message);
        assert_eq!(body["error"]["code"], "PERMISSION_DENIED");
        assert_eq!(body["error"]["retry"], "never");
        assert_eq!(body["error"]["outcome"], "not_started");
        assert_eq!(
            body["error"]["denial"],
            json!({"code": "WorkspaceQuotaExceeded", "message": message})
        );
    }

    #[test]
    fn request_body_rejects_duplicate_object_keys() {
        assert!(parse_json_body(br#"{"a":1,"a":2}"#).is_err());
        assert!(parse_json_body(
            br#"{"access":{"inlinePolicy":{"rules":[{"setRequestHeaders":{"X-API-Key":"one","X-API-Key":"two"}}]}}}"#
        )
        .is_err());
        assert!(parse_json_body(br#"[{"a":1,"a":2}]"#).is_err());
        let value = parse_json_body(
            br#"{"access":{"inlinePolicy":{"rules":[{"setRequestHeaders":{"X-API-Key":"one","x-api-key":"two"}}]}}}"#,
        )
        .unwrap();
        assert_eq!(
            value["access"]["inlinePolicy"]["rules"][0]["setRequestHeaders"]["X-API-Key"],
            json!("one")
        );
    }

    #[test]
    fn probe_failure_keeps_conflict_status() {
        let failure = adx_core::probes::ProbeFailure::timeout("readiness deadline exceeded");
        let status = Status::with_details(
            Code::FailedPrecondition,
            "readiness deadline exceeded",
            serde_json::to_vec(&failure)
                .expect("probe failure serializes")
                .into(),
        );
        assert_eq!(status_code(&status), 409);
    }

    #[test]
    fn instance_view_exposes_record_tenant_without_execution_secrets() {
        let view = instance_view(
            pb::GetEnvironmentResponse {
                record: Some(pb::EnvironmentRecord {
                    creation_generation: 2,
                    observation: None,
                    execution_artifacts: vec![],
                    snapshot_source: None,
                    spec: Some(pb::EnvironmentSpec {
                        id: "environment-1".into(),
                        tenant_id: "tenant-a".into(),
                        env: HashMap::from([("EXECD_HTTP_TOKEN".into(), "private".into())]),
                        ..Default::default()
                    }),
                    runtime: Some(pb::Runtime {
                        control_token_hash: vec![1; 32],
                        id: "runtime-7".into(),
                        ip: "100.96.1.7".into(),
                    }),
                    assignment: Some(pb::Assignment {
                        node_id: "node-1".into(),
                        generation: 7,
                        ..Default::default()
                    }),
                    state: pb::EnvironmentState::Running as i32,
                    ..Default::default()
                }),
                node_address: "172.30.58.2:27001".into(),
                ..Default::default()
            },
            false,
        )
        .unwrap();
        assert_eq!(view["tenant_id"], "tenant-a");
        assert_eq!(view["id"], "environment-1");
        assert_eq!(view["runtime_id"], "runtime-7");
        assert_eq!(view["sandbox_ip"], "100.96.1.7");
        assert_eq!(view["node_ip"], "172.30.58.2");
        assert_eq!(view["node_id"], "node-1");
        assert_eq!(view["generation"], 7);
        assert_eq!(view["creation_generation"], 2);
        assert!(view.get("env").is_none());
        assert!(!view.to_string().contains("private"));
    }

    #[test]
    fn instance_page_size_is_bounded_and_has_a_default() {
        assert_eq!(
            instance_page_size(&HashMap::new()).unwrap().get(),
            DEFAULT_INSTANCE_PAGE_SIZE
        );
        assert_eq!(
            instance_page_size(&HashMap::from([("pageSize".into(), "250".into())]))
                .unwrap()
                .get(),
            250
        );
        for invalid in ["0", "1001", "invalid"] {
            assert_eq!(
                instance_page_size(&HashMap::from([("pageSize".into(), invalid.into())]))
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
        }
    }

    #[test]
    fn snapshot_kind_query_defaults_to_all_and_accepts_only_known_kinds() {
        assert_eq!(snapshot_kind(&HashMap::new()).unwrap(), None);
        for (name, kind) in [
            ("regular", pb::SnapshotKind::Regular),
            ("golden", pb::SnapshotKind::Golden),
        ] {
            assert_eq!(
                snapshot_kind(&HashMap::from([("kind".into(), name.into())])).unwrap(),
                Some(kind)
            );
        }
        for invalid in ["", "unknown", "Golden", "golden,regular"] {
            assert_eq!(
                snapshot_kind(&HashMap::from([("kind".into(), invalid.into())]))
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
        }
    }

    #[test]
    fn instance_page_token_is_bound_to_the_authenticated_scope() {
        let tenant = pb::CallerContext {
            tenant_id: "tenant-a".into(),
            ..Default::default()
        };
        let token = instance_page_token("environment-00100", &tenant, None).unwrap();
        // A pre-filter API Server rejects even null-valued filter keys.
        let bytes = URL_SAFE_NO_PAD.decode(&token).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::json!({"after":"environment-00100","tenant_id":"tenant-a","administrator":false})
        );
        assert_eq!(
            instance_page_after(Some(&token), &tenant, None)
                .unwrap()
                .as_deref(),
            Some("environment-00100")
        );
        assert_eq!(
            instance_page_after(
                Some(&token),
                &pb::CallerContext {
                    tenant_id: "tenant-b".into(),
                    ..Default::default()
                },
                None
            )
            .unwrap_err()
            .code(),
            Code::InvalidArgument
        );
        let invalid = "not-base64".to_owned();
        assert_eq!(
            instance_page_after(Some(&invalid), &tenant, None)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }

    #[test]
    fn instance_page_token_is_bound_to_the_filter_it_was_minted_for() {
        let tenant = pb::CallerContext {
            tenant_id: "tenant-a".into(),
            ..Default::default()
        };
        let prefix = Lookup::from_query(Some("/mnt/w"), None).unwrap();
        let exact = Lookup::from_query(Some("/mnt/w"), Some("exact")).unwrap();
        let other = Lookup::from_query(Some("/mnt/w/a"), None).unwrap();
        let token = instance_page_token("environment-00100", &tenant, prefix.as_ref()).unwrap();
        assert!(instance_page_after(Some(&token), &tenant, prefix.as_ref()).is_ok());
        for reused in [None, exact.as_ref(), other.as_ref()] {
            assert_eq!(
                instance_page_after(Some(&token), &tenant, reused)
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
        }
    }

    #[test]
    fn resource_view_uses_public_units_and_plain_labels() {
        let value = resource_view(vec![pb::NodeEndpoint {
            node_id: "node-a".into(),
            address: "node-a:17001".into(),
            relay_address: "node-a:17002".into(),
            session_id: "session-a".into(),
            capacity: Some(pb::Resources {
                cpu_millis: 4000,
                memory_bytes: 8 * 1_048_576,
                disk_bytes: 20 * 1_048_576,
            }),
            allocatable: Some(pb::Resources {
                cpu_millis: 3000,
                memory_bytes: 6 * 1_048_576,
                disk_bytes: 10 * 1_048_576,
            }),
            labels: [("arch".into(), "arm64".into())].into_iter().collect(),
            accepting_allocations: true,
            capacity_devices: vec![pb::Device {
                id: 0,
                kind: pb::DeviceKind::Gpu.into(),
                model: "A100".into(),
                healthy: true,
            }],
            allocatable_devices: vec![pb::Device {
                id: 0,
                kind: pb::DeviceKind::Gpu.into(),
                model: "A100".into(),
                healthy: true,
            }],
        }]);
        assert_eq!(value["items"][0]["id"], "node-a");
        assert_eq!(value["items"][0]["capacity"]["CPU"], 4000);
        assert_eq!(value["items"][0]["allocatable"]["Memory"], 6);
        assert_eq!(value["items"][0]["labels"]["arch"], "arm64");
        assert_eq!(value["items"][0]["status"], 0);
        assert_eq!(value["items"][0]["capacity"]["GPU/A100"], 1);
    }

    #[test]
    fn resource_view_keeps_blocked_node_identity_but_zeros_scheduling_resources() {
        let node = pb::NodeEndpoint {
            node_id: "blocked".into(),
            accepting_allocations: false,
            capacity: Some(pb::Resources {
                cpu_millis: 4000,
                memory_bytes: 8 * 1_048_576,
                disk_bytes: 20 * 1_048_576,
            }),
            allocatable: Some(pb::Resources {
                cpu_millis: 3000,
                memory_bytes: 6 * 1_048_576,
                disk_bytes: 10 * 1_048_576,
            }),
            labels: [("zone".into(), "a".into())].into_iter().collect(),
            capacity_devices: vec![pb::Device {
                id: 0,
                kind: pb::DeviceKind::Gpu.into(),
                model: "A100".into(),
                healthy: true,
            }],
            allocatable_devices: vec![pb::Device {
                id: 0,
                kind: pb::DeviceKind::Npu.into(),
                model: "910B".into(),
                healthy: true,
            }],
            ..Default::default()
        };
        let value = resource_view(vec![node]);
        let item = &value["items"][0];
        assert_eq!(item["id"], "blocked");
        assert_eq!(item["status"], 1);
        assert_eq!(item["labels"]["zone"], "a");
        for field in ["capacity", "allocatable"] {
            assert_eq!(item[field], json!({"CPU": 0, "Memory": 0, "Disk": 0}));
        }
    }

    #[test]
    fn legacy_resource_view_exposes_fragment_units_and_aggregate_capacity() {
        let node = |id: &str, accepting_allocations: bool| pb::NodeEndpoint {
            node_id: id.into(),
            capacity: Some(pb::Resources {
                cpu_millis: 2000,
                memory_bytes: 4096 * 1_048_576,
                disk_bytes: 1024 * 1_048_576,
            }),
            allocatable: Some(pb::Resources {
                cpu_millis: 1000,
                memory_bytes: 2048 * 1_048_576,
                disk_bytes: 512 * 1_048_576,
            }),
            labels: [("HOST_IP".into(), format!("10.0.0.{id}"))]
                .into_iter()
                .collect(),
            accepting_allocations,
            capacity_devices: vec![pb::Device {
                id: id.parse().unwrap(),
                kind: pb::DeviceKind::Npu.into(),
                model: "910B".into(),
                healthy: true,
            }],
            allocatable_devices: vec![pb::Device {
                id: id.parse().unwrap(),
                kind: pb::DeviceKind::Npu.into(),
                model: "910B".into(),
                healthy: true,
            }],
            ..Default::default()
        };
        let value = legacy_resource_view(vec![node("1", true), node("2", false)], "req");
        assert_eq!(value["requestID"], "req");
        assert_eq!(
            value["resource"]["capacity"]["resources"]["CPU"]["scalar"]["value"],
            2000
        );
        assert_eq!(
            value["resource"]["capacity"]["resources"]["Memory"]["scalar"]["value"],
            4096
        );
        assert_eq!(
            value["resource"]["capacity"]["resources"]["Disk"]["scalar"]["value"],
            1024
        );
        assert_eq!(
            value["resource"]["allocatable"]["resources"]["CPU"]["scalar"]["value"],
            1000
        );
        assert_eq!(
            value["resource"]["allocatable"]["resources"]["Memory"]["scalar"]["value"],
            2048
        );
        assert_eq!(
            value["resource"]["allocatable"]["resources"]["Disk"]["scalar"]["value"],
            512
        );
        assert_eq!(value["resource"]["fragment"]["1"]["status"], 0);
        assert_eq!(value["resource"]["fragment"]["2"]["status"], 1);
        assert_eq!(
            value["resource"]["allocatable"]["resources"]["NPU/910B"]["vectors"]["values"]["count"]
                ["vectors"]["cards"]["values"][0],
            1
        );
        for field in ["capacity", "allocatable"] {
            assert_eq!(
                value["resource"]["fragment"]["2"][field],
                json!({"resources": {
                    "CPU": {"scalar": {"value": 0}},
                    "Memory": {"scalar": {"value": 0}},
                    "Disk": {"scalar": {"value": 0}}
                }})
            );
        }
        assert_eq!(
            value["resource"]["fragment"]["1"]["nodeLabels"]["HOST_IP"]["items"]["10.0.0.1"],
            1
        );
        let blocked = legacy_resource_view(vec![node("1", false), node("2", false)], "req");
        for field in ["capacity", "allocatable"] {
            assert_eq!(
                blocked["resource"][field],
                json!({"resources": {
                    "CPU": {"scalar": {"value": 0}},
                    "Memory": {"scalar": {"value": 0}},
                    "Disk": {"scalar": {"value": 0}}
                }})
            );
        }
        let resumed = legacy_resource_view(vec![node("1", true), node("2", true)], "req");
        assert_eq!(
            resumed["resource"]["capacity"]["resources"]["CPU"]["scalar"]["value"],
            4000
        );
        assert_eq!(
            resumed["resource"]["allocatable"]["resources"]["NPU/910B"]["vectors"]["values"]
                ["count"]["vectors"]["cards"]["values"][0],
            2
        );
    }

    #[test]
    fn scheduling_queue_view_exposes_each_requested_runtime_class() {
        let runtimes = ["runc", "runsc", "firecracker", "kata", "custom-runtime"];
        let value = scheduling_queue_view(pb::GetSchedulingQueueResponse {
            environments: runtimes
                .iter()
                .map(|runtime| pb::PendingEnvironment {
                    spec: Some(pb::EnvironmentSpec {
                        id: format!("environment-{runtime}"),
                        runtime_class: (*runtime).into(),
                        ..Default::default()
                    }),
                    enqueue_time_millis: 1,
                })
                .collect(),
        });
        assert_eq!(value["count"], runtimes.len());
        for (entry, runtime) in value["instanceInfos"]
            .as_array()
            .unwrap()
            .iter()
            .zip(runtimes)
        {
            assert_eq!(
                entry["schedulingRequirements"],
                json!({"runtimeClass": runtime})
            );
        }
    }

    #[test]
    fn scheduling_queue_view_preserves_legacy_shape_and_device_totals() {
        let value = scheduling_queue_view(pb::GetSchedulingQueueResponse {
            environments: vec![pb::PendingEnvironment {
                spec: Some(pb::EnvironmentSpec {
                    compatibility: None,
                    id: "environment-a".into(),
                    resources: Some(pb::Resources {
                        cpu_millis: 2000,
                        memory_bytes: 4096 * 1_048_576,
                        disk_bytes: 1024 * 1_048_576,
                    }),
                    scheduling: Some(pb::SchedulingPolicy {
                        devices: vec![pb::DeviceRequest {
                            kind: pb::DeviceKind::Gpu.into(),
                            model: None,
                            count: 2,
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                enqueue_time_millis: 1,
            }],
        });
        assert_eq!(value["count"], 1);
        assert_eq!(value["instanceInfos"][0]["instanceID"], "environment-a");
        assert_eq!(value["instanceInfos"][0]["requestID"], "environment-a");
        assert_eq!(value["instanceInfos"][0]["resources"]["cpu"], "2000m");
        assert_eq!(value["instanceInfos"][0]["resources"]["GPU"], "2");
    }

    #[tokio::test]
    async fn busy_snapshot_delete_returns_complete_blocker_list() {
        let response = error_response(
            adx_protocol::status(adx_core::Error::SnapshotInUse {
                sandbox_ids: vec!["sandbox-a".into(), "source".into()],
                template_ids: vec![],
            }),
            "request-a",
            None,
            None,
            false,
        );
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = error_body(response).await;
        assert_eq!(body["error"]["code"], "SNAPSHOT_IN_USE");
        assert_eq!(
            body["error"]["sandbox_ids"],
            serde_json::json!(["sandbox-a", "source"])
        );
        assert_eq!(body["error"]["retry"], "never");
    }
    #[tokio::test]
    async fn submitted_write_error_serializes_the_stable_contract() {
        let response = error_response(
            Status::unavailable("reply lost"),
            "request-a",
            Some("pause-a"),
            Some("instance-a"),
            true,
        );
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let value = error_body(response).await;
        assert_eq!(value["code"], 503);
        assert_eq!(value["error"]["code"], "OUTCOME_UNKNOWN");
        assert_eq!(value["error"]["retry"], "same_operation");
        assert_eq!(value["error"]["outcome"], "unknown");
        assert_eq!(value["error"]["requestId"], "request-a");
        assert_eq!(value["error"]["operationId"], "pause-a");
        assert_eq!(value["error"]["environmentId"], "instance-a");
    }

    #[tokio::test]
    async fn cancelled_scheduling_timeout_serializes_diagnosis_and_not_started() {
        let diagnosis = json!({
            "snapshotRevision": 1, "nodeCount": 3, "eligibleNodes": 0,
            "requested": {"cpu_millis":32001,"memory_bytes":1024,"disk_bytes":0},
            "maxCapacity": {"cpu_millis":32000,"memory_bytes":2048,"disk_bytes":0},
            "maxAvailable": {"cpu_millis":32000,"memory_bytes":2048,"disk_bytes":0},
            "rejections": {"insufficient_cpu":3}
        });
        let mut status = Status::with_details(
            Code::DeadlineExceeded,
            "scheduling deadline: insufficient CPU",
            serde_json::to_vec(&diagnosis).unwrap().into(),
        );
        status
            .metadata_mut()
            .insert("adx-scheduling-cancelled", "true".parse().unwrap());
        let frame = sse("final", create_error_event(&status, "create-a", "env-a"));
        let data = frame.into_data().unwrap();
        let text = std::str::from_utf8(&data).unwrap();
        let streamed: Value =
            serde_json::from_str(text.strip_prefix("event: final\ndata: ").unwrap().trim())
                .unwrap();
        assert_eq!(streamed["status"], "timeout");
        assert_eq!(streamed["errorCode"], 504);
        let streamed_detail = streamed["error"].clone();
        assert_eq!(streamed_detail["retry"], "never");
        assert_eq!(streamed_detail["outcome"], "not_started");
        assert_eq!(streamed_detail["schedulingFailure"], diagnosis);
        assert_eq!(streamed_detail["stage"], "scheduling");
        let response = error_response(status, "create-a", None, Some("env-a"), true);
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let value = error_body(response).await;
        assert_eq!(value["error"], streamed_detail);
    }

    #[tokio::test]
    async fn rootfs_failure_preserves_unconfirmed_and_terminal_json_sse_contracts() {
        let message =
            "sandboxd: failed to stat local rootfs path /x.img: no such file or directory";
        let mut unconfirmed = adx_protocol::create_status(
            adx_protocol::status(adx_core::Error::BackendFailure {
                code: adx_core::BackendFailureCode::Unknown,
                message: message.into(),
            }),
            adx_core::observation::CreateStage::RuntimeStart,
        );
        unconfirmed
            .metadata_mut()
            .insert("adx-create-reason", "runtime_error".parse().unwrap());
        let response = error_response(
            unconfirmed.clone(),
            "create-a",
            None,
            Some("environment-a"),
            true,
        );
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let value = error_body(response).await;
        assert_eq!(value["error"]["code"], "OUTCOME_UNKNOWN");
        assert_eq!(value["error"]["retry"], "same_operation");
        assert_eq!(value["error"]["outcome"], "unknown");
        let frame = sse(
            "final",
            create_error_event(&unconfirmed, "create-a", "environment-a"),
        );
        let data = frame.into_data().unwrap();
        let text = std::str::from_utf8(&data).unwrap();
        let streamed: Value =
            serde_json::from_str(text.strip_prefix("event: final\ndata: ").unwrap().trim())
                .unwrap();
        assert_eq!(streamed["status"], "failed");
        assert_eq!(streamed["errorCode"], 500);
        assert_eq!(streamed["error"], value["error"]);

        let mut terminal = Status::failed_precondition(message);
        terminal
            .metadata_mut()
            .insert("adx-backend-failure", "true".parse().unwrap());
        terminal =
            adx_protocol::create_status(terminal, adx_core::observation::CreateStage::RuntimeStart);
        terminal
            .metadata_mut()
            .insert("adx-create-reason", "runtime_error".parse().unwrap());
        terminal
            .metadata_mut()
            .insert("adx-create-terminal", "true".parse().unwrap());
        let response = error_response(
            terminal.clone(),
            "create-a",
            None,
            Some("environment-a"),
            true,
        );
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let value = error_body(response).await;
        assert_eq!(value["error"]["code"], "UNAVAILABLE");
        assert_eq!(value["error"]["retry"], "never");
        assert_eq!(value["error"]["outcome"], "terminal");
        let frame = sse(
            "final",
            create_error_event(&terminal, "create-a", "environment-a"),
        );
        let data = frame.into_data().unwrap();
        let text = std::str::from_utf8(&data).unwrap();
        let streamed: Value =
            serde_json::from_str(text.strip_prefix("event: final\ndata: ").unwrap().trim())
                .unwrap();
        assert_eq!(streamed["status"], "failed");
        assert_eq!(streamed["errorCode"], 409);
        assert_eq!(streamed["error"], value["error"]);
    }

    #[tokio::test]
    async fn confirmed_create_timeout_serializes_phase_and_terminal_contract() {
        let message = "create deadline exceeded during Execd readiness";
        let response = error_response(
            adx_protocol::status(adx_core::Error::DeadlineExceeded(message.into())),
            "create-a",
            None,
            Some("environment-a"),
            true,
        );
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let value = error_body(response).await;
        assert_eq!(value["message"], message);
        assert_eq!(value["error"]["code"], "DEADLINE_EXCEEDED");
        assert_eq!(value["error"]["retry"], "never");
        assert_eq!(value["error"]["outcome"], "terminal");
        assert!(value.get("stage").is_none());
        assert!(value["error"].get("stage").is_none());
    }

    #[tokio::test]
    async fn documented_grpc_classes_keep_http_retry_and_outcome_semantics() {
        let cases = [
            (
                Code::InvalidArgument,
                false,
                400,
                "INVALID_ARGUMENT",
                "never",
                "not_started",
            ),
            (
                Code::OutOfRange,
                false,
                413,
                "INVALID_ARGUMENT",
                "never",
                "not_started",
            ),
            (
                Code::Unauthenticated,
                false,
                401,
                "UNAUTHENTICATED",
                "never",
                "not_started",
            ),
            (
                Code::PermissionDenied,
                false,
                403,
                "PERMISSION_DENIED",
                "never",
                "not_started",
            ),
            (Code::NotFound, false, 404, "NOT_FOUND", "never", "terminal"),
            (
                Code::AlreadyExists,
                false,
                409,
                "CONFLICT",
                "never",
                "not_started",
            ),
            (
                Code::ResourceExhausted,
                false,
                429,
                "RESOURCE_EXHAUSTED",
                "after_backoff",
                "not_started",
            ),
            (
                Code::Unimplemented,
                false,
                501,
                "UNSUPPORTED",
                "never",
                "not_started",
            ),
            (
                Code::Unavailable,
                false,
                503,
                "UNAVAILABLE",
                "after_backoff",
                "not_started",
            ),
            (
                Code::DeadlineExceeded,
                false,
                504,
                "DEADLINE_EXCEEDED",
                "same_operation",
                "not_started",
            ),
            (Code::DataLoss, false, 500, "DATA_LOSS", "never", "terminal"),
            (
                Code::Internal,
                false,
                500,
                "INTERNAL",
                "after_backoff",
                "not_started",
            ),
            (
                Code::Unavailable,
                true,
                503,
                "OUTCOME_UNKNOWN",
                "same_operation",
                "unknown",
            ),
            (
                Code::DeadlineExceeded,
                true,
                504,
                "DEADLINE_EXCEEDED",
                "same_operation",
                "unknown",
            ),
            (
                Code::Internal,
                true,
                500,
                "OUTCOME_UNKNOWN",
                "same_operation",
                "unknown",
            ),
        ];
        for (grpc, submitted, http, code, retry, outcome) in cases {
            let response = error_response(
                Status::new(grpc, "case"),
                "request-case",
                Some("operation-case"),
                Some("instance-case"),
                submitted,
            );
            assert_eq!(response.status().as_u16(), http, "gRPC {grpc:?}");
            assert_eq!(response.headers()["content-type"], "application/json");
            let value = error_body(response).await;
            assert_eq!(value["code"], http);
            assert_eq!(value["error"]["code"], code);
            assert_eq!(value["error"]["retry"], retry);
            assert_eq!(value["error"]["outcome"], outcome);
            assert_eq!(value["error"]["requestId"], "request-case");
            assert_eq!(value["error"]["operationId"], "operation-case");
            assert_eq!(value["error"]["environmentId"], "instance-case");
        }
    }

    #[test]
    fn delegated_service_auth_scopes_non_admin_tenant_and_rejects_admin_or_traversal() {
        let token = "activator-service-token-at-least-32-bytes";
        let auth = format!("Bearer {token}");
        let len_129 = "a".repeat(129);
        let len_256 = "a".repeat(adx_core::MAX_TENANT_ID_BYTES);
        for (raw_header, expected_tenant) in [
            (b"dynamic-tenant.1".as_slice(), "dynamic-tenant.1"),
            (b"org:team", "org:team"),
            (b"team@example.com", "team@example.com"),
            (b"100%25team", "100%team"),
            (b"%E7%A7%9F%E6%88%B7%E7%94%B2", "租户甲"),
            ("租户甲".as_bytes(), "租户甲"),
            (b"caf%C3%A9", "café"),
            ("café".as_bytes(), "café"),
            (len_129.as_bytes(), len_129.as_str()),
            (len_256.as_bytes(), len_256.as_str()),
        ] {
            let caller = authenticate_delegated_service_with_secret(
                "/api/environment/v1/environments",
                Some(&auth),
                Some(raw_header),
                Some(token),
            )
            .unwrap()
            .unwrap();
            assert_eq!(caller.tenant_id, expected_tenant);
            assert!(!caller.administrator);
        }

        assert!(authenticate_delegated_service_with_secret(
            "/api/environment/v1/environments",
            None,
            Some(b"dynamic-tenant.1"),
            Some(token),
        )
        .unwrap()
        .is_none());

        for bad_path in ["/api/admin/v1/keys", "/api/admin", "/api%2fadmin/v1/keys"] {
            assert_eq!(
                authenticate_delegated_service_with_secret(
                    bad_path,
                    Some(&auth),
                    Some(b"dynamic-tenant.1"),
                    Some(token),
                )
                .unwrap_err()
                .code(),
                Code::Unauthenticated,
                "accepted delegated auth on {bad_path}"
            );
        }

        let len_257 = "a".repeat(adx_core::MAX_TENANT_ID_BYTES + 1);
        for bad_tenant in [
            None,
            Some(b"".as_slice()),
            Some(b"."),
            Some(b".."),
            Some(b"%2E%2E"),
            Some(b"../escape"),
            Some(b"..%2Fescape"),
            Some(b"a/b"),
            Some(b"a\\b"),
            Some(b"team\nid"),
            Some(b"team%0Aid"),
            Some(b"%FF"),
            Some(b"%ZZ"),
            Some(&[0xFF, 0xFE]),
            Some(len_257.as_bytes()),
        ] {
            assert_eq!(
                authenticate_delegated_service_with_secret(
                    "/api/environment/v1/environments",
                    Some(&auth),
                    bad_tenant,
                    Some(token),
                )
                .unwrap_err()
                .code(),
                Code::Unauthenticated,
                "accepted tenant {bad_tenant:?}"
            );
        }

        assert_eq!(
            authenticate_delegated_service_with_secret(
                "/api/environment/v1/environments",
                Some("Bearer wrong-token"),
                Some(b"dynamic-tenant.1"),
                Some(token),
            )
            .unwrap_err()
            .code(),
            Code::Unauthenticated
        );
    }

    #[test]
    fn access_update_operation_ids_accept_one_printable_segment() {
        assert_eq!(access_operation_id("access/updates/op-07"), Some("op-07"));
        assert_eq!(
            access_operation_id("access/updates/access-grant-01"),
            Some("access-grant-01")
        );
        assert_eq!(access_operation_id("access/updates/"), None);
        assert_eq!(
            access_operation_id(&format!("access/updates/{}", "x".repeat(257))),
            None
        );
        assert_eq!(access_operation_id("access/updates/a/b"), None);
        assert_eq!(access_operation_id("access/updates/bad op"), None);
        assert_eq!(access_operation_id("access/updates/b\u{e9}d"), None);
    }

    #[test]
    fn access_update_waits_default_to_30_seconds_and_stay_bounded() {
        let mut query = HashMap::new();
        assert_eq!(access_wait_seconds(&query).unwrap(), 30);
        query.insert("waitSeconds".to_string(), "0".to_string());
        assert_eq!(access_wait_seconds(&query).unwrap(), 0);
        query.insert("waitSeconds".to_string(), "120".to_string());
        assert_eq!(access_wait_seconds(&query).unwrap(), 120);
        for rejected in ["121", "-1", "abc", ""] {
            query.insert("waitSeconds".to_string(), rejected.to_string());
            assert_eq!(
                access_wait_seconds(&query).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }
}
